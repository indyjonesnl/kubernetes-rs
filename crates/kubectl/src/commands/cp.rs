use super::exec::{check_pod_running, find_or_default_container};
use anyhow::{Context, Result};
use kubernetes_rs_client::http::ApiClient;
use std::fs;
use std::path::Path;

/// Copy files between local filesystem and containers
pub async fn execute(
    client: &ApiClient,
    source: &str,
    destination: &str,
    namespace: &str,
    container: Option<&str>,
) -> Result<()> {
    execute_with(client, source, destination, namespace, container, false, 0).await
}

/// `kubectl cp` with `--no-preserve` and `--retries` (cp.go:161-162).
pub async fn execute_with(
    client: &ApiClient,
    source: &str,
    destination: &str,
    namespace: &str,
    container: Option<&str>,
    no_preserve: bool,
    retries: i64,
) -> Result<()> {
    let spec = parse_copy_spec(source, destination)?;
    // The file spec's namespace wins over the context's (cp.go `execute`).
    let namespace = spec.namespace.as_deref().unwrap_or(namespace);

    if spec.upload {
        copy_to_pod(
            client,
            namespace,
            &spec.pod,
            &spec.pod_path,
            &spec.local_path,
            container,
            no_preserve,
        )
        .await
    } else {
        copy_from_pod(
            client,
            namespace,
            &spec.pod,
            &spec.pod_path,
            &spec.local_path,
            container,
            retries,
        )
        .await
    }
}

/// `fileSpec` (filespec.go): `[[namespace/]pod:]file/path`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct FileSpec {
    pub namespace: Option<String>,
    pub pod: Option<String>,
    pub file: String,
}

/// `extractFileSpec` (cp.go:171-205).
pub fn extract_file_spec(arg: &str) -> Result<FileSpec> {
    const MISMATCH: &str = "filespec must match the canonical format: [[namespace/]pod:]file/path";
    let Some((pod, file)) = arg.split_once(':') else {
        return Ok(FileSpec {
            file: new_local_path(arg),
            ..Default::default()
        });
    };
    let (namespace, pod) = match pod.split('/').collect::<Vec<_>>()[..] {
        _ if pod.is_empty() => anyhow::bail!(MISMATCH),
        [pod] => ("", pod),
        [namespace, pod] => (namespace, pod),
        _ => anyhow::bail!(MISMATCH),
    };
    let non_empty = |s: &str| (!s.is_empty()).then(|| s.to_string());
    Ok(FileSpec {
        namespace: non_empty(namespace),
        pod: non_empty(pod),
        file: new_remote_path(file),
    })
}

/// The direction and both ends of one copy.
#[derive(Debug, PartialEq, Eq)]
pub struct CopySpec {
    /// Local to pod.
    pub upload: bool,
    pub namespace: Option<String>,
    pub pod: String,
    pub pod_path: String,
    pub local_path: String,
}

/// `CopyOptions.Run` (cp.go:236-262).
pub fn parse_copy_spec(source: &str, dest: &str) -> Result<CopySpec> {
    let source = extract_file_spec(source)?;
    let dest = extract_file_spec(dest)?;
    if source.pod.is_some() && dest.pod.is_some() {
        anyhow::bail!("one of src or dest must be a local file specification");
    }
    if source.file.is_empty() || dest.file.is_empty() {
        anyhow::bail!("filepath can not be empty");
    }
    let (upload, remote, local) = match (&source.pod, &dest.pod) {
        (Some(_), _) => (false, source, dest),
        (None, Some(_)) => (true, dest, source),
        (None, None) => anyhow::bail!("one of src or dest must be a remote file specification"),
    };
    Ok(CopySpec {
        upload,
        namespace: remote.namespace,
        pod: remote.pod.expect("the remote end names a pod"),
        pod_path: remote.file,
        local_path: local.file,
    })
}

/// `copyToPod` (cp.go:302). Mirrors upstream: probe whether the destination
/// is an existing directory (`checkDestinationIsDir`), if so upload into it
/// under the source basename; the archive members carry the destination
/// basename and tar extracts them under `-C <dir of destination>`.
pub async fn copy_to_pod(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    pod_path: &str,
    local_path: &str,
    container: Option<&str>,
    no_preserve: bool,
) -> Result<()> {
    // `os.Stat(src)`: "<src> doesn't exist in local filesystem".
    if fs::metadata(local_path).is_err() {
        anyhow::bail!("{local_path} doesn't exist in local filesystem");
    }

    let mut dest_file = new_remote_path(pod_path);
    // checkDestinationIsDir: Ok means a directory; a deadline error aborts,
    // any other error means "not a directory".
    match check_destination_is_dir(client, namespace, pod_name, container, &dest_file).await {
        Ok(()) => {
            dest_file = go_join_remote(&dest_file, &go_base(&new_local_path(local_path)));
        }
        Err(DirProbeError::Timeout) => {
            anyhow::bail!("context deadline exceeded");
        }
        Err(DirProbeError::Other) => {}
    }

    let tar_data = make_tar(local_path, &dest_file)?;
    let extract_cmd = extract_command(no_preserve, &go_dir(&dest_file));

    let container = exec_container(
        client,
        namespace,
        pod_name,
        container,
        &mut std::io::stderr(),
    )
    .await?;
    exec_with_stdin(
        client,
        namespace,
        pod_name,
        Some(&container),
        &extract_cmd,
        &tar_data,
    )
    .await
}

enum DirProbeError {
    Timeout,
    Other,
}

/// `checkDestinationIsDir` (cp.go:269): `test -d <dest>` in the pod with a
/// 30s deadline.
async fn check_destination_is_dir(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    dest: &str,
) -> std::result::Result<(), DirProbeError> {
    let cmd = vec!["test".to_string(), "-d".to_string(), dest.to_string()];
    // `ErrOut: io.Discard`.
    let probe = async {
        let warn = &mut std::io::sink();
        let container = exec_container(client, namespace, pod_name, container, warn).await?;
        exec_capture_output(
            client,
            namespace,
            pod_name,
            Some(&container),
            &cmd,
            tokio::io::sink(),
            crate::websocket::Heartbeat::default(),
        )
        .await
    };
    match tokio::time::timeout(std::time::Duration::from_secs(30), probe).await {
        Err(_) => Err(DirProbeError::Timeout),
        Ok(Ok(_)) => Ok(()),
        Ok(Err(_)) => Err(DirProbeError::Other),
    }
}

/// `newRemotePath` (filespec.go:90): strip trailing slash, `\` -> `/`.
fn new_remote_path(p: &str) -> String {
    strip_trailing_slash(p).replace('\\', "/")
}

fn new_local_path(p: &str) -> String {
    strip_trailing_slash(p)
}

/// `filepath.Dir` (Unix), as `localPath.Dir`: a backslash is an ordinary
/// character (a pattern escape for `Glob`).
fn local_dir(p: &str) -> String {
    let i = p.rfind('/').map(|i| i + 1).unwrap_or(0);
    go_clean(&p[..i])
}

/// `filepath.Base` (Unix), as `localPath.Base`.
fn local_base(p: &str) -> &str {
    if p.is_empty() {
        return ".";
    }
    let t = p.trim_end_matches('/');
    if t.is_empty() {
        return "/";
    }
    t.rsplit('/').next().unwrap_or(t)
}

/// `path.Dir`, wrapped like `remotePath.Dir`.
pub fn go_dir(p: &str) -> String {
    new_remote_path(&local_dir(p))
}

/// `path.Base`, wrapped like `remotePath.Base`.
pub fn go_base(p: &str) -> String {
    new_remote_path(local_base(p))
}

fn go_join_remote(a: &str, b: &str) -> String {
    new_remote_path(&go_join(a, b))
}

/// `makeTar` (cp.go:426): archive `src` so that its members are named after
/// `dest`'s basename (extraction happens under `-C dirname(dest)`).
pub fn make_tar(src: &str, dest: &str) -> Result<Vec<u8>> {
    let src_path = go_clean(&new_local_path(src));
    let dest_path = new_remote_path(&go_clean(&new_remote_path(dest)));
    let mut output = Vec::new();
    {
        let mut tw = tar::Builder::new(&mut output);
        recursive_tar(
            &local_dir(&src_path),
            local_base(&src_path),
            &go_base(&dest_path),
            &mut tw,
        )?;
        tw.finish()?;
    }
    Ok(output)
}

/// `recursiveTar` (cp.go:436-503): `srcDir/srcFile` is a pattern. As upstream,
/// the first matching file or directory ends the walk; only symlinks let it go
/// on to the next match.
fn recursive_tar<W: std::io::Write>(
    src_dir: &str,
    src_file: &str,
    dest_file: &str,
    tw: &mut tar::Builder<W>,
) -> Result<()> {
    let pattern = go_join(src_dir, src_file);
    let found = crate::go_filepath::glob(&pattern)
        .with_context(|| format!("syntax error in pattern {pattern:?}"))?;
    for fpath in found {
        let stat = fs::symlink_metadata(&fpath)?;
        let mut hdr = tar::Header::new_gnu();
        hdr.set_metadata(&stat);
        if stat.is_dir() {
            let mut names: Vec<String> = fs::read_dir(&fpath)?
                .map(|e| e.map(|e| e.file_name().to_string_lossy().to_string()))
                .collect::<std::io::Result<_>>()?;
            names.sort();
            if names.is_empty() {
                // case empty directory
                tw.append_data(&mut hdr, dest_file, std::io::empty())?;
            }
            for f in names {
                recursive_tar(
                    src_dir,
                    &go_join(src_file, &f),
                    &go_join_remote(dest_file, &f),
                    tw,
                )?;
            }
            return Ok(());
        } else if stat.file_type().is_symlink() {
            // case soft link
            hdr.set_link_name(fs::read_link(&fpath)?)?;
            tw.append_data(&mut hdr, dest_file, std::io::empty())?;
        } else {
            // case regular file or other file type like pipe
            let f = fs::File::open(&fpath)?;
            tw.append_data(&mut hdr, dest_file, f)?;
            return Ok(());
        }
    }
    Ok(())
}

/// The in-container extraction command of `copyToPod` (cp.go:325-335):
/// `tar [--no-same-permissions --no-same-owner] -xmf - [-C <dir>]`.
pub fn extract_command(no_preserve: bool, dest_dir: &str) -> Vec<String> {
    let mut cmd = vec!["tar".to_string()];
    if no_preserve {
        cmd.push("--no-same-permissions".to_string());
        cmd.push("--no-same-owner".to_string());
    }
    cmd.push("-xmf".to_string());
    cmd.push("-".to_string());
    if !dest_dir.is_empty() {
        cmd.push("-C".to_string());
        cmd.push(dest_dir.to_string());
    }
    cmd
}

pub async fn copy_from_pod(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    pod_path: &str,
    local_path: &str,
    container: Option<&str>,
    max_tries: i64,
) -> Result<()> {
    // `copyFromPod` (cp.go:354): the prefix every member name must start with is the cleaned, slash-stripped
    // path with leading `../` removed.
    let prefix = strip_path_shortcuts(&go_clean(&strip_leading_slash(&strip_trailing_slash(
        &pod_path.replace('\\', "/"),
    ))));

    let tar_data = tar_from_pod(
        pod_path,
        max_tries,
        &mut std::io::stdout(),
        |cmd| async move {
            // `TarPipe` runs with `ErrOut: o.Out`: the pod's stderr and the
            // "Defaulted container" notice both go to stdout.
            let warn = &mut std::io::stdout();
            let container = exec_container(client, namespace, pod_name, container, warn).await?;
            exec_capture_output(
                client,
                namespace,
                pod_name,
                Some(&container),
                &cmd,
                tokio::io::stdout(),
                crate::websocket::Heartbeat::default(),
            )
            .await
        },
    )
    .await?;

    // Extract tar to local filesystem
    untar_all(
        &prefix,
        Path::new(local_path),
        tar_data.as_slice(),
        &mut std::io::stderr(),
    )?;
    Ok(())
}

/// `TarPipe` (cp.go:366-424): the archive of `file` as the pod's `tar` writes
/// it, `run` executing one command in the container. When the stream ends before
/// the archive does, up to `max_tries` more commands (any number when negative)
/// resume it at the first missing byte with `tail -c+N`.
pub async fn tar_from_pod<W, F, Fut>(
    file: &str,
    max_tries: i64,
    out: &mut W,
    mut run: F,
) -> Result<Vec<u8>>
where
    W: std::io::Write,
    F: FnMut(Vec<String>) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<u8>>>,
{
    let mut data = Vec::new();
    let mut retries: i64 = 0;
    // `initReadFrom(n)`: 0 first, then `bytesRead + 1`.
    let mut from = 0;
    loop {
        let command: Vec<String> = if max_tries == 0 {
            ["tar", "cf", "-", file].map(String::from).into()
        } else {
            let escaped = file.replace('\'', r"'\''");
            let script = format!("tar cf - '{escaped}' | tail -c+{from}");
            ["sh", "-c", &script].map(String::from).into()
        };
        data.extend(run(command).await?);
        if !ends_early(&data) {
            break;
        }
        if max_tries >= 0 && retries >= max_tries {
            writeln!(out, "Dropping out copy after {retries} retries")?;
            break;
        }
        retries += 1;
        writeln!(
            out,
            "Resuming copy at {} bytes, retry {retries}/{max_tries}",
            data.len()
        )?;
        from = data.len() + 1;
    }
    Ok(data)
}

/// Whether reading the archive runs into the end of `data`, which is when
/// `TarPipe.Read` sees an error: a complete archive stops at its end marker.
fn ends_early(data: &[u8]) -> bool {
    struct Probe<'a> {
        data: &'a [u8],
        hit_end: &'a std::cell::Cell<bool>,
    }
    impl std::io::Read for Probe<'_> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            if self.data.is_empty() && !buf.is_empty() {
                self.hit_end.set(true);
            }
            std::io::Read::read(&mut self.data, buf)
        }
    }
    let hit_end = std::cell::Cell::new(false);
    let mut archive = tar::Archive::new(Probe {
        data,
        hit_end: &hit_end,
    });
    if let Ok(entries) = archive.entries() {
        for entry in entries {
            if entry.is_err() {
                break;
            }
        }
    }
    hit_end.get()
}

pub fn create_tar_from_file(path: &str) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut output);
        let file_path = Path::new(path);
        let file_name = file_path.file_name().context("Invalid file name")?;
        tar.append_path_with_name(path, file_name)?;
        tar.finish()?;
    }
    Ok(output)
}

pub fn create_tar_from_dir(path: &str) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    {
        let mut tar = tar::Builder::new(&mut output);
        tar.append_dir_all(".", path)?;
        tar.finish()?;
    }
    Ok(output)
}

/// Extract a tar stream whose member names carry no remote prefix.
pub fn extract_tar_to_local(dest_path: &str, tar_data: &[u8]) -> Result<()> {
    untar_all("", Path::new(dest_path), tar_data, &mut std::io::stderr())
}

fn strip_trailing_slash(file: &str) -> String {
    // filespec.go stripTrailingSlash
    if file != "/" && file.ends_with('/') {
        return file[..file.len() - 1].to_string();
    }
    file.to_string()
}

fn strip_leading_slash(file: &str) -> String {
    // filespec.go stripLeadingSlash: tar strips the leading '/' and '\\'
    file.trim_start_matches(['/', '\\']).to_string()
}

/// Lexical `path.Clean` / `filepath.Clean` (Unix).
pub fn go_clean(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for part in p.split('/') {
        match part {
            "" | "." => {}
            ".." => {
                if matches!(out.last(), Some(&l) if l != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            other => out.push(other),
        }
    }
    let joined = out.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

/// `filepath.Join` for two elements (empty elements are ignored, result cleaned).
fn go_join(a: &str, b: &str) -> String {
    match (a.is_empty(), b.is_empty()) {
        (true, true) => String::new(),
        (true, false) => go_clean(b),
        (false, true) => go_clean(a),
        (false, false) => go_clean(&format!("{a}/{b}")),
    }
}

/// `stripPathShortcuts` (filespec.go:144): drops leading `../` (and `..\\`)
/// components and one leading slash.
pub fn strip_path_shortcuts(p: &str) -> String {
    let mut new_path = p;
    while let Some(t) = new_path.strip_prefix("../") {
        new_path = t;
    }
    while let Some(t) = new_path.strip_prefix("..\\") {
        new_path = t;
    }
    if new_path == "." || new_path == ".." {
        new_path = "";
    }
    if new_path.starts_with('/') || new_path.starts_with('\\') {
        return new_path[1..].to_string();
    }
    new_path.to_string()
}

/// `filepath.Rel` (Unix); `None` when no relative path exists.
fn go_rel(base: &str, target: &str) -> Option<String> {
    let (base, target) = (go_clean(base), go_clean(target));
    if base.starts_with('/') != target.starts_with('/') {
        return None;
    }
    let comps = |s: &str| -> Vec<String> {
        s.split('/')
            .filter(|c| !c.is_empty() && *c != ".")
            .map(str::to_string)
            .collect()
    };
    let (b, t) = (comps(&base), comps(&target));
    let common = b.iter().zip(&t).take_while(|(x, y)| x == y).count();
    if b[common..].iter().any(|c| c == "..") {
        return None;
    }
    let mut parts: Vec<String> = vec!["..".to_string(); b.len() - common];
    parts.extend(t[common..].iter().cloned());
    Some(if parts.is_empty() {
        ".".to_string()
    } else {
        parts.join("/")
    })
}

/// `isRelative` (filespec.go:75): is `target` within `base`?
pub fn is_relative(base: &str, target: &str) -> bool {
    let norm = |s: &str| strip_trailing_slash(s).replace('\\', "/");
    match go_rel(&norm(base), &norm(target)) {
        Some(rel) => rel == "." || rel == strip_path_shortcuts(&rel),
        None => false,
    }
}

/// Port of `CopyOptions.untarAll` (cp.go:506). Security: every member must
/// start with `prefix` ("tar contents corrupted" otherwise), members that
/// resolve outside `dest` are skipped with a warning, and symlinks are never
/// created.
pub fn untar_all<R: std::io::Read, W: std::io::Write>(
    prefix: &str,
    dest: &Path,
    reader: R,
    err_out: &mut W,
) -> Result<()> {
    let dest_s = dest.to_string_lossy().to_string();
    let mut archive = tar::Archive::new(reader);
    for entry in archive.entries()? {
        let mut entry = entry?;
        let name = String::from_utf8_lossy(&entry.path_bytes()).to_string();
        if !name.starts_with(prefix) {
            anyhow::bail!("tar contents corrupted");
        }
        // newRemotePath(header.Name[len(prefix):]): strip trailing slash, `\` -> `/`
        let rest = strip_trailing_slash(&name[prefix.len()..]).replace('\\', "/");
        let dest_file = strip_trailing_slash(&go_join(&dest_s, &rest));

        if !is_relative(&dest_s, &dest_file) {
            let _ = writeln!(
                err_out,
                "warning: file {dest_file:?} is outside target destination, skipping"
            );
            continue;
        }

        let dest_path = Path::new(&dest_file);
        if let Some(dir) = dest_path.parent() {
            fs::create_dir_all(dir)?;
        }
        let ty = entry.header().entry_type();
        if ty.is_dir() || name.ends_with('/') {
            fs::create_dir_all(dest_path)?;
            continue;
        }
        if ty.is_symlink() {
            let target = entry
                .link_name_bytes()
                .map(|b| String::from_utf8_lossy(&b).to_string())
                .unwrap_or_default();
            let _ = writeln!(
                err_out,
                "warning: skipping symlink: {dest_file:?} -> {target:?}"
            );
            continue;
        }
        let mut out = fs::File::create(dest_path)?;
        std::io::copy(&mut entry, &mut out)?;
    }
    Ok(())
}

/// The part of `ExecOptions.Run` (exec.go) before the stream, which
/// `CopyOptions.execute` (cp.go) runs for every command: read the pod, refuse a
/// completed one and, without `-c`, pick its default container.
async fn exec_container(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    warn: &mut (dyn std::io::Write + Send),
) -> Result<String> {
    let path = format!("/api/v1/namespaces/{namespace}/pods/{pod_name}");
    let pod: serde_json::Value = client.get(&path).await.map_err(crate::ops::map_get_error)?;
    check_pod_running(&pod, "exec into")?;
    match container.filter(|c| !c.is_empty()) {
        Some(c) => Ok(c.to_string()),
        None => find_or_default_container(&pod, "", false, warn),
    }
}

/// `exec` URL path for `command` (`kubectl/pkg/cmd/cp/cp.go` builds an
/// `ExecOptions` and runs it through the same remote-command executor as
/// `kubectl exec`).
fn exec_path(
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    stdin: bool,
) -> String {
    let mut url_path = format!("/api/v1/namespaces/{}/pods/{}/exec?", namespace, pod_name);
    for cmd in command {
        url_path.push_str(&format!("command={}&", urlencoding::encode(cmd)));
    }
    if let Some(cont) = container {
        url_path.push_str(&format!("container={}&", cont));
    }
    if stdin {
        url_path.push_str("stdin=true&");
    }
    url_path.push_str("stdout=true&stderr=true");
    url_path
}

/// Run `command` with `stdin_data` on its stdin through the shared websocket
/// session (`exec_stream_io`: heartbeat, write deadline, stdin CLOSE, error
/// channel). A non-zero exit stays a `RemoteCommandExit`.
async fn exec_with_stdin(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    stdin_data: &[u8],
) -> Result<()> {
    exec_with_stdin_hb(
        client,
        namespace,
        pod_name,
        container,
        command,
        stdin_data,
        crate::websocket::Heartbeat::default(),
    )
    .await
}

/// [`exec_with_stdin`] with explicit heartbeat timings (for tests).
pub async fn exec_with_stdin_hb(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    stdin_data: &[u8],
    heartbeat: crate::websocket::Heartbeat,
) -> Result<()> {
    let path = exec_path(namespace, pod_name, container, command, true);
    crate::websocket::exec_stream_io(
        client,
        &path,
        Some(std::io::Cursor::new(stdin_data.to_vec())),
        tokio::io::stdout(),
        tokio::io::stderr(),
        heartbeat,
    )
    .await
}

/// Run `command` and capture its stdout through the shared websocket session,
/// its stderr going to `errout`.
async fn exec_capture_output<E: tokio::io::AsyncWrite + Unpin>(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    errout: E,
    heartbeat: crate::websocket::Heartbeat,
) -> Result<Vec<u8>> {
    let path = exec_path(namespace, pod_name, container, command, false);
    let mut output = Vec::new();
    crate::websocket::exec_stream_io(
        client,
        &path,
        None::<tokio::io::Empty>,
        &mut output,
        errout,
        heartbeat,
    )
    .await?;
    Ok(output)
}

/// [`exec_capture_output`] with explicit heartbeat timings (for tests).
pub async fn exec_capture_output_hb(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    heartbeat: crate::websocket::Heartbeat,
) -> Result<Vec<u8>> {
    let errout = tokio::io::stderr();
    exec_capture_output(
        client, namespace, pod_name, container, command, errout, heartbeat,
    )
    .await
}

pub mod urlencoding {
    pub fn encode(s: &str) -> String {
        s.chars()
            .map(|c| match c {
                'a'..='z' | 'A'..='Z' | '0'..='9' | '-' | '_' | '.' | '~' => c.to_string(),
                ' ' => "+".to_string(),
                _ => format!("%{:02X}", c as u8),
            })
            .collect()
    }
}
