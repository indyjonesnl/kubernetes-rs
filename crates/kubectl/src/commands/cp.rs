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
    execute_with(client, source, destination, namespace, container, false).await
}

/// `kubectl cp` with `--no-preserve` (cp.go:161).
pub async fn execute_with(
    client: &ApiClient,
    source: &str,
    destination: &str,
    namespace: &str,
    container: Option<&str>,
    no_preserve: bool,
) -> Result<()> {
    // Parse source and destination to determine direction
    let (is_upload, pod_name, pod_path, local_path) = parse_copy_spec(source, destination)?;

    if is_upload {
        copy_to_pod(
            client,
            namespace,
            &pod_name,
            &pod_path,
            &local_path,
            container,
            no_preserve,
        )
        .await
    } else {
        copy_from_pod(
            client,
            namespace,
            &pod_name,
            &pod_path,
            &local_path,
            container,
        )
        .await
    }
}

pub fn parse_copy_spec(source: &str, dest: &str) -> Result<(bool, String, String, String)> {
    // pod:path format
    if source.contains(':') && !dest.contains(':') {
        // Copy from pod to local
        let parts: Vec<&str> = source.splitn(2, ':').collect();
        if parts.len() != 2 {
            anyhow::bail!("Invalid source format: {}", source);
        }
        Ok((
            false,
            parts[0].to_string(),
            parts[1].to_string(),
            dest.to_string(),
        ))
    } else if dest.contains(':') && !source.contains(':') {
        // Copy from local to pod
        let parts: Vec<&str> = dest.splitn(2, ':').collect();
        if parts.len() != 2 {
            anyhow::bail!("Invalid destination format: {}", dest);
        }
        Ok((
            true,
            parts[0].to_string(),
            parts[1].to_string(),
            source.to_string(),
        ))
    } else {
        anyhow::bail!("One of source or destination must be in pod:path format");
    }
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
    fs::metadata(local_path).context(format!("Local path not found: {}", local_path))?;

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

    exec_with_stdin(
        client,
        namespace,
        pod_name,
        container,
        &extract_cmd,
        &tar_data,
    )
    .await?;

    println!("Copied {} to {}:{}", local_path, pod_name, pod_path);
    Ok(())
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
    match tokio::time::timeout(
        std::time::Duration::from_secs(30),
        exec_capture_output(client, namespace, pod_name, container, &cmd),
    )
    .await
    {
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

/// `path.Dir` / `filepath.Dir` (Unix), wrapped like `remotePath.Dir`.
pub fn go_dir(p: &str) -> String {
    let i = p.rfind('/').map(|i| i + 1).unwrap_or(0);
    let dir = go_clean(&p[..i]);
    new_remote_path(&dir)
}

/// `path.Base` / `filepath.Base` (Unix), wrapped like `remotePath.Base`.
pub fn go_base(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let t = p.trim_end_matches('/');
    if t.is_empty() {
        return "/".to_string();
    }
    let t = t.rsplit('/').next().unwrap_or(t);
    new_remote_path(t)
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
            &go_dir(&src_path),
            &go_base(&src_path),
            &go_base(&dest_path),
            &mut tw,
        )?;
        tw.finish()?;
    }
    Ok(output)
}

/// `recursiveTar` (cp.go:436). Upstream globs `srcDir/srcFile`; the source has
/// already passed `os.Stat`, so only a literal match is archived here.
fn recursive_tar<W: std::io::Write>(
    src_dir: &str,
    src_file: &str,
    dest_file: &str,
    tw: &mut tar::Builder<W>,
) -> Result<()> {
    let fpath = go_join(src_dir, src_file);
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
    } else if stat.file_type().is_symlink() {
        // case soft link
        hdr.set_link_name(fs::read_link(&fpath)?)?;
        tw.append_data(&mut hdr, dest_file, std::io::empty())?;
    } else {
        // case regular file or other file type like pipe
        let f = fs::File::open(&fpath)?;
        tw.append_data(&mut hdr, dest_file, f)?;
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
) -> Result<()> {
    // `copyFromPod` (cp.go:354): the command is `tar cf - <path>`, and the
    // prefix every member name must start with is the cleaned, slash-stripped
    // path with leading `../` removed.
    let tar_cmd = vec![
        "tar".to_string(),
        "cf".to_string(),
        "-".to_string(),
        pod_path.to_string(),
    ];
    let prefix = strip_path_shortcuts(&go_clean(&strip_leading_slash(&strip_trailing_slash(
        &pod_path.replace('\\', "/"),
    ))));

    // Execute tar creation and capture output
    let tar_data = exec_capture_output(client, namespace, pod_name, container, &tar_cmd).await?;

    // Extract tar to local filesystem
    untar_all(
        &prefix,
        Path::new(local_path),
        tar_data.as_slice(),
        &mut std::io::stderr(),
    )?;

    println!("Copied {}:{} to {}", pod_name, pod_path, local_path);
    Ok(())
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

async fn exec_with_stdin(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
    stdin_data: &[u8],
) -> Result<()> {
    use crate::websocket::{StreamChannel, StreamMessage};
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    // Build the exec URL with query parameters
    let mut url_path = format!("/api/v1/namespaces/{}/pods/{}/exec?", namespace, pod_name);

    for cmd in command {
        url_path.push_str(&format!("command={}&", urlencoding::encode(cmd)));
    }

    if let Some(cont) = container {
        url_path.push_str(&format!("container={}&", cont));
    }

    url_path.push_str("stdin=true&stdout=true&stderr=true");

    // Get WebSocket URL
    let ws_url = client.get_ws_url(&url_path)?;
    let url = url::Url::parse(&ws_url)?;

    // Connect WebSocket
    let (ws_stream, _) = connect_async(url.as_str())
        .await
        .context("Failed to connect to exec WebSocket")?;

    let (mut write, mut read) = ws_stream.split();

    // Send stdin data
    let stdin_msg = StreamMessage::new(StreamChannel::Stdin, stdin_data.to_vec());
    write
        .send(Message::Binary(stdin_msg.encode()))
        .await
        .context("Failed to send stdin data")?;

    // Close stdin to signal end of input
    write.close().await.ok();

    // Read output (for error handling)
    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Binary(data)) => {
                if let Ok(stream_msg) = StreamMessage::decode(&data) {
                    match stream_msg.channel {
                        StreamChannel::Stdout
                            // Print any stdout for debugging
                            if !stream_msg.data.is_empty() => {
                                print!("{}", String::from_utf8_lossy(&stream_msg.data));
                            }
                        StreamChannel::Stderr
                            // Print stderr
                            if !stream_msg.data.is_empty() => {
                                eprint!("{}", String::from_utf8_lossy(&stream_msg.data));
                            }
                        StreamChannel::Error => {
                            return Err(anyhow::anyhow!(
                                "Exec error: {}",
                                String::from_utf8_lossy(&stream_msg.data)
                            ));
                        }
                        _ => {}
                    }
                }
            }
            Ok(Message::Close(_)) => break,
            Err(e) => return Err(anyhow::anyhow!("WebSocket error: {}", e)),
            _ => {}
        }
    }

    Ok(())
}

async fn exec_capture_output(
    client: &ApiClient,
    namespace: &str,
    pod_name: &str,
    container: Option<&str>,
    command: &[String],
) -> Result<Vec<u8>> {
    use crate::websocket::{StreamChannel, StreamMessage};
    use futures::StreamExt;
    use tokio_tungstenite::{connect_async, tungstenite::Message};

    // Build the exec URL with query parameters
    let mut url_path = format!("/api/v1/namespaces/{}/pods/{}/exec?", namespace, pod_name);

    for cmd in command {
        url_path.push_str(&format!("command={}&", urlencoding::encode(cmd)));
    }

    if let Some(cont) = container {
        url_path.push_str(&format!("container={}&", cont));
    }

    url_path.push_str("stdout=true&stderr=true");

    // Get WebSocket URL
    let ws_url = client.get_ws_url(&url_path)?;
    let url = url::Url::parse(&ws_url)?;

    // Connect WebSocket
    let (ws_stream, _) = connect_async(url.as_str())
        .await
        .context("Failed to connect to exec WebSocket")?;

    let (_, mut read) = ws_stream.split();

    // Capture stdout data
    let mut output = Vec::new();

    while let Some(msg) = read.next().await {
        match msg {
            Ok(Message::Binary(data)) => {
                if let Ok(stream_msg) = StreamMessage::decode(&data) {
                    match stream_msg.channel {
                        StreamChannel::Stdout => {
                            // Append stdout data to output buffer
                            output.extend_from_slice(&stream_msg.data);
                        }
                        StreamChannel::Stderr => {
                            // Log stderr but don't include in output
                            eprintln!("{}", String::from_utf8_lossy(&stream_msg.data));
                        }
                        StreamChannel::Error => {
                            return Err(anyhow::anyhow!(
                                "Exec error: {}",
                                String::from_utf8_lossy(&stream_msg.data)
                            ));
                        }
                        _ => {}
                    }
                }
            }
            Ok(Message::Close(_)) => break,
            Err(e) => return Err(anyhow::anyhow!("WebSocket error: {}", e)),
            _ => {}
        }
    }

    Ok(output)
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
