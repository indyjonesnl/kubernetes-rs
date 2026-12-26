//! `kubectl cp --retries`: `TarPipe` (cp.go:366-424).

use kubernetes_rs_kubectl::commands::cp::tar_from_pod;

fn archive() -> Vec<u8> {
    let mut b = tar::Builder::new(Vec::new());
    let body = vec![b'x'; 2000];
    let mut h = tar::Header::new_gnu();
    h.set_size(body.len() as u64);
    h.set_mode(0o644);
    h.set_cksum();
    b.append_data(&mut h, "tmp/f", body.as_slice()).unwrap();
    b.into_inner().unwrap()
}

/// Run the pipe against a container whose streams deliver `chunks` in turn.
async fn run(max_tries: i64, file: &str, chunks: &[&[u8]]) -> (Vec<u8>, Vec<Vec<String>>, String) {
    let mut commands = Vec::new();
    let mut chunks = chunks.iter();
    let mut out = Vec::new();
    let data = tar_from_pod(file, max_tries, &mut out, |cmd| {
        commands.push(cmd);
        let chunk = chunks.next().expect("one more exec than expected").to_vec();
        async move { Ok(chunk) }
    })
    .await
    .unwrap();
    (data, commands, String::from_utf8(out).unwrap())
}

#[tokio::test]
async fn without_retries_tar_runs_once() {
    let tar = archive();
    let (data, commands, out) = run(0, "/tmp/f", &[&tar]).await;
    assert_eq!(data, tar);
    assert_eq!(commands, [["tar", "cf", "-", "/tmp/f"]]);
    assert_eq!(out, "");
}

#[tokio::test]
async fn a_short_stream_is_resumed_at_the_next_byte() {
    let tar = archive();
    let (data, commands, out) = run(3, "/tmp/f", &[&tar[..700], &tar[700..]]).await;
    assert_eq!(data, tar);
    assert_eq!(
        commands,
        [
            ["sh", "-c", "tar cf - '/tmp/f' | tail -c+0"],
            ["sh", "-c", "tar cf - '/tmp/f' | tail -c+701"],
        ]
    );
    assert_eq!(out, "Resuming copy at 700 bytes, retry 1/3\n");
}

#[tokio::test]
async fn retries_run_out() {
    let tar = archive();
    let (data, commands, out) = run(1, "it's", &[&tar[..600], &[]]).await;
    assert_eq!(data, tar[..600]);
    assert_eq!(commands[0][2], r"tar cf - 'it'\''s' | tail -c+0");
    assert_eq!(
        out,
        "Resuming copy at 600 bytes, retry 1/1\nDropping out copy after 1 retries\n"
    );
}

#[tokio::test]
async fn negative_retries_never_run_out() {
    let tar = archive();
    let (data, _, out) = run(-1, "f", &[&[], &tar[..512], &tar[512..]]).await;
    assert_eq!(data, tar);
    assert_eq!(
        out,
        "Resuming copy at 0 bytes, retry 1/-1\nResuming copy at 512 bytes, retry 2/-1\n"
    );
}
