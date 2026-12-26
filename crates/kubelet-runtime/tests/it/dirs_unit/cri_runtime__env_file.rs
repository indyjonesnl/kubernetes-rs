//! `TestParseEnv` (`pkg/kubelet/util/env/env_util_test.go`).

use kubernetes_rs_kubelet_runtime::cri_runtime::env_file::parse_env;

fn parse(content: &str, key: &str) -> Result<String, String> {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("env");
    std::fs::write(&file, content).unwrap();
    parse_env(&file, key).map(|v| String::from_utf8(v).unwrap())
}

#[test]
fn parse_env_values() {
    for (content, key, want) in [
        ("   KEY1='val1'\n\t\tKEY2='val2'\n", "KEY2", "val2"),
        (
            "# comment\n\nKEY1='foo'\n   # another\n\nKEY2='bar'\n",
            "KEY2",
            "bar",
        ),
        ("KEY1='foo'\nKEY2='bar'\n", "KEY3", ""),
        ("KEY1='foo#notcomment'\n", "KEY1", "foo#notcomment"),
        ("KEY1='   foo bar   '\n", "KEY1", "   foo bar   "),
        ("KEY1='foo'\nKEY2=''\nKEY3='bar'\n", "KEY2", ""),
        ("KEY1='foo=bar=baz'\n", "KEY1", "foo=bar=baz"),
        ("KEY1='foo'\nKEY2='bar' # comment\n", "KEY2", "bar"),
        ("KEY1='foo$BAR-${HOME}_$'", "KEY1", "foo$BAR-${HOME}_$"),
        ("KEY1= 'val1'\n", "KEY1", ""),
        ("KEY0=   x\nKEY1='v'\n", "KEY1", "v"),
        ("KEY1='path\\\\to\\\\file'\n", "KEY1", "path\\\\to\\\\file"),
        ("KEY1='a \"nested\" quote'\n", "KEY1", "a \"nested\" quote"),
        (
            "KEY1='line one\n  line two\n\nline four   '\nKEY2='bar'\n",
            "KEY1",
            "line one\n  line two\n\nline four   ",
        ),
        ("KEY1='a\r\nb'\r\n", "KEY1", "a\nb"),
        // Lines after the key are not read.
        ("KEY1='v'\nnot an assignment\n", "KEY1", "v"),
    ] {
        assert_eq!(parse(content, key).as_deref(), Ok(want), "{content:?}");
    }
}

#[test]
fn parse_env_errors() {
    let long = format!("KEY1='{}'\n", "x".repeat(64 * 1024));
    for (content, key, want) in [
        (
            "KEY1 = 'val1'\nKEY2='val2'\n",
            "KEY2",
            "at line 1: whitespace before '=' is not allowed",
        ),
        (
            "='foo'\nKEY2='bar'\n",
            "KEY2",
            "at line 1: empty variable name",
        ),
        (
            "KEY1='foo'\nINVALID_LINE\nKEY2='bar'\n",
            "KEY2",
            "at line 2: missing '='",
        ),
        (
            "KEY1='foo'\nKEY2=bar\n",
            "KEY2",
            "at line 2: value must be enclosed in single quotes",
        ),
        (
            "KEY2=\"bar\"\n",
            "KEY2",
            "value must be enclosed in single quotes",
        ),
        (
            "KEY1='foo''bar'",
            "KEY1",
            "unexpected content after closing quote",
        ),
        (
            "KEY1='foo'\nKEY2='bar\nKEY3='baz'\n",
            "KEY2",
            "unexpected content after closing quote",
        ),
        (
            "KEY1='foo\nbar\n",
            "KEY1",
            "starting at line 1: unclosed single quote",
        ),
        (long.as_str(), "KEY1", "token too long"),
    ] {
        let err = parse(content, key).unwrap_err();
        assert!(err.contains(want), "{err}");
    }
}
