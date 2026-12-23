//! `matchTests` (path/filepath/match_test.go).

use kubernetes_rs_kubectl::go_filepath::{glob, matches, BadPattern};

#[test]
fn go_match_cases() {
    let ok = |m: bool| Some(m);
    let bad = None;
    for (pattern, name, want) in [
        ("abc", "abc", ok(true)),
        ("*", "abc", ok(true)),
        ("*c", "abc", ok(true)),
        ("a*", "a", ok(true)),
        ("a*", "abc", ok(true)),
        ("a*", "ab/c", ok(false)),
        ("a*/b", "abc/b", ok(true)),
        ("a*/b", "a/c/b", ok(false)),
        ("a*b*c*d*e*/f", "axbxcxdxe/f", ok(true)),
        ("a*b*c*d*e*/f", "axbxcxdxexxx/f", ok(true)),
        ("a*b*c*d*e*/f", "axbxcxdxe/xxx/f", ok(false)),
        ("a*b*c*d*e*/f", "axbxcxdxexxx/fff", ok(false)),
        ("a*b?c*x", "abxbbxdbxebxczzx", ok(true)),
        ("a*b?c*x", "abxbbxdbxebxczzy", ok(false)),
        ("ab[c]", "abc", ok(true)),
        ("ab[b-d]", "abc", ok(true)),
        ("ab[e-g]", "abc", ok(false)),
        ("ab[^c]", "abc", ok(false)),
        ("ab[^b-d]", "abc", ok(false)),
        ("ab[^e-g]", "abc", ok(true)),
        (r"a\*b", "a*b", ok(true)),
        (r"a\*b", "ab", ok(false)),
        ("a?b", "a☺b", ok(true)),
        ("a[^a]b", "a☺b", ok(true)),
        ("a???b", "a☺b", ok(false)),
        ("a[^a][^a][^a]b", "a☺b", ok(false)),
        ("[a-ζ]*", "α", ok(true)),
        ("*[a-ζ]", "A", ok(false)),
        ("a?b", "a/b", ok(false)),
        ("a*b", "a/b", ok(false)),
        (r"[\]a]", "]", ok(true)),
        (r"[\-]", "-", ok(true)),
        (r"[x\-]", "x", ok(true)),
        (r"[x\-]", "-", ok(true)),
        (r"[x\-]", "z", ok(false)),
        (r"[\-x]", "x", ok(true)),
        (r"[\-x]", "-", ok(true)),
        (r"[\-x]", "a", ok(false)),
        ("[]a]", "]", bad),
        ("[-]", "-", bad),
        ("[x-]", "x", bad),
        ("[x-]", "-", bad),
        ("[x-]", "z", bad),
        ("[-x]", "x", bad),
        ("[-x]", "-", bad),
        ("[-x]", "a", bad),
        ("\\", "a", bad),
        ("[a-b-c]", "a", bad),
        ("[", "a", bad),
        ("[^", "a", bad),
        ("[^bc", "a", bad),
        ("a[", "a", bad),
        ("a[", "ab", bad),
        ("a[", "x", bad),
        ("a/b[", "x", bad),
        ("*x", "xxx", ok(true)),
    ] {
        assert_eq!(matches(pattern, name).ok(), want, "{pattern:?} {name:?}");
    }
}

/// `TestCVE202230632`: a very deep pattern is an error, not a stack overflow.
#[test]
fn deep_glob_pattern_is_bad() {
    assert_eq!(glob(&format!("/*{}", "/".repeat(10001))), Err(BadPattern));
}
