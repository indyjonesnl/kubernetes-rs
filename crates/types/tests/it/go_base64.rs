//! `serde_helpers::go_base64` against Go's `encoding/base64`.
//!
//! `go_base64_corpus.tsv` was produced by running the real
//! `base64.StdEncoding.DecodeString` (go1.24) over the crafted edge cases and a
//! seeded random corpus (seed 20261218): one `hex(input)<TAB>result` line each,
//! where `result` is `ok:hex(output)` or `err:N` for `CorruptInputError(N)`.

use kubernetes_rs_types::serde_helpers::go_base64::{decode, decode_bytes, CorruptInputError};

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

#[test]
fn matches_the_go_decoder_on_every_corpus_line() {
    let corpus = include_str!("go_base64_corpus.tsv");
    let mut checked = 0usize;
    for line in corpus.lines() {
        let (input_hex, want) = line.split_once('\t').expect("tab-separated corpus line");
        let input = unhex(input_hex);
        let got = match decode_bytes(&input) {
            Ok(b) => format!(
                "ok:{}",
                b.iter().map(|x| format!("{x:02x}")).collect::<String>()
            ),
            Err(CorruptInputError(n)) => format!("err:{n}"),
        };
        assert_eq!(got, want, "input {:?}", String::from_utf8_lossy(&input));
        checked += 1;
    }
    assert!(checked > 1000, "corpus unexpectedly small: {checked}");
}

#[test]
fn error_text_is_gos() {
    assert_eq!(
        decode("abcd=").unwrap_err().to_string(),
        "illegal base64 data at input byte 4"
    );
    assert_eq!(
        decode("not base64!").unwrap_err().to_string(),
        "illegal base64 data at input byte 3"
    );
}

#[test]
fn newlines_are_skipped_and_trailing_bits_ignored() {
    assert_eq!(decode("Zm9v\nYmFy\r\n").unwrap(), b"foobar");
    // Not `Strict()`: "Zh==" decodes to "f" with the spare bits dropped.
    assert_eq!(decode("Zh==").unwrap(), b"f");
    assert_eq!(decode("").unwrap(), b"");
}
