//! Go's `encoding/pem` decoder (go1.25 encoding/pem/pem.go), for the places
//! where upstream behaviour depends on which text `pem.Decode` skips or
//! rejects.

use base64::Engine;

/// A `pem.Block`: the type, whether it carried headers, and the decoded bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Block {
    pub kind: String,
    pub has_headers: bool,
    pub der: Vec<u8>,
}

const LENIENT_BASE64: base64::engine::GeneralPurpose = base64::engine::GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    base64::engine::GeneralPurposeConfig::new().with_decode_allow_trailing_bits(true),
);

/// `getLine` (encoding/pem/pem.go): the first line without its `\n` / `\r\n`
/// and with trailing spaces and tabs trimmed, and the rest after the newline.
fn get_line(data: &[u8]) -> (&[u8], &[u8]) {
    let (mut i, j) = match data.iter().position(|&b| b == b'\n') {
        None => (data.len(), data.len()),
        Some(i) => (i, i + 1),
    };
    if j > i && i > 0 && data[i - 1] == b'\r' {
        i -= 1;
    }
    let mut line = &data[..i];
    while let Some((&last, head)) = line.split_last() {
        if last == b' ' || last == b'\t' {
            line = head;
        } else {
            break;
        }
    }
    (line, &data[j..])
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

/// `pem.Decode` (go1.25 encoding/pem/pem.go:89-187), ported line by line: the
/// first block in `data` and the data after it. A block that does not
/// validate (type line without the closing dashes, missing or mismatched END
/// trailer, text after the END dashes, bad base64) is skipped and scanning
/// resumes from where the failed attempt stopped.
pub fn decode(data: &[u8]) -> Option<(Block, &[u8])> {
    const START: &[u8] = b"\n-----BEGIN ";
    const END: &[u8] = b"\n-----END ";
    const EOL: &[u8] = b"-----";
    let mut rest = data;
    loop {
        if rest.starts_with(&START[1..]) {
            rest = &rest[START.len() - 1..];
        } else {
            let i = find(rest, START)?;
            rest = &rest[i + START.len()..];
        }
        let (type_line, r) = get_line(rest);
        rest = r;
        if !type_line.ends_with(EOL) {
            continue;
        }
        let type_line = &type_line[..type_line.len() - EOL.len()];
        let mut has_headers = false;
        loop {
            if rest.is_empty() {
                return None;
            }
            let (line, next) = get_line(rest);
            if !line.contains(&b':') {
                break;
            }
            has_headers = true;
            rest = next;
        }
        let (end_index, end_trailer_index) = if !has_headers && rest.starts_with(&END[1..]) {
            (0, END.len() - 1)
        } else {
            match find(rest, END) {
                Some(i) => (i, i + END.len()),
                None => continue,
            }
        };
        // After the "-----" of the ending line: the same type, then five dashes.
        let end_trailer = &rest[end_trailer_index..];
        let end_trailer_len = type_line.len() + EOL.len();
        if end_trailer.len() < end_trailer_len {
            continue;
        }
        let rest_of_end_line = &end_trailer[end_trailer_len..];
        let end_trailer = &end_trailer[..end_trailer_len];
        if !end_trailer.starts_with(type_line) || !end_trailer.ends_with(EOL) {
            continue;
        }
        // The line must end with only whitespace.
        if !get_line(rest_of_end_line).0.is_empty() {
            continue;
        }
        // removeSpacesAndTabs; Go's base64 decoder also ignores \r and \n.
        let b64: Vec<u8> = rest[..end_index]
            .iter()
            .copied()
            .filter(|b| !matches!(b, b' ' | b'\t' | b'\r' | b'\n'))
            .collect();
        // Go's `base64.StdEncoding` is not `.Strict()`, so non-zero unused
        // trailing bits in the last quantum are accepted.
        let Ok(der) = LENIENT_BASE64.decode(&b64) else {
            continue;
        };
        let (_, after) = get_line(&rest[end_index + END.len() - 1..]);
        return Some((
            Block {
                kind: String::from_utf8_lossy(type_line).into_owned(),
                has_headers,
                der,
            },
            after,
        ));
    }
}
