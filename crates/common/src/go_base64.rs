//! Go's `base64.StdEncoding.Decode` (`encoding/base64`), including which input
//! byte its `CorruptInputError` names.

/// Decode padded standard base64; `\r` and `\n` are ignored.
pub fn decode_std(src: &[u8]) -> Result<Vec<u8>, String> {
    let corrupt = |at: usize| format!("illegal base64 data at input byte {at}");
    let skip_newlines = |mut at: usize| {
        while matches!(src.get(at), Some(b'\n' | b'\r')) {
            at += 1;
        }
        at
    };
    let mut out = Vec::with_capacity(src.len() / 4 * 3);
    let mut si = 0;
    loop {
        // `decodeQuantum`
        let mut quantum = [0u8; 4];
        let mut j = 0;
        let mut padded = false;
        while j < 4 {
            let Some(&c) = src.get(si) else {
                if j == 0 {
                    return Ok(out);
                }
                return Err(corrupt(si - j));
            };
            si += 1;
            let value = match c {
                b'A'..=b'Z' => c - b'A',
                b'a'..=b'z' => c - b'a' + 26,
                b'0'..=b'9' => c - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                b'\n' | b'\r' => continue,
                b'=' => {
                    if j < 2 {
                        return Err(corrupt(si - 1));
                    }
                    if j == 2 {
                        si = skip_newlines(si);
                        match src.get(si) {
                            None => return Err(corrupt(src.len())),
                            Some(b'=') => si += 1,
                            Some(_) => return Err(corrupt(si - 1)),
                        }
                    }
                    si = skip_newlines(si);
                    if si < src.len() {
                        return Err(corrupt(si));
                    }
                    padded = true;
                    break;
                }
                _ => return Err(corrupt(si - 1)),
            };
            quantum[j] = value;
            j += 1;
        }
        let bits = quantum
            .iter()
            .fold(0u32, |acc, &v| (acc << 6) | u32::from(v));
        out.extend_from_slice(&bits.to_be_bytes()[1..j]);
        if padded {
            return Ok(out);
        }
    }
}
