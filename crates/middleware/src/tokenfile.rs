//! Static token file authenticator (`--token-auth-file`).
//!
//! Ports `staging/src/k8s.io/apiserver/pkg/authentication/token/tokenfile/tokenfile.go`
//! (`NewCSV` :45, `AuthenticateToken`); chain position from
//! `pkg/kubeapiserver/authenticator/config.go:134` (`newAuthenticatorFromTokenFile`,
//! first of the token authenticators). Tests port `tokenfile_test.go`
//! (`TestTokenFile`, `TestBadTokenFile`, `TestInsufficientColumnsTokenFile`,
//! `TestEmptyTokenTokenFile`).

use std::collections::HashMap;

use kubernetes_rs_common::auth::UserInfo;
use tracing::warn;

/// `tokenfile.TokenAuthenticator`.
#[derive(Debug, Default)]
pub struct TokenFileAuthenticator {
    tokens: HashMap<String, UserInfo>,
}

/// Go `encoding/csv` with `FieldsPerRecord = -1`: comma separated, `"` quotes
/// (doubled `""` is a literal quote), blank lines skipped.
fn parse_csv(data: &str) -> Result<Vec<Vec<String>>, String> {
    let mut records = Vec::new();
    let mut record: Vec<String> = Vec::new();
    let mut field = String::new();
    let mut in_quotes = false;
    let mut field_started = false;
    // Just closed a quoted field: only `,`, a line end or EOF may follow
    // (`encoding/csv` readRecord: `extraneous or missing " in quoted-field`).
    let mut after_quote = false;
    let mut chars = data.chars().peekable();
    let mut line = 1usize;
    while let Some(c) = chars.next() {
        if in_quotes {
            match c {
                '"' if chars.peek() == Some(&'"') => {
                    chars.next();
                    field.push('"');
                }
                '"' => {
                    in_quotes = false;
                    after_quote = true;
                }
                // `\r\n` inside a quoted field is normalised to `\n`.
                '\r' if chars.peek() == Some(&'\n') => {}
                '\n' => {
                    line += 1;
                    field.push('\n');
                }
                _ => field.push(c),
            }
            continue;
        }
        if after_quote {
            after_quote = false;
            let ok = c == ',' || c == '\n' || (c == '\r' && chars.peek() == Some(&'\n'));
            if !ok {
                return Err(format!(
                    "parse error on line {line}: extraneous or missing \" in quoted-field"
                ));
            }
        }
        match c {
            '"' if field.is_empty() && !field_started => {
                in_quotes = true;
                field_started = true;
            }
            '"' => {
                return Err(format!(
                    "parse error on line {line}: bare \" in non-quoted field"
                ))
            }
            ',' => {
                record.push(std::mem::take(&mut field));
                field_started = false;
            }
            '\r' if chars.peek() == Some(&'\n') => {}
            '\n' => {
                line += 1;
                if field_started || !field.is_empty() || !record.is_empty() {
                    record.push(std::mem::take(&mut field));
                    records.push(std::mem::take(&mut record));
                }
                field_started = false;
            }
            _ => {
                field.push(c);
                field_started = true;
            }
        }
    }
    if in_quotes {
        return Err(format!(
            "parse error on line {line}: extraneous or missing \" in quoted-field"
        ));
    }
    if field_started || !field.is_empty() || !record.is_empty() {
        record.push(field);
        records.push(record);
    }
    Ok(records)
}

impl TokenFileAuthenticator {
    /// `tokenfile.NewCSV`: records of `token,username,useruid[,groups]`.
    pub fn from_csv_path(path: &str) -> Result<Self, String> {
        let data = std::fs::read_to_string(path).map_err(|e| e.to_string())?;
        Self::from_csv(&data, path)
    }

    pub fn from_csv(data: &str, path: &str) -> Result<Self, String> {
        let mut tokens = HashMap::new();
        for (i, record) in parse_csv(data)?.into_iter().enumerate() {
            if record.len() < 3 {
                return Err(format!(
                    "token file '{path}' must have at least 3 columns (token, user name, user uid), found {}",
                    record.len()
                ));
            }
            let record_num = i + 1;
            if record[0].is_empty() {
                warn!("empty token has been found in token file '{path}', record number '{record_num}'");
                continue;
            }
            let mut user = UserInfo {
                username: record[1].clone(),
                uid: record[2].clone(),
                groups: Vec::new(),
                extra: Default::default(),
            };
            if record.len() >= 4 {
                user.groups = record[3].split(',').map(str::to_string).collect();
            }
            if tokens.insert(record[0].clone(), user).is_some() {
                warn!("duplicate token has been found in token file '{path}', record number '{record_num}'");
            }
        }
        Ok(Self { tokens })
    }

    /// `AuthenticateToken`: the user for a known token, `None` otherwise.
    pub fn authenticate_token(&self, token: &str) -> Option<UserInfo> {
        self.tokens.get(token).cloned()
    }

    pub fn len(&self) -> usize {
        self.tokens.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tokens.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(a: &TokenFileAuthenticator, t: &str) -> Option<(String, String, Vec<String>)> {
        a.authenticate_token(t)
            .map(|u| (u.username, u.uid, u.groups))
    }

    #[test]
    fn token_file() {
        let a = TokenFileAuthenticator::from_csv(
            "\ntoken1,user1,uid1\ntoken2,user2,uid2\ntoken3,user3,uid3,\"group1,group2\"\ntoken4,user4,uid4,\"group2\"\ntoken5,user5,uid5,group5\ntoken6,user6,uid6,group5,otherdata\ntoken7,user7,uid7,\"group1,group2\",otherdata\n",
            "f",
        )
        .unwrap();
        let g = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        assert_eq!(
            user(&a, "token1"),
            Some(("user1".into(), "uid1".into(), vec![]))
        );
        assert_eq!(user(&a, "token3").unwrap().2, g(&["group1", "group2"]));
        assert_eq!(user(&a, "token4").unwrap().2, g(&["group2"]));
        assert_eq!(user(&a, "token5").unwrap().2, g(&["group5"]));
        assert_eq!(user(&a, "token6").unwrap().2, g(&["group5"]));
        assert_eq!(user(&a, "token7").unwrap().2, g(&["group1", "group2"]));
        assert_eq!(user(&a, "token8"), None);
    }

    #[test]
    fn bad_and_insufficient_columns() {
        let e = TokenFileAuthenticator::from_csv("token1,user1,uid1\ntoken3,user3\ntoken4\n", "f")
            .unwrap_err();
        assert_eq!(
            e,
            "token file 'f' must have at least 3 columns (token, user name, user uid), found 2"
        );
        assert!(TokenFileAuthenticator::from_csv("token4\n", "f").is_err());
    }

    /// `encoding/csv`: a closing quote must be followed by `,`, a line end or
    /// EOF; anything else is `extraneous or missing " in quoted-field`.
    #[test]
    fn characters_after_closing_quote_are_rejected() {
        let e = TokenFileAuthenticator::from_csv("\"token\"x,user,uid\n", "f").unwrap_err();
        assert!(e.contains("extraneous or missing"), "{e}");
        assert!(TokenFileAuthenticator::from_csv("\"token\",user,uid", "f").is_ok());
        assert!(TokenFileAuthenticator::from_csv("\"token\",user,\"uid\"\r\n", "f").is_ok());
    }

    /// `encoding/csv` normalises `\r\n` to `\n` inside quoted fields.
    #[test]
    fn crlf_in_quoted_field_is_normalised() {
        let a = TokenFileAuthenticator::from_csv("tok,user,uid,\"g1\r\ng2\"\r\n", "f").unwrap();
        assert_eq!(
            user(&a, "tok").unwrap().2,
            vec!["g1\ng2".to_string()],
            "{:?}",
            user(&a, "tok")
        );
    }

    #[test]
    fn empty_token_is_not_recorded() {
        let a = TokenFileAuthenticator::from_csv(",user5,uid5\n", "f").unwrap();
        assert!(a.is_empty());
    }

    #[test]
    fn duplicate_token_last_wins() {
        let a = TokenFileAuthenticator::from_csv("t,a,1\nt,b,2\n", "f").unwrap();
        assert_eq!(user(&a, "t").unwrap().0, "b");
    }
}
