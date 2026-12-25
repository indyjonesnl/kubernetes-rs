//! Go's `http.Client` redirect loop (`net/http/client.go`: `redirectBehavior`,
//! `makeHeadersCopier`, `refererForURL`, `defaultCheckRedirect`). Used when
//! client-go's debugging round tripper is on: it sits below that loop, so each
//! hop has to pass it, and reqwest follows redirects out of its sight.

use reqwest::header::{self, HeaderMap, HeaderValue};
use reqwest::{Method, Url};

/// The state the loop keeps of the initial request.
pub(crate) struct Redirects {
    url: Url,
    headers: HeaderMap,
    /// The buffered body; `None` for a streamed one, which cannot be resent.
    body: Option<Vec<u8>>,
    /// Cleared by the first hop that drops the body.
    include_body: bool,
    /// Set by the first hop that leaves the domain.
    strip_sensitive: bool,
    /// Requests sent so far.
    sent: usize,
}

impl Redirects {
    pub(crate) fn new(request: &reqwest::Request) -> Self {
        Self {
            url: request.url().clone(),
            headers: request.headers().clone(),
            body: match request.body() {
                None => Some(Vec::new()),
                Some(body) => body.as_bytes().map(<[u8]>::to_vec),
            },
            include_body: true,
            strip_sensitive: false,
            sent: 1,
        }
    }

    /// The request that the response (`status`, `location`) to `method` `url`
    /// leads to; `Ok(None)` hands the response to the caller.
    pub(crate) fn next(
        &mut self,
        status: u16,
        location: Option<&str>,
        method: &Method,
        url: &Url,
    ) -> Result<Option<reqwest::Request>, String> {
        let (method, keeps_body) = match status {
            301..=303 => match *method {
                Method::GET | Method::HEAD => (method.clone(), false),
                _ => (Method::GET, false),
            },
            307 | 308 if self.body.is_some() => (method.clone(), true),
            _ => return Ok(None),
        };
        let Some(location) = location.filter(|l| !l.is_empty()) else {
            return Ok(None);
        };
        let to = url
            .join(location)
            .map_err(|e| format!("failed to parse Location header {location:?}: {e}"))?;
        self.include_body &= keeps_body;
        // `Client.do`: a `Host` override (`Request.Host`) survives relative
        // locations only, and is gone for good after an absolute one.
        if Url::parse(location).is_ok() {
            self.headers.remove(header::HOST);
        }
        let host = |u: &Url| (u.host_str().map(str::to_string), u.port_or_known_default());
        if !self.strip_sensitive && host(&self.url) != host(&to) {
            self.strip_sensitive = !is_domain_or_subdomain(
                to.host_str().unwrap_or_default(),
                self.url.host_str().unwrap_or_default(),
            );
        }
        let mut headers = self.headers.clone();
        headers.remove(header::CONTENT_LENGTH);
        if self.strip_sensitive {
            for name in [
                "authorization",
                "www-authenticate",
                "cookie",
                "cookie2",
                "proxy-authorization",
                "proxy-authenticate",
            ] {
                headers.remove(name);
            }
        }
        // `refererForURL`: not from https to http; an explicit one stays.
        if !(url.scheme() == "https" && to.scheme() == "http")
            && headers
                .get(header::REFERER)
                .is_none_or(HeaderValue::is_empty)
        {
            let mut referer = url.clone();
            // `Err` only for a URL that cannot carry userinfo at all.
            let _ = referer.set_username("");
            let _ = referer.set_password(None);
            if let Ok(value) = HeaderValue::from_str(referer.as_str()) {
                headers.insert(header::REFERER, value);
            }
        }
        // `defaultCheckRedirect`: `len(via) >= 10`.
        if self.sent >= 10 {
            return Err("stopped after 10 redirects".to_string());
        }
        self.sent += 1;
        let mut next = reqwest::Request::new(method, to);
        *next.headers_mut() = headers;
        if self.include_body {
            *next.body_mut() = self
                .body
                .clone()
                .filter(|b| !b.is_empty())
                .map(reqwest::Body::from);
        }
        Ok(Some(next))
    }
}

/// `isDomainOrSubdomain`.
fn is_domain_or_subdomain(sub: &str, parent: &str) -> bool {
    if sub == parent {
        return true;
    }
    if sub.contains([':', '%']) {
        return false;
    }
    sub.strip_suffix(parent)
        .is_some_and(|rest| rest.ends_with('.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    fn start(method: Method, to: &str) -> (Redirects, reqwest::Request) {
        let mut request = reqwest::Request::new(method, url(to));
        request
            .headers_mut()
            .insert(header::AUTHORIZATION, HeaderValue::from_static("Bearer t"));
        *request.body_mut() = Some("b".into());
        (Redirects::new(&request), request)
    }

    fn hop(
        state: &mut Redirects,
        from: &reqwest::Request,
        code: u16,
        to: &str,
    ) -> reqwest::Request {
        state
            .next(code, Some(to), from.method(), from.url())
            .unwrap()
            .unwrap()
    }

    fn has_auth(request: &reqwest::Request) -> bool {
        request.headers().contains_key(header::AUTHORIZATION)
    }

    #[test]
    fn sensitive_headers_follow_to_subdomains_only() {
        let (mut state, first) = start(Method::GET, "https://example.com/a");
        let sub = hop(&mut state, &first, 307, "https://api.example.com/b");
        assert!(has_auth(&sub));
        let away = hop(&mut state, &sub, 307, "https://badexample.com/c");
        assert!(!has_auth(&away));
        // Once stripped, they stay stripped.
        let back = hop(&mut state, &away, 307, "https://example.com/d");
        assert!(!has_auth(&back));
    }

    #[test]
    fn the_referer_is_the_previous_url_but_not_after_a_downgrade() {
        let (mut state, first) = start(Method::GET, "https://u:p@example.com/a");
        let next = hop(&mut state, &first, 302, "/b");
        assert_eq!(next.headers()[header::REFERER], "https://example.com/a");
        let down = hop(&mut state, &next, 302, "http://example.com/c");
        assert!(!down.headers().contains_key(header::REFERER));
    }

    #[test]
    fn a_host_override_survives_relative_redirects_only() {
        let (_, mut first) = start(Method::GET, "http://10.0.0.1/a");
        first
            .headers_mut()
            .insert(header::HOST, HeaderValue::from_static("name"));
        let mut state = Redirects::new(&first);
        let relative = hop(&mut state, &first, 307, "/b");
        assert_eq!(relative.headers()[header::HOST], "name");
        let absolute = hop(&mut state, &relative, 307, "http://other/c");
        assert!(!absolute.headers().contains_key(header::HOST));
        let after = hop(&mut state, &absolute, 307, "/d");
        assert!(!after.headers().contains_key(header::HOST));
    }

    #[test]
    fn an_empty_referer_is_generated_like_a_missing_one() {
        let (_, mut first) = start(Method::GET, "http://h/a");
        first
            .headers_mut()
            .insert(header::REFERER, HeaderValue::from_static(""));
        let mut state = Redirects::new(&first);
        let next = hop(&mut state, &first, 302, "/b");
        assert_eq!(next.headers()[header::REFERER], "http://h/a");
    }

    #[test]
    fn only_307_and_308_resend_the_method_and_body() {
        let (mut state, first) = start(Method::POST, "http://h/a");
        let kept = hop(&mut state, &first, 308, "/b");
        assert_eq!(kept.method(), Method::POST);
        assert_eq!(kept.body().unwrap().as_bytes(), Some(&b"b"[..]));
        let dropped = hop(&mut state, &kept, 303, "/c");
        assert_eq!(dropped.method(), Method::GET);
        assert!(dropped.body().is_none());
        assert!(hop(&mut state, &dropped, 307, "/d").body().is_none());
    }

    #[test]
    fn the_tenth_redirect_is_an_error() {
        let (mut state, mut request) = start(Method::GET, "http://h/a");
        for _ in 0..9 {
            request = hop(&mut state, &request, 302, "/a");
        }
        let err = state.next(302, Some("/a"), request.method(), request.url());
        assert_eq!(err.unwrap_err(), "stopped after 10 redirects");
    }

    #[test]
    fn a_response_without_a_location_is_returned() {
        let (mut state, first) = start(Method::GET, "http://h/a");
        for code in [200, 304, 307] {
            let next = state.next(code, None, first.method(), first.url());
            assert!(next.unwrap().is_none());
        }
    }
}
