//! The `Origin` check on the DynamoDB listener.
//!
//! A thin transport adapter: it lifts the `Origin` header out of the axum
//! request and asks [`crate::origin_policy::OriginPolicy`], which holds the
//! rules. A request from a page that isn't allowed is answered here, before
//! any handler sees it, because withholding the CORS headers alone leaves the
//! operation to run: a browser only uses them to decide whether the page may
//! read the answer.

use std::sync::{Arc, Mutex};

use axum::{
    body::Body,
    extract::{Request, State},
    http::{
        HeaderMap, HeaderValue, StatusCode,
        header::{ACCESS_CONTROL_ALLOW_ORIGIN, CONTENT_TYPE, ORIGIN, VARY},
    },
    middleware::Next,
    response::Response,
};

use crate::origin_policy::{ALLOW_ORIGIN_FLAG, AllowOrigin, OriginPolicy};

/// How many different refused origins one server reports at error level.
const REPORTED_ORIGINS: usize = 16;

/// How much of a refused origin a log line carries. The value is whatever
/// the client sent.
const LOGGED_ORIGIN_CHARS: usize = 200;

/// The policy of one server, and the refused origins it has reported.
pub(super) struct OriginGate {
    policy: OriginPolicy,
    reported: Mutex<Vec<Box<[u8]>>>,
}

impl OriginGate {
    pub(super) fn new(policy: OriginPolicy) -> Arc<Self> {
        Arc::new(Self {
            policy,
            reported: Mutex::new(Vec::new()),
        })
    }

    /// Whether this is the first refusal of `origin` that this server should
    /// report where an operator sees it, and whether it is also the last one
    /// the server will report. Both are decided under one lock, so two
    /// refusals arriving together can't each be told they were the last.
    ///
    /// Bounded both ways: a page that retries is reported once, and a page
    /// that invents a new origin for every request stops being reported
    /// after [`REPORTED_ORIGINS`] of them.
    fn first_refusal(&self, origin: &[u8]) -> (bool, bool) {
        // The list is only ever pushed to, so a panic elsewhere can't have
        // left it half-written.
        let mut reported = self
            .reported
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if reported.len() >= REPORTED_ORIGINS || reported.iter().any(|seen| **seen == *origin) {
            return (false, false);
        }
        reported.push(origin.into());
        (true, reported.len() == REPORTED_ORIGINS)
    }
}

/// Refuse a request whose `Origin` the policy doesn't allow, and tell an
/// allowed page so on the way out.
///
/// A request with no `Origin` passes through untouched: SDKs and CLIs send
/// none, and a browser adds one to every request a page makes other than a
/// plain GET or HEAD.
pub(super) async fn enforce(
    State(gate): State<Arc<OriginGate>>,
    request: Request,
    next: Next,
) -> Response {
    let mut origins = request.headers().get_all(ORIGIN).iter();
    let Some(origin) = origins.next().cloned() else {
        return next.run(request).await;
    };
    // A browser sends one. With several there is no saying which a proxy or
    // a later reader would take, so only a policy that allows every origin
    // lets them through.
    let allowed = match gate.policy.check(origin.as_bytes()) {
        Some(AllowOrigin::Echo) if origins.next().is_some() => None,
        allowed => allowed,
    };
    let Some(allowed) = allowed else {
        return refuse(&gate, request.headers());
    };

    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    match allowed.wildcard() {
        Some(any) => {
            headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static(any));
        }
        None => {
            // As the page sent it, since the browser compares the two as text.
            headers.insert(ACCESS_CONTROL_ALLOW_ORIGIN, origin);
            // The answer now depends on who asked, so a cache must not hand
            // it to another origin.
            headers.append(VARY, HeaderValue::from_static("Origin"));
        }
    }
    response
}

/// The 403 for an origin that isn't allowed, logged the first time.
fn refuse(gate: &OriginGate, headers: &HeaderMap) -> Response {
    let origin = headers
        .get_all(ORIGIN)
        .iter()
        .map(HeaderValue::as_bytes)
        .collect::<Vec<_>>()
        .join(&b", "[..]);

    // The binary shows only errors unless `RUST_LOG` says otherwise, and
    // someone whose page has just stopped working needs to see why.
    let shown = shown(&origin);
    let is_null = origin.eq_ignore_ascii_case(b"null");
    let (first, last) = gate.first_refusal(&origin);
    if !first {
        tracing::debug!(
            origin = %format_args!("\"{shown}\""),
            "refused a request from a browser origin that is not allowed"
        );
    } else if is_null {
        // Not the same advice as below: `null` is not a value the flag takes.
        tracing::error!(
            origin = %format_args!("\"{shown}\""),
            "refused a request from a page with a null origin, as one opened from a file \
             or running in a sandboxed frame has; only {ALLOW_ORIGIN_FLAG} '*' admits it, \
             along with every other origin"
        );
    } else {
        tracing::error!(
            origin = %format_args!("\"{shown}\""),
            "refused a request from a browser origin that is not allowed; \
             to allow it, start Dynoxide with {ALLOW_ORIGIN_FLAG} <origin>"
        );
    }

    // Say so once the budget is spent, so the quiet that follows reads as
    // deliberate and not as "nothing was refused".
    if last {
        tracing::error!(
            "{REPORTED_ORIGINS} refused origins have been reported; later ones are logged \
             at debug level only, so set RUST_LOG=debug to see them"
        );
    }

    // No browser page can read this, but whoever opens the network tab can.
    let body = if is_null {
        format!(
            "Dynoxide refused this request: its Origin is null, as a page opened from a file \
             or running in a sandboxed frame sends. A null origin is only admitted by \
             {ALLOW_ORIGIN_FLAG} '*', which admits every origin. Serve the page from \
             localhost instead.\n"
        )
    } else {
        format!(
            "Dynoxide refused this request: its Origin is not allowed. Pages on localhost, \
             127.0.0.1 and [::1] are allowed by default. To allow another, start Dynoxide \
             with {ALLOW_ORIGIN_FLAG} <origin>.\n"
        )
    };
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = StatusCode::FORBIDDEN;
    let headers = response.headers_mut();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    headers.insert(VARY, HeaderValue::from_static("Origin"));
    response
}

/// A refused origin as a log line can carry it: escaped, since it is
/// whatever bytes the client sent, and cut to a fixed length.
fn shown(origin: &[u8]) -> String {
    let text = String::from_utf8_lossy(origin);
    let mut shown: String = text
        .chars()
        .take(LOGGED_ORIGIN_CHARS)
        .flat_map(char::escape_default)
        .collect();
    if text.chars().count() > LOGGED_ORIGIN_CHARS {
        shown.push_str("...");
    }
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_origin_is_reported_once() {
        let gate = OriginGate::new(OriginPolicy::default());
        assert_eq!(gate.first_refusal(b"http://a.example"), (true, false));
        assert_eq!(gate.first_refusal(b"http://a.example"), (false, false));
        assert_eq!(gate.first_refusal(b"http://b.example"), (true, false));
        assert_eq!(gate.first_refusal(b"http://a.example"), (false, false));
    }

    #[test]
    fn reporting_stops_after_the_cap_and_earlier_origins_stay_reported() {
        let gate = OriginGate::new(OriginPolicy::default());
        for n in 0..REPORTED_ORIGINS {
            let origin = format!("http://{n}.example");
            assert!(gate.first_refusal(origin.as_bytes()).0, "{origin}");
        }
        assert_eq!(
            gate.first_refusal(b"http://one-too-many.example"),
            (false, false)
        );
        assert_eq!(gate.first_refusal(b"http://0.example"), (false, false));
        assert_eq!(gate.reported.lock().unwrap().len(), REPORTED_ORIGINS);
    }

    #[test]
    fn only_the_refusal_that_fills_the_list_is_the_last() {
        let gate = OriginGate::new(OriginPolicy::default());
        for n in 1..=REPORTED_ORIGINS {
            let origin = format!("http://{n}.example");
            assert_eq!(
                gate.first_refusal(origin.as_bytes()),
                (true, n == REPORTED_ORIGINS),
                "{origin}"
            );
        }
    }

    #[test]
    fn a_logged_origin_is_escaped_and_cut_short() {
        assert_eq!(shown(b"http://a.example"), "http://a.example");
        assert_eq!(shown(b"a\x1b[31mb\tc"), "a\\u{1b}[31mb\\tc");
        assert_eq!(shown(b"\xff"), "\\u{fffd}");
        let long = shown(&[b'a'; 1000]);
        assert_eq!(long.len(), LOGGED_ORIGIN_CHARS + 3);
        assert!(long.ends_with("..."));
    }
}
