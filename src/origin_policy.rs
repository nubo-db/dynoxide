//! Which browser origins the DynamoDB HTTP server answers.
//!
//! A browser names the page a request came from in the `Origin` header, and
//! nothing else about a request says whose page it was: Dynoxide does not
//! verify signatures, so any page that reaches the port can otherwise read
//! and write every table. The policy here decides from that header alone.
//!
//! Lives outside `server` because `ServerOptions` holds a policy and compiles
//! without the HTTP server.

/// The flag an operator widens the policy with, named in every message that
/// tells them a value was refused.
#[cfg_attr(not(feature = "http-server"), allow(dead_code))]
pub(crate) const ALLOW_ORIGIN_FLAG: &str = "--cors-allow-origin";

/// The set of origins a server answers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) enum OriginPolicy {
    /// Pages served from the machine itself: `localhost`, `127.0.0.1` or
    /// `[::1]`, over `http` or `https`, on any port.
    #[default]
    Loopback,
    /// The loopback origins and each origin listed.
    LoopbackAnd(Vec<Origin>),
    /// Every origin, `null` and unreadable values included.
    Any,
}

/// What `Access-Control-Allow-Origin` says for a request that was allowed.
#[cfg_attr(not(feature = "http-server"), allow(dead_code))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AllowOrigin {
    /// `*`.
    Any,
    /// The request's own `Origin` value, which makes the answer depend on
    /// the request.
    Echo,
}

impl AllowOrigin {
    /// The literal header value, for the one case that has one.
    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) const fn wildcard(self) -> Option<&'static str> {
        match self {
            AllowOrigin::Any => Some("*"),
            AllowOrigin::Echo => None,
        }
    }
}

/// A parsed origin: scheme, host and port, with scheme and host in lower
/// case.
///
/// The port is the one written, or the scheme's default when none was, so
/// `https://dev.example` and `https://dev.example:443` are the same origin.
/// A scheme with no known default keeps `None` and equals only itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Origin {
    scheme: String,
    host: String,
    port: Option<u16>,
}

/// The hosts that mean this machine, compared as text.
///
/// Never by resolving a name or classifying an address: `127.0.0.2` and
/// `[::ffff:127.0.0.1]` are loopback addresses too, but no browser writes
/// the origin of a page on this machine that way unless someone arranged it.
const LOOPBACK_HOSTS: [&str; 3] = ["localhost", "127.0.0.1", "[::1]"];

impl Origin {
    /// Read an origin as a browser writes one: `scheme://host` or
    /// `scheme://host:port` and nothing more. `None` for anything else,
    /// including the opaque origin `null`.
    fn parse(value: &str) -> Option<Origin> {
        let (scheme, authority) = value.split_once("://")?;
        let mut scheme_chars = scheme.chars();
        if !scheme_chars.next()?.is_ascii_alphabetic()
            || !scheme_chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
        {
            return None;
        }

        // An IPv6 literal carries colons of its own, so its end is the
        // closing bracket rather than the last colon.
        let (host, port) = if authority.starts_with('[') {
            let end = authority.find(']')?;
            let (host, rest) = authority.split_at(end + 1);
            let inside = &host[1..end];
            if inside.is_empty()
                || !inside
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() || matches!(c, ':' | '.'))
            {
                return None;
            }
            match rest {
                "" => (host, None),
                _ => (host, Some(rest.strip_prefix(':')?)),
            }
        } else {
            let (host, port) = match authority.split_once(':') {
                Some((host, port)) => (host, Some(port)),
                None => (authority, None),
            };
            // A path, query, fragment, user-info or space never appears in
            // an origin, and none of their characters is in this set.
            if host.is_empty()
                || !host
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_'))
            {
                return None;
            }
            (host, port)
        };

        let scheme = scheme.to_ascii_lowercase();
        let port = match port {
            // Digits only: the integer parser would also take a leading `+`.
            Some(port) => {
                if port.is_empty() || !port.bytes().all(|b| b.is_ascii_digit()) {
                    return None;
                }
                Some(port.parse::<u16>().ok()?)
            }
            None => match scheme.as_str() {
                "http" | "ws" => Some(80),
                "https" | "wss" => Some(443),
                _ => None,
            },
        };

        Some(Origin {
            scheme,
            host: host.to_ascii_lowercase(),
            port,
        })
    }

    fn is_loopback(&self) -> bool {
        matches!(self.scheme.as_str(), "http" | "https")
            && LOOPBACK_HOSTS.contains(&self.host.as_str())
    }
}

/// One value given to widen the policy: `*`, or an origin.
enum Allowed {
    Any,
    Origin(Origin),
}

impl Allowed {
    fn parse(value: &str) -> Result<Allowed, String> {
        if value == "*" {
            return Ok(Allowed::Any);
        }
        if value.eq_ignore_ascii_case("null") {
            return Err(format!(
                "invalid origin '{value}': a null origin cannot be allowed by name; \
                 only '*' admits it, along with every other origin"
            ));
        }
        Origin::parse(value).map(Allowed::Origin).ok_or_else(|| {
            format!(
                "invalid origin '{value}': expected '*' or scheme://host[:port] with no \
                 path, such as http://dev.example:3000"
            )
        })
    }
}

impl OriginPolicy {
    /// Add `values` to the policy. Each is `*` or an origin; `*` turns the
    /// policy into [`OriginPolicy::Any`] whatever else was or is given.
    /// Nothing is added unless every value reads, and the error names the
    /// first that doesn't.
    pub(crate) fn allowing<I, S>(self, values: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut any = self == OriginPolicy::Any;
        let mut origins = match self {
            OriginPolicy::LoopbackAnd(origins) => origins,
            OriginPolicy::Loopback | OriginPolicy::Any => Vec::new(),
        };
        for value in values {
            match Allowed::parse(value.as_ref())? {
                Allowed::Any => any = true,
                Allowed::Origin(origin) => {
                    if !origin.is_loopback() && !origins.contains(&origin) {
                        origins.push(origin);
                    }
                }
            }
        }
        Ok(if any {
            OriginPolicy::Any
        } else if origins.is_empty() {
            OriginPolicy::Loopback
        } else {
            OriginPolicy::LoopbackAnd(origins)
        })
    }

    /// Whether a request carrying this `Origin` value is answered, and with
    /// which `Access-Control-Allow-Origin`. `None` refuses it.
    ///
    /// Takes the header's bytes as sent, because a header value need not be
    /// UTF-8 and one that isn't is not an origin.
    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) fn check(&self, origin: &[u8]) -> Option<AllowOrigin> {
        let listed: &[Origin] = match self {
            OriginPolicy::Any => return Some(AllowOrigin::Any),
            OriginPolicy::Loopback => &[],
            OriginPolicy::LoopbackAnd(origins) => origins,
        };
        let origin = Origin::parse(std::str::from_utf8(origin).ok()?)?;
        (origin.is_loopback() || listed.contains(&origin)).then_some(AllowOrigin::Echo)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOOPBACK: [&str; 7] = [
        "http://localhost",
        "http://localhost:3000",
        "http://127.0.0.1:8000",
        "http://[::1]:5173",
        "https://localhost:3000",
        "https://127.0.0.1",
        "https://[::1]:8443",
    ];

    const LOOKALIKES: [&str; 4] = [
        "http://localhost.evil.example",
        "http://127.0.0.1.evil.example",
        "http://evil.example/localhost",
        "http://localhost@evil.example",
    ];

    const NOT_LOOPBACK: [&str; 8] = [
        "ftp://localhost",
        "ws://localhost:3000",
        "http://127.0.0.2",
        "http://0.0.0.0",
        "http://[::ffff:127.0.0.1]",
        "null",
        "",
        "localhost",
    ];

    fn allowing(values: &[&str]) -> OriginPolicy {
        OriginPolicy::default().allowing(values).unwrap()
    }

    fn allows(policy: &OriginPolicy, origin: &str) -> bool {
        policy.check(origin.as_bytes()).is_some()
    }

    #[test]
    fn the_default_allows_loopback_origins_on_any_port() {
        let policy = OriginPolicy::default();
        assert_eq!(policy, OriginPolicy::Loopback);
        for origin in LOOPBACK {
            assert_eq!(
                policy.check(origin.as_bytes()),
                Some(AllowOrigin::Echo),
                "{origin}"
            );
        }
    }

    #[test]
    fn scheme_and_host_match_in_any_case() {
        let policy = OriginPolicy::default();
        assert!(allows(&policy, "HTTP://LocalHost:3000"));
        let policy = allowing(&["HTTP://Dev.Example:3000"]);
        assert!(allows(&policy, "http://dev.example:3000"));
        assert!(allows(&policy, "http://DEV.EXAMPLE:3000"));
    }

    #[test]
    fn a_host_that_only_resembles_loopback_is_refused() {
        let policy = OriginPolicy::default();
        for origin in LOOKALIKES {
            assert_eq!(policy.check(origin.as_bytes()), None, "{origin}");
        }
    }

    #[test]
    fn the_default_refuses_everything_that_is_not_a_loopback_page() {
        let policy = OriginPolicy::default();
        for origin in NOT_LOOPBACK {
            assert_eq!(policy.check(origin.as_bytes()), None, "{origin:?}");
        }
        assert_eq!(policy.check(b"http://localhost\xff"), None);
        assert_eq!(policy.check(b"\xff\xfe"), None);
    }

    #[test]
    fn a_value_that_is_not_exactly_an_origin_is_refused() {
        let policy = OriginPolicy::default();
        for origin in [
            "http://localhost/",
            "http://localhost:",
            "http://localhost:+80",
            "http://localhost:99999",
            "http://localhost:80:80",
            "http://localhost?x",
            "http://localhost#x",
            "http://localhost ",
            " http://localhost",
            "http://localhost, http://attacker.example",
            "http:// localhost",
            "http://",
            "://localhost",
            "http:localhost",
            "http://[::1",
            "http://[::1]x",
            "http://[]",
            "http://::1",
            "1http://localhost",
        ] {
            assert_eq!(policy.check(origin.as_bytes()), None, "{origin:?}");
        }
    }

    #[test]
    fn an_added_origin_is_allowed_alongside_loopback() {
        let policy = allowing(&["http://dev.example:3000"]);
        assert_eq!(
            policy.check(b"http://dev.example:3000"),
            Some(AllowOrigin::Echo)
        );
        for origin in LOOPBACK {
            assert!(allows(&policy, origin), "{origin}");
        }
        for origin in LOOKALIKES.iter().chain(&NOT_LOOPBACK) {
            assert!(!allows(&policy, origin), "{origin:?}");
        }
    }

    #[test]
    fn an_added_origin_matches_its_own_scheme_host_and_port_only() {
        let policy = allowing(&["http://dev.example:3000"]);
        for origin in [
            "http://dev.example:4000",
            "https://dev.example:3000",
            "http://dev.example",
            "http://sub.dev.example:3000",
            "http://dev.example.evil.example:3000",
        ] {
            assert!(!allows(&policy, origin), "{origin}");
        }
    }

    #[test]
    fn an_added_origin_with_no_port_matches_the_default_port_only() {
        let policy = allowing(&["https://dev.example"]);
        assert!(allows(&policy, "https://dev.example"));
        assert!(allows(&policy, "https://dev.example:443"));
        assert!(!allows(&policy, "https://dev.example:8443"));
        assert!(!allows(&policy, "http://dev.example"));

        let policy = allowing(&["http://dev.example:80"]);
        assert!(allows(&policy, "http://dev.example"));
    }

    #[test]
    fn a_scheme_with_no_default_port_matches_only_as_written() {
        let policy = allowing(&["app://dev.example"]);
        assert!(allows(&policy, "app://dev.example"));
        assert!(!allows(&policy, "app://dev.example:80"));
    }

    #[test]
    fn any_origin_allows_every_value_and_answers_with_the_wildcard() {
        let policy = allowing(&["*"]);
        assert_eq!(policy, OriginPolicy::Any);
        let values = LOOPBACK
            .iter()
            .chain(&LOOKALIKES)
            .chain(&NOT_LOOPBACK)
            .chain(&["http://attacker.example:8000"]);
        for origin in values {
            let allowed = policy.check(origin.as_bytes());
            assert_eq!(allowed, Some(AllowOrigin::Any), "{origin:?}");
            assert_eq!(allowed.unwrap().wildcard(), Some("*"));
        }
        assert_eq!(policy.check(b"\xff\xfe"), Some(AllowOrigin::Any));
        assert_eq!(AllowOrigin::Echo.wildcard(), None);
    }

    #[test]
    fn the_wildcard_wins_wherever_it_is_given() {
        for values in [
            &["*", "http://dev.example"][..],
            &["http://dev.example", "*"][..],
        ] {
            assert_eq!(allowing(values), OriginPolicy::Any, "{values:?}");
        }
        let later = allowing(&["*"]).allowing(["http://dev.example"]).unwrap();
        assert_eq!(later, OriginPolicy::Any);
        let earlier = allowing(&["http://dev.example"]).allowing(["*"]).unwrap();
        assert_eq!(earlier, OriginPolicy::Any);
    }

    #[test]
    fn repeated_additions_accumulate() {
        let policy = allowing(&["http://a.example"])
            .allowing(["http://b.example:3000", "http://a.example:80"])
            .unwrap();
        assert!(allows(&policy, "http://a.example"));
        assert!(allows(&policy, "http://b.example:3000"));
        assert!(!allows(&policy, "http://c.example"));
        assert!(matches!(&policy, OriginPolicy::LoopbackAnd(origins) if origins.len() == 2));
    }

    #[test]
    fn adding_nothing_or_only_loopback_origins_leaves_the_default() {
        assert_eq!(allowing(&[]), OriginPolicy::Loopback);
        assert_eq!(allowing(&["http://localhost:3000"]), OriginPolicy::Loopback);
    }

    #[test]
    fn a_value_that_is_not_an_origin_is_an_error_naming_it() {
        for value in [
            "http://dev.example/path",
            "http://dev.example/",
            "http://dev.example?x=1",
            "http://dev.example#top",
            "http://user@dev.example",
            "dev.example",
            "null",
            "http://",
            "",
            "**",
            "http://*.dev.example",
        ] {
            let err = OriginPolicy::default().allowing([value]).unwrap_err();
            assert!(
                err.contains(&format!("'{value}'")),
                "the error for {value:?} should name it: {err}"
            );
        }
    }

    #[test]
    fn one_bad_value_refuses_the_whole_set() {
        let result = OriginPolicy::default().allowing(["http://dev.example", "dev.example"]);
        assert!(result.is_err());
    }
}
