//! Startup options shared by the DynamoDB HTTP server and the MCP HTTP
//! transport.
//!
//! Lives outside both server modules because either can be compiled without
//! the other (`mcp-server` without `http-server` is a supported build).

use crate::origin_policy::OriginPolicy;

/// Options controlling the output of the DynamoDB HTTP server
/// (`server::start_with_options`) and the MCP HTTP transport
/// (`mcp::serve_http_with_options`).
#[derive(Debug, Clone, Default)]
pub struct ServerOptions {
    suppress_informational_messages: bool,
    ready_line: bool,
    shutdown_trigger: Option<ShutdownTrigger>,
    origin_policy: OriginPolicy,
}

/// The receiving end of a shutdown request.
///
/// A wrapper rather than the bare receiver so `ServerOptions` keeps the
/// unwind-safety auto traits it has always had: the receiver's shared state
/// holds an `UnsafeCell`, which opts it out of both. Asserting them back is
/// sound because nothing here can be left half-updated by a panic: the only
/// shared value is the `bool` the sender writes, which is read whole.
#[derive(Debug, Clone)]
struct ShutdownTrigger(tokio::sync::watch::Receiver<bool>);

impl std::panic::UnwindSafe for ShutdownTrigger {}
impl std::panic::RefUnwindSafe for ShutdownTrigger {}

impl ServerOptions {
    /// Suppress informational server output: the listening lines and the
    /// shutdown line. Warnings and errors still print.
    pub const fn quiet() -> Self {
        Self {
            suppress_informational_messages: true,
            ready_line: false,
            shutdown_trigger: None,
            origin_policy: OriginPolicy::Loopback,
        }
    }

    /// Print one JSON line to stdout once the DynamoDB HTTP server is
    /// listening, for a launcher to read the endpoint from. The line is
    /// printed even when informational messages are suppressed. Its fields are
    /// listed in `docs/launcher.md`. The MCP transport ignores this option.
    pub fn with_ready_line(mut self) -> Self {
        self.ready_line = true;
        self
    }

    /// Shut the DynamoDB HTTP server down gracefully once `trigger` holds
    /// `true`, in addition to Ctrl-C and SIGTERM. A trigger whose sender is
    /// dropped without sending `true` never fires. The MCP transport ignores
    /// this option.
    pub fn with_shutdown_trigger(mut self, trigger: tokio::sync::watch::Receiver<bool>) -> Self {
        self.shutdown_trigger = Some(ShutdownTrigger(trigger));
        self
    }

    /// Answer browser pages on these origins as well, on the DynamoDB HTTP
    /// server. The MCP transport ignores this option.
    ///
    /// A browser names the page a request came from in its `Origin` header.
    /// The server always answers a request that has none, which is every SDK
    /// and CLI, and a page served from the machine itself: `localhost`,
    /// `127.0.0.1` or `[::1]`, over `http` or `https`, on any port. A request
    /// from any other origin gets a 403 before an operation runs, because
    /// signatures are not verified and the page could otherwise read and
    /// write every table.
    ///
    /// Each value is one origin, written as a browser sends it: a scheme, a
    /// host and an optional port, with no path, such as
    /// `http://dev.example:3000`. With no port, only the scheme's default
    /// port matches. Calls add to each other.
    ///
    /// `*` answers every origin, as earlier releases did, and takes that
    /// protection away: any page open in a browser on the machine
    /// can then reach the database. It wins over any other value given with
    /// it or in another call. A `null` origin, which a page opened from a
    /// file or running in a sandboxed frame sends, cannot be allowed by name;
    /// only `*` admits it.
    ///
    /// # Errors
    ///
    /// A value that is neither `*` nor an origin gives an error naming it,
    /// and none of the values is added.
    ///
    /// ```
    /// # fn main() -> Result<(), String> {
    /// let options = dynoxide::ServerOptions::default()
    ///     .with_allowed_origins(["http://dev.example:3000"])?;
    /// # drop(options);
    /// assert!(
    ///     dynoxide::ServerOptions::default()
    ///         .with_allowed_origins(["dev.example/app"])
    ///         .is_err()
    /// );
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_allowed_origins<I, S>(mut self, origins: I) -> Result<Self, String>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        self.origin_policy = self.origin_policy.allowing(origins)?;
        Ok(self)
    }

    pub(crate) const fn suppresses_informational_messages(&self) -> bool {
        self.suppress_informational_messages
    }

    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) const fn prints_ready_line(&self) -> bool {
        self.ready_line
    }

    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) fn shutdown_trigger(&self) -> Option<tokio::sync::watch::Receiver<bool>> {
        self.shutdown_trigger.as_ref().map(|t| t.0.clone())
    }

    #[cfg_attr(not(feature = "http-server"), allow(dead_code))]
    pub(crate) fn origin_policy(&self) -> &OriginPolicy {
        &self.origin_policy
    }
}

// `ServerOptions` is public, so the auto traits it had before are part of the
// crate's API. Losing one is a breaking change even when only methods are
// added, and nothing else in the build would notice.
const _: () = {
    fn assert_auto_traits<
        T: Send + Sync + Unpin + std::panic::UnwindSafe + std::panic::RefUnwindSafe,
    >() {
    }
    let _ = assert_auto_traits::<ServerOptions>;
};
