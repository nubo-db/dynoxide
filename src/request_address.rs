//! The address a request was sent to.
//!
//! DescribeEndpoints answers with the address a client should keep using.
//! For DynamoDB that is the regional endpoint; for Dynoxide it is the host
//! and port the client reached it on, taken from the request's `Host`
//! header, so a client that follows the answer keeps talking to Dynoxide
//! rather than being sent to AWS. A request with no `Host` header, and one
//! that comes in through the typed Rust API or an MCP tool, is answered with
//! [`NO_ADDRESS`].
//!
//! The address travels in a thread-local for the same reason the region does
//! (see `region`): handlers take `(storage, request)` only, and the HTTP
//! server answers a request without awaiting.

use std::cell::RefCell;

/// The address given when the request came with none.
pub const NO_ADDRESS: &str = "localhost";

thread_local! {
    /// The `Host` header of the request this thread is answering, if any.
    static REQUEST_ADDRESS: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// The address the request in hand was sent to, or [`NO_ADDRESS`].
pub(crate) fn current() -> String {
    REQUEST_ADDRESS.with(|cell| {
        cell.borrow()
            .as_deref()
            .filter(|address| !address.trim().is_empty())
            .map_or_else(
                || NO_ADDRESS.to_string(),
                |address| address.trim().to_string(),
            )
    })
}

/// Run `request` with `address` as the address it was sent to. The address in
/// force before is put back however `request` ends. `request` must not
/// await: the address belongs to the thread.
#[cfg(any(feature = "http-server", test))]
pub(crate) fn with_address<T>(address: Option<String>, request: impl FnOnce() -> T) -> T {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REQUEST_ADDRESS.with(|cell| *cell.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(REQUEST_ADDRESS.with(|cell| cell.replace(address)));
    request()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_with_no_address_is_answered_with_localhost() {
        assert_eq!(current(), NO_ADDRESS);
        assert_eq!(with_address(None, current), NO_ADDRESS);
        assert_eq!(with_address(Some("  ".to_string()), current), NO_ADDRESS);
    }

    #[test]
    fn the_address_holds_for_the_request_and_no_longer() {
        let inside = with_address(Some("127.0.0.1:8000".to_string()), current);
        assert_eq!(inside, "127.0.0.1:8000");
        assert_eq!(current(), NO_ADDRESS);
    }

    #[test]
    fn a_request_that_panics_does_not_leave_its_address_on_the_thread() {
        let outcome = std::panic::catch_unwind(|| {
            with_address(Some("example:1".to_string()), || panic!("handler failed"))
        });
        assert!(outcome.is_err());
        assert_eq!(current(), NO_ADDRESS);
    }
}
