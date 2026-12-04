//! The region a request is answered for.
//!
//! DynamoDB puts the region a request was signed for into every ARN it
//! returns and into each stream record's `awsRegion`. The HTTP server reads
//! that region from the request's SigV4 credential scope and holds it here
//! while the request runs. A request with no signature (the typed Rust API,
//! an MCP tool call, the wasm engine) is answered for [`LOCAL_REGION`].
//!
//! Handlers take `(storage, request)` only, so the region travels in a
//! thread-local, as the validation layer does (see
//! `types::with_value_layer`). The HTTP server answers a request without
//! awaiting, and the database blocks on the handler, so one scope around the
//! request holds for all of it.

use crate::streams::LOCAL_REGION;
use std::cell::RefCell;

thread_local! {
    /// The region of the request this thread is answering, if it was signed.
    static REQUEST_REGION: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Read the region the request in hand is answered for.
pub(crate) fn with_current<T>(read: impl FnOnce(&str) -> T) -> T {
    REQUEST_REGION.with(|cell| read(cell.borrow().as_deref().unwrap_or(LOCAL_REGION)))
}

/// Run `request` with `region` as the region it is answered for, `None`
/// meaning [`LOCAL_REGION`]. The region in force before is put back however
/// `request` ends, a panic included, so a thread that goes on to answer
/// another request never carries this one's region into it. `request` must
/// not await: the region belongs to the thread.
#[cfg(any(feature = "http-server", feature = "bulk-put", test))]
pub(crate) fn with_region<T>(region: Option<String>, request: impl FnOnce() -> T) -> T {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            REQUEST_REGION.with(|cell| *cell.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(REQUEST_REGION.with(|cell| cell.replace(region)));
    request()
}

/// Run `future` with `region` as the region it is answered for, set around
/// each of its polls and put back after, so the region holds across the
/// future's awaits without reaching anything polled in between. The wasm
/// engine's single thread runs other requests between those polls.
#[cfg(any(feature = "wasm-sqlite", test))]
pub(crate) async fn with_region_async<F: std::future::Future>(
    region: Option<String>,
    future: F,
) -> F::Output {
    struct Regioned<F> {
        region: Option<String>,
        future: std::pin::Pin<Box<F>>,
    }
    impl<F: std::future::Future> std::future::Future for Regioned<F> {
        type Output = F::Output;
        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<F::Output> {
            let region = self.region.clone();
            struct Restore(Option<String>);
            impl Drop for Restore {
                fn drop(&mut self) {
                    REQUEST_REGION.with(|cell| *cell.borrow_mut() = self.0.take());
                }
            }
            let _restore = Restore(REQUEST_REGION.with(|cell| cell.replace(region)));
            self.future.as_mut().poll(cx)
        }
    }
    Regioned {
        region,
        future: Box::pin(future),
    }
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn current() -> String {
        with_current(str::to_string)
    }

    #[test]
    fn a_request_with_no_region_is_answered_for_the_local_one() {
        assert_eq!(current(), LOCAL_REGION);
        assert_eq!(with_region(None, current), LOCAL_REGION);
    }

    #[test]
    fn the_region_holds_for_the_request_and_no_longer() {
        let inside = with_region(Some("eu-west-2".to_string()), current);
        assert_eq!(inside, "eu-west-2");
        assert_eq!(current(), LOCAL_REGION);
    }

    #[test]
    fn a_nested_request_gives_the_outer_region_back() {
        with_region(Some("eu-west-2".to_string()), || {
            assert_eq!(
                with_region(Some("us-east-1".to_string()), current),
                "us-east-1"
            );
            assert_eq!(with_region(None, current), LOCAL_REGION);
            assert_eq!(current(), "eu-west-2");
        });
    }

    #[test]
    fn a_request_that_panics_does_not_leave_its_region_on_the_thread() {
        let outcome = std::panic::catch_unwind(|| {
            with_region(Some("eu-west-2".to_string()), || panic!("handler failed"))
        });
        assert!(outcome.is_err());
        assert_eq!(current(), LOCAL_REGION);
    }

    #[test]
    fn a_handler_blocked_on_inside_the_request_reads_its_region() {
        // The native database runs each async handler to completion on the
        // calling thread, which is what lets the region reach it.
        let seen = with_region(Some("ap-south-1".to_string()), || {
            pollster::block_on(async { current() })
        });
        assert_eq!(seen, "ap-south-1");
    }

    #[test]
    fn an_async_request_keeps_its_region_across_awaits_and_lends_it_to_nothing_else() {
        use std::future::Future;
        use std::pin::Pin;
        use std::task::{Context, Poll, Waker};

        /// Pending once, then ready with the region it reads.
        struct YieldThenRead(bool);
        impl Future for YieldThenRead {
            type Output = String;
            fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<String> {
                if self.0 {
                    Poll::Ready(current())
                } else {
                    self.0 = true;
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
            }
        }

        let mut request = Box::pin(with_region_async(
            Some("eu-west-2".to_string()),
            YieldThenRead(false),
        ));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(request.as_mut().poll(&mut cx).is_pending());
        // Between its polls, the thread answers for the local region.
        assert_eq!(current(), LOCAL_REGION);
        assert_eq!(
            request.as_mut().poll(&mut cx),
            Poll::Ready("eu-west-2".to_string())
        );
        assert_eq!(current(), LOCAL_REGION);
    }

    #[test]
    fn another_thread_does_not_see_the_region_of_this_one() {
        with_region(Some("eu-west-2".to_string()), || {
            let elsewhere = std::thread::spawn(current).join().unwrap();
            assert_eq!(elsewhere, LOCAL_REGION);
        });
    }
}
