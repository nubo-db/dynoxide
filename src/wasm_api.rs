//! Operation-level engine API for the browser playground.
//!
//! The smoke harness ([`wasm_harness`](crate::wasm_harness)) proves the bridge
//! works but exposes no way to run an arbitrary DynamoDB operation from JS. This
//! module is that surface: a single JSON-in / JSON-out [`dispatch`] over the
//! shared `actions::*::execute` handlers, wrapped by a `#[wasm_bindgen]` engine
//! that holds one persistent [`WasmDatabase`](crate::WasmDatabase) per Worker.
//!
//! ## Contract
//!
//! `execute(op, request_json)` resolves with the serialised response on success
//! and rejects with a stable JSON error envelope on failure. Both shapes are
//! the same the native HTTP server speaks:
//!
//! - Success: the action's response struct serialised to DynamoDB JSON
//!   (`Count`, `ScannedCount`, and, when the request asks for it,
//!   `ConsumedCapacity` are all present on Query/Scan).
//! - API error: [`DynoxideError::to_json`], carrying `__type` and a message.
//! - Unknown or unsupported op: an `UnsupportedOperation` envelope with
//!   the same `__type`/`message` shape, so a client never has to parse a panic.
//!
//! Positive feature detection goes through [`capabilities`], not error probing:
//! the client asks which ops exist and hides the rest. The dispatch is generic
//! over [`StorageBackend`], so the routing, deserialisation, and envelope
//! behaviour are exercised natively against rusqlite (see the tests) rather than
//! depending on a browser to verify.
//!
//! ## Versioning
//!
//! [`CONTRACT_VERSION`] stamps the envelope shape. Adding an op is non-breaking
//! and does not bump it; changing the request/response/error envelope shape
//! does. The client validates the version on boot and fails loudly on
//! mismatch rather than mis-parsing a newer engine.

use crate::actions;
use crate::errors::{DynoxideError, UNSUPPORTED_TYPE};
use crate::storage_backend::StorageBackend;

/// Engine-contract version. Bump only on an envelope-shape change; adding a
/// supported op is additive and non-breaking.
pub const CONTRACT_VERSION: u32 = 1;

/// Operations the wasm engine answers through [`dispatch`]. This is the
/// authoritative feature-detection list the client consumes via
/// [`capabilities`]; anything outside it returns an `UnsupportedOperation`
/// envelope. Kept in sync with the arms of [`dispatch`].
pub const SUPPORTED_OPS: &[&str] = &[
    "CreateTable",
    "DeleteTable",
    "DescribeTable",
    "UpdateTable",
    "ListTables",
    "PutItem",
    "GetItem",
    "DeleteItem",
    "UpdateItem",
    "Query",
    "Scan",
    "BatchGetItem",
    "BatchWriteItem",
    "TransactGetItems",
    "ExecuteStatement",
    "BatchExecuteStatement",
    "ExecuteTransaction",
    "SearchVectors",
    "TransactWriteItems",
    "TagResource",
    "UntagResource",
    "ListTagsOfResource",
    "DescribeLimits",
    "DescribeEndpoints",
    "DescribeContributorInsights",
    "UpdateContributorInsights",
    "ListContributorInsights",
    "PutResourcePolicy",
    "GetResourcePolicy",
    "DeleteResourcePolicy",
    "CreateBackup",
    "DescribeBackup",
    "ListBackups",
    "DeleteBackup",
    "RestoreTableFromBackup",
    "DescribeContinuousBackups",
    "UpdateContinuousBackups",
    "RestoreTableToPointInTime",
    "UpdateTimeToLive",
    "DescribeTimeToLive",
    "ListStreams",
    "DescribeStream",
    "GetShardIterator",
    "GetRecords",
];

/// The session state a dispatch reads: the idempotency caches that honour
/// `ClientRequestToken`, and the vector index creation lifecycle.
///
/// Borrowed rather than owned, so one engine's state outlives any single
/// dispatch. Carries the whole set of caches: `TransactWriteItems` and
/// `ExecuteTransaction` each read their own.
pub struct DispatchContext<'a> {
    tokens: &'a crate::TokenCaches,
    vector_lifecycle: &'a crate::actions::vector_lifecycle::VectorIndexLifecycle,
    pending_changes: Option<&'a PendingChangesHandle>,
}

/// An engine's pending changes, shared the way the engine holds them.
type PendingChangesHandle = std::sync::Arc<crate::actions::pending_changes::PendingChanges>;

impl<'a> DispatchContext<'a> {
    /// Borrow an engine's caches and vector index lifecycle for the span of one
    /// dispatch.
    ///
    /// Both outlive the call: idempotency has to find an earlier call's result,
    /// and an index added by one dispatch has to still be creating when the
    /// next one describes or searches it.
    pub fn new(
        tokens: &'a crate::TokenCaches,
        vector_lifecycle: &'a crate::actions::vector_lifecycle::VectorIndexLifecycle,
    ) -> Self {
        Self {
            tokens,
            vector_lifecycle,
            pending_changes: None,
        }
    }

    /// Borrow the engine's pending changes too. If strict timing is on for
    /// them, a new table, a deleted table and an index added through
    /// `UpdateTable` are held in their transient state until the table has
    /// been described twice or asked about eight times, as on the native
    /// build. A context without them,
    /// or with strict timing off, finishes every change inside the request
    /// that makes it.
    pub fn with_pending_changes(
        mut self,
        pending_changes: &'a std::sync::Arc<crate::actions::pending_changes::PendingChanges>,
    ) -> Self {
        self.pending_changes = Some(pending_changes);
        self
    }

    /// Run `request` with this context's pending changes as the ones its
    /// handlers read and arm. Set around every poll, since this thread
    /// answers other requests between them.
    async fn scoped<F: std::future::Future>(&self, request: F) -> F::Output {
        crate::actions::pending_changes::scope_async(self.pending_changes.cloned(), request).await
    }
}

// ---------------------------------------------------------------------------
// HTTP envelope
//
// The wasm engine is fronted by a transport shim (a headless browser driven by
// `js/wasm-http-bridge.mjs`) so the conformance suite can reach it like any
// other target. Everything the native server decides *before* an operation is
// resolved lives here rather than in that shim, so there is exactly one
// implementation of the wire envelope and the shim stays a dumb pipe. The
// sequence below mirrors `src/server/mod.rs::handle_request` step for step; if
// that changes, this changes with it.
// ---------------------------------------------------------------------------

/// The `X-Amz-Target` prefixes the native server accepts. Kept in step with
/// `server::TARGET_PREFIX` / `server::STREAMS_TARGET_PREFIX`.
const TARGET_PREFIX: &str = "DynamoDB_20120810.";
const STREAMS_TARGET_PREFIX: &str = "DynamoDBStreams_20120810.";

/// `SerializationException` with no message, for a body that is not JSON.
/// Byte-identical to `server::serialization_exception_bare`.
const SERIALIZATION_EXCEPTION_BARE: &str =
    r#"{"__type":"com.amazon.coral.service#SerializationException"}"#;

/// `UnknownOperationException` with no message, for a missing or unrecognised
/// target. Byte-identical to `server::unknown_operation_response`.
const UNKNOWN_OPERATION_BARE: &str =
    r#"{"__type":"com.amazon.coral.service#UnknownOperationException"}"#;

/// One HTTP response: the status the transport must write, and the body.
pub struct HttpOutcome {
    pub status: u16,
    pub body: String,
}

impl HttpOutcome {
    fn new(status: u16, body: impl Into<String>) -> Self {
        Self {
            status,
            body: body.into(),
        }
    }
}

/// Resolve one DynamoDB HTTP request against `backend`, returning the status
/// and body the transport should write verbatim.
///
/// `target` is the raw `X-Amz-Target` header value, or `None` when absent.
/// The ordering matters and matches the native server: body-is-JSON first, then
/// target resolution, then the operation itself. DynamoDB reports a missing
/// target even when the body is also empty, which is why the empty-body check
/// sits after target resolution rather than with the JSON check.
///
/// Auth material is validated through [`crate::auth_material`], the same code
/// the native server's adapter calls, so the two surfaces cannot diverge.
/// Signatures are never verified on either.
pub async fn dispatch_http<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    target: Option<&str>,
    body: &str,
    auth: crate::auth_material::AuthMaterial<'_>,
) -> HttpOutcome {
    // The request is answered for the region it was signed for, which every
    // ARN in the answer names, as on the native server.
    let region = auth.signing_region().map(str::to_string);
    // A number token JSON doesn't allow is read as DynamoDB reads it, as on
    // the native server (see `number_tokens`). The table and the region are
    // set around every poll, since this thread answers other requests between
    // them.
    match crate::number_tokens::stand_in_malformed_numbers(body) {
        Some((body, stand_ins)) => {
            crate::region::with_region_async(
                region,
                crate::number_tokens::with_stand_ins_async(
                    Some(stand_ins),
                    ctx.scoped(answer_http(backend, ctx, target, &body, auth)),
                ),
            )
            .await
        }
        None => {
            crate::region::with_region_async(
                region,
                ctx.scoped(answer_http(backend, ctx, target, body, auth)),
            )
            .await
        }
    }
}

/// The error outcome for `e`, or a bare `SerializationException` when the
/// answer would quote a stand-in for a malformed number token: that comes from
/// a member that doesn't read such tokens, and gets the answer the token got
/// before DynamoDB's reading of them was known.
fn error_outcome(e: DynoxideError, operation: &str) -> HttpOutcome {
    let json = e.to_json_for(operation);
    if crate::number_tokens::error_quotes_stand_in(&json) {
        return HttpOutcome::new(400, SERIALIZATION_EXCEPTION_BARE);
    }
    HttpOutcome::new(e.status_code(), json)
}

/// [`dispatch_http`] once malformed number tokens have stand-ins.
async fn answer_http<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    target: Option<&str>,
    body: &str,
    auth: crate::auth_material::AuthMaterial<'_>,
) -> HttpOutcome {
    // Non-JSON body → bare SerializationException, before the target is read.
    // Valid JSON nested deeper than the parser follows is still read, as
    // DynamoDB reads it: see `deep_nesting`.
    let mut too_deep = false;
    if !body.is_empty()
        && let Err(e) = crate::serde_errors::body_value(body)
    {
        if crate::deep_nesting::is_depth_failure(&e) {
            too_deep = true;
        } else {
            return HttpOutcome::new(400, SERIALIZATION_EXCEPTION_BARE);
        }
    }

    let Some(target) = target else {
        return HttpOutcome::new(400, UNKNOWN_OPERATION_BARE);
    };

    let operation = target
        .strip_prefix(TARGET_PREFIX)
        .or_else(|| target.strip_prefix(STREAMS_TARGET_PREFIX));

    let Some(operation) = operation.filter(|op| crate::dynamo_ops::is_known_operation(op)) else {
        return HttpOutcome::new(400, UNKNOWN_OPERATION_BARE);
    };

    // DynamoDB checks auth after resolving the target, so this sits here rather
    // than at the top.
    if let Some(envelope) = crate::auth_material::validate(auth) {
        return HttpOutcome::new(400, envelope);
    }

    // A valid target with an empty body is a serialisation failure, not a
    // validation error: DynamoDB requires a JSON body on every operation.
    if body.is_empty() {
        return HttpOutcome::new(400, SERIALIZATION_EXCEPTION_BARE);
    }

    // A known DynamoDB operation the wasm build does not implement. 501 is what
    // makes this land as a skip rather than a failure: the conformance suite's
    // `isUnsupportedFault` accepts the status outright, so the classification
    // does not depend on the message surviving the SDK's error parsing.
    if !SUPPORTED_OPS.contains(&operation) {
        return HttpOutcome::new(501, unsupported_envelope(operation));
    }

    // PartiQL parameters fail on whichever fault DynamoDB's walk meets first
    // (see `deep_nesting::parameter_order`). A rewrite can leave the body
    // shallow enough to parse, so whether it is too deep is decided again.
    let in_walk_order = crate::deep_nesting::in_walk_order(operation, body);
    if let Some((_, still_too_deep)) = &in_walk_order {
        too_deep = *still_too_deep;
    }
    let body = in_walk_order
        .as_ref()
        .map_or(body, |(rewritten, _)| rewritten.as_str());

    let rewritten;
    let body = if too_deep {
        match crate::deep_nesting::resolve(operation, body) {
            crate::deep_nesting::DeepBody::Unreadable => {
                return HttpOutcome::new(400, SERIALIZATION_EXCEPTION_BARE);
            }
            crate::deep_nesting::DeepBody::Refuse(e) => return error_outcome(e, operation),
            crate::deep_nesting::DeepBody::Run(body) => {
                rewritten = body;
                rewritten.as_str()
            }
        }
    } else {
        body
    };

    // `route` keeps the error typed, so the status comes straight from
    // `DynoxideError::status_code` rather than being re-derived from the
    // serialised envelope. Same source of truth as the native server.
    match route(backend, ctx, operation, body).await {
        Ok(json) => HttpOutcome::new(200, json),
        Err(e) => error_outcome(e, operation),
    }
}

/// Build the `UnsupportedOperation` JSON envelope for an op the engine does not
/// serve (either unsupported or genuinely unknown).
fn unsupported_envelope(op: &str) -> String {
    // `dynamo_ops::is_known_operation` is the wide "real DynamoDB op" set;
    // `SUPPORTED_OPS` is the wasm build's subset. A known-but-unsupported op phrases
    // differently from a genuinely unknown one.
    let message = if crate::dynamo_ops::is_known_operation(op) {
        format!("Operation '{op}' is not supported by the wasm engine")
    } else {
        format!("Unknown operation: '{op}'")
    };
    // Hand-built rather than via DynoxideError so the `__type` is a stable,
    // engine-specific sentinel the client feature-detects on.
    serde_json::json!({ "__type": UNSUPPORTED_TYPE, "message": message }).to_string()
}

/// Run one operation against `backend` and return its response (or error) as a
/// JSON string.
///
/// Generic over the backend so the contract is the same on native rusqlite and
/// the wasm bridge. `Ok` carries the response JSON; `Err` carries a stable error
/// envelope (`DynoxideError::to_json` for API errors,
/// [`unsupported_envelope`] for unknown/unsupported ops). Request
/// deserialisation goes through the shared decoder, so a malformed or invalid
/// `request_json` classifies exactly as it does over HTTP, never a panic.
pub async fn dispatch<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    op: &str,
    request_json: &str,
) -> std::result::Result<String, String> {
    if !SUPPORTED_OPS.contains(&op) {
        return Err(unsupported_envelope(op));
    }
    // A number token JSON doesn't allow is read as DynamoDB reads it, as on
    // the wire (see `dispatch_http`).
    let Some((request_json, stand_ins)) =
        crate::number_tokens::stand_in_malformed_numbers(request_json)
    else {
        return ctx.scoped(answer(backend, ctx, op, request_json)).await;
    };
    crate::number_tokens::with_stand_ins_async(Some(stand_ins), async {
        ctx.scoped(answer(backend, ctx, op, &request_json))
            .await
            .map_err(|json| {
                if crate::number_tokens::error_quotes_stand_in(&json) {
                    SERIALIZATION_EXCEPTION_BARE.to_string()
                } else {
                    json
                }
            })
    })
    .await
}

/// [`dispatch`] once malformed number tokens have stand-ins.
async fn answer<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    op: &str,
    request_json: &str,
) -> std::result::Result<String, String> {
    // PartiQL parameters fail on whichever fault DynamoDB's walk meets first
    // (see `deep_nesting::parameter_order`).
    let in_walk_order = crate::deep_nesting::in_walk_order(op, request_json);
    let request_json = in_walk_order
        .as_ref()
        .map_or(request_json, |(rewritten, _)| rewritten.as_str());
    match route(backend, ctx, op, request_json).await {
        Ok(json) => Ok(json),
        // A request nested deeper than the parser follows fails to decode before
        // anything runs. Give it the answer the HTTP path gives it.
        Err(DynoxideError::SerializationException(_))
            if serde_json::from_str::<serde_json::Value>(request_json)
                .is_err_and(|e| crate::deep_nesting::is_depth_failure(&e)) =>
        {
            match crate::deep_nesting::resolve(op, request_json) {
                crate::deep_nesting::DeepBody::Unreadable => {
                    Err(SERIALIZATION_EXCEPTION_BARE.to_string())
                }
                crate::deep_nesting::DeepBody::Refuse(e) => Err(e.to_json_for(op)),
                crate::deep_nesting::DeepBody::Run(rewritten) => {
                    route(backend, ctx, op, &rewritten)
                        .await
                        .map_err(|e| e.to_json_for(op))
                }
            }
        }
        Err(e) => Err(e.to_json_for(op)),
    }
}

/// Route one supported operation to its handler, keeping the error typed so a
/// caller that needs an HTTP status (see [`dispatch_http`]) can read it before
/// the envelope is serialised. Callers check [`SUPPORTED_OPS`] first; an
/// unlisted op reaching here is a bug, not a user error.
async fn route<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    op: &str,
    request_json: &str,
) -> crate::Result<String> {
    // Each arm: deserialise the request through the shared decoder (so a parse
    // failure classifies exactly as it does over HTTP), run the shared handler,
    // then serialise the response.
    //
    // A number given where it fails the request whatever its value, for a
    // boolean or in an attribute value, is named by how it was written,
    // which serde_json forgets for some numbers.
    let request_json = crate::serde_errors::misread_numbers_as_written(request_json);
    let request_json = request_json.as_ref();
    // The same pre-deserialisation type checks the HTTP server runs. Request
    // structs hold several fields as `serde_json::Value`, which accepts any
    // JSON type, so without this a mistyped field reaches serde and comes back
    // as raw serde text here while the server answers with the captured
    // SerializationException. Both surfaces read one implementation so they
    // cannot drift. They also say which validation layer the request's values
    // are read on: the operation's own, or the older layer for a request that
    // holds a boolean written as a string or a value with more than one
    // member. The layer is set around the read and around every poll of the
    // handler, as the HTTP server holds it for the whole call. The request is
    // read from the body the checks return, which rewrites a form DynamoDB
    // reads by position to its object form.
    let checked = crate::serialization_checks::pre_check_and_read_layer(op, request_json);
    let layer = checked.as_ref().map_or_else(
        |_| crate::validation::ValueLayer::for_operation(op),
        |(_, l)| *l,
    );
    fn read<T: serde::de::DeserializeOwned>(
        layer: crate::validation::ValueLayer,
        json: &str,
    ) -> crate::Result<T> {
        crate::types::with_value_layer(layer, || crate::serde_errors::deserialize(json))
    }
    macro_rules! run {
        ($module:ident, $body:expr) => {
            run!($module::execute, $body)
        };
        ($module:ident :: $handler:ident, $body:expr) => {{
            match read(layer, $body) {
                Ok(request) => match crate::types::with_value_layer_async(
                    layer,
                    actions::$module::$handler(backend, request),
                )
                .await
                {
                    Ok(response) => serde_json::to_string(&response)
                        .map_err(|e| DynoxideError::InternalServerError(e.to_string())),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            }
        }};
    }

    // An operation that reads no storage: its handler takes the request
    // alone.
    macro_rules! run_stateless {
        ($module:ident, $body:expr) => {{
            read(layer, $body).and_then(|request| {
                crate::types::with_value_layer(layer, || actions::$module::execute(request))
                    .and_then(|response| {
                        serde_json::to_string(&response)
                            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))
                    })
            })
        }};
    }

    // The four operations that read or write the vector index creation
    // lifecycle take it from the context, so a browser session walks the same
    // window a wire client does.
    macro_rules! run_lifecycle {
        ($module:ident, $body:expr) => {{
            match read(layer, $body) {
                Ok(request) => {
                    match crate::types::with_value_layer_async(
                        layer,
                        actions::$module::execute(backend, request, ctx.vector_lifecycle),
                    )
                    .await
                    {
                        Ok(response) => serde_json::to_string(&response)
                            .map_err(|e| DynoxideError::InternalServerError(e.to_string())),
                        Err(e) => Err(e),
                    }
                }
                Err(e) => Err(e),
            }
        }};
    }

    let result: crate::Result<String> = match checked {
        Err(e) => Err(e),
        Ok((body, _)) => {
            let body: &str = &body;
            match op {
                "CreateTable" => run!(create_table, body),
                "DeleteTable" => run_lifecycle!(delete_table, body),
                "DescribeTable" => run_lifecycle!(describe_table, body),
                "UpdateTable" => run_lifecycle!(update_table, body),
                "ListTables" => run!(list_tables, body),
                "PutItem" => run!(put_item, body),
                "GetItem" => run!(get_item, body),
                "DeleteItem" => run!(delete_item, body),
                "UpdateItem" => run!(update_item, body),
                "Query" => run!(query, body),
                "Scan" => run!(scan, body),
                "BatchGetItem" => run!(batch_get_item, body),
                "BatchWriteItem" => run!(batch_write_item, body),
                "TransactGetItems" => run!(transact_get_items, body),
                "ExecuteStatement" => run!(execute_statement, body),
                "BatchExecuteStatement" => run!(batch_execute_statement, body),
                "ExecuteTransaction" => execute_transaction(backend, ctx, body).await,
                "SearchVectors" => run_lifecycle!(search_vectors, body),
                "TransactWriteItems" => transact_write_items(backend, ctx, layer, body).await,
                "TagResource" => run!(tag_resource, body),
                "UntagResource" => run!(untag_resource, body),
                "ListTagsOfResource" => run!(list_tags_of_resource, body),
                "DescribeLimits" => run_stateless!(describe_limits, body),
                "DescribeEndpoints" => run_stateless!(describe_endpoints, body),
                "DescribeContributorInsights" => run!(contributor_insights::describe, body),
                "UpdateContributorInsights" => run!(contributor_insights::update, body),
                "ListContributorInsights" => run!(contributor_insights::list, body),
                "PutResourcePolicy" => run!(resource_policy::put, body),
                "GetResourcePolicy" => run!(resource_policy::get, body),
                "DeleteResourcePolicy" => run!(resource_policy::delete, body),
                "CreateBackup" => run!(backups::create, body),
                "DescribeBackup" => run!(backups::describe, body),
                "ListBackups" => run!(backups::list, body),
                "DeleteBackup" => run!(backups::delete, body),
                "RestoreTableFromBackup" => run!(backups::restore, body),
                "DescribeContinuousBackups" => run!(continuous_backups::describe, body),
                "UpdateContinuousBackups" => run!(continuous_backups::update, body),
                "RestoreTableToPointInTime" => {
                    run!(continuous_backups::restore_to_point_in_time, body)
                }
                "UpdateTimeToLive" => run!(update_time_to_live, body),
                "DescribeTimeToLive" => run!(describe_time_to_live, body),
                "ListStreams" => run!(list_streams, body),
                "DescribeStream" => run!(describe_stream, body),
                "GetShardIterator" => run!(get_shard_iterator, body),
                "GetRecords" => run!(get_records, body),
                other => Err(DynoxideError::InternalServerError(format!(
                    "route reached with operation '{other}', which is absent from SUPPORTED_OPS"
                ))),
            }
        }
    };

    // Same seam as the HTTP dispatch: resolve the wire-invisible
    // EnvelopedValidation tag for the operation and the layer before
    // serialising, and give ExecuteStatement's condition failure carrying an
    // item its own shape.
    result.map_err(|e| {
        let resolved = crate::validation::resolve_request_validation_on(op, layer, e);
        crate::errors::for_operation(op, resolved)
    })
}

/// `ExecuteTransaction`, which cannot use the `run!` macro because it needs the
/// request twice: once as idempotency key material and once to execute. The
/// key material is built before the request is moved, because the driver
/// takes an already-built future and executing it consumes the request.
///
/// The material is the statements and `ReturnConsumedCapacity`, as the native
/// build matches them (see `execute_transaction::token_material`).
async fn execute_transaction<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    request_json: &str,
) -> crate::Result<String> {
    let request: actions::execute_transaction::ExecuteTransactionRequest =
        crate::serde_errors::deserialize(request_json)?;
    let token = request.client_request_token.clone();
    let capacity_mode = request.return_consumed_capacity.clone();
    // Ahead of the cache, not only inside the work: a replayed token skips the
    // work entirely, so a request the cache would answer still has its members
    // checked. The token, statements and mode are refused together, listed.
    actions::execute_transaction::check_members(&request)?;
    let token_material = token
        .as_ref()
        .map(|_| actions::execute_transaction::token_material(&request));

    let response = crate::run_idempotent_async(
        ctx.tokens.execute_transaction(),
        token.as_deref(),
        &token_material,
        actions::execute_transaction::execute_cached(backend, request),
        |cached| actions::execute_transaction::replay_response(cached, &capacity_mode),
    )
    .await?
    .response;

    serde_json::to_string(&response).map_err(|e| DynoxideError::InternalServerError(e.to_string()))
}

/// `TransactWriteItems`, which cannot use the `run!` macro for the reason
/// `ExecuteTransaction` cannot: the request is key material as well as the
/// work. Its members are checked ahead of the cache, as on the native
/// build, so a request the cache would answer is still checked. A replay
/// bills the image sizes the first call recorded and takes its return
/// options from the first call (see `transact_write_items::replay_response`).
async fn transact_write_items<S: StorageBackend>(
    backend: &S,
    ctx: &DispatchContext<'_>,
    layer: crate::validation::ValueLayer,
    request_json: &str,
) -> crate::Result<String> {
    crate::types::with_value_layer_async(layer, async {
        let request: actions::transact_write_items::TransactWriteItemsRequest =
            crate::types::with_value_layer(layer, || {
                crate::serde_errors::deserialize(request_json)
            })?;
        actions::transact_write_items::check_request(&request)?;
        let token_material = request
            .client_request_token
            .as_ref()
            .map(|_| actions::transact_write_items::token_material(&request));
        let response = crate::run_idempotent_async(
            ctx.tokens.transact_write(),
            request.client_request_token.as_deref(),
            &token_material,
            actions::transact_write_items::execute_cached(backend, request.clone()),
            |cached| actions::transact_write_items::replay_response(cached, &request),
        )
        .await?
        .response;
        serde_json::to_string(&response)
            .map_err(|e| DynoxideError::InternalServerError(e.to_string()))
    })
    .await
}

// ---------------------------------------------------------------------------
// wasm-bindgen engine surface
//
// One persistent engine per Worker. the wasm engine is single-threaded, so a
// thread-local holding the opened database is sufficient and avoids exporting a
// generic type across the wasm boundary. `WasmDatabase` is `Clone` (only `Arc`s
// move), so each call clones the handle out of the cell before awaiting: the
// `RefCell` borrow never spans an await point.
// ---------------------------------------------------------------------------

#[cfg(feature = "wasm-sqlite")]
mod engine {
    use super::{CONTRACT_VERSION, DispatchContext, SUPPORTED_OPS, dispatch};
    use crate::WasmDatabase;
    use std::cell::RefCell;
    use wasm_bindgen::prelude::*;

    thread_local! {
        static ENGINE: RefCell<Option<WasmDatabase>> = const { RefCell::new(None) };
    }

    /// The boot descriptor `open` resolves with: the static contract plus the
    /// persistence mode this session actually got (`opfs` or `memory`), so the
    /// client can validate the version, learn the op set, and warn when a
    /// session will not persist - all in one round trip.
    fn boot_descriptor(persistence_mode: &str) -> String {
        serde_json::json!({
            "contractVersion": CONTRACT_VERSION,
            "capabilities": SUPPORTED_OPS,
            "persistenceMode": persistence_mode,
        })
        .to_string()
    }

    fn not_opened_envelope() -> String {
        serde_json::json!({
            "__type": "com.dynoxide.wasm#EngineNotOpened",
            "message": "execute called before open(); call open(name) first",
        })
        .to_string()
    }

    /// Open (or reopen) the engine's database under `name`, persisted to OPFS
    /// where available. When `ephemeral` is true, force an in-memory session
    /// that does not persist. When `strict_timing` is true, tables and
    /// indexes pass through DynamoDB's transient states, as
    /// `Database::with_strict_timing` describes; off, every change is
    /// finished inside the request that makes it. Replaces any previously
    /// opened database in this Worker, and the new one has the setting this
    /// call gives. Resolves with the boot descriptor
    /// (`{ contractVersion, capabilities, persistenceMode }`).
    #[wasm_bindgen]
    pub async fn open(
        name: String,
        ephemeral: bool,
        strict_timing: bool,
    ) -> Result<String, String> {
        // Open the new database before tearing down the old one, so a failed
        // open (e.g. a busy OPFS lock) leaves the previous session intact. Once
        // the new one is live, swap it in and close the old connection; the
        // bridge's close frees the old pool's OPFS handles for another tab.
        // Best-effort: a close failure must not fail the re-open.
        let db = WasmDatabase::open_with(&name, ephemeral)
            .await
            .map_err(|e| e.to_json())?
            .with_strict_timing(strict_timing);
        let persistence_mode = db.persistence_mode().await;
        let previous = ENGINE.with(|cell| cell.borrow_mut().replace(db));
        if let Some(previous) = previous {
            let _ = previous.close().await;
        }
        Ok(boot_descriptor(&persistence_mode))
    }

    /// Run one DynamoDB operation. Resolves with the response JSON; rejects with
    /// a stable JSON error envelope (see the module docs). Holds the backend
    /// lock for the whole operation so a transaction is atomic and concurrent
    /// callers queue rather than interleave.
    #[wasm_bindgen]
    pub async fn execute(op: String, request_json: String) -> Result<String, String> {
        let db = ENGINE.with(|cell| cell.borrow().clone());
        let Some(db) = db else {
            return Err(not_opened_envelope());
        };
        let backend = db.backend().await;
        dispatch(
            &*backend,
            &DispatchContext::new(db.token_caches(), db.vector_lifecycle())
                .with_pending_changes(db.pending_changes()),
            &op,
            &request_json,
        )
        .await
    }

    /// Resolve one DynamoDB HTTP request end to end, returning
    /// `{"status": <u16>, "body": "<json>"}` for the transport to write
    /// verbatim.
    ///
    /// `target` is the raw `X-Amz-Target` header, or `null` when the request
    /// carried none. Unlike [`execute`], a protocol-level rejection is not a
    /// promise rejection: an unknown target or a bad body is a status and an
    /// envelope, exactly as it is on the wire. Only calling before `open`
    /// rejects, because that is a caller bug rather than a request outcome.
    #[wasm_bindgen(js_name = dispatchHttp)]
    pub async fn dispatch_http_js(
        target: Option<String>,
        body: String,
        authorization: Option<String>,
        query: Option<String>,
        has_date_header: bool,
    ) -> Result<String, String> {
        let db = ENGINE.with(|cell| cell.borrow().clone());
        let Some(db) = db else {
            return Err(not_opened_envelope());
        };
        let backend = db.backend().await;
        let auth = crate::auth_material::AuthMaterial {
            authorization: authorization.as_deref(),
            query: query.as_deref().unwrap_or(""),
            has_date_header,
        };
        let outcome = super::dispatch_http(
            &*backend,
            &DispatchContext::new(db.token_caches(), db.vector_lifecycle())
                .with_pending_changes(db.pending_changes()),
            target.as_deref(),
            &body,
            auth,
        )
        .await;
        Ok(serde_json::json!({
            "status": outcome.status,
            "body": outcome.body,
        })
        .to_string())
    }

    /// The supported-operation list, as a JSON array of op names. The client's
    /// positive feature-detection path: it hides anything not listed rather
    /// than probing for `UnsupportedOperation` errors.
    #[wasm_bindgen]
    pub fn capabilities() -> String {
        serde_json::to_string(SUPPORTED_OPS).unwrap_or_else(|_| "[]".to_string())
    }

    /// The engine-contract version the client validates on boot.
    #[wasm_bindgen]
    pub fn contract_version() -> u32 {
        CONTRACT_VERSION
    }
}

#[cfg(all(test, feature = "native-sqlite"))]
mod tests {
    use super::*;
    use crate::storage::Storage;

    /// The session state one engine instance owns: the idempotency caches and
    /// the vector index creation lifecycle. Held together so a `_with` helper
    /// drives two calls through a whole engine rather than half of one.
    #[derive(Default)]
    struct EngineState {
        tokens: crate::TokenCaches,
        vector_lifecycle: crate::actions::vector_lifecycle::VectorIndexLifecycle,
        pending_changes: std::sync::Arc<crate::actions::pending_changes::PendingChanges>,
    }

    impl EngineState {
        fn ctx(&self) -> DispatchContext<'_> {
            DispatchContext::new(&self.tokens, &self.vector_lifecycle)
                .with_pending_changes(&self.pending_changes)
        }
    }

    /// Drive one operation against a fresh in-memory native backend. The
    /// dispatch is backend-generic, so this exercises the same routing,
    /// deserialisation, and envelope code the wasm engine runs.
    fn run(backend: &Storage, op: &str, json: &str) -> std::result::Result<String, String> {
        let engine = EngineState::default();
        pollster::block_on(dispatch(backend, &engine.ctx(), op, json))
    }

    /// As [`run`], but against caller-supplied session state, so a test can
    /// drive two calls through the same engine.
    fn run_with(
        backend: &Storage,
        engine: &EngineState,
        op: &str,
        json: &str,
    ) -> std::result::Result<String, String> {
        pollster::block_on(dispatch(backend, &engine.ctx(), op, json))
    }

    const CREATE_MUSIC: &str = r#"{
        "TableName": "Music",
        "KeySchema": [
            {"AttributeName": "artist", "KeyType": "HASH"},
            {"AttributeName": "song", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "artist", "AttributeType": "S"},
            {"AttributeName": "song", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    }"#;

    fn seed_music(backend: &Storage) {
        run(backend, "CreateTable", CREATE_MUSIC).expect("create table");
        for (song, genre) in [("s1", "rock"), ("s2", "jazz"), ("s3", "rock")] {
            let put = format!(
                r#"{{"TableName":"Music","Item":{{"artist":{{"S":"a"}},"song":{{"S":"{song}"}},"genre":{{"S":"{genre}"}}}}}}"#
            );
            run(backend, "PutItem", &put).expect("put item");
        }
    }

    #[test]
    fn numbers_given_where_any_number_fails_are_named_as_written() {
        // The wasm surface runs the same number rewrite and shape check as the
        // HTTP server, so `-0` and decimals past a double's range are named by
        // how they were written (captured eu-west-2 and us-east-1, 6 and 8
        // November 2026), and a wrong JSON type nested in `L` comes ahead of
        // a second member, as over HTTP (not captured).
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        for (body, expected) in [
            (
                r#"{"TableName":"Music","Item":{"artist":{"S":-0},"song":{"S":"a"}}}"#,
                "NUMBER_VALUE cannot be converted to String",
            ),
            (
                r#"{"TableName":"Music","Item":{"artist":{"S":1e400},"song":{"S":"a"}}}"#,
                "DECIMAL_VALUE cannot be converted to String",
            ),
            (
                r#"{"TableName":"Music","Item":{"artist":{"S":"a"},"song":{"S":"a"},"x":{"L":[{"S":5}],"N":"1"}}}"#,
                "NUMBER_VALUE cannot be converted to String",
            ),
        ] {
            let err = run(&backend, "PutItem", body).unwrap_err();
            let v: serde_json::Value = serde_json::from_str(&err).unwrap();
            assert!(
                v["__type"]
                    .as_str()
                    .unwrap()
                    .contains("SerializationException"),
                "{body}: got {v}"
            );
            assert_eq!(v["Message"], expected, "{body}");
        }
    }

    #[test]
    fn base64_dynamodb_refuses_is_refused_in_its_words() {
        // The wasm surface reads values with the same decoder as the HTTP
        // server (captured eu-west-2, 2026-11-11).
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        for (value, expected) in [
            (
                "!!",
                Some("Base64 encoded length is expected a multiple of 4 bytes but found: 2"),
            ),
            (
                "ab==",
                Some("Invalid last non-pad Base64 character dectected"),
            ),
            ("!!!!", None),
        ] {
            let body = format!(
                r#"{{"TableName":"Music","Item":{{"artist":{{"S":"a"}},"song":{{"S":"a"}},"b":{{"B":"{value}"}}}}}}"#
            );
            let err = run(&backend, "PutItem", &body).unwrap_err();
            let v: serde_json::Value = serde_json::from_str(&err).unwrap();
            assert!(
                v["__type"]
                    .as_str()
                    .unwrap()
                    .contains("SerializationException"),
                "{value}: got {v}"
            );
            assert_eq!(
                v.get("Message").and_then(|m| m.as_str()),
                expected,
                "{value}: got {v}"
            );
        }
        let body =
            r#"{"TableName":"Music","Item":{"artist":{"S":"a"},"song":{"S":"a"},"b":{"B":"QQ"}}}"#;
        run(&backend, "PutItem", body).unwrap();
    }

    #[test]
    fn create_put_get_roundtrip() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let put = r#"{"TableName":"Music","Item":{"artist":{"S":"a"},"song":{"S":"s1"},"msg":{"S":"hi"}}}"#;
        run(&backend, "PutItem", put).unwrap();

        let get = r#"{"TableName":"Music","Key":{"artist":{"S":"a"},"song":{"S":"s1"}}}"#;
        let resp = run(&backend, "GetItem", get).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["Item"]["msg"]["S"], "hi");
    }

    #[test]
    fn query_returns_count_and_items() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        let query = r#"{"TableName":"Music","KeyConditionExpression":"artist = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#;
        let resp = run(&backend, "Query", query).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["Count"], 3);
        assert_eq!(v["Items"].as_array().unwrap().len(), 3);
    }

    #[test]
    fn scan_with_filter_scans_more_than_it_counts() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        let scan = r#"{"TableName":"Music","FilterExpression":"genre = :g","ExpressionAttributeValues":{":g":{"S":"rock"}}}"#;
        let resp = run(&backend, "Scan", scan).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        // Two of three rows are rock, but all three are scanned: the cost lesson.
        assert_eq!(v["Count"], 2);
        assert_eq!(v["ScannedCount"], 3);
        assert!(v["ScannedCount"].as_u64() > v["Count"].as_u64());
    }

    #[test]
    fn newly_wrapped_update_item_roundtrips() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        let update = r#"{
            "TableName": "Music",
            "Key": {"artist": {"S": "a"}, "song": {"S": "s1"}},
            "UpdateExpression": "SET plays = :p",
            "ExpressionAttributeValues": {":p": {"N": "5"}},
            "ReturnValues": "ALL_NEW"
        }"#;
        let resp = run(&backend, "UpdateItem", update).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["Attributes"]["plays"]["N"], "5");
    }

    #[test]
    fn batch_get_item_returns_seeded_items() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        let batch_get = r#"{
            "RequestItems": {
                "Music": {
                    "Keys": [
                        {"artist": {"S": "a"}, "song": {"S": "s1"}},
                        {"artist": {"S": "a"}, "song": {"S": "s3"}}
                    ]
                }
            }
        }"#;
        let resp = run(&backend, "BatchGetItem", batch_get).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();

        let items = v["Responses"]["Music"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        // Exactly the two requested rows come back, distinct (not s1 twice) and not
        // the unrequested s2. Keys order is not preserved, so sort before comparing.
        let mut songs: Vec<&str> = items
            .iter()
            .map(|item| item["song"]["S"].as_str().unwrap())
            .collect();
        songs.sort_unstable();
        assert_eq!(songs, ["s1", "s3"]);
        assert!(v["UnprocessedKeys"].as_object().unwrap().is_empty());
    }

    #[test]
    fn batch_write_item_puts_and_deletes_persist() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        // One batch: delete an existing row, insert a new one.
        let batch_write = r#"{
            "RequestItems": {
                "Music": [
                    {"DeleteRequest": {"Key": {"artist": {"S": "a"}, "song": {"S": "s2"}}}},
                    {"PutRequest": {"Item": {"artist": {"S": "a"}, "song": {"S": "s4"}, "genre": {"S": "pop"}}}}
                ]
            }
        }"#;
        let resp = run(&backend, "BatchWriteItem", batch_write).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert!(v["UnprocessedItems"].as_object().unwrap().is_empty());

        // Read back through dispatch: the write actually mutated the backend.
        let get_s2 = r#"{"TableName":"Music","Key":{"artist":{"S":"a"},"song":{"S":"s2"}}}"#;
        let s2: serde_json::Value =
            serde_json::from_str(&run(&backend, "GetItem", get_s2).unwrap()).unwrap();
        assert!(s2.get("Item").is_none(), "s2 should have been deleted");

        let get_s4 = r#"{"TableName":"Music","Key":{"artist":{"S":"a"},"song":{"S":"s4"}}}"#;
        let s4: serde_json::Value =
            serde_json::from_str(&run(&backend, "GetItem", get_s4).unwrap()).unwrap();
        assert_eq!(s4["Item"]["genre"]["S"], "pop");
    }

    #[test]
    fn transact_get_items_preserves_position_for_present_and_missing() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        // One present key, one absent key: the response must keep both slots in order.
        let transact_get = r#"{
            "TransactItems": [
                {"Get": {"TableName": "Music", "Key": {"artist": {"S": "a"}, "song": {"S": "s1"}}}},
                {"Get": {"TableName": "Music", "Key": {"artist": {"S": "a"}, "song": {"S": "nope"}}}}
            ]
        }"#;
        let resp = run(&backend, "TransactGetItems", transact_get).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();

        let responses = v["Responses"].as_array().unwrap();
        assert_eq!(responses.len(), 2);
        // Position 0 is the present row; position 1 is the miss, serialised as {}.
        assert_eq!(responses[0]["Item"]["genre"]["S"], "rock");
        assert!(responses[1].get("Item").is_none());
    }

    #[test]
    fn transact_write_items_cancels_on_a_failed_condition_and_replays_a_token() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run_with(&backend, &engine, "CreateTable", CREATE_MUSIC).unwrap();

        let put = |song: &str, condition: Option<&str>| {
            let mut put = serde_json::json!({
                "TableName": "Music",
                "Item": {"artist": {"S": "a"}, "song": {"S": song}},
            });
            if let Some(condition) = condition {
                put["ConditionExpression"] = serde_json::json!(condition);
            }
            serde_json::json!({ "Put": put })
        };

        // The second action's condition fails, so neither write lands.
        let refused = serde_json::json!({
            "TransactItems": [put("s1", None), put("s2", Some("attribute_exists(song)"))],
        });
        let err = run_with(
            &backend,
            &engine,
            "TransactWriteItems",
            &refused.to_string(),
        )
        .unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(
            v["__type"],
            "com.amazonaws.dynamodb.v20120810#TransactionCanceledException"
        );
        assert_eq!(
            v["CancellationReasons"][1]["Code"],
            "ConditionalCheckFailed"
        );
        let scan = run_with(&backend, &engine, "Scan", r#"{"TableName":"Music"}"#).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&scan).unwrap()["Count"],
            0
        );

        // A token replays: the item deleted between the calls stays deleted.
        let tokened = serde_json::json!({
            "TransactItems": [put("s1", None)],
            "ClientRequestToken": "token-1",
        })
        .to_string();
        run_with(&backend, &engine, "TransactWriteItems", &tokened).unwrap();
        run_with(
            &backend,
            &engine,
            "DeleteItem",
            r#"{"TableName":"Music","Key":{"artist":{"S":"a"},"song":{"S":"s1"}}}"#,
        )
        .unwrap();
        run_with(&backend, &engine, "TransactWriteItems", &tokened).unwrap();
        let scan = run_with(&backend, &engine, "Scan", r#"{"TableName":"Music"}"#).unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&scan).unwrap()["Count"],
            0
        );

        // The same token with other items is a mismatch.
        let other = serde_json::json!({
            "TransactItems": [put("s9", None)],
            "ClientRequestToken": "token-1",
        });
        let err =
            run_with(&backend, &engine, "TransactWriteItems", &other.to_string()).unwrap_err();
        assert!(
            err.contains("IdempotentParameterMismatchException"),
            "{err}"
        );
    }

    #[test]
    fn create_table_takes_tags_and_the_tag_operations_change_them() {
        let backend = Storage::memory().unwrap();
        let mut create: serde_json::Value = serde_json::from_str(CREATE_MUSIC).unwrap();
        create["Tags"] = serde_json::json!([{"Key": "team", "Value": "a"}]);
        let created = run(&backend, "CreateTable", &create.to_string()).unwrap();
        let arn = serde_json::from_str::<serde_json::Value>(&created).unwrap()["TableDescription"]
            ["TableArn"]
            .as_str()
            .unwrap()
            .to_string();

        let tag = serde_json::json!({"ResourceArn": arn, "Tags": [{"Key": "env", "Value": "dev"}]});
        run(&backend, "TagResource", &tag.to_string()).unwrap();
        let untag = serde_json::json!({"ResourceArn": arn, "TagKeys": ["team"]});
        run(&backend, "UntagResource", &untag.to_string()).unwrap();
        let listed = run(
            &backend,
            "ListTagsOfResource",
            &serde_json::json!({ "ResourceArn": arn }).to_string(),
        )
        .unwrap();
        let v: serde_json::Value = serde_json::from_str(&listed).unwrap();
        assert_eq!(
            v["Tags"],
            serde_json::json!([{"Key": "env", "Value": "dev"}])
        );
    }

    #[test]
    fn unknown_op_returns_envelope_not_panic() {
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "FlyToTheMoon", "{}").unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(v["__type"], "com.dynoxide.wasm#UnsupportedOperation");
        assert!(v["message"].as_str().unwrap().contains("Unknown operation"));
    }

    #[test]
    fn unsupported_op_returns_envelope() {
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "StartBulkPutItems", "{}").unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(v["__type"], "com.dynoxide.wasm#UnsupportedOperation");
        assert!(v["message"].as_str().unwrap().contains("not supported"));
    }

    #[test]
    fn search_vectors_is_served_rather_than_refused_as_unsupported() {
        // The control plane could always create a vector index here, because
        // the engine logic and the six storage methods are shared with native.
        // Until the operation was routed, the build reported an index it could
        // not search: DescribeTable said ACTIVE and SearchVectors answered 501.
        let backend = Storage::memory().unwrap();
        let create = r#"{"TableName":"VecW","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
          "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
          "BillingMode":"PAY_PER_REQUEST",
          "VectorIndexes":[{"IndexName":"vix","VectorAttribute":{"AttributeName":"emb"},
          "Projection":{"ProjectionType":"ALL"},"Dimensions":3,"DistanceFunction":"COSINE"}]}"#;
        run(&backend, "CreateTable", create).unwrap();
        run(
            &backend,
            "PutItem",
            r#"{"TableName":"VecW","Item":{"pk":{"S":"a"},"emb":{"L":[{"N":"1"},{"N":"0"},{"N":"0"}]}}}"#,
        )
        .unwrap();

        let body = run(
            &backend,
            "SearchVectors",
            r#"{"TableName":"VecW","IndexName":"vix","SearchVector":[{"N":"1"},{"N":"0"},{"N":"0"}],"TopK":1}"#,
        )
        .unwrap();
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        let results = v["SearchResults"].as_array().expect("SearchResults");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0]["Item"]["pk"]["S"], "a");
        // COSINE is a distance rather than a similarity, so a self match scores
        // 0 and an opposite vector scores 2 (captured 2026-08-11). The vector
        // attribute is excluded from the projection by default.
        assert_eq!(results[0]["Score"], 0.0);
        assert!(results[0]["Item"].get("emb").is_none());

        let out = http(&backend, Some("DynamoDB_20120810.SearchVectors"), create);
        assert_ne!(
            out.status, 501,
            "the operation must no longer read as a skip"
        );
    }

    #[test]
    fn a_mistyped_vector_field_is_a_serialization_exception_here_too() {
        // The checks live in one module both surfaces read, because a request
        // struct holds several fields as serde_json::Value and serde accepts
        // any JSON type there. Without the shared pre-check this answered with
        // raw serde text while the HTTP server answered with the captured
        // SerializationException, on exactly the fields the vector work added.
        let backend = Storage::memory().unwrap();
        let err = run(
            &backend,
            "CreateTable",
            r#"{"TableName":"VecBad","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
              "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
              "BillingMode":"PAY_PER_REQUEST","VectorIndexes":"not-a-list"}"#,
        )
        .unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .contains("SerializationException"),
            "got {v}"
        );
        // Raw serde text leaks a byte offset; the captured message never does.
        let message = v["Message"].as_str().expect("the envelope carries Message");
        assert_eq!(message, "Unexpected field type");
        assert!(
            !message.contains("at line"),
            "raw serde text leaked instead of the captured message: {v}"
        );
    }

    /// SearchVectors' SerializationException reaches both wasm surfaces as its
    /// endpoint writes it: `__type` then a lowercase `message`, and no message
    /// key at all when there is no message (captured eu-west-2 and us-east-1,
    /// 23 October 2026). `a_mistyped_vector_field_is_a_serialization_exception_here_too`
    /// pins the capital `Message` every other operation keeps.
    #[test]
    fn search_vectors_serialization_bodies_use_a_lowercase_message() {
        let backend = Storage::memory().unwrap();
        let null_table =
            r#"{"IndexName":"vix","TableName":null,"SearchVector":[{"N":"1"}],"TopK":1}"#;
        let body = run(&backend, "SearchVectors", null_table).unwrap_err();
        assert!(
            body.starts_with(r#"{"__type":"com.amazon.coral.service#SerializationException","message":"invalid type: null, expected a string"#),
            "dispatch: {body}"
        );

        let out = http(
            &backend,
            Some("DynamoDB_20120810.SearchVectors"),
            null_table,
        );
        assert_eq!(out.status, 400);
        assert!(
            out.body.starts_with(r#"{"__type":"com.amazon.coral.service#SerializationException","message":"invalid type: null, expected a string"#),
            "dispatch_http: {}",
            out.body
        );

        let null_element = r#"{"IndexName":"vix","TableName":"t","SearchVector":[null],"TopK":1}"#;
        let bare = r#"{"__type":"com.amazon.coral.service#SerializationException"}"#;
        assert_eq!(
            run(&backend, "SearchVectors", null_element).unwrap_err(),
            bare
        );
        let out = http(
            &backend,
            Some("DynamoDB_20120810.SearchVectors"),
            null_element,
        );
        assert_eq!((out.status, out.body.as_str()), (400, bare));
    }

    #[test]
    fn the_vector_control_plane_and_data_plane_agree() {
        // The pairing that matters: if DescribeTable reflects an index, a
        // search against it must be answerable. Asserting them together stops
        // one being wired without the other.
        let backend = Storage::memory().unwrap();
        run(
            &backend,
            "CreateTable",
            r#"{"TableName":"VecPair","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],
              "AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],
              "BillingMode":"PAY_PER_REQUEST",
              "VectorIndexes":[{"IndexName":"vix","VectorAttribute":{"AttributeName":"emb"},
              "Projection":{"ProjectionType":"ALL"},"Dimensions":3,"DistanceFunction":"COSINE"}]}"#,
        )
        .unwrap();

        let d = run(&backend, "DescribeTable", r#"{"TableName":"VecPair"}"#).unwrap();
        let v: serde_json::Value = serde_json::from_str(&d).unwrap();
        let reflected = v["Table"]["VectorIndexes"][0]["IndexStatus"] == "ACTIVE";
        assert!(reflected, "the control plane reports the index");

        let searchable = run(
            &backend,
            "SearchVectors",
            r#"{"TableName":"VecPair","IndexName":"vix","SearchVector":[{"N":"1"},{"N":"0"},{"N":"0"}],"TopK":1}"#,
        )
        .is_ok();
        assert_eq!(
            reflected, searchable,
            "an index the control plane advertises must be one the data plane can serve"
        );
    }

    #[test]
    fn conditional_check_failure_surfaces_in_envelope() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        // attribute_not_exists on an existing key must fail the condition.
        let put = r#"{
            "TableName": "Music",
            "Item": {"artist": {"S": "a"}, "song": {"S": "s1"}},
            "ConditionExpression": "attribute_not_exists(artist)"
        }"#;
        let err = run(&backend, "PutItem", put).unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .contains("ConditionalCheckFailedException")
        );
    }

    #[test]
    fn a_partiql_member_error_comes_before_a_refused_parameter() {
        // Captured eu-west-2, 10 November 2026.
        let backend = Storage::memory().unwrap();
        let select = r#""Statement":"SELECT * FROM \"Missing\" WHERE pk = ?""#;
        for (op, body, message) in [
            (
                "ExecuteStatement",
                format!(r#"{{{select},"Parameters":[{{"N":"abc"}}],"Limit":0}}"#),
                "1 validation error detected: Value '0' at 'limit' failed to satisfy \
                 constraint: Member must have value greater than or equal to 1",
            ),
            (
                "ExecuteTransaction",
                format!(
                    r#"{{"TransactStatements":[{{{select},"Parameters":[{{}}]}}],"ReturnConsumedCapacity":"BAD"}}"#
                ),
                "1 validation error detected: Value 'BAD' at 'returnConsumedCapacity' failed \
                 to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, \
                 NONE]",
            ),
        ] {
            let err = run(&backend, op, &body).unwrap_err();
            let v: serde_json::Value = serde_json::from_str(&err).unwrap();
            assert_eq!(v["message"], message, "{op}: {err}");
        }
    }

    #[test]
    fn malformed_request_json_is_a_serialization_error() {
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "PutItem", "{ this is not json").unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .contains("SerializationException")
        );
    }

    #[test]
    fn contract_advertises_a_version_and_the_supported_ops() {
        assert_eq!(CONTRACT_VERSION, 1);
        assert!(SUPPORTED_OPS.contains(&"Query"));
        assert!(SUPPORTED_OPS.contains(&"Scan"));
    }

    // -----------------------------------------------------------------------
    // Request-validation classification parity with the HTTP surface
    // -----------------------------------------------------------------------

    /// The enveloped rejection PutItem and UpdateItem return for
    /// {"NULL": false}, shared verbatim with tests/http_server.rs.
    const NULL_FALSE_ENVELOPED: &str = "1 validation error detected: \
     One or more parameter values were invalid: \
     Null attribute value types must have the value of true";

    /// The bare rejection every other operation returns for {"NULL": false},
    /// shared verbatim with tests/http_server.rs.
    const NULL_FALSE_BARE: &str = "One or more parameter values were invalid: \
     Null attribute value types must have the value of true";

    /// Assert a ValidationException payload with an exact message, and that no
    /// internal marker or serde position suffix leaked into it.
    fn assert_validation_payload(err: &str, expected_message: &str) {
        assert!(
            !err.contains("VALIDATION") && !err.contains(" at line "),
            "internal marker or serde position leaked: {err}"
        );
        let v: serde_json::Value = serde_json::from_str(err).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .ends_with("ValidationException"),
            "unexpected __type: {}",
            v["__type"]
        );
        assert_eq!(v["message"].as_str().unwrap(), expected_message);
    }

    #[test]
    fn put_item_null_false_in_item_is_enveloped_validation() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let put = r#"{"TableName":"Music","Item":{"artist":{"S":"a"},"song":{"S":"s1"},"flag":{"NULL":false}}}"#;
        let err = run(&backend, "PutItem", put).unwrap_err();
        assert_validation_payload(&err, NULL_FALSE_ENVELOPED);
    }

    #[test]
    fn get_item_null_false_in_key_is_bare_validation() {
        // The marker-tagged serde failure classifies as a ValidationException
        // (not a SerializationException), reported bare outside
        // PutItem/UpdateItem, exactly as it does over HTTP.
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let get = r#"{"TableName":"Music","Key":{"artist":{"NULL":false},"song":{"S":"s1"}}}"#;
        let err = run(&backend, "GetItem", get).unwrap_err();
        assert_validation_payload(&err, NULL_FALSE_BARE);
    }

    #[test]
    fn missing_field_classifies_as_validation_like_http() {
        // BatchGetItem without RequestItems is refused by the shared decoder
        // as a ValidationException, matching the HTTP surface (previously a
        // SerializationException on this surface).
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "BatchGetItem", "{}").unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(v["__type"], "com.amazon.coral.validate#ValidationException");
    }

    #[test]
    fn error_payloads_never_leak_markers_or_positions() {
        // Sweep the request-validation family across the dispatch: no error
        // payload may carry the internal VALIDATION markers or serde's
        // position suffix.
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let cases: &[(&str, &str)] = &[
            (
                "PutItem",
                r#"{"TableName":"Music","Item":{"artist":{"S":"a"},"song":{"S":"s"},"flag":{"NULL":false}}}"#,
            ),
            (
                "UpdateItem",
                r#"{"TableName":"Music","Key":{"artist":{"NULL":false},"song":{"S":"s"}},"UpdateExpression":"SET x = :v","ExpressionAttributeValues":{":v":{"S":"v"}}}"#,
            ),
            (
                "GetItem",
                r#"{"TableName":"Music","Key":{"artist":{"NULL":false},"song":{"S":"s"}}}"#,
            ),
            (
                "DeleteItem",
                r#"{"TableName":"Music","Key":{"artist":{"NULL":false},"song":{"S":"s"}}}"#,
            ),
            (
                "Query",
                r#"{"TableName":"Music","KeyConditionExpression":"artist = :a","ExpressionAttributeValues":{":a":{"NULL":false}}}"#,
            ),
            ("DeleteTable", "{}"),
        ];
        for (op, body) in cases {
            let err = run(&backend, op, body).unwrap_err();
            assert!(
                !err.contains("VALIDATION") && !err.contains(" at line "),
                "{op}: internal marker or serde position leaked: {err}"
            );
        }
    }

    #[test]
    fn update_table_adds_a_gsi_and_backfills_through_dispatch() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        // UpdateTable is a dispatched op: adding a GSI on the genre attribute the
        // seeded rows carry exercises the dispatch arm and the add-GSI handler
        // path (create index, backfill existing rows, update metadata).
        let update = r#"{
            "TableName": "Music",
            "AttributeDefinitions": [
                {"AttributeName": "artist", "AttributeType": "S"},
                {"AttributeName": "song", "AttributeType": "S"},
                {"AttributeName": "genre", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexUpdates": [
                {"Create": {
                    "IndexName": "GenreIndex",
                    "KeySchema": [{"AttributeName": "genre", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }}
            ]
        }"#;
        let resp = run(&backend, "UpdateTable", update).unwrap();
        assert!(
            resp.contains("GenreIndex"),
            "the response should describe the new GSI"
        );

        // The pre-existing rows were backfilled: a query on the new index returns
        // the two rock rows.
        let q = r#"{"TableName":"Music","IndexName":"GenreIndex","KeyConditionExpression":"genre = :g","ExpressionAttributeValues":{":g":{"S":"rock"}}}"#;
        let qv: serde_json::Value =
            serde_json::from_str(&run(&backend, "Query", q).unwrap()).unwrap();
        assert_eq!(qv["Count"], 2);

        assert!(SUPPORTED_OPS.contains(&"UpdateTable"));
    }

    #[test]
    fn an_engine_with_strict_timing_holds_a_new_gsi_as_creating_until_two_describes() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);

        let update = r#"{
            "TableName": "Music",
            "AttributeDefinitions": [
                {"AttributeName": "artist", "AttributeType": "S"},
                {"AttributeName": "song", "AttributeType": "S"},
                {"AttributeName": "genre", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexUpdates": [
                {"Create": {
                    "IndexName": "GenreIndex",
                    "KeySchema": [{"AttributeName": "genre", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }}
            ]
        }"#;
        // One engine across the calls, as a browser session has. With strict
        // timing on, the index is held as still being created until the table
        // has been described twice.
        let engine = EngineState::default();
        engine.pending_changes.set_strict_timing(true);
        let resp: serde_json::Value =
            serde_json::from_str(&run_with(&backend, &engine, "UpdateTable", update).unwrap())
                .unwrap();
        let announced = &resp["TableDescription"];
        assert_eq!(announced["TableStatus"], "UPDATING");
        assert_eq!(
            announced["GlobalSecondaryIndexes"][0]["IndexName"],
            "GenreIndex"
        );
        assert_eq!(
            announced["GlobalSecondaryIndexes"][0]["IndexStatus"],
            "CREATING"
        );
        assert_eq!(announced["GlobalSecondaryIndexes"][0]["Backfilling"], false);

        let q = r#"{"TableName":"Music","IndexName":"GenreIndex","KeyConditionExpression":"genre = :g","ExpressionAttributeValues":{":g":{"S":"rock"}}}"#;
        let refused = run_with(&backend, &engine, "Query", q).unwrap_err();
        assert!(
            refused.contains("The table does not have the specified index: GenreIndex"),
            "{refused}"
        );

        let describe = || -> serde_json::Value {
            serde_json::from_str(
                &run_with(
                    &backend,
                    &engine,
                    "DescribeTable",
                    r#"{"TableName":"Music"}"#,
                )
                .unwrap(),
            )
            .unwrap()
        };
        let described = describe();
        assert_eq!(described["Table"]["TableStatus"], "UPDATING");
        assert_eq!(
            described["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
            "CREATING"
        );
        assert!(run_with(&backend, &engine, "Query", q).is_err());

        let described = describe();
        assert_eq!(described["Table"]["TableStatus"], "ACTIVE");
        assert_eq!(
            described["Table"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
            "ACTIVE"
        );

        // The pre-existing rows were backfilled: a query on the new index returns
        // the two rock rows.
        let qv: serde_json::Value =
            serde_json::from_str(&run_with(&backend, &engine, "Query", q).unwrap()).unwrap();
        assert_eq!(qv["Count"], 2);
    }

    #[test]
    fn a_context_without_pending_changes_finishes_an_index_inside_the_request() {
        let backend = Storage::memory().unwrap();
        seed_music(&backend);
        let tokens = crate::TokenCaches::default();
        let lifecycle = crate::actions::vector_lifecycle::VectorIndexLifecycle::default();
        let ctx = DispatchContext::new(&tokens, &lifecycle);

        let update = r#"{
            "TableName": "Music",
            "AttributeDefinitions": [{"AttributeName": "genre", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": {
                "IndexName": "GenreIndex",
                "KeySchema": [{"AttributeName": "genre", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }}]
        }"#;
        let resp: serde_json::Value = serde_json::from_str(
            &pollster::block_on(dispatch(&backend, &ctx, "UpdateTable", update)).unwrap(),
        )
        .unwrap();
        assert_eq!(
            resp["TableDescription"]["GlobalSecondaryIndexes"][0]["IndexStatus"],
            "ACTIVE"
        );

        let q = r#"{"TableName":"Music","IndexName":"GenreIndex","KeyConditionExpression":"genre = :g","ExpressionAttributeValues":{":g":{"S":"rock"}}}"#;
        let qv: serde_json::Value = serde_json::from_str(
            &pollster::block_on(dispatch(&backend, &ctx, "Query", q)).unwrap(),
        )
        .unwrap();
        assert_eq!(qv["Count"], 2);
    }

    // --- HTTP envelope -----------------------------------------------------
    //
    // These pin the wire behaviour the conformance suite sees through the
    // bridge. The suite's `isUnsupportedFault` (src/infra.ts) classifies an op
    // as unimplemented on any of: name `UnknownOperationException`, a message
    // matching /unknown operation|not implemented|unsupported operation|is not
    // supported/i, or HTTP 501. Anything else counts as a conformance failure,
    // so the wasm build's unimplemented surface landing as skips depends on these.

    /// The suite's classifier, transcribed. Kept here so a change to the
    /// envelope that would break skip-classification fails locally rather than
    /// surfacing as a mysterious drop in the published row.
    fn is_unsupported_fault(status: u16, body: &str) -> bool {
        let v: serde_json::Value = serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
        let type_tail = v["__type"]
            .as_str()
            .unwrap_or("")
            .rsplit('#')
            .next()
            .unwrap_or("")
            .to_owned();
        let message = v["message"].as_str().unwrap_or("").to_lowercase();
        status == 501
            || type_tail == "UnknownOperationException"
            || [
                "unknown operation",
                "not implemented",
                "unsupported operation",
                "is not supported",
            ]
            .iter()
            .any(|needle| message.contains(needle))
    }

    /// A well-formed SigV4 header, as the AWS SDK always sends. Auth is
    /// validated but never verified, so the signature value is arbitrary.
    const SIGNED: &str = "AWS4-HMAC-SHA256 Credential=fake/20260724/eu-west-2/dynamodb/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc";

    fn signed_auth() -> crate::auth_material::AuthMaterial<'static> {
        crate::auth_material::AuthMaterial {
            authorization: Some(SIGNED),
            query: "",
            has_date_header: true,
        }
    }

    fn http(backend: &Storage, target: Option<&str>, body: &str) -> HttpOutcome {
        let engine = EngineState::default();
        http_with(backend, &engine, target, body)
    }

    /// As [`http`], but against caller-supplied session state, so two requests
    /// share it the way they do on one engine instance.
    fn http_with(
        backend: &Storage,
        engine: &EngineState,
        target: Option<&str>,
        body: &str,
    ) -> HttpOutcome {
        pollster::block_on(dispatch_http(
            backend,
            &engine.ctx(),
            target,
            body,
            signed_auth(),
        ))
    }

    #[test]
    fn http_roundtrips_a_supported_operation() {
        let backend = Storage::memory().unwrap();
        let out = http(
            &backend,
            Some("DynamoDB_20120810.CreateTable"),
            CREATE_MUSIC,
        );
        assert_eq!(out.status, 200);

        let out = http(&backend, Some("DynamoDB_20120810.ListTables"), "{}");
        assert_eq!(out.status, 200);
        let v: serde_json::Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(v["TableNames"][0], "Music");
    }

    /// A Music item whose `data` attribute is a leaf wrapped in `depth` maps.
    fn deep_music_item(depth: usize) -> String {
        format!(
            r#"{{"TableName":"Music","Item":{{"artist":{{"S":"a"}},"song":{{"S":"s"}},"data":{}{{"S":"leaf"}}{}}}}}"#,
            "{\"M\":{\"n\":".repeat(depth),
            "}}".repeat(depth)
        )
    }

    #[test]
    fn http_reads_a_value_too_deep_for_the_parser_and_refuses_it() {
        let backend = Storage::memory().unwrap();
        let out = http(
            &backend,
            Some("DynamoDB_20120810.CreateTable"),
            CREATE_MUSIC,
        );
        assert_eq!(out.status, 200);

        let out = http(
            &backend,
            Some("DynamoDB_20120810.PutItem"),
            &deep_music_item(63),
        );
        assert_eq!(out.status, 400, "{}", out.body);
        let v: serde_json::Value = serde_json::from_str(&out.body).unwrap();
        assert_eq!(
            v["message"],
            crate::validation::NESTING_LIMIT_MESSAGE,
            "{}",
            out.body
        );

        // Past where DynamoDB's own parser gives up, a bare SerializationException.
        let out = http(
            &backend,
            Some("DynamoDB_20120810.PutItem"),
            &deep_music_item(2001),
        );
        assert_eq!(out.status, 400);
        assert_eq!(out.body, SERIALIZATION_EXCEPTION_BARE);
    }

    #[test]
    fn rpc_reads_a_value_too_deep_for_the_parser_and_refuses_it() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        let err = run(&backend, "PutItem", &deep_music_item(63)).unwrap_err();
        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert_eq!(
            v["message"],
            crate::validation::NESTING_LIMIT_MESSAGE,
            "{err}"
        );
        let err = run(&backend, "PutItem", &deep_music_item(2001)).unwrap_err();
        assert_eq!(err, SERIALIZATION_EXCEPTION_BARE);
    }

    /// An ExecuteStatement on Music with these two parameters.
    fn two_parameter_statement(first: &str, second: &str) -> String {
        format!(
            r#"{{"Statement":"SELECT * FROM \"Music\" WHERE artist = 'a' AND x = ? AND y = ?","Parameters":[{first},{second}]}}"#
        )
    }

    #[test]
    fn malformed_number_tokens_are_read_as_dynamodb_reads_them_on_both_entry_points() {
        // Captured eu-west-2, 9 and 10 November 2026: a malformed token is
        // accepted where nothing reads it and read by the integer rule in
        // `Limit`. A member outside that rule refuses it, quoting nothing.
        const BAD_NUMBER: &str = r#"{"__type":"com.amazon.coral.service#SerializationException","Message":"Bad number format"}"#;
        const AT_LEAST_1: &str = "1 validation error detected: Value '0' at 'limit' failed to \
                                  satisfy constraint: Member must have value greater than or equal to 1";
        let backend = Storage::memory().unwrap();
        let json = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
        let both = |op: &str, body: &str| {
            let out = http(&backend, Some(&format!("DynamoDB_20120810.{op}")), body);
            let run = run(&backend, op, body);
            (out, run)
        };
        for body in [r#"{"Foo":1.5.5,"Bar":[01,-,1e]}"#, r#"{"Limit":01}"#] {
            let (out, run) = both("ListTables", body);
            assert_eq!(out.status, 200, "{body}: {}", out.body);
            assert_eq!(json(&out.body), json(&run.unwrap()), "{body}");
        }
        let (out, run) = both("ListTables", r#"{"Limit":-}"#);
        assert_eq!(json(&out.body)["message"], AT_LEAST_1);
        assert_eq!(json(&run.unwrap_err())["message"], AT_LEAST_1);
        let (out, run) = both("ListTables", r#"{"Limit":1.5.5}"#);
        assert_eq!(json(&out.body), json(BAD_NUMBER));
        assert_eq!(json(&run.unwrap_err()), json(BAD_NUMBER));
        let dimensions = r#"{"TableName":"vectors","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","VectorIndexes":[{"IndexName":"v","VectorAttribute":{"AttributeName":"vec"},"Dimensions":01,"DistanceFunction":"COSINE","Projection":{"ProjectionType":"ALL"}}]}"#;
        let (out, run) = both("CreateTable", dimensions);
        assert_eq!(
            (out.status, out.body.as_str()),
            (400, SERIALIZATION_EXCEPTION_BARE)
        );
        assert_eq!(run.unwrap_err(), SERIALIZATION_EXCEPTION_BARE);
    }

    #[test]
    fn a_deep_parameter_and_a_bad_number_are_reported_in_walk_order_on_both_entry_points() {
        // Captured eu-west-2 and us-east-1, 2026-10-09: the first fault in
        // the list wins, at a depth the parser follows and one it doesn't.
        const ABC: &str = "The parameter cannot be converted to a numeric value: abc";
        const BAD: &str = r#"{"N":"abc"}"#;
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        for depth in [40, 100] {
            let deep = format!(
                "{}{{\"S\":\"leaf\"}}{}",
                "{\"M\":{\"n\":".repeat(depth),
                "}}".repeat(depth)
            );
            for (body, answer) in [
                (
                    two_parameter_statement(&deep, BAD),
                    crate::validation::NESTING_LIMIT_MESSAGE,
                ),
                (two_parameter_statement(BAD, &deep), ABC),
            ] {
                let out = http(&backend, Some("DynamoDB_20120810.ExecuteStatement"), &body);
                assert_eq!(out.status, 400, "{}", out.body);
                let v: serde_json::Value = serde_json::from_str(&out.body).unwrap();
                assert_eq!(v["message"], answer, "depth {depth}: {}", out.body);

                let err = run(&backend, "ExecuteStatement", &body).unwrap_err();
                let v: serde_json::Value = serde_json::from_str(&err).unwrap();
                assert_eq!(v["message"], answer, "depth {depth}: {err}");
            }
        }
    }

    /// The captured rows the HTTP server's tests replay: requests holding a
    /// JSON array where DynamoDB doesn't expect one, with DynamoDB's answers.
    const ARRAY_ROWS: &str = include_str!("../tests/fixtures/arrays_where_not_expected.json");

    /// The wasm entry points give DynamoDB's answers to every captured row
    /// whose operation the engine serves, both through `dispatch_http` and,
    /// for a body that is JSON, through the RPC `dispatch`. Each round runs in
    /// order on an engine of its own, once per entry point, and a round that
    /// names a table runs against it holding `{pk: a, x: 1}`. A row left out
    /// of the HTTP server's tests must give the answer recorded for it.
    #[test]
    fn every_captured_array_row_answers_as_dynamodb_did() {
        let doc: serde_json::Value = serde_json::from_str(ARRAY_ROWS).unwrap();
        let left_out = doc["left_out"].as_array().unwrap();
        let mut wrong = Vec::new();
        let (mut rows, mut over_http, mut over_rpc) = (0, 0, 0);
        for round in doc["rounds"].as_array().unwrap() {
            let name = round["name"].as_str().unwrap();
            let fresh = || {
                let backend = Storage::memory().unwrap();
                if let Some(table) = round["table"].as_str() {
                    run(
                        &backend,
                        "CreateTable",
                        &format!(
                            r#"{{"TableName":"{table}","AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}],"KeySchema":[{{"AttributeName":"pk","KeyType":"HASH"}}],"BillingMode":"PAY_PER_REQUEST"}}"#
                        ),
                    )
                    .unwrap();
                    run(
                        &backend,
                        "PutItem",
                        &format!(r#"{{"TableName":"{table}","Item":{{"pk":{{"S":"a"}},"x":{{"N":"1"}}}}}}"#),
                    )
                    .unwrap();
                }
                backend
            };
            let (over_http_backend, over_rpc_backend) = (fresh(), fresh());
            for row in round["rows"].as_array().unwrap() {
                rows += 1;
                let number = row["row"].as_u64().unwrap();
                let op = row["operation"].as_str().unwrap();
                let body = row["body"].as_str().unwrap();
                if !SUPPORTED_OPS.contains(&op) {
                    continue;
                }
                let recorded = left_out
                    .iter()
                    .find(|l| l["round"] == name && l["row"] == number);
                let expected = match (recorded, row.get("answer")) {
                    (Some(l), _) => &l["answer"],
                    (None, Some(answer)) => answer,
                    (None, None) => match row["follows"].as_str().unwrap() {
                        "eu-west-2" => &row["eu_west_2"],
                        _ => &row["us_east_1"],
                    },
                };
                let status = if expected.get("__type").is_some() {
                    400
                } else {
                    200
                };
                let target = format!("DynamoDB_20120810.{op}");
                let out = http(&over_http_backend, Some(&target), body);
                over_http += 1;
                let got: serde_json::Value = serde_json::from_str(&out.body).unwrap();
                if out.status != status || got != *expected {
                    wrong.push(format!(
                        "{name} row {number} over HTTP: {op} {body}\n  expected {status} \
                         {expected}\n  got      {} {got}",
                        out.status
                    ));
                }
                // The RPC entry point takes JSON; a body too deep for the
                // parser is still JSON.
                if serde_json::from_str::<serde::de::IgnoredAny>(body)
                    .is_err_and(|e| !crate::deep_nesting::is_depth_failure(&e))
                {
                    continue;
                }
                over_rpc += 1;
                let got = match run(&over_rpc_backend, op, body) {
                    Ok(json) | Err(json) => {
                        serde_json::from_str::<serde_json::Value>(&json).unwrap()
                    }
                };
                if got != *expected {
                    wrong.push(format!(
                        "{name} row {number} over RPC: {op} {body}\n  expected {expected}\n  \
                         got      {got}"
                    ));
                }
            }
        }
        println!("{rows} captured rows: {over_http} sent over HTTP, {over_rpc} over RPC");
        // Every row in the fixture is read. 3 name an operation that doesn't
        // exist and go over neither entry point. 3 more have a body that isn't
        // JSON (empty, or cut short), which the RPC entry point can't be given.
        assert_eq!((rows, over_http, over_rpc), (288, 285, 282));
        assert!(
            wrong.is_empty(),
            "{} answers differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    #[test]
    fn http_rejects_a_non_json_body_as_bare_serialization_exception() {
        let backend = Storage::memory().unwrap();
        let out = http(&backend, Some("DynamoDB_20120810.ListTables"), "not json");
        assert_eq!(out.status, 400);
        assert_eq!(out.body, SERIALIZATION_EXCEPTION_BARE);
    }

    #[test]
    fn http_reports_a_missing_target_before_an_empty_body() {
        // DynamoDB resolves the target first, so no-target-and-no-body is an
        // UnknownOperationException, not a SerializationException.
        let backend = Storage::memory().unwrap();
        let out = http(&backend, None, "");
        assert_eq!(out.status, 400);
        assert_eq!(out.body, UNKNOWN_OPERATION_BARE);
    }

    #[test]
    fn http_rejects_an_empty_body_on_a_valid_target() {
        let backend = Storage::memory().unwrap();
        let out = http(&backend, Some("DynamoDB_20120810.ListTables"), "");
        assert_eq!(out.status, 400);
        assert_eq!(out.body, SERIALIZATION_EXCEPTION_BARE);
    }

    #[test]
    fn http_rejects_an_unrecognised_target_prefix() {
        let backend = Storage::memory().unwrap();
        let out = http(&backend, Some("Wrong_20120810.ListTables"), "{}");
        assert_eq!(out.status, 400);
        assert_eq!(out.body, UNKNOWN_OPERATION_BARE);
    }

    #[test]
    fn http_accepts_the_streams_target_prefix() {
        let backend = Storage::memory().unwrap();
        let out = http(&backend, Some("DynamoDBStreams_20120810.ListStreams"), "{}");
        assert_eq!(out.status, 200, "{}", out.body);
        assert_eq!(out.body, r#"{"Streams":[]}"#);
    }

    #[test]
    fn http_names_the_signed_region_in_every_arn() {
        let backend = Storage::memory().unwrap();
        let mut create: serde_json::Value = serde_json::from_str(CREATE_MUSIC).unwrap();
        create["StreamSpecification"] =
            serde_json::json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"});
        let out = http(
            &backend,
            Some("DynamoDB_20120810.CreateTable"),
            &create.to_string(),
        );
        assert_eq!(out.status, 200, "{}", out.body);
        let v: serde_json::Value = serde_json::from_str(&out.body).unwrap();
        let table_arn = v["TableDescription"]["TableArn"].as_str().unwrap();
        let stream_arn = v["TableDescription"]["LatestStreamArn"].as_str().unwrap();
        assert!(
            table_arn.starts_with("arn:aws:dynamodb:eu-west-2:"),
            "{table_arn}"
        );
        assert!(
            stream_arn.starts_with("arn:aws:dynamodb:eu-west-2:"),
            "{stream_arn}"
        );

        // The RPC entry point carries no signature, and answers for the local
        // region, as the typed API does.
        let described = run(&backend, "DescribeTable", r#"{"TableName":"Music"}"#).unwrap();
        let v: serde_json::Value = serde_json::from_str(&described).unwrap();
        let local = format!("arn:aws:dynamodb:{}:", crate::streams::LOCAL_REGION);
        assert!(v["Table"]["TableArn"].as_str().unwrap().starts_with(&local));
    }

    #[test]
    fn http_classifies_an_unknown_operation_as_a_skip() {
        let backend = Storage::memory().unwrap();
        let out = http(&backend, Some("DynamoDB_20120810.NoSuchOp"), "{}");
        assert_eq!(out.status, 400);
        assert!(is_unsupported_fault(out.status, &out.body));
    }

    /// Every real DynamoDB operation the wasm build does not implement must reach
    /// the suite as a skip: if these land in the failed column the published
    /// row misrepresents the wasm build.
    #[test]
    fn http_classifies_every_unimplemented_operation_as_a_skip() {
        let backend = Storage::memory().unwrap();
        for op in [
            "StartBulkPutItems",
            "DescribeBulkOperation",
            "ListBulkOperations",
            "CancelBulkOperation",
        ] {
            let target = format!("DynamoDB_20120810.{op}");
            let out = http(&backend, Some(&target), "{}");
            assert!(
                is_unsupported_fault(out.status, &out.body),
                "{op} would be scored as a conformance failure: {} {}",
                out.status,
                out.body
            );
        }
    }

    #[test]
    fn http_validates_auth_material_the_same_way_the_native_server_does() {
        // Both surfaces delegate to auth_material::validate, so this is a wiring
        // check rather than a re-test of the rules: an unsigned request must be
        // rejected here exactly as it is over the native server.
        let backend = Storage::memory().unwrap();
        let unsigned = crate::auth_material::AuthMaterial::default();
        let engine = EngineState::default();
        let out = pollster::block_on(dispatch_http(
            &backend,
            &engine.ctx(),
            Some("DynamoDB_20120810.ListTables"),
            "{}",
            unsigned,
        ));
        assert_eq!(out.status, 400);
        assert!(
            out.body.contains("MissingAuthenticationTokenException"),
            "{}",
            out.body
        );
    }

    #[test]
    fn http_checks_the_target_before_auth() {
        // DynamoDB resolves the operation first, so an unsigned request to an
        // unknown target reports the unknown operation, not the missing token.
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        let out = pollster::block_on(dispatch_http(
            &backend,
            &engine.ctx(),
            Some("DynamoDB_20120810.NoSuchOp"),
            "{}",
            crate::auth_material::AuthMaterial::default(),
        ));
        assert_eq!(out.body, UNKNOWN_OPERATION_BARE);
    }

    #[test]
    fn http_surfaces_an_api_error_with_its_own_status_and_envelope() {
        // A real validation error must stay a 400 with its DynamoDB envelope,
        // and must not be mistaken for an unimplemented operation.
        let backend = Storage::memory().unwrap();
        let out = http(
            &backend,
            Some("DynamoDB_20120810.DescribeTable"),
            r#"{"TableName":"Absent"}"#,
        );
        assert_eq!(out.status, 400);
        let v: serde_json::Value = serde_json::from_str(&out.body).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .contains("ResourceNotFoundException"),
            "unexpected envelope: {}",
            out.body
        );
        assert!(!is_unsupported_fault(out.status, &out.body));
    }

    // --- PartiQL ------------------------------------------------------------
    //
    // The executor itself is covered by tests/partiql.rs; these pin that the
    // three statements route through this dispatch and keep their envelopes.

    fn partiql(backend: &Storage, statement: &str) -> std::result::Result<String, String> {
        let body = serde_json::json!({ "Statement": statement }).to_string();
        run(backend, "ExecuteStatement", &body)
    }

    fn items(response: &str) -> Vec<serde_json::Value> {
        serde_json::from_str::<serde_json::Value>(response).unwrap()["Items"]
            .as_array()
            .cloned()
            .unwrap_or_default()
    }

    fn error_type(err: &str) -> String {
        serde_json::from_str::<serde_json::Value>(err).unwrap()["__type"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    fn message(err: &str) -> String {
        serde_json::from_str::<serde_json::Value>(err).unwrap()["message"]
            .as_str()
            .unwrap_or_default()
            .to_string()
    }

    #[test]
    fn execute_statement_inserts_then_selects() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 3}",
        )
        .unwrap();

        let found = partiql(
            &backend,
            "SELECT * FROM \"Music\" WHERE artist = 'a' AND song = 's1'",
        )
        .unwrap();
        assert_eq!(items(&found)[0]["plays"]["N"], "3");
    }

    #[test]
    fn execute_statement_insert_is_not_an_upsert() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        let stmt = "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}";
        partiql(&backend, stmt).unwrap();

        let err = partiql(&backend, stmt).unwrap_err();
        assert!(error_type(&err).contains("DuplicateItemException"), "{err}");
    }

    #[test]
    fn execute_statement_update_on_a_missing_key_fails_the_condition() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let err = partiql(
            &backend,
            "UPDATE \"Music\" SET plays = 1 WHERE artist = 'nobody' AND song = 's1'",
        )
        .unwrap_err();
        assert!(
            error_type(&err).contains("ConditionalCheckFailedException"),
            "{err}"
        );
        assert_eq!(message(&err), "The conditional request failed");
    }

    #[test]
    fn execute_statement_delete_returning_all_old_hits_and_misses() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'genre': 'rock'}",
        )
        .unwrap();

        let hit = partiql(
            &backend,
            "DELETE FROM \"Music\" WHERE artist = 'a' AND song = 's1' RETURNING ALL OLD *",
        )
        .unwrap();
        assert_eq!(items(&hit)[0]["genre"]["S"], "rock");

        // A missing target still answers with a present but empty Items array.
        let miss = partiql(
            &backend,
            "DELETE FROM \"Music\" WHERE artist = 'a' AND song = 's1' RETURNING ALL OLD *",
        )
        .unwrap();
        assert!(items(&miss).is_empty());
        assert!(miss.contains("\"Items\""));
    }

    #[test]
    fn execute_statement_rejects_the_returning_variants_delete_does_not_allow() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        for variant in ["MODIFIED OLD *", "ALL NEW *", "MODIFIED NEW *"] {
            let err = partiql(
                &backend,
                &format!(
                    "DELETE FROM \"Music\" WHERE artist = 'a' AND song = 's1' RETURNING {variant}"
                ),
            )
            .unwrap_err();
            assert_eq!(
                message(&err),
                format!(
                    "Invalid returning clause: RETURNING {variant}. \
                     Only RETURNING ALL OLD * is allowed in DELETE statements."
                )
            );
            assert!(error_type(&err).ends_with("ValidationException"), "{err}");
        }
    }

    #[test]
    fn execute_statement_modified_projections_carry_only_what_changed() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', \
             'profile': {'sub': 'old', 'sib': 'keep'}, 'data': 'gone'}",
        )
        .unwrap();

        // A nested SET projects the changed leaf under its parent, not the
        // whole top-level attribute, and never the key.
        let nested = partiql(
            &backend,
            "UPDATE \"Music\" SET profile.sub = 'new' \
             WHERE artist = 'a' AND song = 's1' RETURNING MODIFIED NEW *",
        )
        .unwrap();
        let projected = &items(&nested)[0];
        assert_eq!(projected["profile"]["M"]["sub"]["S"], "new");
        assert!(projected["profile"]["M"].get("sib").is_none());
        assert!(projected.get("artist").is_none());

        // A REMOVE has no new value to project, so there is no row at all.
        let removed = partiql(
            &backend,
            "UPDATE \"Music\" REMOVE data WHERE artist = 'a' AND song = 's1' \
             RETURNING MODIFIED NEW *",
        )
        .unwrap();
        assert!(items(&removed).is_empty());
    }

    #[test]
    fn execute_statement_reports_capacity_by_statement_kind() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let insert = run(
            &backend,
            "ExecuteStatement",
            &serde_json::json!({
                "Statement": "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}",
                "ReturnConsumedCapacity": "TOTAL",
            })
            .to_string(),
        )
        .unwrap();
        let write: serde_json::Value = serde_json::from_str(&insert).unwrap();
        assert_eq!(write["ConsumedCapacity"]["TableName"], "Music");
        assert!(write["ConsumedCapacity"]["CapacityUnits"].as_f64().unwrap() > 0.0);

        let select = run(
            &backend,
            "ExecuteStatement",
            &serde_json::json!({
                "Statement": "SELECT * FROM \"Music\" WHERE artist = 'a' AND song = 's1'",
                "ReturnConsumedCapacity": "TOTAL",
            })
            .to_string(),
        )
        .unwrap();
        let read: serde_json::Value = serde_json::from_str(&select).unwrap();
        // An eventually consistent read is half a unit; a write is a whole one.
        assert_eq!(read["ConsumedCapacity"]["CapacityUnits"], 0.5);
    }

    #[test]
    fn execute_statement_surfaces_parse_and_table_errors() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let syntax = partiql(&backend, "NOT A STATEMENT").unwrap_err();
        assert!(
            error_type(&syntax).ends_with("ValidationException"),
            "{syntax}"
        );
        assert!(
            message(&syntax).starts_with("Statement wasn't well formed, can't be processed: "),
            "{syntax}"
        );

        let absent = partiql(&backend, "SELECT * FROM \"Absent\" WHERE artist = 'a'").unwrap_err();
        assert!(
            error_type(&absent).contains("ResourceNotFoundException"),
            "{absent}"
        );
        // A real API error must not be mistaken for an unimplemented operation.
        assert!(!is_unsupported_fault(400, &absent));
    }

    #[test]
    fn batch_execute_statement_reports_failures_per_statement() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let batch = serde_json::json!({
            "Statements": [
                { "Statement": "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}" },
                { "Statement": "NOT A STATEMENT" },
            ]
        })
        .to_string();
        let resp = run(&backend, "BatchExecuteStatement", &batch).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();

        // The whole batch succeeds; only the member carries the failure, with
        // the short-form code.
        assert_eq!(v["Responses"][0]["TableName"], "Music");
        assert_eq!(v["Responses"][1]["Error"]["Code"], "ValidationError");
        assert!(v["Responses"][1].get("TableName").is_none());
    }

    #[test]
    fn batch_execute_statement_rejects_an_empty_statement_list() {
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "BatchExecuteStatement", r#"{"Statements":[]}"#).unwrap_err();
        assert!(error_type(&err).ends_with("ValidationException"), "{err}");
    }

    #[test]
    fn batch_execute_statement_honours_a_member_returning_clause() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 1}",
        )
        .unwrap();

        let batch = serde_json::json!({
            "Statements": [
                { "Statement": "UPDATE \"Music\" SET plays = 2 \
                    WHERE artist = 'a' AND song = 's1' RETURNING MODIFIED NEW *" },
            ]
        })
        .to_string();
        let resp = run(&backend, "BatchExecuteStatement", &batch).unwrap();
        let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
        assert_eq!(v["Responses"][0]["Item"]["plays"]["N"], "2");
        assert!(v["Responses"][0]["Item"].get("artist").is_none());
    }

    // --- ExecuteTransaction -------------------------------------------------

    fn transaction(statements: &[&str], token: Option<&str>) -> String {
        let members: Vec<_> = statements
            .iter()
            .map(|s| serde_json::json!({ "Statement": s }))
            .collect();
        let mut body = serde_json::json!({ "TransactStatements": members });
        if let Some(token) = token {
            body["ClientRequestToken"] = serde_json::json!(token);
        }
        body.to_string()
    }

    fn plays(backend: &Storage, song: &str) -> Option<i64> {
        let resp = partiql(
            backend,
            &format!("SELECT * FROM \"Music\" WHERE artist = 'a' AND song = '{song}'"),
        )
        .unwrap();
        items(&resp)
            .first()
            .and_then(|i| i["plays"]["N"].as_str())
            .and_then(|n| n.parse().ok())
    }

    #[test]
    fn execute_transaction_applies_every_statement() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 1}",
        )
        .unwrap();

        run(
            &backend,
            "ExecuteTransaction",
            &transaction(
                &[
                    "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's2', 'plays': 9}",
                    "UPDATE \"Music\" SET plays = 2 WHERE artist = 'a' AND song = 's1'",
                ],
                None,
            ),
        )
        .unwrap();

        assert_eq!(plays(&backend, "s1"), Some(2));
        assert_eq!(plays(&backend, "s2"), Some(9));
    }

    #[test]
    fn execute_transaction_rolls_back_every_statement_on_failure() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'taken'}",
        )
        .unwrap();

        let err = run(
            &backend,
            "ExecuteTransaction",
            &transaction(
                &[
                    "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'fresh', 'plays': 1}",
                    "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'taken'}",
                ],
                None,
            ),
        )
        .unwrap_err();

        let v: serde_json::Value = serde_json::from_str(&err).unwrap();
        assert!(
            v["__type"]
                .as_str()
                .unwrap()
                .contains("TransactionCanceledException"),
            "{err}"
        );
        let reasons = v["CancellationReasons"].as_array().unwrap();
        assert_eq!(reasons[0]["Code"], "None");
        assert_eq!(reasons[1]["Code"], "DuplicateItem");

        // The first statement's write must not have survived the rollback.
        assert_eq!(plays(&backend, "fresh"), None);
    }

    #[test]
    fn execute_transaction_rejects_a_returning_member_without_looking_unsupported() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let err = run(
            &backend,
            "ExecuteTransaction",
            &transaction(
                &["DELETE FROM \"Music\" WHERE artist = 'a' AND song = 's1' RETURNING ALL OLD *"],
                None,
            ),
        )
        .unwrap_err();

        assert_eq!(
            message(&err),
            "Validation failed in TransactStatements[0]: \
             RETURNING clause is not supported in ExecuteTransaction."
        );
        assert!(error_type(&err).ends_with("ValidationException"), "{err}");

        // DynamoDB's own wording carries "is not supported", which is also one
        // of the needles `is_unsupported_fault` matches on, so this genuine
        // rejection reads as an unimplemented operation to that classifier.
        // Harmless while every caller asserts the message directly, and pinned
        // here because it stops being harmless the moment one probes instead.
        // The message cannot be reworded away: it is what AWS returns.
        assert!(is_unsupported_fault(400, &err), "{err}");
    }

    #[test]
    fn execute_transaction_rejects_an_empty_statement_list() {
        let backend = Storage::memory().unwrap();
        let err = run(&backend, "ExecuteTransaction", &transaction(&[], None)).unwrap_err();
        assert!(error_type(&err).ends_with("ValidationException"), "{err}");
    }

    /// The token, the statements and ReturnConsumedCapacity are listed
    /// together, in that order, as on every other surface (captured eu-west-2
    /// and us-east-1, 2026-10-10).
    #[test]
    fn execute_transaction_lists_its_token_and_capacity_mode_with_its_statements() {
        let backend = Storage::memory().unwrap();
        let request = serde_json::json!({
            "TransactStatements": [{"Statement": format!("SELECT * FROM \"Music\" WHERE artist = '{}'", "x".repeat(9_000))}],
            "ReturnConsumedCapacity": "BOGUS",
            "ClientRequestToken": "t".repeat(40),
        })
        .to_string();
        let err = run(&backend, "ExecuteTransaction", &request).unwrap_err();
        assert!(err.contains("3 validation errors detected: "), "{err}");
        let token = err.find("at 'clientRequestToken'").expect("the token");
        let statement = err
            .find("at 'transactStatements.1.member.statement'")
            .expect("the statement");
        let mode = err.find("at 'returnConsumedCapacity'").expect("the mode");
        assert!(token < statement && statement < mode, "{err}");
    }

    #[test]
    fn execute_transaction_replays_a_repeated_token_without_reapplying() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 0}",
        )
        .unwrap();

        let bump = transaction(
            &["UPDATE \"Music\" SET plays = plays + 1 WHERE artist = 'a' AND song = 's1'"],
            Some("same-token"),
        );
        run_with(&backend, &engine, "ExecuteTransaction", &bump).unwrap();
        run_with(&backend, &engine, "ExecuteTransaction", &bump).unwrap();

        assert_eq!(plays(&backend, "s1"), Some(1));
    }

    #[test]
    fn execute_transaction_reuses_a_token_only_for_the_same_statements() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &transaction(
                &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}"],
                Some("same-token"),
            ),
        )
        .unwrap();

        let err = run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &transaction(
                &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's2'}"],
                Some("same-token"),
            ),
        )
        .unwrap_err();
        assert!(
            error_type(&err).contains("IdempotentParameterMismatchException"),
            "{err}"
        );
        assert_eq!(
            message(&err),
            "Specified idempotent token was used with different request parameters within the idempotency window"
        );
    }

    #[test]
    fn execute_transaction_matches_the_capacity_mode_with_left_out_as_none() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 0}",
        )
        .unwrap();

        let statement = "UPDATE \"Music\" SET plays = plays + 1 WHERE artist = 'a' AND song = 's1'";
        let with_mode = |mode: Option<&str>| {
            let mut body = serde_json::json!({
                "TransactStatements": [{ "Statement": statement }],
                "ClientRequestToken": "same-token",
            });
            if let Some(mode) = mode {
                body["ReturnConsumedCapacity"] = serde_json::json!(mode);
            }
            body.to_string()
        };

        // As the native build matches it: a mode left out and NONE are the
        // same request, and TOTAL is another.
        run_with(&backend, &engine, "ExecuteTransaction", &with_mode(None)).unwrap();
        let replay = run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &with_mode(Some("NONE")),
        )
        .unwrap();
        let replay: serde_json::Value = serde_json::from_str(&replay).unwrap();
        assert!(replay.get("ConsumedCapacity").is_none(), "{replay}");
        let err = run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &with_mode(Some("TOTAL")),
        )
        .unwrap_err();
        assert!(
            error_type(&err).contains("IdempotentParameterMismatchException"),
            "{err}"
        );
        assert_eq!(plays(&backend, "s1"), Some(1));
    }

    #[test]
    fn execute_transaction_replays_the_first_calls_responses() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 5}",
        )
        .unwrap();

        // A SELECT member fills Responses[i].Item, so the replay has a body to
        // carry over rather than the empty one a write leaves.
        let read = transaction(
            &["SELECT * FROM \"Music\" WHERE artist = 'a' AND song = 's1'"],
            Some("read-token"),
        );
        let first = run_with(&backend, &engine, "ExecuteTransaction", &read).unwrap();
        let replay = run_with(&backend, &engine, "ExecuteTransaction", &read).unwrap();

        let first: serde_json::Value = serde_json::from_str(&first).unwrap();
        let replay: serde_json::Value = serde_json::from_str(&replay).unwrap();
        assert_eq!(first["Responses"][0]["Item"]["plays"]["N"], "5");
        assert_eq!(first["Responses"], replay["Responses"]);
    }

    #[test]
    fn execute_transaction_frees_a_token_whose_transaction_was_cancelled() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'taken'}",
        )
        .unwrap();

        let cancelled = run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &transaction(
                &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'taken'}"],
                Some("retry-token"),
            ),
        )
        .unwrap_err();
        assert!(
            error_type(&cancelled).contains("TransactionCanceledException"),
            "{cancelled}"
        );

        // A cancelled transaction leaves its token reusable: the retry runs
        // rather than replaying the failure or reporting a mismatch.
        run_with(
            &backend,
            &engine,
            "ExecuteTransaction",
            &transaction(
                &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'fresh', 'plays': 1}"],
                Some("retry-token"),
            ),
        )
        .unwrap();
        assert_eq!(plays(&backend, "fresh"), Some(1));
    }

    #[test]
    fn http_carries_idempotency_across_requests() {
        // The conformance suite drives dispatch_http, so the caches have to
        // reach that binding too, not just the execute() one.
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        http_with(
            &backend,
            &engine,
            Some("DynamoDB_20120810.CreateTable"),
            CREATE_MUSIC,
        );

        // A statement that cannot succeed twice, so a second application shows
        // up as a cancellation rather than needing a counter to spot it.
        let once = transaction(
            &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 'once'}"],
            Some("http-token"),
        );
        for _ in 0..2 {
            let out = http_with(
                &backend,
                &engine,
                Some("DynamoDB_20120810.ExecuteTransaction"),
                &once,
            );
            assert_eq!(out.status, 200, "{}", out.body);
            assert!(!is_unsupported_fault(out.status, &out.body));
        }
    }

    #[test]
    fn execute_transaction_without_a_token_applies_every_time() {
        let backend = Storage::memory().unwrap();
        let engine = EngineState::default();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        partiql(
            &backend,
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'plays': 0}",
        )
        .unwrap();

        let bump = transaction(
            &["UPDATE \"Music\" SET plays = plays + 1 WHERE artist = 'a' AND song = 's1'"],
            None,
        );
        run_with(&backend, &engine, "ExecuteTransaction", &bump).unwrap();
        run_with(&backend, &engine, "ExecuteTransaction", &bump).unwrap();

        assert_eq!(plays(&backend, "s1"), Some(2));
    }

    #[test]
    fn execute_transaction_rejects_an_overlong_token() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        let token = "x".repeat(37);
        let err = run(
            &backend,
            "ExecuteTransaction",
            &transaction(
                &["INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}"],
                Some(&token),
            ),
        )
        .unwrap_err();
        assert!(error_type(&err).ends_with("ValidationException"), "{err}");
        assert!(message(&err).contains("clientRequestToken"), "{err}");
    }

    #[test]
    fn http_serves_partiql_and_transact_write_items() {
        let backend = Storage::memory().unwrap();
        http(
            &backend,
            Some("DynamoDB_20120810.CreateTable"),
            CREATE_MUSIC,
        );

        for (target, body) in [
            (
                "DynamoDB_20120810.ExecuteStatement",
                serde_json::json!({
                    "Statement": "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1'}"
                })
                .to_string(),
            ),
            (
                "DynamoDB_20120810.BatchExecuteStatement",
                serde_json::json!({
                    "Statements": [{
                        "Statement": "SELECT * FROM \"Music\" WHERE artist = 'a' AND song = 's1'"
                    }]
                })
                .to_string(),
            ),
        ] {
            let out = http(&backend, Some(target), &body);
            assert_eq!(out.status, 200, "{target}: {}", out.body);
            assert!(!is_unsupported_fault(out.status, &out.body));
        }

        // TransactWriteItems is served too, so a malformed one is refused as
        // DynamoDB refuses it rather than reported out of scope.
        let refused = http(&backend, Some("DynamoDB_20120810.TransactWriteItems"), "{}");
        assert_eq!(refused.status, 400, "{}", refused.body);
        assert!(!is_unsupported_fault(refused.status, &refused.body));
    }

    #[test]
    fn execute_statement_pages_a_select_through_next_token() {
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();
        for song in ["s1", "s2", "s3"] {
            partiql(
                &backend,
                &format!("INSERT INTO \"Music\" VALUE {{'artist': 'a', 'song': '{song}'}}"),
            )
            .unwrap();
        }

        let mut seen = 0;
        let mut token: Option<String> = None;
        loop {
            let mut body = serde_json::json!({
                "Statement": "SELECT * FROM \"Music\" WHERE artist = 'a'",
                "Limit": 2,
            });
            if let Some(token) = &token {
                body["NextToken"] = serde_json::json!(token);
            }
            let resp = run(&backend, "ExecuteStatement", &body.to_string()).unwrap();
            let v: serde_json::Value = serde_json::from_str(&resp).unwrap();
            seen += v["Items"].as_array().unwrap().len();
            token = v["NextToken"].as_str().map(str::to_string);
            if token.is_none() {
                break;
            }
            assert!(seen <= 3, "pagination did not terminate");
        }
        assert_eq!(seen, 3, "every row comes back exactly once");
    }

    #[test]
    fn a_partiql_rejection_is_not_mistaken_for_an_unimplemented_operation() {
        // Several PartiQL rejections sit one word away from the conformance
        // suite's unsupported-fault needles. If one ever matched, a real
        // failure would be scored as scope instead.
        let backend = Storage::memory().unwrap();
        run(&backend, "CreateTable", CREATE_MUSIC).unwrap();

        for statement in [
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'tags': [?]}",
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'meta': {'k': ?}}",
            "INSERT INTO \"Music\" VALUE {'artist': 'a', 'song': 's1', 'set': << 1, 'a' >>}",
        ] {
            let err = partiql(&backend, statement).unwrap_err();
            assert!(
                !is_unsupported_fault(400, &err),
                "would be scored as unimplemented: {err}"
            );
        }
    }

    #[test]
    fn the_engine_serves_every_known_operation_but_bulk_put() {
        let known = crate::dynamo_ops::KNOWN_OPERATIONS;
        assert_eq!((known.len(), SUPPORTED_OPS.len()), (48, 44));
        let unknown: Vec<_> = SUPPORTED_OPS
            .iter()
            .filter(|op| !known.contains(op))
            .collect();
        assert!(unknown.is_empty(), "{unknown:?}");
        let unserved: Vec<_> = known
            .iter()
            .filter(|op| !SUPPORTED_OPS.contains(op))
            .copied()
            .collect();
        assert_eq!(
            unserved,
            [
                "StartBulkPutItems",
                "DescribeBulkOperation",
                "ListBulkOperations",
                "CancelBulkOperation"
            ]
        );
    }

    #[test]
    fn supported_ops_matches_the_routing_table() {
        // `dispatch` gates on SUPPORTED_OPS before routing, so a drift between
        // the two would silently report a routed op as unsupported. Every
        // listed op must reach its handler. An empty request is enough to
        // prove that: whether it succeeds (ListTables) or fails validation
        // (everything else), what it must never be is UnsupportedOperation.
        let backend = Storage::memory().unwrap();
        for op in SUPPORTED_OPS {
            if let Err(err) = run(&backend, op, "{}") {
                assert!(
                    !err.contains(UNSUPPORTED_TYPE) && !err.contains("absent from SUPPORTED_OPS"),
                    "{op} is in SUPPORTED_OPS but did not route: {err}"
                );
            }
        }
    }
}
