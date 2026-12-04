//! Browser smoke-test entry point for the wasm-sqlite backend.
//!
//! Gated behind the `wasm-harness` feature so this scaffolding stays out of the
//! production `wasm-sqlite` build. [`smoke_test`] runs a create/put/get
//! round-trip against [`WasmDatabase`](crate::WasmDatabase) (SQLite + OPFS)
//! and returns a JSON summary, letting a browser page confirm the bridge and
//! the async boundary work end to end without any JS-facing API.

use std::collections::HashMap;

use wasm_bindgen::prelude::*;

use crate::WasmDatabase;
use crate::actions;
use crate::storage::{CreateTableMetadata, QueryParams, ScanParams};
use crate::storage_backend::{DataTable, IndexKind, IndexTable, StorageBackend, WasmBridgeBackend};
use crate::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};

/// Run a CRUD round-trip against a fresh SQLite database and resolve with a
/// JSON summary string. Rejects with the error message on failure.
#[wasm_bindgen]
pub async fn smoke_test() -> Result<JsValue, JsValue> {
    run()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e.to_string()))
}

async fn run() -> crate::Result<String> {
    let db = WasmDatabase::open("dynoxide-smoke.db").await?;

    // OPFS persists across runs, so clear any table left by a prior run.
    let _ = db
        .delete_table(actions::delete_table::DeleteTableRequest {
            table_name: "SmokeTable".to_string(),
        })
        .await;

    db.create_table(actions::create_table::CreateTableRequest {
        table_name: "SmokeTable".to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        billing_mode: Some("PAY_PER_REQUEST".into()),
        ..Default::default()
    })
    .await?;

    let mut item = HashMap::new();
    item.insert("pk".to_string(), AttributeValue::S("smoke-1".to_string()));
    item.insert(
        "msg".to_string(),
        AttributeValue::S("hello wasm".to_string()),
    );
    db.put_item(actions::put_item::PutItemRequest {
        table_name: "SmokeTable".to_string(),
        item,
        ..Default::default()
    })
    .await?;

    let mut key = HashMap::new();
    key.insert("pk".to_string(), AttributeValue::S("smoke-1".to_string()));
    let got = db
        .get_item(actions::get_item::GetItemRequest {
            table_name: "SmokeTable".to_string(),
            key,
            ..Default::default()
        })
        .await?;

    let fetched = got
        .item
        .as_ref()
        .and_then(|m| m.get("msg"))
        .and_then(|v| match v {
            AttributeValue::S(s) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("<missing>");

    let tables = db
        .list_tables(actions::list_tables::ListTablesRequest::default())
        .await?;

    Ok(format!(
        "{{\"created\":true,\"put\":true,\"got_msg\":\"{}\",\"table_count\":{}}}",
        fetched,
        tables.table_names.len()
    ))
}

/// Backend-level index/scan round-trip: exercises GSI write, query, and
/// parallel scan (whose segments are ranges of each row's stored partition
/// key digest) directly through
/// [`WasmBridgeBackend`] on a separate OPFS database. The two scan segments
/// must together cover every GSI row exactly once.
#[wasm_bindgen]
pub async fn index_scan_test() -> Result<JsValue, JsValue> {
    run_index()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn run_index() -> std::result::Result<String, String> {
    let be = WasmBridgeBackend::open("dynoxide-index.db")
        .await
        .map_err(|e| e.to_string())?;

    // OPFS persists across runs, so drop anything left by a prior run.
    if let Ok(Some(old)) = be.get_table_metadata("IdxT").await {
        if let Ok(gsi) = old.index_table(IndexKind::Gsi, "gsi1") {
            let _ = be.drop_gsi_table(&gsi).await;
        }
        let _ = be.drop_data_table(old.data_table()).await;
    }
    let _ = be.delete_table_metadata("IdxT").await;

    be.insert_table_metadata(&CreateTableMetadata {
        table_name: "IdxT",
        key_schema: "[]",
        attribute_definitions: "[]",
        created_at: 0,
        ..Default::default()
    })
    .await
    .map_err(|e| e.to_string())?;
    let meta = be
        .get_table_metadata("IdxT")
        .await
        .map_err(|e| e.to_string())?
        .ok_or("IdxT was not recorded")?;
    let data = meta.data_table();
    let gsi = meta
        .index_table(IndexKind::Gsi, "gsi1")
        .map_err(|e| e.to_string())?;
    be.create_data_table(data)
        .await
        .map_err(|e| e.to_string())?;

    let keys = [("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")];
    for (pk, sk) in keys {
        be.put_item(data, pk, sk, &format!("{{\"pk\":\"{pk}\"}}"), 10)
            .await
            .map_err(|e| e.to_string())?;
    }

    let base_scan = be
        .scan_items(data, &ScanParams::default())
        .await
        .map_err(|e| e.to_string())?;

    be.create_gsi_table(&gsi).await.map_err(|e| e.to_string())?;
    for (pk, sk) in keys {
        // These raw keys aren't key strings, so every row gets the same tie
        // digest and the rows stay in base key order.
        be.insert_gsi_item(
            &gsi,
            "G",
            sk,
            &crate::storage::index_tie_hash(&[pk, sk]),
            pk,
            sk,
            &format!("{{\"pk\":\"{pk}\"}}"),
            &crate::storage::index_partition_hash(&["G"]),
        )
        .await
        .map_err(|e| e.to_string())?;
    }

    let gsi_query = be
        .query_gsi_items(
            &gsi,
            "G",
            &QueryParams {
                forward: true,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;

    // A two-segment parallel scan, each a range of the stored digests; the
    // union covers all rows.
    let seg0 = be
        .scan_gsi_items(
            &gsi,
            &ScanParams {
                segment: Some(0),
                total_segments: Some(2),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;
    let seg1 = be
        .scan_gsi_items(
            &gsi,
            &ScanParams {
                segment: Some(1),
                total_segments: Some(2),
                ..Default::default()
            },
        )
        .await
        .map_err(|e| e.to_string())?;

    // The table and the GSI each got the index a scan reads them by, which
    // their creation sends over the bridge beside the table itself.
    let names = be.schema_object_names().await.map_err(|e| e.to_string())?;
    let scan_order_indexes = [data.name(), gsi.name()]
        .iter()
        .filter(|table| names.contains(&format!("{table}::scan_order")))
        .count();

    Ok(format!(
        "{{\"base_scan\":{},\"gsi_query\":{},\"seg0\":{},\"seg1\":{},\"seg_union\":{},\"scan_order_indexes\":{}}}",
        base_scan.len(),
        gsi_query.len(),
        seg0.len(),
        seg1.len(),
        seg0.len() + seg1.len(),
        scan_order_indexes
    ))
}

/// Error-envelope fidelity: a client-facing error raised by the shared action
/// handlers must surface the same AWS envelope on the wasm backend as on
/// native. Returns the `__type` and HTTP status of a GetItem against a missing
/// table (expected: ResourceNotFoundException, 400).
#[wasm_bindgen]
pub async fn error_fidelity_test() -> Result<JsValue, JsValue> {
    run_errors()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn run_errors() -> std::result::Result<String, String> {
    let db = WasmDatabase::open("dynoxide-smoke.db")
        .await
        .map_err(|e| e.to_string())?;

    let mut key = HashMap::new();
    key.insert("pk".to_string(), AttributeValue::S("x".to_string()));
    let missing = db
        .get_item(actions::get_item::GetItemRequest {
            table_name: "NoSuchTable".to_string(),
            key,
            ..Default::default()
        })
        .await;

    let (etype, status) = match missing {
        Ok(_) => ("<no error>".to_string(), 0),
        Err(e) => (e.error_type().to_string(), e.status_code()),
    };

    Ok(format!(
        "{{\"missing_table_type\":\"{etype}\",\"missing_table_status\":{status}}}"
    ))
}

/// Leave behind the database an earlier build wrote for a table with a
/// multi-attribute GSI, for the browser spec to reopen through the engine.
///
/// Before schema version 10 such an index was keyed on the first attribute of
/// each kind, so the item missing `b` was indexed and the rows tied on `a`. The
/// rows are written that way here, and the version is put back to 9, so opening
/// the database must rebuild the index for a Query to answer correctly.
#[wasm_bindgen]
pub async fn legacy_multi_attribute_gsi_fixture() -> Result<JsValue, JsValue> {
    run_legacy_gsi()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn run_legacy_gsi() -> std::result::Result<String, String> {
    const DB: &str = "dynoxide-legacy-gsi.db";
    const TABLE: &str = "LegacyGsi";
    const INDEX: &str = "byKey";
    let be = WasmBridgeBackend::open(DB)
        .await
        .map_err(|e| e.to_string())?;
    // A file at schema version 9 stores each table and index under the name
    // builds before 1.9.0 gave it.
    let data = DataTable::pre_19(TABLE);
    let gsi = IndexTable::pre_19(TABLE, IndexKind::Gsi, INDEX);

    // OPFS persists across runs, so drop anything left by a prior run.
    let _ = be.drop_gsi_table(&gsi).await;
    let _ = be.drop_data_table(data).await;
    let _ = be.delete_table_metadata(TABLE).await;

    let gsi_definitions = serde_json::json!([{
        "IndexName": INDEX,
        "KeySchema": [
            {"AttributeName": "h", "KeyType": "HASH"},
            {"AttributeName": "a", "KeyType": "RANGE"},
            {"AttributeName": "b", "KeyType": "RANGE"}
        ],
        "Projection": {"ProjectionType": "ALL"}
    }])
    .to_string();
    be.insert_table_metadata(&CreateTableMetadata {
        table_name: TABLE,
        key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
        attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"h","AttributeType":"S"},{"AttributeName":"a","AttributeType":"S"},{"AttributeName":"b","AttributeType":"S"}]"#,
        gsi_definitions: Some(&gsi_definitions),
        created_at: 0,
        ..Default::default()
    })
    .await
    .map_err(|e| e.to_string())?;
    be.create_data_table(data)
        .await
        .map_err(|e| e.to_string())?;
    be.create_gsi_table(&gsi).await.map_err(|e| e.to_string())?;

    let mut rows = Vec::new();
    for (pk, b) in [("1", Some("2")), ("2", Some("1")), ("3", None)] {
        let mut item = serde_json::json!({"pk": {"S": pk}, "h": {"S": "x"}, "a": {"S": "m"}});
        if let Some(b) = b {
            item["b"] = serde_json::json!({"S": b});
        }
        let item_json = item.to_string();
        be.put_item(data, &format!("S:{pk}"), "", &item_json, item_json.len())
            .await
            .map_err(|e| e.to_string())?;
        // Keyed the old way: the first HASH and first RANGE attribute only.
        rows.push(crate::storage_backend::GsiItemRow {
            gsi_pk: "S:x".to_string(),
            gsi_sk: "S:m".to_string(),
            tie_hash: crate::storage::index_tie_hash(&[&format!("S:{pk}")]),
            table_pk: format!("S:{pk}"),
            table_sk: String::new(),
            item_json,
            partition_hash: crate::storage::index_partition_hash(&["S:x"]),
        });
    }
    be.insert_gsi_items(&gsi, &rows)
        .await
        .map_err(|e| e.to_string())?;
    be.record_schema_version(9)
        .await
        .map_err(|e| e.to_string())?;
    be.close().await.map_err(|e| e.to_string())?;
    Ok(format!("{{\"legacy_rows\":{}}}", rows.len()))
}

/// Leave behind the database a build before 1.9.0 wrote with a `users` that a
/// CreateTable before 1.8.1 left half made beside `Users`, for the browser
/// spec to reopen through the engine.
///
/// `_tables` has no physical name columns and the file records schema version
/// 12. `Users` and its GSI `byG` are stored under their own names and hold
/// three items. `users` has a `_tables` row and no SQLite table of its own,
/// so before the open gives it one, SQLite would resolve its name to
/// `Users`'s table.
#[wasm_bindgen]
pub async fn pre_19_names_fixture() -> Result<JsValue, JsValue> {
    run_pre_19_names()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn run_pre_19_names() -> std::result::Result<String, String> {
    const DB: &str = "dynoxide-pre-19-names.db";
    const INDEX: &str = "byG";
    let be = WasmBridgeBackend::open(DB)
        .await
        .map_err(|e| e.to_string())?;
    let err = |e: crate::storage_backend::BackendError| e.to_string();

    // OPFS persists across runs, and a run's reopen gives `users` encoded
    // names, so drop the tables of both naming styles and both rows.
    for table in ["Users", "users"] {
        let _ = be
            .drop_gsi_table(&IndexTable::pre_19(table, IndexKind::Gsi, INDEX))
            .await;
        let _ = be.drop_data_table(DataTable::pre_19(table)).await;
        let encoded = crate::storage_backend::sql_builders::encoded_table_name(table);
        let encoded_gsi =
            crate::storage_backend::sql_builders::encoded_index_name(table, IndexKind::Gsi, INDEX);
        for name in [encoded_gsi, encoded] {
            be.exec(&format!("DROP TABLE IF EXISTS \"{name}\""), Vec::new())
                .await
                .map_err(err)?;
        }
        let _ = be.delete_table_metadata(table).await;
    }

    let gsi_definitions = serde_json::json!([{
        "IndexName": INDEX,
        "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    }])
    .to_string();
    for table in ["Users", "users"] {
        be.insert_table_metadata(&CreateTableMetadata {
            table_name: table,
            key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
            attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}]"#,
            gsi_definitions: Some(&gsi_definitions),
            created_at: 0,
            ..Default::default()
        })
        .await
        .map_err(err)?;
    }
    let data = DataTable::pre_19("Users");
    let gsi = IndexTable::pre_19("Users", IndexKind::Gsi, INDEX);
    be.create_data_table(data).await.map_err(err)?;
    be.create_gsi_table(&gsi).await.map_err(err)?;
    let mut rows = Vec::new();
    for pk in ["k0", "k1", "k2"] {
        let item = serde_json::json!({"pk": {"S": pk}, "g": {"S": "x"}, "v": {"S": format!("Users {pk}")}});
        let item_json = item.to_string();
        be.put_item(data, &format!("S:{pk}"), "", &item_json, item_json.len())
            .await
            .map_err(err)?;
        rows.push(crate::storage_backend::GsiItemRow {
            gsi_pk: "S:x".to_string(),
            gsi_sk: String::new(),
            tie_hash: String::new(),
            table_pk: format!("S:{pk}"),
            table_sk: String::new(),
            item_json,
            partition_hash: String::new(),
        });
    }
    be.insert_gsi_items(&gsi, &rows).await.map_err(err)?;
    be.index_table_before_tie_order(&gsi, IndexKind::Gsi)
        .await
        .map_err(err)?;

    // Back to the shape schema version 12 left: no physical name columns.
    for column in ["physical_name", "index_tables"] {
        be.exec(
            &format!("ALTER TABLE _tables DROP COLUMN {column}"),
            Vec::new(),
        )
        .await
        .map_err(err)?;
    }
    be.record_schema_version(12).await.map_err(err)?;
    be.close().await.map_err(err)?;
    Ok(format!("{{\"items\":{}}}", rows.len()))
}

/// Leave `Gone` listed in `dynoxide-missing-table.db` under an encoded name,
/// without the SQLite table that name points to, as a DeleteTable another
/// tab ran part way through could. A request for it should be answered as
/// for a table that isn't there, without naming the SQLite table.
#[wasm_bindgen]
pub async fn missing_table_fixture() -> Result<JsValue, JsValue> {
    run_missing_table()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn run_missing_table() -> std::result::Result<String, String> {
    const TABLE: &str = "Gone";
    let be = WasmBridgeBackend::open("dynoxide-missing-table.db")
        .await
        .map_err(|e| e.to_string())?;
    let err = |e: crate::storage_backend::BackendError| e.to_string();
    let encoded = crate::storage_backend::sql_builders::encoded_table_name(TABLE);
    be.exec(&format!("DROP TABLE IF EXISTS \"{encoded}\""), Vec::new())
        .await
        .map_err(err)?;
    let _ = be.delete_table_metadata(TABLE).await;
    be.insert_table_metadata(&CreateTableMetadata {
        table_name: TABLE,
        key_schema: r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#,
        attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
        created_at: 0,
        ..Default::default()
    })
    .await
    .map_err(err)?;
    be.set_physical_names(TABLE, Some(&encoded), None)
        .await
        .map_err(err)?;
    be.close().await.map_err(err)?;
    Ok(format!("{{\"physicalName\":\"{encoded}\"}}"))
}

/// Leave behind a database whose index tables an earlier build made, for the
/// browser spec to reopen through the engine.
///
/// The table, its local and its global index and their rows are written by
/// this build. The two index tables are then put back the way a build before
/// the tie digest made them, with no column for it, the items keep the first 6
/// characters of their key digest, as such a build stored it, and the version
/// is put back to the one before the tie digest. Each table holds more rows
/// than the open reads at a time, so opening the database copies both index
/// tables, and writes the items' digests, over several pages.
#[wasm_bindgen]
pub async fn legacy_index_tie_order_fixture() -> Result<JsValue, JsValue> {
    run_legacy_tie_order()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

const LEGACY_TIES_DB: &str = "dynoxide-legacy-tie.db";
const LEGACY_TIES_TABLE: &str = "LegacyTies";
/// Rows sharing one key in each index besides the six recorded ones.
const LEGACY_TIES_FILL: usize = 1_100;

/// The table sort key of the `i`th of those rows.
fn legacy_ties_fill_key(i: usize) -> String {
    format!("f{i:04}")
}

async fn run_legacy_tie_order() -> std::result::Result<String, String> {
    use crate::storage_backend::sql_builders::INDEX_TIE_HASH_COLUMN;

    let db = WasmDatabase::open(LEGACY_TIES_DB)
        .await
        .map_err(|e| e.to_string())?;
    // OPFS persists across runs, so drop anything left by a prior run.
    let _ = db
        .delete_table(actions::delete_table::DeleteTableRequest {
            table_name: LEGACY_TIES_TABLE.to_string(),
        })
        .await;
    db.create_table(
        serde_json::from_value(serde_json::json!({
            "TableName": LEGACY_TIES_TABLE,
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "l-all",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "GlobalSecondaryIndexes": [{
                "IndexName": "g-all",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "l", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .map_err(|e| e.to_string())?,
    )
    .await
    .map_err(|e| e.to_string())?;

    let mut keys: Vec<(&str, String)> = ["row-d", "row-f", "row-a", "row-c", "row-e", "row-b"]
        .iter()
        .map(|sk| ("tie", sk.to_string()))
        .collect();
    keys.extend((0..LEGACY_TIES_FILL).map(|i| ("fill", legacy_ties_fill_key(i))));
    for (pk, sk) in &keys {
        db.put_item(
            serde_json::from_value(serde_json::json!({
                "TableName": LEGACY_TIES_TABLE,
                "Item": {"pk": {"S": pk}, "sk": {"S": sk}, "l": {"S": "t"}, "g": {"S": pk}}
            }))
            .map_err(|e| e.to_string())?,
        )
        .await
        .map_err(|e| e.to_string())?;
    }
    db.close().await.map_err(|e| e.to_string())?;

    let be = WasmBridgeBackend::open(LEGACY_TIES_DB)
        .await
        .map_err(|e| e.to_string())?;
    let meta = be
        .get_table_metadata(LEGACY_TIES_TABLE)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("the fixture's table has no metadata")?;
    let mut without_digest = 0;
    for (index, kind) in [("l-all", IndexKind::Lsi), ("g-all", IndexKind::Gsi)] {
        let index_table = meta.index_table(kind, index).map_err(|e| e.to_string())?;
        be.index_table_before_tie_order(&index_table, kind)
            .await
            .map_err(|e| e.to_string())?;
        if !be
            .table_has_column(&index_table, INDEX_TIE_HASH_COLUMN)
            .await
            .map_err(|e| e.to_string())?
        {
            without_digest += 1;
        }
    }
    // The items as a build before the whole key digest stored them.
    be.key_digests_before_full(meta.data_table())
        .await
        .map_err(|e| e.to_string())?;
    let short_digests = be
        .key_digests(meta.data_table())
        .await
        .map_err(|e| e.to_string())?
        .iter()
        .filter(|(_, digest)| digest.len() == 6)
        .count();
    be.record_schema_version(crate::storage_backend::schema::BEFORE_INDEX_TIE_ORDER)
        .await
        .map_err(|e| e.to_string())?;
    be.close().await.map_err(|e| e.to_string())?;
    Ok(format!(
        "{{\"rows\":{},\"index_tables_without_digest\":{without_digest},\
         \"items_with_short_digest\":{short_digests}}}",
        keys.len()
    ))
}

/// Report what opening the database of [`legacy_index_tie_order_fixture`]
/// through the engine left: the recorded version against this build's, every
/// table and index name, the SQLite table of each index, how many rows each
/// holds and how many of the two have the digest column, and how many items
/// the table holds and how many of them hold the whole digest of their key,
/// worked out here with MD5. Also the first five of the filler rows
/// in the order the rule gives for each index, worked out here from the keys
/// with MD5 and not read from the database, for the spec to compare a Query
/// with.
#[wasm_bindgen]
pub async fn legacy_index_tie_order_check() -> Result<JsValue, JsValue> {
    check_legacy_tie_order()
        .await
        .map(|s| JsValue::from_str(&s))
        .map_err(|e| JsValue::from_str(&e))
}

async fn check_legacy_tie_order() -> std::result::Result<String, String> {
    use crate::storage_backend::sql_builders::{INDEX_TIE_HASH_COLUMN, SCHEMA_VERSION};

    let be = WasmBridgeBackend::open(LEGACY_TIES_DB)
        .await
        .map_err(|e| e.to_string())?;
    let version = be
        .recorded_schema_version()
        .await
        .map_err(|e| e.to_string())?;
    let names = be.schema_object_names().await.map_err(|e| e.to_string())?;
    let meta = be
        .get_table_metadata(LEGACY_TIES_TABLE)
        .await
        .map_err(|e| e.to_string())?
        .ok_or("the fixture's table has no metadata")?;
    let mut with_digest = 0;
    let mut counts = Vec::new();
    let mut index_tables = Vec::new();
    for (index, kind) in [("l-all", IndexKind::Lsi), ("g-all", IndexKind::Gsi)] {
        let index_table = meta.index_table(kind, index).map_err(|e| e.to_string())?;
        if be
            .table_has_column(&index_table, INDEX_TIE_HASH_COLUMN)
            .await
            .map_err(|e| e.to_string())?
        {
            with_digest += 1;
        }
        counts.push(
            be.count_index_rows(&index_table)
                .await
                .map_err(|e| e.to_string())?,
        );
        index_tables.push(index_table.name().to_string());
    }
    // Each item's key digest, against the one worked out here from its key.
    let digests = be
        .key_digests(meta.data_table())
        .await
        .map_err(|e| e.to_string())?;
    let items = digests.len();
    let items_with_full_digest = digests
        .iter()
        .filter(|(pk, digest)| {
            let key = pk.strip_prefix("S:").unwrap_or_default();
            *digest == format!("{:x}", md5::compute(format!("Outliers{key}")))
        })
        .count();
    be.close().await.map_err(|e| e.to_string())?;

    // The local index has the table's partition key in its own key, so its
    // digest covers the sort key alone; the global index has neither, so its
    // digest covers the partition key and then the sort key.
    let first_five = |prefix: &str| -> Vec<String> {
        let mut keyed: Vec<(String, String)> = (0..LEGACY_TIES_FILL)
            .map(|i| {
                let sk = legacy_ties_fill_key(i);
                let digest = format!("{:x}", md5::compute(format!("Outliers{prefix}{sk}")));
                (digest, sk)
            })
            .collect();
        keyed.sort();
        keyed.into_iter().take(5).map(|(_, sk)| sk).collect()
    };
    Ok(serde_json::json!({
        "version_is_current": version == Some(SCHEMA_VERSION),
        "names": names,
        "index_tables": index_tables,
        "index_rows": counts,
        "index_tables_with_digest": with_digest,
        "items": items,
        "items_with_full_digest": items_with_full_digest,
        "local_fill_first": first_five(""),
        "global_fill_first": first_five("fill"),
    })
    .to_string())
}
