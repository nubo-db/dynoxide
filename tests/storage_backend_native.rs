//! End-to-end coverage that exercises the [`StorageBackend`] trait through
//! the native [`Storage`] impl.
//!
//! Most of dynoxide's tests reach `Storage` via the sync `Database` wrapper.
//! These tests bypass that wrapper to call trait methods directly with `await`,
//! confirming the native impl's futures are actually drivable and that the
//! trait surface produces the same observable state as the sync surface.
//!
//! Tests use `#[tokio::test(flavor = "current_thread")]` because `Storage`
//! holds a `RefCell` and is `!Sync`; a multi-thread runtime would refuse the
//! futures unless `Storage` were Send and Sync.
//!
//! Inherent methods on `Storage` shadow the trait methods of the same name, so
//! these tests use fully-qualified `<Storage as StorageBackend>::method(...)`
//! syntax to call through the trait surface explicitly.
//!
//! [`StorageBackend`]: dynoxide::storage_backend::StorageBackend
//! [`Storage`]: dynoxide::storage::Storage

use dynoxide::storage::{
    CreateTableMetadata, QueryParams, ScanParams, Storage, TableMetadata, index_partition_hash,
    index_tie_hash,
};
use dynoxide::storage_backend::{BaseItemRow, GsiItemRow, IndexKind, StorageBackend};

fn make_metadata<'a>(table_name: &'a str, key_schema: &'a str) -> CreateTableMetadata<'a> {
    CreateTableMetadata {
        table_name,
        key_schema,
        attribute_definitions: r#"[{"AttributeName":"pk","AttributeType":"S"}]"#,
        gsi_definitions: None,
        lsi_definitions: None,
        provisioned_throughput: None,
        created_at: 0,
        sse_specification: None,
        table_class: None,
        deletion_protection_enabled: false,
        billing_mode: None,
        on_demand_throughput: None,
        vector_index_definitions: None,
    }
}

/// Record a table and create its data table, returning its metadata, which
/// names the SQLite tables it is stored in.
async fn seed_table(storage: &Storage, name: &str) -> TableMetadata {
    let key_schema = r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#;
    <Storage as StorageBackend>::insert_table_metadata(storage, &make_metadata(name, key_schema))
        .await
        .expect("insert_table_metadata via trait");
    let meta = <Storage as StorageBackend>::get_table_metadata(storage, name)
        .await
        .unwrap()
        .unwrap();
    <Storage as StorageBackend>::create_data_table(storage, meta.data_table())
        .await
        .expect("create_data_table via trait");
    meta
}

#[tokio::test(flavor = "current_thread")]
async fn put_and_get_round_trip_via_trait() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "users").await;

    let item = r#"{"pk":{"S":"alice"},"name":{"S":"Alice"}}"#;
    let prior = <Storage as StorageBackend>::put_item(
        &storage,
        table.data_table(),
        "alice",
        "",
        item,
        item.len(),
    )
    .await
    .expect("put_item via trait");
    assert!(prior.is_none(), "first put should not return a prior item");

    let fetched = <Storage as StorageBackend>::get_item(&storage, table.data_table(), "alice", "")
        .await
        .expect("get_item via trait");
    assert_eq!(fetched.as_deref(), Some(item));
}

#[tokio::test(flavor = "current_thread")]
async fn delete_via_trait_returns_old_value() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "users").await;

    let item = r#"{"pk":{"S":"bob"}}"#;
    <Storage as StorageBackend>::put_item(
        &storage,
        table.data_table(),
        "bob",
        "",
        item,
        item.len(),
    )
    .await
    .unwrap();

    let removed = <Storage as StorageBackend>::delete_item(&storage, table.data_table(), "bob", "")
        .await
        .expect("delete_item via trait");
    assert_eq!(removed.as_deref(), Some(item));

    let after = <Storage as StorageBackend>::get_item(&storage, table.data_table(), "bob", "")
        .await
        .unwrap();
    assert!(after.is_none(), "item should be gone after delete");
}

#[tokio::test(flavor = "current_thread")]
async fn transaction_roundtrip_via_trait_commits() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "users").await;

    <Storage as StorageBackend>::begin_transaction(&storage)
        .await
        .expect("begin_transaction");
    let item = r#"{"pk":{"S":"carol"}}"#;
    <Storage as StorageBackend>::put_item(
        &storage,
        table.data_table(),
        "carol",
        "",
        item,
        item.len(),
    )
    .await
    .unwrap();
    <Storage as StorageBackend>::commit(&storage)
        .await
        .expect("commit");

    let got = <Storage as StorageBackend>::get_item(&storage, table.data_table(), "carol", "")
        .await
        .unwrap();
    assert_eq!(got.as_deref(), Some(item));
}

#[tokio::test(flavor = "current_thread")]
async fn transaction_rollback_via_trait_discards_writes() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "users").await;

    <Storage as StorageBackend>::begin_transaction(&storage)
        .await
        .expect("begin_transaction");
    let item = r#"{"pk":{"S":"dave"}}"#;
    <Storage as StorageBackend>::put_item(
        &storage,
        table.data_table(),
        "dave",
        "",
        item,
        item.len(),
    )
    .await
    .unwrap();
    <Storage as StorageBackend>::rollback(&storage)
        .await
        .expect("rollback");

    let got = <Storage as StorageBackend>::get_item(&storage, table.data_table(), "dave", "")
        .await
        .unwrap();
    assert!(
        got.is_none(),
        "rolled-back put should leave no item visible"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn metadata_roundtrip_via_trait() {
    let storage = Storage::memory().expect("Storage::memory");
    let key_schema = r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#;
    <Storage as StorageBackend>::insert_table_metadata(
        &storage,
        &make_metadata("orders", key_schema),
    )
    .await
    .unwrap();

    assert!(
        <Storage as StorageBackend>::table_exists(&storage, "orders")
            .await
            .unwrap(),
        "table_exists via trait should reflect metadata insert"
    );

    let names = <Storage as StorageBackend>::list_table_names(&storage)
        .await
        .unwrap();
    assert!(names.iter().any(|n| n == "orders"));

    let meta = <Storage as StorageBackend>::get_table_metadata(&storage, "orders")
        .await
        .unwrap()
        .expect("metadata should exist after insert");
    assert_eq!(meta.table_name, "orders");
}

#[tokio::test(flavor = "current_thread")]
async fn count_items_matches_inserted_count_via_trait() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "events").await;

    for i in 0..5 {
        let pk = format!("evt-{i}");
        let item = format!(r#"{{"pk":{{"S":"{pk}"}}}}"#);
        <Storage as StorageBackend>::put_item(
            &storage,
            table.data_table(),
            &pk,
            "",
            &item,
            item.len(),
        )
        .await
        .unwrap();
    }

    let count = <Storage as StorageBackend>::count_items(&storage, table.data_table())
        .await
        .unwrap();
    assert_eq!(count, 5);
}

#[tokio::test(flavor = "current_thread")]
async fn put_base_items_bulk_insert_via_trait() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "bulk").await;

    let rows: Vec<BaseItemRow> = (0..3)
        .map(|i| {
            let pk = format!("k{i}");
            let item_json = format!(r#"{{"pk":{{"S":"{pk}"}}}}"#);
            BaseItemRow {
                pk,
                sk: String::new(),
                item_size: item_json.len(),
                item_json,
                // First row carries a cache timestamp; the rest leave it NULL.
                cached_at: if i == 0 { Some(123.0) } else { None },
            }
        })
        .collect();

    <Storage as StorageBackend>::put_base_items(&storage, table.data_table(), &rows)
        .await
        .expect("put_base_items via trait");

    // Every row is retrievable.
    for i in 0..3 {
        let got = <Storage as StorageBackend>::get_item(
            &storage,
            table.data_table(),
            &format!("k{i}"),
            "",
        )
        .await
        .unwrap();
        assert_eq!(
            got.as_deref(),
            Some(format!(r#"{{"pk":{{"S":"k{i}"}}}}"#).as_str())
        );
    }

    // cached_at is written verbatim: only the row that set it shows up in the
    // LRU view (which excludes NULL cached_at).
    let lru = <Storage as StorageBackend>::get_lru_items(&storage, table.data_table(), 10)
        .await
        .unwrap();
    assert_eq!(lru.len(), 1, "only the row with a cached_at should appear");
    assert_eq!(lru[0].0, "k0");
}

#[tokio::test(flavor = "current_thread")]
async fn insert_gsi_items_bulk_insert_via_trait() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "orders").await;
    <Storage as StorageBackend>::create_gsi_table(
        &storage,
        &table.index_table(IndexKind::Gsi, "by-status").unwrap(),
    )
    .await
    .expect("create_gsi_table via trait");

    let rows = vec![
        GsiItemRow {
            gsi_pk: "shipped".to_string(),
            gsi_sk: "o1".to_string(),
            tie_hash: index_tie_hash(&["o1"]),
            table_pk: "o1".to_string(),
            table_sk: String::new(),
            item_json: r#"{"pk":{"S":"o1"},"status":{"S":"shipped"}}"#.to_string(),
            partition_hash: index_partition_hash(&["shipped"]),
        },
        GsiItemRow {
            gsi_pk: "shipped".to_string(),
            gsi_sk: "o2".to_string(),
            tie_hash: index_tie_hash(&["o2"]),
            table_pk: "o2".to_string(),
            table_sk: String::new(),
            item_json: r#"{"pk":{"S":"o2"},"status":{"S":"shipped"}}"#.to_string(),
            partition_hash: index_partition_hash(&["shipped"]),
        },
    ];

    <Storage as StorageBackend>::insert_gsi_items(
        &storage,
        &table.index_table(IndexKind::Gsi, "by-status").unwrap(),
        &rows,
    )
    .await
    .expect("insert_gsi_items via trait");

    let found = <Storage as StorageBackend>::query_gsi_items(
        &storage,
        &table.index_table(IndexKind::Gsi, "by-status").unwrap(),
        "shipped",
        &QueryParams::default(),
    )
    .await
    .expect("query_gsi_items via trait");
    assert_eq!(
        found.len(),
        2,
        "both bulk-inserted GSI rows should be queryable"
    );
}

#[tokio::test(flavor = "current_thread")]
async fn put_base_items_to_missing_table_is_resource_not_found() {
    let storage = Storage::memory().expect("Storage::memory");
    // A table recorded in `_tables` whose data table isn't there.
    let key_schema = r#"[{"AttributeName":"pk","KeyType":"HASH"}]"#;
    <Storage as StorageBackend>::insert_table_metadata(
        &storage,
        &make_metadata("missing", key_schema),
    )
    .await
    .unwrap();
    let table = <Storage as StorageBackend>::get_table_metadata(&storage, "missing")
        .await
        .unwrap()
        .unwrap();
    let rows = vec![BaseItemRow {
        pk: "x".to_string(),
        sk: String::new(),
        item_json: r#"{"pk":{"S":"x"}}"#.to_string(),
        item_size: 1,
        cached_at: None,
    }];

    let err = <Storage as StorageBackend>::put_base_items(&storage, table.data_table(), &rows)
        .await
        .expect_err("bulk insert into a missing table must fail");

    // A data table that isn't there is one deleted since its metadata was
    // read, so the request reads as one naming a table that doesn't exist.
    assert!(
        matches!(
            err,
            dynoxide::storage_backend::BackendError::MissingTable(_)
        ),
        "{err:?}"
    );
    let dyno: dynoxide::DynoxideError = err.into();
    assert_eq!(dyno.status_code(), 400);
    assert!(matches!(
        dyno,
        dynoxide::DynoxideError::ResourceNotFoundException(_)
    ));
}

#[tokio::test(flavor = "current_thread")]
async fn clock_via_trait_returns_wall_clock() {
    let storage = Storage::memory().expect("Storage::memory");
    let now = <Storage as StorageBackend>::clock(&storage).now_unix_secs();
    assert!(now > 0, "system clock should report a positive epoch");
}

/// An index read that resumes after a base key needs that key's tie digest:
/// the rows sharing an index key are ordered by it, and without it the read
/// could only resume past the whole group. Params filled the way a caller
/// written before the digest existed fills them are refused by all four index
/// reads, and the same cursor with the digest reads on.
#[tokio::test(flavor = "current_thread")]
async fn an_index_cursor_naming_a_base_key_without_its_digest_is_refused() {
    let storage = Storage::memory().expect("Storage::memory");
    let table = seed_table(&storage, "orders").await;
    let gsi = table.index_table(IndexKind::Gsi, "by-status").unwrap();
    let lsi = table.index_table(IndexKind::Lsi, "by-date").unwrap();
    <Storage as StorageBackend>::create_gsi_table(&storage, &gsi)
        .await
        .expect("create_gsi_table via trait");
    <Storage as StorageBackend>::create_lsi_table(&storage, &lsi)
        .await
        .expect("create_lsi_table via trait");
    let rows: Vec<GsiItemRow> = ["S:o1", "S:o2", "S:o3"]
        .iter()
        .map(|pk| GsiItemRow {
            gsi_pk: "shipped".to_string(),
            gsi_sk: "s".to_string(),
            tie_hash: index_tie_hash(&[pk]),
            table_pk: pk.to_string(),
            table_sk: String::new(),
            item_json: format!(r#"{{"pk":{{"S":"{pk}"}}}}"#),
            partition_hash: index_partition_hash(&["shipped"]),
        })
        .collect();
    <Storage as StorageBackend>::insert_gsi_items(&storage, &gsi, &rows)
        .await
        .expect("insert_gsi_items via trait");

    let query = QueryParams {
        forward: true,
        exclusive_start_sk: Some("s"),
        exclusive_start_base_pk: Some("S:o1"),
        exclusive_start_base_sk: Some(""),
        ..Default::default()
    };
    let scan = ScanParams {
        exclusive_start_pk: Some("shipped"),
        exclusive_start_sk: Some("s"),
        exclusive_start_base_pk: Some("S:o1"),
        exclusive_start_base_sk: Some(""),
        ..Default::default()
    };
    let refusals = [
        (
            "query_gsi_items",
            <Storage as StorageBackend>::query_gsi_items(&storage, &gsi, "shipped", &query).await,
        ),
        (
            "scan_gsi_items",
            <Storage as StorageBackend>::scan_gsi_items(&storage, &gsi, &scan).await,
        ),
        (
            "query_lsi_items",
            <Storage as StorageBackend>::query_lsi_items(&storage, &lsi, "S:o1", &query).await,
        ),
        (
            "scan_lsi_items",
            <Storage as StorageBackend>::scan_lsi_items(&storage, &lsi, &scan).await,
        ),
    ];
    for (read, result) in refusals {
        let text = match result {
            Ok(rows) => panic!("{read} read {} rows", rows.len()),
            Err(error) => error.to_string(),
        };
        assert!(text.contains("exclusive_start_tie_hash"), "{read}: {text}");
    }

    // The same cursor with its digest resumes inside the group: the rows
    // whose digest is after that of `o1`, and not none of them.
    let digest = index_tie_hash(&["S:o1"]);
    let after = <Storage as StorageBackend>::query_gsi_items(
        &storage,
        &gsi,
        "shipped",
        &QueryParams {
            forward: true,
            exclusive_start_sk: Some("s"),
            exclusive_start_tie_hash: Some(&digest),
            exclusive_start_base_pk: Some("S:o1"),
            exclusive_start_base_sk: Some(""),
            ..Default::default()
        },
    )
    .await
    .expect("a cursor with its digest");
    let digests: Vec<String> = ["S:o1", "S:o2", "S:o3"]
        .iter()
        .map(|pk| index_tie_hash(&[pk]))
        .collect();
    let mut expected: Vec<(&String, &str)> = digests
        .iter()
        .zip(["S:o1", "S:o2", "S:o3"])
        .filter(|(d, _)| **d > digest)
        .collect();
    expected.sort();
    let read: Vec<String> = after.iter().map(|row| row.2.clone()).collect();
    let expected: Vec<String> = expected
        .iter()
        .map(|(_, pk)| format!(r#"{{"pk":{{"S":"{pk}"}}}}"#))
        .collect();
    assert_eq!(read, expected);
    // With `o1` first of the three, the old cursor would have returned
    // nothing here while two rows remain; make sure the group is one where
    // the difference shows.
    assert!(
        digests.iter().any(|d| *d > digest),
        "o1 is last by digest, so nothing follows it either way"
    );
}

/// `Storage::set_tags` refuses a merge past 50 tags in the words TagResource
/// uses, and leaves the tags as they were. TagResource counts before it
/// calls here, so only a caller using `Storage` directly reaches this.
#[tokio::test(flavor = "current_thread")]
async fn set_tags_past_fifty_is_refused_as_tag_resource_refuses_it() {
    use dynoxide::types::Tag;

    let storage = Storage::memory().expect("Storage::memory");
    seed_table(&storage, "Tagged").await;
    let tags = |range: std::ops::Range<usize>| -> Vec<Tag> {
        range
            .map(|i| Tag {
                key: format!("k{i}"),
                value: "v".to_string(),
            })
            .collect()
    };
    storage.set_tags("Tagged", &tags(0..50)).unwrap();

    let err = storage.set_tags("Tagged", &tags(50..51)).unwrap_err();
    assert!(
        matches!(
            &err,
            dynoxide::DynoxideError::ValidationException(message)
                if message == "Number of Tags exceed the current limit for the provided ResourceArn"
        ),
        "{err:?}"
    );
    assert_eq!(storage.get_tags("Tagged").unwrap().len(), 50);
}
