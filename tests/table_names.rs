//! Table names SQLite would confuse if it stored each table under its own
//! name: names that differ only in case, Dynoxide's own tables, and names
//! starting `sqlite_`. DynamoDB was seen to accept the names that differ only
//! in case (eu-west-2, 29 November 2026); the others are valid under its
//! naming rules. Dynoxide accepts all of them: each table and index is stored
//! under a name of its own, and every read and write reaches only that table.

use dynoxide::Database;
use serde_json::{Value, json};

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// The name Dynoxide stores a table created from schema version 13 under.
fn encoded(table: &str) -> String {
    let hex: String = table.bytes().map(|b| format!("{b:02x}")).collect();
    format!("t::{hex}")
}

/// A table keyed on string `pk`, with a GSI `byG` on `g`.
fn create(db: &Database, name: &str) -> Result<(), String> {
    let req = json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "byG",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    });
    db.create_table(from(req))
        .map(|_| ())
        .map_err(|e| format!("{e:?}"))
}

fn put(db: &Database, table: &str, pk: &str, v: &str) {
    let item = json!({"pk": {"S": pk}, "g": {"S": "x"}, "v": {"S": v}});
    db.put_item(from(json!({"TableName": table, "Item": item})))
        .unwrap();
}

fn get_v(db: &Database, table: &str, pk: &str) -> Result<Option<String>, String> {
    db.get_item(from(json!({"TableName": table, "Key": {"pk": {"S": pk}}})))
        .map(|res| {
            let item = serde_json::to_value(&res).unwrap();
            item["Item"]["v"]["S"].as_str().map(str::to_string)
        })
        .map_err(|e| format!("{e:?}"))
}

/// The `v` of every item a Query on `pk` returns.
fn query_pk(db: &Database, table: &str, pk: &str) -> Vec<String> {
    let req = json!({
        "TableName": table,
        "KeyConditionExpression": "pk = :pk",
        "ExpressionAttributeValues": {":pk": {"S": pk}}
    });
    values(db.query(from(req)).unwrap().items)
}

/// The `v` of every item a Query of `byG` returns, sorted.
fn query_g(db: &Database, table: &str) -> Result<Vec<String>, String> {
    let req = json!({
        "TableName": table,
        "IndexName": "byG",
        "KeyConditionExpression": "g = :g",
        "ExpressionAttributeValues": {":g": {"S": "x"}}
    });
    db.query(from(req))
        .map(|res| values(res.items))
        .map_err(|e| format!("{e:?}"))
}

/// The `v` of every item a Scan returns, sorted.
fn scan_v(db: &Database, table: &str) -> Vec<String> {
    values(db.scan(from(json!({"TableName": table}))).unwrap().items)
}

fn values<T: serde::Serialize>(items: Option<Vec<T>>) -> Vec<String> {
    let mut out: Vec<String> = items
        .unwrap_or_default()
        .iter()
        .map(|item| {
            serde_json::to_value(item).unwrap()["v"]["S"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    out.sort();
    out
}

fn tables(db: &Database) -> Vec<String> {
    db.list_tables(from(json!({}))).unwrap().table_names
}

fn delete(db: &Database, name: &str) -> Result<(), String> {
    db.delete_table(from(json!({"TableName": name})))
        .map(|_| ())
        .map_err(|e| format!("{e:?}"))
}

fn update(db: &Database, req: Value) -> Result<(), String> {
    db.update_table(from(req))
        .map(|_| ())
        .map_err(|e| format!("{e:?}"))
}

/// The SQLite tables in the file at `path` whose names contain `part`.
fn sqlite_tables(path: &std::path::Path, part: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name")
        .unwrap();
    stmt.query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .map(Result::unwrap)
        .filter(|name| name.contains(part))
        .collect()
}

#[test]
fn users_beside_users_each_keep_their_own_items() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    put(&db, "Users", "k", "upper");
    put(&db, "users", "k", "lower");
    put(&db, "users", "k2", "lower 2");

    assert_eq!(tables(&db), ["Users", "users"]);
    assert_eq!(get_v(&db, "Users", "k").unwrap().as_deref(), Some("upper"));
    assert_eq!(get_v(&db, "users", "k").unwrap().as_deref(), Some("lower"));
    assert_eq!(get_v(&db, "Users", "k2").unwrap(), None);
    assert_eq!(query_pk(&db, "Users", "k"), ["upper"]);
    assert_eq!(query_pk(&db, "users", "k"), ["lower"]);
    assert_eq!(query_g(&db, "Users").unwrap(), ["upper"]);
    assert_eq!(query_g(&db, "users").unwrap(), ["lower", "lower 2"]);
    assert_eq!(scan_v(&db, "Users"), ["upper"]);
    assert_eq!(scan_v(&db, "users"), ["lower", "lower 2"]);

    // Deleting either leaves the other's items, and a recreated table is
    // empty.
    delete(&db, "users").unwrap();
    assert_eq!(tables(&db), ["Users"]);
    assert_eq!(scan_v(&db, "Users"), ["upper"]);
    assert_eq!(query_g(&db, "Users").unwrap(), ["upper"]);
    create(&db, "users").unwrap();
    assert!(scan_v(&db, "users").is_empty());
    assert!(query_g(&db, "users").unwrap().is_empty());
    put(&db, "users", "k", "lower again");
    delete(&db, "Users").unwrap();
    assert_eq!(scan_v(&db, "users"), ["lower again"]);
    assert_eq!(query_g(&db, "users").unwrap(), ["lower again"]);
}

#[test]
fn dynoxides_own_table_names_and_sqlite_names_work_as_any_other() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("names.db");
    let path = path.to_str().unwrap();
    let names = [
        "_tables",
        "_TABLES",
        "_config",
        "_Config",
        "_stream_records",
        "_streams",
        "sqlite_x",
        "SQLITE_X",
        "sqlite_master",
    ];
    {
        let db = Database::new(path).unwrap();
        // `Keep` has a stream, so `_stream_records` is in use throughout.
        db.create_table(from(json!({
            "TableName": "Keep",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"},
            "BillingMode": "PAY_PER_REQUEST"
        })))
        .unwrap();
        put(&db, "Keep", "k", "kept");

        for name in names {
            create(&db, name).unwrap_or_else(|e| panic!("{name}: {e}"));
            put(&db, name, "k", name);
            assert_eq!(get_v(&db, name, "k").unwrap().as_deref(), Some(name));
            assert_eq!(query_g(&db, name).unwrap(), [name]);
            assert_eq!(scan_v(&db, name), [name]);
            assert!(tables(&db).contains(&name.to_string()), "{name}");
            let described = db.describe_table(from(json!({"TableName": name}))).unwrap();
            assert_eq!(described.table.table_name, name);
            assert_eq!(described.table.item_count, Some(1), "{name}");

            put(&db, "Keep", name, "kept");
            assert_eq!(get_v(&db, "Keep", "k").unwrap().as_deref(), Some("kept"));
        }
        // Each table is still there after all the others were made.
        for name in names {
            assert_eq!(get_v(&db, name, "k").unwrap().as_deref(), Some(name));
        }
        for name in names {
            delete(&db, name).unwrap_or_else(|e| panic!("{name}: {e}"));
        }
        assert_eq!(tables(&db), ["Keep"]);
        assert_eq!(scan_v(&db, "Keep").len(), names.len() + 1);
    }
    // The metadata, the recorded version and the stream records survive.
    let db = Database::new(path).unwrap();
    assert_eq!(tables(&db), ["Keep"]);
    assert_eq!(get_v(&db, "Keep", "k").unwrap().as_deref(), Some("kept"));
    assert_eq!(stream_records(&db, "Keep").len(), names.len() + 1);
}

#[test]
fn list_tables_orders_names_by_their_bytes_and_pages_one_at_a_time() {
    let db = Database::memory().unwrap();
    let order = ["0zz", "A-b", "Users", "_xx", "a.b", "users"];
    // Created out of order, so the listing's order is its own.
    for name in ["users", "a.b", "_xx", "0zz", "Users", "A-b"] {
        create(&db, name).unwrap();
    }
    assert_eq!(tables(&db), order);

    let mut seen = Vec::new();
    let mut start: Option<String> = None;
    loop {
        let mut req = json!({"Limit": 1});
        if let Some(start) = &start {
            req["ExclusiveStartTableName"] = json!(start);
        }
        let page = db.list_tables(from(req)).unwrap();
        assert!(page.table_names.len() <= 1);
        seen.extend(page.table_names);
        match page.last_evaluated_table_name {
            Some(last) => start = Some(last),
            None => break,
        }
    }
    assert_eq!(seen, order);
}

#[test]
fn the_longest_table_and_index_names_work() {
    let table = format!("T{}", "a".repeat(254));
    let twin = table.to_uppercase();
    let index = format!("I{}", "b".repeat(254));
    let db = Database::memory().unwrap();
    for name in [&table, &twin] {
        db.create_table(from(json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": index,
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        })))
        .unwrap();
        put(&db, name, "k", name);
    }
    for name in [&table, &twin] {
        assert_eq!(
            get_v(&db, name, "k").unwrap().as_deref(),
            Some(name.as_str())
        );
        let req = json!({
            "TableName": name,
            "IndexName": index,
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": "x"}}
        });
        assert_eq!(
            values(db.query(from(req)).unwrap().items),
            std::slice::from_ref(name)
        );
    }
    delete(&db, &table).unwrap();
    assert_eq!(tables(&db), std::slice::from_ref(&twin));
    assert_eq!(
        get_v(&db, &twin, "k").unwrap().as_deref(),
        Some(twin.as_str())
    );
}

/// Fields a request might carry to name where a table or index is stored.
fn storage_fields() -> Value {
    json!({
        "PhysicalName": "_config",
        "physical_name": "_config",
        "IndexTables": {"gsi:byG": "_config"},
        "index_tables": "{\"gsi:byG\":\"_config\"}",
        "IndexTable": "_config"
    })
}

fn merge(mut into: Value, extra: &Value) -> Value {
    for (key, value) in extra.as_object().unwrap() {
        into[key] = value.clone();
    }
    into
}

#[test]
fn a_request_naming_where_a_table_is_stored_is_ignored_and_never_echoed() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fields.db");
    let path = path.to_str().unwrap();
    let extra = storage_fields();
    {
        let db = Database::new(path).unwrap();
        let gsi = merge(
            json!({
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }),
            &extra,
        );
        let req = merge(
            json!({
                "TableName": "Fields",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "g", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexes": [gsi],
                "BillingMode": "PAY_PER_REQUEST"
            }),
            &extra,
        );
        db.create_table(from(req)).unwrap();
        let create = merge(
            json!({
                "IndexName": "byH",
                "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }),
            &extra,
        );
        update(
            &db,
            merge(
                json!({
                    "TableName": "Fields",
                    "AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "S"}],
                    "GlobalSecondaryIndexUpdates": [{"Create": create}]
                }),
                &extra,
            ),
        )
        .unwrap();
        put(&db, "Fields", "k", "v");
        assert_eq!(query_g(&db, "Fields").unwrap(), ["v"]);

        let described = db
            .describe_table(from(json!({"TableName": "Fields"})))
            .unwrap();
        let described = serde_json::to_string(&described).unwrap();
        for word in ["_config", "hysical", "ndex_tables", "IndexTables", "t::"] {
            assert!(!described.contains(word), "{word} in {described}");
        }
    }
    // `_config` still holds the recorded version, so the file opens.
    let db = Database::new(path).unwrap();
    assert_eq!(get_v(&db, "Fields", "k").unwrap().as_deref(), Some("v"));
}

#[test]
fn a_stored_table_missing_an_index_entry_fails_rather_than_reading_an_old_name() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing-entry.db");
    let path = path.to_str().unwrap();
    {
        let db = Database::new(path).unwrap();
        create(&db, "Tbl").unwrap();
        put(&db, "Tbl", "k", "real");
    }
    // A table stored under an encoded name whose `byG` has lost its entry,
    // beside a table under the name a build before 1.9.0 gave that index.
    let conn = rusqlite::Connection::open(path).unwrap();
    let data: String = conn
        .query_row(
            "SELECT COALESCE(physical_name, table_name) FROM _tables WHERE table_name = 'Tbl'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS \"{encoded}\" AS SELECT * FROM \"{data}\";
         UPDATE _tables SET physical_name = '{encoded}', index_tables = '{{}}' \
         WHERE table_name = 'Tbl';
         CREATE TABLE IF NOT EXISTS \"Tbl::gsi::byG\" (gsi_pk TEXT, gsi_sk TEXT, \
         table_pk TEXT, table_sk TEXT, item_json TEXT);
         DELETE FROM \"Tbl::gsi::byG\";
         INSERT INTO \"Tbl::gsi::byG\" VALUES ('S:x', '', 'S:old', '', \
         '{{\"pk\":{{\"S\":\"old\"}},\"g\":{{\"S\":\"x\"}},\"v\":{{\"S\":\"old\"}}}}');",
        encoded = encoded("Tbl")
    ))
    .unwrap();
    drop(conn);

    let db = Database::new(path).unwrap();
    let error = query_g(&db, "Tbl").unwrap_err();
    assert!(error.contains("InternalServerError"), "{error}");
    // A write that would maintain the index fails too, and writes nothing.
    let item = json!({"pk": {"S": "k2"}, "g": {"S": "x"}, "v": {"S": "new"}});
    let error = format!(
        "{:?}",
        db.put_item(from(json!({"TableName": "Tbl", "Item": item})))
            .unwrap_err()
    );
    assert!(error.contains("InternalServerError"), "{error}");
    assert_eq!(get_v(&db, "Tbl", "k2").unwrap(), None);
    assert_eq!(get_v(&db, "Tbl", "k").unwrap().as_deref(), Some("real"));

    // The table can still be deleted. The index with no entry is left alone
    // rather than dropped under the older name, which is another table.
    delete(&db, "Tbl").unwrap();
    assert!(tables(&db).is_empty());
    drop(db);
    let path = std::path::Path::new(path);
    let data = encoded("Tbl");
    assert!(!sqlite_tables(path, &data).contains(&data));
    assert_eq!(sqlite_tables(path, "Tbl::gsi::byG"), ["Tbl::gsi::byG"]);
}

#[test]
fn an_ordinary_delete_drops_every_table_it_created() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("ordinary.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    create(&db, "Gone").unwrap();
    put(&db, "Gone", "k", "v");
    db.create_table(from(json!({
        "TableName": "Stays",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    let before = sqlite_tables(&path, "");
    delete(&db, "Gone").unwrap();
    drop(db);

    let after = sqlite_tables(&path, "");
    let dropped: Vec<_> = before.iter().filter(|t| !after.contains(t)).collect();
    // The data table, the GSI table, and nothing else.
    assert_eq!(dropped.len(), 2, "{before:?} -> {after:?}");
    assert!(after.iter().all(|t| !t.contains(&encoded("Gone"))));
    assert!(after.contains(&encoded("Stays")), "{after:?}");
}

#[test]
fn a_create_that_fails_after_listing_the_table_leaves_nothing_behind() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("leftover-index.db");
    drop(Database::new(path.to_str().unwrap()).unwrap());
    // A table already holding the name `New`'s GSI will be stored under, so
    // CreateTable lists `New` and makes its data table, then fails at the GSI.
    let gsi = format!("{}::gsi::{}", encoded("New"), "627947");
    rusqlite::Connection::open(&path)
        .unwrap()
        .execute_batch(&format!("CREATE TABLE \"{gsi}\" (x TEXT)"))
        .unwrap();

    let db = Database::new(path.to_str().unwrap()).unwrap();
    assert!(create(&db, "New").is_err());
    assert!(tables(&db).is_empty());
    // Nothing the failed create read is remembered either.
    let error = db
        .describe_table(from(json!({"TableName": "New"})))
        .unwrap_err();
    assert!(
        matches!(error, dynoxide::DynoxideError::ResourceNotFoundException(_)),
        "{error:?}"
    );
    drop(db);
    assert_eq!(sqlite_tables(&path, &encoded("New")), [gsi]);
}

fn vector(name: &str) -> Value {
    json!({
        "IndexName": name,
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    })
}

// DynamoDB accepts two indexes whose names differ only in case, GSIs and LSIs
// alike, in CreateTable and in UpdateTable, and treats them as different
// indexes: a Query naming `byg` on a table with `byG` is refused (captured
// against eu-west-2 on 29 November 2026). Vector indexes follow the GSIs.

/// A GSI or LSI on `attr` as its key attribute of `key_type`.
fn index(name: &str, keys: Value, projection: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": keys,
        "Projection": {"ProjectionType": projection}
    })
}

/// Every item a Query of `index` for `attr = value` returns, sorted by `pk`
/// and then `sk`.
fn query_index(
    db: &Database,
    table: &str,
    index: &str,
    attr: &str,
    value: &str,
) -> Result<Vec<Value>, String> {
    let req = json!({
        "TableName": table,
        "IndexName": index,
        "KeyConditionExpression": "#a = :v",
        "ExpressionAttributeNames": {"#a": attr},
        "ExpressionAttributeValues": {":v": {"S": value}}
    });
    db.query(from(req))
        .map(|res| {
            let mut items: Vec<Value> = res
                .items
                .unwrap_or_default()
                .iter()
                .map(|item| serde_json::to_value(item).unwrap())
                .collect();
            items.sort_by_key(|item| item.to_string());
            items
        })
        .map_err(|e| format!("{e:?}"))
}

fn put_item(db: &Database, table: &str, item: Value) {
    db.put_item(from(json!({"TableName": table, "Item": item})))
        .unwrap();
}

/// The items a SearchVectors of `index` returns, nearest first.
fn search(db: &Database, table: &str, index: &str) -> Result<Vec<Value>, String> {
    db.search_vectors(from(json!({
        "TableName": table,
        "IndexName": index,
        "SearchVector": [{"N": "1"}, {"N": "0"}, {"N": "0"}],
        "TopK": 10
    })))
    .map(|res| {
        serde_json::to_value(res).unwrap()["SearchResults"]
            .as_array()
            .unwrap()
            .iter()
            .map(|result| result["Item"].clone())
            .collect()
    })
    .map_err(|e| format!("{e:?}"))
}

fn vector_with(name: &str, projection: &str) -> Value {
    let mut vix = vector(name);
    vix["Projection"] = json!({"ProjectionType": projection});
    vix
}

const NO_SUCH_INDEX: &str = "The table does not have the specified index: byg";

#[test]
fn gsis_whose_names_differ_only_in_case_each_hold_their_own_entries() {
    let db = Database::memory().unwrap();
    let req = json!({
        "TableName": "Two",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "h", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [
            index("byG", json!([{"AttributeName": "g", "KeyType": "HASH"}]), "ALL"),
            index("BYG", json!([{"AttributeName": "h", "KeyType": "HASH"}]), "KEYS_ONLY")
        ],
        "BillingMode": "PAY_PER_REQUEST"
    });
    db.create_table(from(req)).unwrap();
    let item = json!({"pk": {"S": "k"}, "g": {"S": "x"}, "h": {"S": "x"}, "v": {"S": "one"}});
    put_item(&db, "Two", item.clone());

    assert_eq!(query_index(&db, "Two", "byG", "g", "x").unwrap(), [item]);
    assert_eq!(
        query_index(&db, "Two", "BYG", "h", "x").unwrap(),
        [json!({"pk": {"S": "k"}, "h": {"S": "x"}})]
    );
    let error = query_index(&db, "Two", "byg", "g", "x").unwrap_err();
    assert!(error.contains("ValidationException"), "{error}");
    assert!(error.contains(NO_SUCH_INDEX), "{error}");

    let described = db
        .describe_table(from(json!({"TableName": "Two"})))
        .unwrap();
    let mut names: Vec<String> = described
        .table
        .global_secondary_indexes
        .unwrap()
        .into_iter()
        .map(|g| g.index_name)
        .collect();
    names.sort();
    assert_eq!(names, ["BYG", "byG"]);
}

#[test]
fn lsis_whose_names_differ_only_in_case_each_hold_their_own_entries() {
    let db = Database::memory().unwrap();
    let lsi = |name: &str, attr: &str, projection: &str| {
        index(
            name,
            json!([
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": attr, "KeyType": "RANGE"}
            ]),
            projection,
        )
    };
    let req = json!({
        "TableName": "Two",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"},
            {"AttributeName": "m", "AttributeType": "S"}
        ],
        "LocalSecondaryIndexes": [lsi("byL", "l", "ALL"), lsi("BYL", "m", "KEYS_ONLY")],
        "BillingMode": "PAY_PER_REQUEST"
    });
    db.create_table(from(req)).unwrap();
    let both = json!({"pk": {"S": "p"}, "sk": {"S": "1"}, "l": {"S": "a"}, "m": {"S": "b"}, "v": {"S": "both"}});
    let l_only = json!({"pk": {"S": "p"}, "sk": {"S": "2"}, "l": {"S": "c"}, "v": {"S": "l only"}});
    put_item(&db, "Two", both.clone());
    put_item(&db, "Two", l_only.clone());

    let mut by_l = vec![both, l_only];
    by_l.sort_by_key(|item| item.to_string());
    assert_eq!(query_index(&db, "Two", "byL", "pk", "p").unwrap(), by_l);
    assert_eq!(
        query_index(&db, "Two", "BYL", "pk", "p").unwrap(),
        [json!({"pk": {"S": "p"}, "sk": {"S": "1"}, "m": {"S": "b"}})]
    );
    let error = query_index(&db, "Two", "byl", "pk", "p").unwrap_err();
    assert!(
        error.contains("The table does not have the specified index: byl"),
        "{error}"
    );
}

#[test]
fn vector_indexes_whose_names_differ_only_in_case_each_hold_their_own_entries() {
    let db = Database::memory().unwrap();
    let req = json!({
        "TableName": "Two",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "VectorIndexes": [vector_with("cos", "ALL"), vector_with("COS", "KEYS_ONLY")],
        "BillingMode": "PAY_PER_REQUEST"
    });
    db.create_table(from(req)).unwrap();
    put_item(
        &db,
        "Two",
        json!({
            "pk": {"S": "k"},
            "v": {"S": "one"},
            "embedding": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
        }),
    );

    assert_eq!(
        search(&db, "Two", "cos").unwrap(),
        [json!({"pk": {"S": "k"}, "v": {"S": "one"}})]
    );
    assert_eq!(
        search(&db, "Two", "COS").unwrap(),
        [json!({"pk": {"S": "k"}})]
    );
    let error = search(&db, "Two", "Cos").unwrap_err();
    assert!(
        error.contains("The table does not have the specified index: Cos"),
        "{error}"
    );
}

#[test]
fn adding_a_gsi_whose_name_differs_only_in_case_keeps_both() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    put(&db, "Users", "k", "real");

    update(
        &db,
        json!({
            "TableName": "Users",
            "AttributeDefinitions": [{"AttributeName": "v", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": index(
                "BYG",
                json!([{"AttributeName": "v", "KeyType": "HASH"}]),
                "KEYS_ONLY"
            )}]
        }),
    )
    .unwrap();
    assert_eq!(query_g(&db, "Users").unwrap(), ["real"]);
    assert_eq!(
        query_index(&db, "Users", "BYG", "v", "real").unwrap(),
        [json!({"pk": {"S": "k"}, "v": {"S": "real"}})]
    );
    put(&db, "Users", "k2", "later");
    assert_eq!(query_g(&db, "Users").unwrap(), ["later", "real"]);
    assert_eq!(
        query_index(&db, "Users", "BYG", "v", "later")
            .unwrap()
            .len(),
        1
    );
    let error = query_index(&db, "Users", "byg", "g", "x").unwrap_err();
    assert!(error.contains(NO_SUCH_INDEX), "{error}");

    // Deleting either leaves the other.
    update(
        &db,
        json!({
            "TableName": "Users",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "byG"}}]
        }),
    )
    .unwrap();
    assert_eq!(
        query_index(&db, "Users", "BYG", "v", "real").unwrap().len(),
        1
    );
    assert!(query_g(&db, "Users").is_err());
}

#[test]
fn adding_a_vector_index_whose_name_differs_only_in_case_keeps_both() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vector-case.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    let req = json!({
        "TableName": "Vec",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "VectorIndexes": [vector("cos")],
        "BillingMode": "PAY_PER_REQUEST"
    });
    db.create_table(from(req)).unwrap();
    let item = json!({
        "pk": {"S": "k"},
        "embedding": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}
    });
    put_item(&db, "Vec", item);
    update(
        &db,
        json!({"TableName": "Vec", "VectorIndexUpdates": [{"Create": vector("COS")}]}),
    )
    .unwrap();
    assert_eq!(
        search(&db, "Vec", "cos").unwrap(),
        [json!({"pk": {"S": "k"}})]
    );
    drop(db);
    assert_eq!(
        sqlite_tables(&path, &encoded("Vec")).len(),
        3,
        "the data table and two indexes"
    );
}

/// Two GSI creates in one UpdateTable call get the same answer whether their
/// names differ only in case or altogether.
#[test]
fn two_gsi_creates_in_one_call_are_answered_alike_whatever_the_case() {
    let gsi = |name: &str| {
        json!({"Create": index(
            name,
            json!([{"AttributeName": "g", "KeyType": "HASH"}]),
            "ALL"
        )})
    };
    let run = |second: &str| {
        let db = Database::memory().unwrap();
        db.create_table(from(json!({
            "TableName": "Users",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        })))
        .unwrap();
        put(&db, "Users", "k", "real");
        let result = update(
            &db,
            json!({
                "TableName": "Users",
                "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
                "GlobalSecondaryIndexUpdates": [gsi("byG"), gsi(second)]
            }),
        );
        let entries = query_index(&db, "Users", second, "g", "x")
            .map(|items| items.len())
            .map_err(|e| e.replace(second, "<second>"));
        (result.map_err(|e| e.replace(second, "<second>")), entries)
    };
    let (distinct, distinct_entries) = run("byH");
    let (case_only, case_only_entries) = run("BYG");
    assert_eq!(case_only, distinct);
    assert_eq!(case_only_entries, distinct_entries);
}

// --- Streams, TTL, tags, import and PartiQL on a case-only pair -----------

/// The `v` of the new image of every stream record of `table`, sorted.
fn stream_records(db: &Database, table: &str) -> Vec<String> {
    let streams = db.list_streams(from(json!({"TableName": table}))).unwrap();
    assert_eq!(streams.streams.len(), 1, "{table}");
    let arn = streams.streams[0].stream_arn.clone();
    let shards = db
        .describe_stream(from(json!({"StreamArn": arn})))
        .unwrap()
        .stream_description
        .shards;
    let iterator = db
        .get_shard_iterator(from(json!({
            "StreamArn": arn,
            "ShardId": shards[0].shard_id,
            "ShardIteratorType": "TRIM_HORIZON"
        })))
        .unwrap()
        .shard_iterator
        .unwrap();
    let records = db
        .get_records(from(json!({"ShardIterator": iterator})))
        .unwrap();
    let mut out: Vec<String> = records
        .records
        .iter()
        .map(|r| {
            serde_json::to_value(r).unwrap()["dynamodb"]["NewImage"]["v"]["S"]
                .as_str()
                .unwrap()
                .to_string()
        })
        .collect();
    out.sort();
    out
}

#[test]
fn streams_reach_the_right_table_of_a_case_only_pair() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    for table in ["Users", "users"] {
        update(
            &db,
            json!({
                "TableName": table,
                "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
            }),
        )
        .unwrap();
    }
    put(&db, "Users", "k", "upper");
    put(&db, "users", "k", "lower");
    put(&db, "users", "k2", "lower 2");
    assert_eq!(stream_records(&db, "Users"), ["upper"]);
    assert_eq!(stream_records(&db, "users"), ["lower", "lower 2"]);
}

#[test]
fn ttl_reaches_the_right_table_of_a_case_only_pair() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    db.update_time_to_live(from(json!({
        "TableName": "users",
        "TimeToLiveSpecification": {"AttributeName": "ttl", "Enabled": true}
    })))
    .unwrap();
    for table in ["Users", "users"] {
        let item = json!({
            "pk": {"S": "old"}, "g": {"S": "x"}, "v": {"S": table}, "ttl": {"N": "1000"}
        });
        db.put_item(from(json!({"TableName": table, "Item": item})))
            .unwrap();
        put(&db, table, "k", table);
    }
    let described = db
        .describe_time_to_live(from(json!({"TableName": "Users"})))
        .unwrap();
    let described = serde_json::to_value(described).unwrap();
    assert_eq!(
        described["TimeToLiveDescription"]["TimeToLiveStatus"],
        "DISABLED"
    );

    assert_eq!(db.sweep_ttl().unwrap(), 1);
    assert_eq!(scan_v(&db, "users"), ["users"]);
    assert_eq!(scan_v(&db, "Users"), ["Users", "Users"]);
    assert_eq!(query_g(&db, "users").unwrap(), ["users"]);
}

#[test]
fn tags_reach_the_right_table_of_a_case_only_pair() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    let arn = |name: &str| format!("arn:aws:dynamodb:dynoxide:000000000000:table/{name}");
    for table in ["Users", "users"] {
        db.tag_resource(from(json!({
            "ResourceArn": arn(table),
            "Tags": [{"Key": "name", "Value": table}]
        })))
        .unwrap();
    }
    for table in ["Users", "users"] {
        let tags = db
            .list_tags_of_resource(from(json!({"ResourceArn": arn(table)})))
            .unwrap();
        let tags = serde_json::to_value(tags).unwrap();
        assert_eq!(tags["Tags"], json!([{"Key": "name", "Value": table}]));
    }
}

#[test]
fn import_reaches_the_right_table_of_a_case_only_pair() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    put(&db, "Users", "k", "upper");
    let items = vec![
        dynoxide::item! {"pk" => "k", "g" => "x", "v" => "lower"},
        dynoxide::item! {"pk" => "k2", "g" => "x", "v" => "lower 2"},
    ];
    let options = dynoxide::ImportOptions {
        set_cached_at: true,
        ..Default::default()
    };
    db.import_items("users", items, options).unwrap();

    assert_eq!(scan_v(&db, "Users"), ["upper"]);
    assert_eq!(scan_v(&db, "users"), ["lower", "lower 2"]);
    assert_eq!(query_g(&db, "users").unwrap(), ["lower", "lower 2"]);
    assert_eq!(db.get_lru_items("users", 10).unwrap().len(), 2);
    assert!(db.get_lru_items("Users", 10).unwrap().is_empty());
    let stats = db.table_stats().unwrap();
    let count = |name: &str| {
        stats
            .iter()
            .find(|s| s.table_name == name)
            .unwrap()
            .item_count
    };
    assert_eq!((count("Users"), count("users")), (1, 2));
}

#[test]
fn partiql_reaches_the_right_table_of_a_case_only_pair() {
    let db = Database::memory().unwrap();
    create(&db, "Users").unwrap();
    create(&db, "users").unwrap();
    let run = |statement: &str| -> Vec<String> {
        let response = db
            .execute_statement(from(json!({"Statement": statement})))
            .unwrap();
        values(response.items)
    };
    run(r#"INSERT INTO "Users" VALUE {'pk': 'k', 'g': 'x', 'v': 'upper'}"#);
    run(r#"INSERT INTO "users" VALUE {'pk': 'k', 'g': 'x', 'v': 'lower'}"#);
    assert_eq!(run(r#"SELECT * FROM "Users""#), ["upper"]);
    assert_eq!(run(r#"SELECT * FROM "users""#), ["lower"]);
    assert_eq!(run(r#"SELECT * FROM "users" WHERE pk = 'k'"#), ["lower"]);
    assert_eq!(
        run(r#"SELECT * FROM "Users"."byG" WHERE g = 'x'"#),
        ["upper"]
    );
    run(r#"UPDATE "users" SET v = 'changed' WHERE pk = 'k'"#);
    run(r#"DELETE FROM "Users" WHERE pk = 'k'"#);
    assert!(run(r#"SELECT * FROM "Users""#).is_empty());
    assert_eq!(
        run(r#"SELECT * FROM "users"."byG" WHERE g = 'x'"#),
        ["changed"]
    );
}
