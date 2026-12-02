//! Every way of writing an item stores the digests a Scan orders it by: the
//! base row's `hash_prefix`, and each GSI and LSI row's `partition_hash`, all
//! `MD5("Outliers" + key bytes)` of the partition key the row is read by, as
//! 32 lowercase hex characters.

use dynoxide::{Database, ImportOptions};
use serde_json::{Value, json};

const TABLE: &str = "Digests";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// The digest worked out here from the key's own bytes, independently of
/// Dynoxide's.
fn model(key: &str) -> String {
    let mut context = md5::Context::new();
    context.consume(b"Outliers");
    context.consume(key.as_bytes());
    format!("{:x}", context.compute())
}

fn create(db: &Database, name: &str) {
    db.create_table(request(json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "by-l",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }]
    })))
    .unwrap();
}

fn item(pk: &str, sk: &str) -> Value {
    json!({
        "pk": {"S": pk}, "sk": {"S": sk},
        "g": {"S": format!("g-{pk}")}, "l": {"S": format!("l-{sk}")},
        "h": {"S": format!("h-{pk}-{sk}")}
    })
}

/// Write items through every path that writes one.
fn write_every_way(db: &Database) {
    db.put_item(request(
        json!({"TableName": TABLE, "Item": item("put", "1")}),
    ))
    .unwrap();
    db.update_item(request(json!({
        "TableName": TABLE,
        "Key": {"pk": {"S": "update"}, "sk": {"S": "1"}},
        "UpdateExpression": "SET g = :g, l = :l, h = :h",
        "ExpressionAttributeValues": {
            ":g": {"S": "g-update"}, ":l": {"S": "l-1"}, ":h": {"S": "h-update"}
        }
    })))
    .unwrap();
    // An update that moves the item's GSI entry to another partition.
    db.update_item(request(json!({
        "TableName": TABLE,
        "Key": {"pk": {"S": "put"}, "sk": {"S": "1"}},
        "UpdateExpression": "SET g = :g",
        "ExpressionAttributeValues": {":g": {"S": "g-moved"}}
    })))
    .unwrap();
    db.put_item(request(
        json!({"TableName": TABLE, "Item": item("again", "1")}),
    ))
    .unwrap();
    db.delete_item(request(json!({
        "TableName": TABLE, "Key": {"pk": {"S": "again"}, "sk": {"S": "1"}}
    })))
    .unwrap();
    db.put_item(request(
        json!({"TableName": TABLE, "Item": item("again", "1")}),
    ))
    .unwrap();
    db.batch_write_item(request(json!({"RequestItems": {TABLE: [
        {"PutRequest": {"Item": item("batch", "1")}},
        {"PutRequest": {"Item": item("batch", "2")}}
    ]}})))
    .unwrap();
    db.transact_write_items(request(json!({"TransactItems": [
        {"Put": {"TableName": TABLE, "Item": item("transact", "1")}},
        {"Update": {
            "TableName": TABLE,
            "Key": {"pk": {"S": "transact"}, "sk": {"S": "2"}},
            "UpdateExpression": "SET g = :g, l = :l",
            "ExpressionAttributeValues": {":g": {"S": "g-transact"}, ":l": {"S": "l-2"}}
        }}
    ]})))
    .unwrap();
    let imported: Vec<dynoxide::types::Item> =
        vec![request(item("import", "1")), request(item("import", "2"))];
    db.import_items(TABLE, imported, ImportOptions::default())
        .unwrap();
    db.execute_statement(request(json!({
        "Statement": format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'partiql', 'sk': '1', 'g': 'g-partiql', 'l': 'l-1'}}"
        )
    })))
    .unwrap();
    db.execute_statement(request(json!({
        "Statement": format!(
            "UPDATE \"{TABLE}\" SET g = 'g-partiql-moved' WHERE pk = 'partiql' AND sk = '1'"
        )
    })))
    .unwrap();
    db.batch_execute_statement(request(json!({"Statements": [{
        "Statement": format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'partiql-batch', 'sk': '1', 'g': 'g-pb', 'l': 'l-1'}}"
        )
    }]})))
    .unwrap();
    db.execute_transaction(request(json!({"TransactStatements": [{
        "Statement": format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': 'partiql-tx', 'sk': '1', 'g': 'g-ptx', 'l': 'l-1'}}"
        )
    }]})))
    .unwrap();
    // A GSI added to the table now holds what is there, filled from it.
    db.update_table(request(json!({
        "TableName": TABLE,
        "AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "by-h",
            "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }}]
    })))
    .unwrap();
}

/// The one string value a stored key string holds.
fn key_value(key_string: &str) -> &str {
    key_string
        .strip_prefix("S:")
        .unwrap_or_else(|| panic!("not a string key: {key_string}"))
}

/// Check every stored digest in the file at `path` against the model, and
/// return how many base and index rows were checked.
fn check_digests(path: &std::path::Path) -> (usize, usize) {
    let conn = rusqlite::Connection::open(path).unwrap();
    let tables: Vec<String> = conn
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let (mut base, mut index) = (0, 0);
    for table in tables {
        let columns: Vec<String> = conn
            .prepare(&format!(
                "SELECT name FROM pragma_table_info('{}')",
                table.replace('\'', "''")
            ))
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        let has = |c: &str| columns.iter().any(|n| n == c);
        let (key, digest) = if has("hash_prefix") {
            ("pk", "hash_prefix")
        } else if has("partition_hash") && has("gsi_pk") {
            ("gsi_pk", "partition_hash")
        } else if has("partition_hash") {
            ("pk", "partition_hash")
        } else {
            continue;
        };
        let quoted = table.replace('"', "\"\"");
        let rows: Vec<(String, String)> = conn
            .prepare(&format!("SELECT {key}, {digest} FROM \"{quoted}\""))
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        for (key, stored) in rows {
            assert_eq!(
                stored,
                model(key_value(&key)),
                "{table}: the row keyed {key}"
            );
            if digest == "hash_prefix" {
                base += 1;
            } else {
                index += 1;
            }
        }
    }
    (base, index)
}

/// Rows written: put, update, again, two batch, two transact, two import and
/// three PartiQL. Each has a base row, a `by-g` row, a `by-l` row and a
/// `by-h` row, except the four written without `h`.
const ROWS: usize = 12;
const INDEX_ROWS: usize = ROWS * 3 - 4;

#[test]
fn every_write_stores_the_digests_a_scan_orders_its_rows_by() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("digests.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    create(&db, TABLE);
    write_every_way(&db);
    drop(db);
    assert_eq!(check_digests(&path), (ROWS, INDEX_ROWS));
}

#[test]
fn a_restored_database_holds_the_digests_a_scan_orders_its_rows_by() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("source.db");
    let db = Database::new(source.to_str().unwrap()).unwrap();
    create(&db, TABLE);
    write_every_way(&db);
    drop(db);

    let path = dir.path().join("restored.db");
    let db = Database::new(path.to_str().unwrap()).unwrap();
    create(&db, "Other");
    db.restore_from(source.to_str().unwrap()).unwrap();
    db.put_item(request(
        json!({"TableName": TABLE, "Item": item("after", "1")}),
    ))
    .unwrap();
    drop(db);
    assert_eq!(check_digests(&path), (ROWS + 1, INDEX_ROWS + 3));
}
