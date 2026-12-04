//! Reads and writes on files an earlier build wrote, once the open has
//! brought them up to date: every request reaches the SQLite tables `_tables`
//! records for its table and indexes, whichever naming style they are in.

use crate::Database;
use crate::actions::pre_19_files::pre_19_index_name;
use crate::actions::pre_19_files::{
    OldTable, assert_physical_names_hold, index_tables, request, sqlite_tables, stored_names,
    write_pre_19_file,
};
use crate::storage_backend::sql_builders::{IndexKind, encoded_index_name, encoded_table_name};
use serde_json::{Value, json};

fn temp_path() -> (tempfile::TempDir, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("db").to_str().unwrap().to_string();
    (dir, path)
}

fn from<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// The GSI `byG` on `g`, projecting every attribute.
fn by_g() -> Value {
    json!({
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "byG",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })
}

/// A table with the GSI `byG`, and `count` items whose `v` is `{name} {i}`.
fn gsi_table(name: &str, count: usize) -> OldTable {
    let items = (0..count)
        .map(|i| json!({"pk": {"S": format!("k{i}")}, "g": {"S": "x"}, "v": {"S": format!("{name} {i}")}}))
        .collect();
    OldTable::new(request(name, by_g()), items)
}

fn create(db: &Database, name: &str) {
    db.create_table(from(request(name, by_g()))).unwrap();
}

fn put(db: &Database, table: &str, pk: &str, v: &str) -> crate::Result<()> {
    let item = json!({"pk": {"S": pk}, "g": {"S": "x"}, "v": {"S": v}});
    db.put_item(from(json!({"TableName": table, "Item": item})))
        .map(|_| ())
}

fn get_v(db: &Database, table: &str, pk: &str) -> crate::Result<Option<String>> {
    db.get_item(from(json!({"TableName": table, "Key": {"pk": {"S": pk}}})))
        .map(|res| {
            serde_json::to_value(res).unwrap()["Item"]["v"]["S"]
                .as_str()
                .map(str::to_string)
        })
}

fn values<T: serde::Serialize>(items: Option<Vec<T>>) -> Vec<String> {
    let mut out: Vec<String> = items
        .unwrap_or_default()
        .iter()
        .map(|item| {
            serde_json::to_value(item).unwrap()["v"]["S"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect();
    out.sort();
    out
}

fn scan_v(db: &Database, table: &str) -> Vec<String> {
    values(db.scan(from(json!({"TableName": table}))).unwrap().items)
}

fn query_index(db: &Database, table: &str, index: &str, attr: &str, value: &str) -> Vec<Value> {
    let req = json!({
        "TableName": table,
        "IndexName": index,
        "KeyConditionExpression": "#a = :v",
        "ExpressionAttributeNames": {"#a": attr},
        "ExpressionAttributeValues": {":v": {"S": value}}
    });
    let items = db.query(from(req)).unwrap().items.unwrap_or_default();
    let mut items: Vec<Value> = items
        .iter()
        .map(|item| serde_json::to_value(item).unwrap())
        .collect();
    items.sort_by_key(|item| item["pk"]["S"].as_str().unwrap().to_string());
    items
}

fn query_g(db: &Database, table: &str) -> Vec<String> {
    let mut out: Vec<String> = query_index(db, table, "byG", "g", "x")
        .iter()
        .map(|item| item["v"]["S"].as_str().unwrap().to_string())
        .collect();
    out.sort();
    out
}

fn delete(db: &Database, table: &str) {
    db.delete_table(from(json!({"TableName": table}))).unwrap();
}

#[test]
fn a_pre_19_users_beside_a_new_users_each_keep_their_own_items() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    create(&db, "users");
    put(&db, "users", "k0", "lower").unwrap();

    assert_eq!(scan_v(&db, "Users"), ["Users 0", "Users 1", "Users 2"]);
    assert_eq!(scan_v(&db, "users"), ["lower"]);
    assert_eq!(query_g(&db, "Users"), ["Users 0", "Users 1", "Users 2"]);
    assert_eq!(query_g(&db, "users"), ["lower"]);
    assert_eq!(
        get_v(&db, "Users", "k0").unwrap().as_deref(),
        Some("Users 0")
    );
    drop(db);

    assert_eq!(stored_names(&path, "Users"), (None, None));
    assert_eq!(
        stored_names(&path, "users").0,
        Some(encoded_table_name("users"))
    );
    let tables = sqlite_tables(&path);
    assert!(tables.contains("Users") && tables.contains("Users::gsi::byG"));
    assert_eq!(assert_physical_names_hold(&path), 4);
}

#[test]
fn a_pre_19_table_deleted_and_recreated_gets_an_encoded_name() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    delete(&db, "Users");
    create(&db, "Users");
    assert!(scan_v(&db, "Users").is_empty());
    put(&db, "Users", "k0", "new").unwrap();
    assert_eq!(query_g(&db, "Users"), ["new"]);
    drop(db);

    assert_eq!(
        stored_names(&path, "Users").0,
        Some(encoded_table_name("Users"))
    );
    let tables = sqlite_tables(&path);
    assert!(!tables.contains("Users"), "{tables:?}");
    assert!(!tables.contains("Users::gsi::byG"), "{tables:?}");
    assert_eq!(assert_physical_names_hold(&path), 2);
}

#[test]
fn a_gsi_added_to_a_pre_19_table_gets_an_encoded_name() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    db.update_table(from(json!({
        "TableName": "Users",
        "AttributeDefinitions": [{"AttributeName": "v", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "byV",
            "KeySchema": [{"AttributeName": "v", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }}]
    })))
    .unwrap();
    let added = encoded_index_name("Users", IndexKind::Gsi, "byV");
    assert_eq!(
        index_tables(&path, "Users"),
        [("gsi:byV".to_string(), added.clone())].into()
    );
    // Backfilled from the base table, and kept up to date.
    assert_eq!(query_index(&db, "Users", "byV", "v", "Users 1").len(), 1);
    put(&db, "Users", "k9", "new").unwrap();
    assert_eq!(
        query_index(&db, "Users", "byV", "v", "new"),
        [json!({"pk": {"S": "k9"}, "v": {"S": "new"}})]
    );
    assert_eq!(query_g(&db, "Users").len(), 4);

    db.update_table(from(json!({
        "TableName": "Users",
        "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "byV"}}]
    })))
    .unwrap();
    assert!(index_tables(&path, "Users").is_empty());
    assert!(!sqlite_tables(&path).contains(&added));
    assert_eq!(query_g(&db, "Users").len(), 4);
    drop(db);
    assert_eq!(stored_names(&path, "Users").0, None);
    assert_eq!(assert_physical_names_hold(&path), 2);
}

/// `BYG` added beside the pre-1.9 `byG`, whose table is `Users::gsi::byG`,
/// gets a table of its own, and each index keeps its own entries.
#[test]
fn a_gsi_whose_name_differs_only_in_case_from_a_pre_19_gsi_keeps_its_own_entries() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    db.update_table(from(json!({
        "TableName": "Users",
        "AttributeDefinitions": [{"AttributeName": "v", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "BYG",
            "KeySchema": [{"AttributeName": "v", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }}]
    })))
    .unwrap();
    let added = encoded_index_name("Users", IndexKind::Gsi, "BYG");
    assert_eq!(
        index_tables(&path, "Users"),
        [("gsi:BYG".to_string(), added.clone())].into()
    );
    assert_eq!(
        query_index(&db, "Users", "BYG", "v", "Users 1"),
        [json!({"pk": {"S": "k1"}, "v": {"S": "Users 1"}})]
    );
    assert_eq!(query_g(&db, "Users"), ["Users 0", "Users 1", "Users 2"]);
    put(&db, "Users", "k9", "new").unwrap();
    assert_eq!(query_g(&db, "Users").len(), 4);
    assert_eq!(
        query_index(&db, "Users", "BYG", "v", "new"),
        [json!({"pk": {"S": "k9"}, "v": {"S": "new"}})]
    );
    drop(db);
    let tables = sqlite_tables(&path);
    assert!(
        tables.contains("Users::gsi::byG") && tables.contains(&added),
        "{tables:?}"
    );
    assert_eq!(assert_physical_names_hold(&path), 3);
}

/// A `users` a CreateTable before 1.8.1 left half made beside `Users`: its
/// writes went to `Users`. Once the open gives it tables of its own, it reads
/// empty, and nothing done to it reaches `Users`.
#[test]
fn a_half_created_table_reads_its_own_empty_tables_not_its_twins() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3), gsi_table("users", 2)]);
    let db = Database::new(&path).unwrap();

    assert_eq!(get_v(&db, "users", "k0").unwrap(), None);
    assert!(scan_v(&db, "users").is_empty());
    assert!(query_g(&db, "users").is_empty());
    // Both wrote keys k0 and k1 to the one SQLite table, so it holds three
    // items.
    let users = scan_v(&db, "Users");
    assert_eq!(users.len(), 3);

    put(&db, "users", "k0", "lower").unwrap();
    assert_eq!(scan_v(&db, "users"), ["lower"]);
    assert_eq!(scan_v(&db, "Users"), users);
    delete(&db, "users");
    assert_eq!(scan_v(&db, "Users"), users);
    assert_eq!(query_g(&db, "Users"), users);
}

/// Two GSIs whose names differ only in case shared one table before 1.8.1.
/// The open gives each a table of its own and drops the shared one, and
/// every write after that reaches both, each with its own projection.
#[test]
fn writes_reach_both_case_only_gsis_that_once_shared_a_table() {
    let (_dir, path) = temp_path();
    let definitions = json!({
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "h", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "byG",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            },
            {
                "IndexName": "BYG",
                "KeySchema": [{"AttributeName": "h", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }
        ]
    });
    let items = (0..6)
        .map(|i| {
            json!({
                "pk": {"S": format!("k{i}")},
                "g": {"S": format!("g{}", i % 2)},
                "h": {"S": format!("h{}", i % 3)},
                "v": {"S": format!("old {i}")}
            })
        })
        .collect();
    write_pre_19_file(
        &path,
        12,
        &[OldTable::new(request("Tbl", definitions), items)],
    );
    let db = Database::new(&path).unwrap();
    assert!(!sqlite_tables(&path).contains("Tbl::gsi::byG"));

    let item = json!({"pk": {"S": "k9"}, "g": {"S": "g1"}, "h": {"S": "h2"}, "v": {"S": "new"}});
    db.put_item(from(json!({"TableName": "Tbl", "Item": item.clone()})))
        .unwrap();
    let by_g = query_index(&db, "Tbl", "byG", "g", "g1");
    assert_eq!(by_g.len(), 4);
    assert_eq!(by_g[3], item);
    let by_h = query_index(&db, "Tbl", "BYG", "h", "h2");
    assert_eq!(by_h.len(), 3);
    assert_eq!(by_h[2], json!({"pk": {"S": "k9"}, "h": {"S": "h2"}}));

    // An update moving the item between partitions moves both entries.
    db.update_item(from(json!({
        "TableName": "Tbl",
        "Key": {"pk": {"S": "k9"}},
        "UpdateExpression": "SET g = :g, h = :h",
        "ExpressionAttributeValues": {":g": {"S": "g0"}, ":h": {"S": "h0"}}
    })))
    .unwrap();
    assert_eq!(query_index(&db, "Tbl", "byG", "g", "g1").len(), 3);
    assert_eq!(query_index(&db, "Tbl", "byG", "g", "g0").len(), 4);
    assert_eq!(query_index(&db, "Tbl", "BYG", "h", "h2").len(), 2);
    assert_eq!(query_index(&db, "Tbl", "BYG", "h", "h0").len(), 3);
    db.delete_item(from(
        json!({"TableName": "Tbl", "Key": {"pk": {"S": "k9"}}}),
    ))
    .unwrap();
    assert_eq!(query_index(&db, "Tbl", "byG", "g", "g0").len(), 3);
    assert_eq!(query_index(&db, "Tbl", "BYG", "h", "h0").len(), 2);
}

/// Change the table named by `DYNOXIDE_TEST_CHILD_TABLE` in the database
/// named by `DYNOXIDE_TEST_CHILD_RECREATE`, as `DYNOXIDE_TEST_CHILD_ACTION`
/// says, for [`in_child`]. Without those variables it does nothing.
#[test]
fn child_recreate() {
    let (Ok(path), Ok(table)) = (
        std::env::var("DYNOXIDE_TEST_CHILD_RECREATE"),
        std::env::var("DYNOXIDE_TEST_CHILD_TABLE"),
    ) else {
        return;
    };
    let db = Database::new(&path).unwrap();
    match std::env::var("DYNOXIDE_TEST_CHILD_ACTION").as_deref() {
        Ok("add-gsi") => add_gsi(&db, &table, "byV").unwrap(),
        Ok("delete") => delete(&db, &table),
        Ok("protect") => {
            db.update_table(from(json!({
                "TableName": table,
                "DeletionProtectionEnabled": true
            })))
            .unwrap();
        }
        _ => {
            delete(&db, &table);
            create(&db, &table);
            put(&db, &table, "b0", "from the other process").unwrap();
        }
    }
    println!("\nCHILD-DONE");
}

/// Run `action` on `table` in the file at `path` from another process running
/// this test binary: `recreate` deletes the table, creates it again and puts
/// one item (`b0`); `add-gsi` adds the GSI `byV` on `v`; `delete` deletes it;
/// `protect` turns on deletion protection.
fn in_child(path: &str, table: &str, action: &str) {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "actions::stored_names_tests::child_recreate",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("DYNOXIDE_TEST_CHILD_RECREATE", path)
        .env("DYNOXIDE_TEST_CHILD_TABLE", table)
        .env("DYNOXIDE_TEST_CHILD_ACTION", action)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.lines().any(|line| line == "CHILD-DONE"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn recreate_in_child(path: &str, table: &str) {
    in_child(path, table, "recreate");
}

/// Add a GSI `index` on `v`, keys only, to `table`.
fn add_gsi(db: &Database, table: &str, index: &str) -> crate::Result<()> {
    db.update_table(from(json!({
        "TableName": table,
        "AttributeDefinitions": [{"AttributeName": "v", "AttributeType": "S"}],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": index,
            "KeySchema": [{"AttributeName": "v", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "KEYS_ONLY"}
        }}]
    })))
    .map(|_| ())
}

fn is_not_found(result: crate::Result<()>) -> bool {
    matches!(
        result,
        Err(crate::DynoxideError::ResourceNotFoundException(_))
    )
}

/// UpdateTable deleting a GSI after another process recreated the table
/// reads the table's row again and deletes the new table's index, leaving its
/// items as they were.
#[test]
fn an_update_table_deleting_a_gsi_after_another_process_recreated_the_table_reaches_the_new_one() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(query_g(&db, "Users").len(), 3);
    recreate_in_child(&path, "Users");

    db.update_table(from(json!({
        "TableName": "Users",
        "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "byG"}}]
    })))
    .unwrap();
    assert!(index_tables(&path, "Users").is_empty());
    let other = Database::new(&path).unwrap();
    assert_eq!(scan_v(&other, "Users"), ["from the other process"]);
    drop(db);
    drop(other);
    assert_eq!(assert_physical_names_hold(&path), 1);
}

/// UpdateTable adding a GSI after another process added one reads the
/// table's row again and keeps both.
#[test]
fn an_update_table_adding_a_gsi_keeps_the_one_another_process_added() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    in_child(&path, "Users", "add-gsi");

    add_gsi(&db, "Users", "byV2").unwrap();

    let mut indexes: Vec<String> = db
        .describe_table(from(json!({"TableName": "Users"})))
        .unwrap()
        .table
        .global_secondary_indexes
        .unwrap()
        .into_iter()
        .map(|g| g.index_name)
        .collect();
    indexes.sort();
    assert_eq!(indexes, ["byG", "byV", "byV2"]);
    assert_eq!(index_tables(&path, "Users").len(), 2);
    for index in ["byV", "byV2"] {
        assert_eq!(query_index(&db, "Users", index, "v", "Users 1").len(), 1);
    }
    assert_eq!(query_g(&db, "Users").len(), 3);
    drop(db);
    assert_eq!(assert_physical_names_hold(&path), 4);
}

/// UpdateTable checks the row it read under the write lock against the one
/// its request was checked against, and refuses the update when another
/// process has changed the table between the two. A row read before another
/// process added an index, or recreated the table, is not the same table and
/// indexes as the row read after.
#[test]
fn a_row_read_before_another_process_changed_the_table_is_not_the_same_table() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let storage = crate::storage::Storage::new(&path).unwrap();
    let before = storage.get_table_metadata("Users").unwrap().unwrap();
    assert!(crate::actions::helpers::same_table_and_indexes(
        &before, &before
    ));

    in_child(&path, "Users", "add-gsi");
    let indexed = storage.get_table_metadata("Users").unwrap().unwrap();
    assert!(!crate::actions::helpers::same_table_and_indexes(
        &before, &indexed
    ));

    recreate_in_child(&path, "Users");
    let recreated = storage.get_table_metadata("Users").unwrap().unwrap();
    assert!(!crate::actions::helpers::same_table_and_indexes(
        &indexed, &recreated
    ));
}

/// DeleteTable from a handle that read the table before another process
/// recreated it deletes the table as it now is: every table its current row records
/// is dropped, nothing is left behind, and the name can be created again.
#[test]
fn a_stale_delete_table_deletes_the_recreated_table_and_leaves_nothing() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    recreate_in_child(&path, "Users");
    assert!(sqlite_tables(&path).iter().any(|t| t.starts_with("t::")));
    let current_id: String = rusqlite::Connection::open(&path)
        .unwrap()
        .query_row(
            "SELECT table_id FROM _tables WHERE table_name = 'Users'",
            [],
            |r| r.get(0),
        )
        .unwrap();

    let described = db
        .delete_table(from(json!({"TableName": "Users"})))
        .unwrap();
    // The response describes the table that was deleted.
    assert_eq!(described.table_description.table_id, Some(current_id));
    let other = Database::new(&path).unwrap();
    assert!(
        other
            .list_tables(from(json!({})))
            .unwrap()
            .table_names
            .is_empty()
    );
    assert_eq!(
        sqlite_tables(&path)
            .into_iter()
            .filter(|t| !t.starts_with('_') && !t.starts_with("sqlite_"))
            .collect::<Vec<_>>(),
        Vec::<String>::new()
    );
    create(&db, "Users");
    put(&db, "Users", "k0", "new").unwrap();
    assert_eq!(scan_v(&other, "Users"), ["new"]);
}

/// DeleteTable from a handle that read the table before another process
/// deleted it finds it gone and answers ResourceNotFoundException.
#[test]
fn a_stale_delete_table_of_a_table_another_process_deleted_is_not_found() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    in_child(&path, "Users", "delete");
    assert!(is_not_found(
        db.delete_table(from(json!({"TableName": "Users"})))
            .map(|_| ())
    ));
}

/// Another process deletes and recreates pre-1.9 tables this process has
/// read, so each new table is stored under an encoded name and the rows this
/// process read name tables that are gone. Its next request reads the row
/// again: the PutItem reaches the new table, and a GetItem finds the new
/// table empty.
#[test]
fn a_table_recreated_by_another_process_is_found_at_once() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3), gsi_table("Reads", 1)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    assert_eq!(
        get_v(&db, "Reads", "k0").unwrap().as_deref(),
        Some("Reads 0")
    );

    recreate_in_child(&path, "Users");
    assert_eq!(
        stored_names(&path, "Users").0,
        Some(encoded_table_name("Users"))
    );
    assert!(!sqlite_tables(&path).contains("Users"));

    put(&db, "Users", "k0", "fresh").unwrap();
    let other = Database::new(&path).unwrap();
    let theirs = "from the other process".to_string();
    assert_eq!(
        scan_v(&other, "Users"),
        ["fresh".to_string(), theirs.clone()]
    );
    assert_eq!(query_g(&other, "Users"), ["fresh".to_string(), theirs]);

    recreate_in_child(&path, "Reads");
    assert_eq!(get_v(&db, "Reads", "k0").unwrap(), None);
}

/// A row read before another process recreated the table names SQLite tables
/// that are gone. A read or write through it, as one whose row went stale
/// between its read of the row and its use would be, misses with the table
/// reported missing, writes nothing anywhere, and leaves the next read of
/// the row to find the new table.
#[test]
fn a_row_read_before_another_process_recreated_the_table_misses_rather_than_writing_elsewhere() {
    use crate::storage_backend::{BackendError, StorageBackend};
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let storage = crate::storage::Storage::new(&path).unwrap();
    let stale = storage.get_table_metadata("Users").unwrap().unwrap();

    recreate_in_child(&path, "Users");

    let item = r#"{"pk":{"S":"k0"},"g":{"S":"x"},"v":{"S":"stale"}}"#;
    let written = pollster::block_on(StorageBackend::put_item(
        &storage,
        stale.data_table(),
        "k0",
        "",
        item,
        item.len(),
    ));
    assert!(
        matches!(written, Err(BackendError::MissingTable(_))),
        "{written:?}"
    );
    let read = pollster::block_on(StorageBackend::get_item(
        &storage,
        stale.data_table(),
        "k0",
        "",
    ));
    assert!(
        matches!(read, Err(BackendError::MissingTable(_))),
        "{read:?}"
    );

    let other = Database::new(&path).unwrap();
    assert_eq!(scan_v(&other, "Users"), ["from the other process"]);
    let fresh = storage.get_table_metadata("Users").unwrap().unwrap();
    assert_ne!(fresh.table_id, stale.table_id);
}

/// Another handle on the same file deletes and recreates a table these
/// handles have read. The next read or write through each reaches the new
/// table.
#[test]
fn a_handle_reaches_the_table_another_handle_created_again() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let reader = Database::new(&path).unwrap();
    let writer = Database::new(&path).unwrap();
    assert_eq!(scan_v(&reader, "Users").len(), 3);
    assert_eq!(scan_v(&writer, "Users").len(), 3);

    let other = Database::new(&path).unwrap();
    delete(&other, "Users");
    create(&other, "Users");

    assert_eq!(get_v(&reader, "Users", "k0").unwrap(), None);
    put(&writer, "Users", "k0", "through the writer").unwrap();
    assert_eq!(scan_v(&other, "Users"), ["through the writer"]);
    assert_eq!(query_g(&other, "Users"), ["through the writer"]);
    assert_eq!(
        get_v(&reader, "Users", "k0").unwrap().as_deref(),
        Some("through the writer")
    );
}

/// A handle opened read-only on a file below schema version 13 selects NULL
/// for the columns that file lacks. Once another handle brings the file up to
/// date and creates `users` beside `Users`, this handle reads `users` from its
/// own table, not from `Users`'. The file's index tables already hold the tie
/// digest, since a read-only file whose index tables lack it is refused.
#[cfg(unix)]
#[test]
fn a_read_only_handle_follows_names_recorded_after_it_opened() {
    use std::os::unix::fs::PermissionsExt;
    let set_mode = |path: &str, mode: u32| {
        if std::path::Path::new(path).exists() {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
        }
    };
    let (_dir, path) = temp_path();
    crate::actions::pre_19_files::write_pre_19_file_with_tie_digests(
        &path,
        12,
        &[gsi_table("Users", 3)],
    );
    set_mode(&path, 0o444);
    let reader = Database::new(&path).unwrap();
    assert_eq!(
        get_v(&reader, "Users", "k0").unwrap().as_deref(),
        Some("Users 0")
    );

    for file in [path.clone(), format!("{path}-wal"), format!("{path}-shm")] {
        set_mode(&file, 0o644);
    }
    let writer = Database::new(&path).unwrap();
    create(&writer, "users");
    put(&writer, "users", "k0", "lower").unwrap();

    assert_eq!(
        get_v(&reader, "users", "k0").unwrap().as_deref(),
        Some("lower")
    );
    assert_eq!(scan_v(&reader, "users"), ["lower"]);
    assert_eq!(query_g(&reader, "users"), ["lower"]);
    assert_eq!(
        get_v(&reader, "Users", "k0").unwrap().as_deref(),
        Some("Users 0")
    );
    let stats = reader.table_stats().unwrap();
    let counts: Vec<_> = stats
        .iter()
        .map(|s| (s.table_name.as_str(), s.item_count))
        .collect();
    assert_eq!(counts, [("Users", 3), ("users", 1)]);
}

/// A row a 1.8.x process adds to a file at schema version 13, which it
/// should refuse, has NULL in both columns and a table under its own name,
/// and is read under that name.
#[test]
fn a_row_with_no_stored_names_is_read_under_its_own_name() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Old", 2)]);
    drop(Database::new(&path).unwrap());
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(&format!(
        "INSERT INTO _tables (table_name, key_schema, attribute_definitions, gsi_definitions, \
         created_at, table_id) SELECT 'Late', key_schema, attribute_definitions, gsi_definitions, \
         created_at, 'id-late' FROM _tables WHERE table_name = 'Old';
         CREATE TABLE \"Late\" AS SELECT * FROM \"Old\";
         CREATE TABLE \"{gsi}\" AS SELECT * FROM \"{old_gsi}\";",
        gsi = pre_19_index_name("Late", IndexKind::Gsi, "byG"),
        old_gsi = pre_19_index_name("Old", IndexKind::Gsi, "byG"),
    ))
    .unwrap();
    drop(conn);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Late"), ["Old 0", "Old 1"]);
    assert_eq!(query_g(&db, "Late"), ["Old 0", "Old 1"]);
}

/// A snapshot an earlier build wrote, with a `users` left half made beside
/// `Users` before 1.8.1, restored into a database that has its own encoded
/// `Users` cached. The restore brings the copy up to date before it replaces
/// anything, so `users` gets tables of its own, `Users` keeps the snapshot's
/// items under its old name, and the snapshot file itself is not changed.
#[test]
fn a_restored_pre_19_snapshot_is_brought_up_to_date_on_the_copy() {
    let (_dir, snapshot) = temp_path();
    write_pre_19_file(
        &snapshot,
        12,
        &[gsi_table("Users", 3), gsi_table("users", 2)],
    );
    let (_live_dir, live) = temp_path();
    let db = Database::new(&live).unwrap();
    create(&db, "Users");
    put(&db, "Users", "live", "live").unwrap();
    assert_eq!(scan_v(&db, "Users"), ["live"]);

    db.restore_from(&snapshot).unwrap();

    let users = scan_v(&db, "Users");
    assert_eq!(users.len(), 3);
    assert!(!users.contains(&"live".to_string()), "{users:?}");
    assert_eq!(query_g(&db, "Users"), users);
    assert!(scan_v(&db, "users").is_empty());
    put(&db, "users", "k0", "lower").unwrap();
    assert_eq!(scan_v(&db, "users"), ["lower"]);
    assert_eq!(scan_v(&db, "Users"), users);
    drop(db);

    assert_eq!(
        crate::actions::pre_19_files::recorded(&live).as_deref(),
        Some(
            crate::storage_backend::sql_builders::SCHEMA_VERSION
                .to_string()
                .as_str()
        )
    );
    assert_eq!(stored_names(&live, "Users"), (None, None));
    assert_eq!(
        stored_names(&live, "users").0,
        Some(encoded_table_name("users"))
    );
    assert_eq!(assert_physical_names_hold(&live), 4);
    assert_eq!(
        crate::actions::pre_19_files::recorded(&snapshot).as_deref(),
        Some("12")
    );
}

/// Table statistics and database info, from a handle that read the table
/// before another process recreated it, report the new table rather than
/// failing on the old table's name.
#[test]
fn table_stats_follow_a_table_another_process_recreated() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    recreate_in_child(&path, "Users");

    let counts = |db: &Database| -> Vec<(String, i64)> {
        db.table_stats()
            .unwrap()
            .into_iter()
            .map(|s| (s.table_name, s.item_count))
            .collect()
    };
    assert_eq!(counts(&db), [("Users".to_string(), 1)]);
    let info = db.database_info().unwrap();
    assert_eq!(info.tables.len(), 1);
    assert_eq!(info.tables[0].stats.item_count, 1);
}

/// DeleteTable from a handle that read the table before another process
/// turned on deletion protection is refused for the protection, and drops
/// nothing.
#[test]
fn a_stale_delete_table_respects_protection_another_process_turned_on() {
    let (_dir, path) = temp_path();
    write_pre_19_file(&path, 12, &[gsi_table("Users", 3)]);
    let db = Database::new(&path).unwrap();
    assert_eq!(scan_v(&db, "Users").len(), 3);
    in_child(&path, "Users", "protect");

    let error = db
        .delete_table(from(json!({"TableName": "Users"})))
        .unwrap_err();
    assert!(
        matches!(error, crate::DynoxideError::ValidationException(_)),
        "{error:?}"
    );
    let other = Database::new(&path).unwrap();
    assert_eq!(scan_v(&other, "Users").len(), 3);
    assert_eq!(query_g(&other, "Users").len(), 3);
}
