//! Database files in the shape builds before schema version 13 wrote, for
//! tests of the open that brings them up to date.
//!
//! This build writes the physical name columns, so a file written with it and
//! then given an older version number is not an older file. These files are
//! written directly instead: the `_tables` columns of schema version 12, each
//! table stored under its own name and each index under
//! `{table}::{kind}::{index}`, with the rows and index entries a write of each
//! item stored then.

use std::collections::{HashMap, HashSet};

use rusqlite::{Connection, OptionalExtension, params, params_from_iter};
use serde_json::Value;

use crate::actions::create_table::CreateTableRequest;
use crate::storage_backend::names::{DataTable, IndexKind, IndexTable, escape};
use crate::storage_backend::sql_builders;
use crate::types::{AttributeValue, Item, KeyType};

/// The metadata tables as schema version 12 left them: `_tables` without the
/// physical name columns.
const SCHEMA_12: &str = "CREATE TABLE _config (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    );
    CREATE TABLE _tables (
        table_name TEXT PRIMARY KEY,
        key_schema TEXT NOT NULL,
        attribute_definitions TEXT NOT NULL,
        gsi_definitions TEXT,
        lsi_definitions TEXT,
        stream_enabled INTEGER DEFAULT 0,
        stream_view_type TEXT,
        stream_label TEXT,
        ttl_attribute TEXT,
        ttl_enabled INTEGER DEFAULT 0,
        created_at INTEGER NOT NULL,
        table_status TEXT NOT NULL DEFAULT 'ACTIVE',
        billing_mode TEXT DEFAULT 'PAY_PER_REQUEST',
        provisioned_throughput TEXT,
        tags TEXT,
        sse_specification TEXT,
        table_class TEXT,
        deletion_protection_enabled INTEGER DEFAULT 0,
        on_demand_throughput TEXT,
        table_id TEXT,
        vector_index_definitions TEXT
    );
    CREATE TABLE _stream_records (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        table_name TEXT NOT NULL,
        event_name TEXT NOT NULL,
        keys_json TEXT NOT NULL,
        new_image TEXT,
        old_image TEXT,
        sequence_number TEXT NOT NULL,
        shard_id TEXT NOT NULL,
        created_at INTEGER NOT NULL,
        user_identity TEXT,
        event_id TEXT
    );";

/// A table to write: its CreateTable request, as JSON, and its items.
pub(crate) struct OldTable {
    pub request: Value,
    pub items: Vec<Value>,
}

impl OldTable {
    pub(crate) fn new(request: Value, items: Vec<Value>) -> Self {
        Self { request, items }
    }
}

/// A CreateTable request for a table keyed on string `pk`, with `extra` merged
/// into it (index definitions, more attribute definitions and the like).
pub(crate) fn request(name: &str, extra: Value) -> Value {
    let mut request = serde_json::json!({
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
    });
    if let Value::Object(extra) = extra {
        for (key, value) in extra {
            request[key] = value;
        }
    }
    request
}

/// Write a database file at `path` recording schema version `version`, with
/// `tables` stored as a build before schema version 13 stored them.
///
/// A table or index whose name SQLite already holds ignoring case, or which
/// starts `sqlite_`, gets no SQLite table, as a CreateTable before 1.8.1 left
/// it: its `_tables` row is written all the same, and its items and index
/// entries go wherever SQLite resolves its name, as they did then.
///
/// The file is left in WAL mode, as every Dynoxide open leaves a file.
pub(crate) fn write_pre_19_file(path: &str, version: u32, tables: &[OldTable]) {
    write_file(path, version, tables, false);
}

/// [`write_pre_19_file`], but with every GSI and LSI table laid out as this
/// build lays one out, each row holding the digests a write of its item
/// stores now, and every item holding the whole digest of its key. No release
/// wrote such a file below schema version 15; it leaves the steps to schema
/// versions 15 and 16 nothing to do, for a test of the steps before them on a
/// file they must not write, such as one open read-only.
pub(crate) fn write_pre_19_file_with_tie_digests(path: &str, version: u32, tables: &[OldTable]) {
    write_file(path, version, tables, true);
}

fn write_file(path: &str, version: u32, tables: &[OldTable], tie_digests: bool) {
    let conn = Connection::open(path).unwrap();
    conn.pragma_update(None, "journal_mode", "WAL").unwrap();
    conn.execute_batch(SCHEMA_12).unwrap();
    conn.execute(
        "INSERT INTO _config (key, value) VALUES ('schema_version', ?1)",
        [version.to_string()],
    )
    .unwrap();
    for table in tables {
        write_table(&conn, table, tie_digests);
    }
}

fn write_table(conn: &Connection, table: &OldTable, tie_digests: bool) {
    let request: CreateTableRequest = serde_json::from_value(table.request.clone()).unwrap();
    let name = request.table_name.as_str();
    let gsis = request.global_secondary_indexes.clone().unwrap_or_default();
    let lsis = request.local_secondary_indexes.clone().unwrap_or_default();
    let vixs = request.vector_indexes.clone().unwrap_or_default();
    let stream = request
        .stream_specification
        .as_ref()
        .filter(|spec| spec.stream_enabled);
    conn.execute(
        "INSERT INTO _tables (table_name, key_schema, attribute_definitions, gsi_definitions, \
         lsi_definitions, created_at, billing_mode, table_id, vector_index_definitions, \
         stream_enabled, stream_view_type, stream_label) \
         VALUES (?1, ?2, ?3, ?4, ?5, 1700000000, 'PAY_PER_REQUEST', ?6, ?7, ?8, ?9, ?10)",
        params![
            name,
            serde_json::to_string(&request.key_schema).unwrap(),
            serde_json::to_string(&request.attribute_definitions).unwrap(),
            request
                .global_secondary_indexes
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap()),
            request
                .local_secondary_indexes
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap()),
            format!("id-{name}"),
            request
                .vector_indexes
                .as_ref()
                .map(|v| serde_json::to_string(v).unwrap()),
            stream.is_some(),
            stream.map(|spec| {
                spec.stream_view_type
                    .clone()
                    .unwrap_or_else(|| "NEW_AND_OLD_IMAGES".to_string())
            }),
            stream.map(|_| "2026-01-01T00:00:00.000"),
        ],
    )
    .unwrap();

    let data = DataTable::pre_19(name);
    let gsi_table = |index: &str| IndexTable::pre_19(name, IndexKind::Gsi, index);
    let lsi_table = |index: &str| IndexTable::pre_19(name, IndexKind::Lsi, index);
    let vector_table = |index: &str| IndexTable::pre_19(name, IndexKind::Vector, index);
    // A build before schema version 16 made no index for a Scan to read the
    // table by; this build's layout has one.
    let [table_sql, scan_order] = sql_builders::data_table_ddl(data);
    let data_sql = if tie_digests {
        format!("{table_sql}; {scan_order}")
    } else {
        table_sql
    };
    create_unless_taken(conn, name, &data_sql);
    // An index table is made as this build makes one, then, unless it is to
    // hold tie digests, put back the way a build before them made it.
    let index_sql = |index_table: &IndexTable<'_>, kind: IndexKind, made: String| {
        if tie_digests {
            made
        } else {
            format!(
                "{made}\n{}",
                sql_builders::index_table_before_tie_order(index_table, kind)
            )
        }
    };
    for gsi in &gsis {
        let index_table = gsi_table(&gsi.index_name);
        let made = sql_builders::create_gsi_table(&index_table).0;
        let sql = index_sql(&index_table, IndexKind::Gsi, made);
        create_unless_taken(conn, index_table.name(), &sql);
    }
    for lsi in &lsis {
        let index_table = lsi_table(&lsi.index_name);
        let made = sql_builders::create_lsi_table(&index_table).0;
        let sql = index_sql(&index_table, IndexKind::Lsi, made);
        create_unless_taken(conn, index_table.name(), &sql);
    }
    for vix in &vixs {
        let index_table = vector_table(&vix.index_name);
        let sql = sql_builders::create_vector_table(&index_table).0;
        create_unless_taken(conn, index_table.name(), &sql);
    }

    let key_attr = |key_type: KeyType| {
        request
            .key_schema
            .iter()
            .find(|k| k.key_type == key_type)
            .map(|k| k.attribute_name.clone())
    };
    let pk_attr = key_attr(KeyType::HASH).unwrap();
    let sk_attr = key_attr(KeyType::RANGE);
    let gsi_defs: Vec<_> = gsis
        .iter()
        .map(|g| crate::actions::gsi::gsi_to_def(g).unwrap())
        .collect();
    let lsi_defs: Vec<_> = lsis
        .iter()
        .map(|l| crate::actions::lsi::lsi_to_def(l).unwrap())
        .collect();
    for item in &table.items {
        let item: Item = serde_json::from_value(item.clone()).unwrap();
        let pk_value: &AttributeValue = &item[&pk_attr];
        let pk = pk_value.to_key_string().unwrap();
        let sk = sk_attr
            .as_ref()
            .map(|attr| item[attr].to_key_string().unwrap())
            .unwrap_or_default();
        let item_json = serde_json::to_string(&item).unwrap();
        let size = crate::types::billed_item_size(&item, &vixs);
        // A build before schema version 16 stored the first 6 hex characters
        // of the digest.
        let mut prefix = crate::storage::compute_hash_prefix(pk_value);
        if !tie_digests {
            prefix.truncate(6);
        }
        conn.execute(
            &format!(
                "INSERT OR REPLACE INTO \"{}\" (pk, sk, item_json, item_size, hash_prefix) \
                 VALUES (?1, ?2, ?3, ?4, ?5)",
                data.escaped()
            ),
            params![pk, sk, item_json, size as i64, prefix],
        )
        .unwrap();
        for def in &gsi_defs {
            let Some((gsi_pk, gsi_sk)) = def.index_key_strings(&item) else {
                continue;
            };
            let projected =
                crate::actions::gsi::build_index_item(&item, def, &pk_attr, sk_attr.as_deref());
            let projected = serde_json::to_string(&projected).unwrap();
            if tie_digests {
                let tie_hash = def.tie_hash(&pk_attr, sk_attr.as_deref(), &pk, &sk);
                conn.execute(
                    &sql_builders::gsi_insert_sql(&gsi_table(&def.index_name)),
                    params_from_iter(
                        sql_builders::gsi_insert_params(
                            &gsi_pk,
                            &gsi_sk,
                            &tie_hash,
                            &pk,
                            &sk,
                            &projected,
                            &def.partition_hash(&gsi_pk),
                        )
                        .iter(),
                    ),
                )
                .unwrap();
                continue;
            }
            conn.execute(
                &format!(
                    "INSERT OR REPLACE INTO \"{}\" (gsi_pk, gsi_sk, table_pk, table_sk, item_json) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    escape(gsi_table(&def.index_name).name())
                ),
                params![gsi_pk, gsi_sk, pk, sk, projected],
            )
            .unwrap();
        }
        for def in &lsi_defs {
            let Some(entry) =
                crate::actions::index_capacity::entry_for(&item, def, &pk_attr, sk_attr.as_deref())
            else {
                continue;
            };
            let projected = serde_json::to_string(&entry.projected).unwrap();
            if tie_digests {
                let tie_hash = def.tie_hash(&pk_attr, sk_attr.as_deref(), &pk, &sk);
                conn.execute(
                    &sql_builders::lsi_insert_sql(&lsi_table(&def.index_name)),
                    params_from_iter(
                        sql_builders::lsi_insert_params(
                            &entry.key.0,
                            &entry.key.1,
                            &tie_hash,
                            &pk,
                            &sk,
                            &projected,
                            &def.partition_hash(&entry.key.0),
                        )
                        .iter(),
                    ),
                )
                .unwrap();
                continue;
            }
            conn.execute(
                &format!(
                    "INSERT OR REPLACE INTO \"{}\" (pk, sk, base_pk, base_sk, item_json) \
                     VALUES (?1, ?2, ?3, ?4, ?5)",
                    escape(lsi_table(&def.index_name).name())
                ),
                params![entry.key.0, entry.key.1, pk, sk, projected],
            )
            .unwrap();
        }
        for vix in &vixs {
            let Some(row) = crate::actions::vector_index::vector_index_row(
                &item,
                vix,
                &pk_attr,
                sk_attr.as_deref(),
                &request.attribute_definitions,
                &pk,
                &sk,
            )
            .unwrap() else {
                continue;
            };
            conn.execute(
                &sql_builders::vector_insert_sql(&vector_table(&vix.index_name)),
                params_from_iter(
                    sql_builders::vector_insert_params(
                        &row.table_pk,
                        &row.table_sk,
                        &row.hash_value,
                        &row.vector_json,
                        &row.filter_json,
                        &row.item_json,
                        row.entry_bytes,
                    )
                    .iter(),
                ),
            )
            .unwrap();
        }
    }
}

/// Run `sql` to create the table `name`, unless SQLite holds a table of that
/// name ignoring case or keeps the name for itself.
fn create_unless_taken(conn: &Connection, name: &str, sql: &str) {
    let taken: bool = conn
        .query_row(
            "SELECT EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' \
             AND name = ?1 COLLATE NOCASE)",
            [name],
            |r| r.get(0),
        )
        .unwrap();
    let reserved = name
        .get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("sqlite_"));
    if !taken && !reserved {
        conn.execute_batch(sql).unwrap();
    }
}

/// The SQLite table names every `_tables` row of the file at `path` resolves
/// to, its data table and each of its indexes, as `(table, what, name)`:
/// `physical_name` and `index_tables` where they are set, and the names a
/// build before schema version 13 used where they are not.
pub(crate) fn physical_names(path: &str) -> Vec<(String, String, String)> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT table_name, physical_name, index_tables, gsi_definitions, \
             lsi_definitions, vector_index_definitions FROM _tables ORDER BY table_name",
        )
        .unwrap();
    type Row = (
        String,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
        Option<String>,
    );
    let rows: Vec<Row> = stmt
        .query_map([], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut names = Vec::new();
    for (table, physical, index_tables, gsis, lsis, vixs) in rows {
        let mapped: HashMap<String, String> = index_tables
            .as_deref()
            .map(|json| serde_json::from_str(json).unwrap())
            .unwrap_or_default();
        names.push((
            table.clone(),
            "data".to_string(),
            physical.clone().unwrap_or_else(|| table.clone()),
        ));
        for (kind, defs) in [
            (IndexKind::Gsi, gsis),
            (IndexKind::Lsi, lsis),
            (IndexKind::Vector, vixs),
        ] {
            let defs: Vec<Value> = defs
                .as_deref()
                .map(|json| serde_json::from_str(json).unwrap())
                .unwrap_or_default();
            for def in defs {
                let index = def["IndexName"].as_str().unwrap();
                let key = sql_builders::index_tables_key(kind, index);
                let name = match mapped.get(&key) {
                    Some(name) => name.clone(),
                    None => {
                        assert!(
                            physical.is_none(),
                            "{table}: a table with a physical name has no entry for {key}"
                        );
                        pre_19_index_name(&table, kind, index)
                    }
                };
                names.push((table.clone(), key, name));
            }
        }
    }
    names
}

/// Check that every name a `_tables` row of the file at `path` resolves to is
/// an SQLite table of exactly that name, that no two are equal ignoring case,
/// and that none is one of Dynoxide's own tables or a `sqlite_` name. Returns
/// how many names it checked.
pub(crate) fn assert_physical_names_hold(path: &str) -> usize {
    let names = physical_names(path);
    let conn = Connection::open(path).unwrap();
    let mut seen: HashMap<String, (String, String)> = HashMap::new();
    for (table, what, name) in &names {
        let exists: Option<String> = conn
            .query_row(
                "SELECT name FROM sqlite_master WHERE type = 'table' AND name = ?1",
                [name],
                |r| r.get(0),
            )
            .optional()
            .unwrap();
        assert_eq!(
            exists.as_deref(),
            Some(name.as_str()),
            "{table} {what}: {name} is not an SQLite table"
        );
        assert!(
            !sql_builders::is_reserved_table_name(name),
            "{table} {what}: {name} is reserved"
        );
        if let Some(other) = seen.insert(name.to_ascii_lowercase(), (table.clone(), what.clone())) {
            panic!("{table} {what} and {other:?} share {name} ignoring case");
        }
    }
    names.len()
}

/// The names of the SQLite tables in the file at `path`, with the SQL that
/// made each of their SQLite indexes and, for each table, its columns but an
/// index table's tie digest, `_tables`, the stream history, the restore
/// journal, the stream records' index and their `created_at_ms` column left
/// out: what adding the columns of `_tables` must not change. The open that
/// brings a file to schema version 14 adds the stream history, which
/// `stream_history_tests` covers, the open to version 17 adds the restore
/// journal, which the journal tests cover, the open to version 18 adds the
/// stream records' index and column, which the stream record order tests
/// cover, the open to schema version 15 remakes each GSI and LSI table with
/// the digest, which the tie order tests cover, and the opens to versions 15
/// and 16 add the index a Scan reads each table by, left out here, which
/// those tests and the key digest tests cover.
pub(crate) fn schema_without_tables(path: &str) -> Vec<(String, String, Option<String>)> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(
            "SELECT type, name, sql FROM sqlite_master WHERE name <> '_tables' \
             AND name NOT LIKE 'sqlite_autoindex__tables_%' \
             AND NOT (type = 'index' AND name LIKE '%::scan_order') \
             AND name <> '_dynoxide::stream_records::by_table' \
             AND COALESCE(tbl_name, '') NOT IN ('_dynoxide::streams', \
             '_dynoxide::restore_journal') ORDER BY type, name",
        )
        .unwrap();
    let objects: Vec<(String, String, Option<String>)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    objects
        .into_iter()
        .map(|(kind, name, sql)| {
            if kind != "table" {
                return (kind, name, sql);
            }
            let columns: Vec<String> = table_columns(&conn, &name)
                .into_iter()
                .map(|(column, declared, not_null, default, key)| {
                    format!("{column} {declared} {not_null} {default:?} {key}")
                })
                .collect();
            (kind, name, Some(columns.join(", ")))
        })
        .collect()
}

/// The columns of the SQLite table `name`, as `(name, declared type, not
/// null, default, place in the primary key)`, an index table's tie digest
/// and partition key digest and the stream records' `created_at_ms` left out,
/// and each primary key place counted without the tie digest, the one of
/// them in the key.
fn table_columns(
    conn: &Connection,
    name: &str,
) -> Vec<(String, String, bool, Option<String>, i64)> {
    let all: Vec<(String, String, bool, Option<String>, i64)> = conn
        .prepare("SELECT name, type, \"notnull\", dflt_value, pk FROM pragma_table_info(?1)")
        .unwrap()
        .query_map([name], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let digest_place = all
        .iter()
        .find(|column| column.0 == sql_builders::INDEX_TIE_HASH_COLUMN)
        .map(|column| column.4);
    all.into_iter()
        .filter(|column| {
            column.0 != sql_builders::INDEX_TIE_HASH_COLUMN
                && column.0 != sql_builders::INDEX_PARTITION_HASH_COLUMN
                && !(name == "_stream_records" && column.0 == "created_at_ms")
        })
        .map(|(column, declared, not_null, default, key)| {
            let key = match digest_place {
                Some(place) if place > 0 && key > place => key - 1,
                _ => key,
            };
            (column, declared, not_null, default, key)
        })
        .collect()
}

/// Every row of every SQLite table in the file at `path` but `_config`,
/// `_tables`, the stream history and the restore journal, by table name, each
/// table's rows sorted: what the file holds besides its metadata.
pub(crate) fn contents(path: &str) -> Vec<(String, Vec<Vec<rusqlite::types::Value>>)> {
    let conn = Connection::open(path).unwrap();
    let names: Vec<String> = conn
        .prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' \
             AND name NOT IN ('_config', '_tables', '_dynoxide::streams', \
             '_dynoxide::restore_journal') ORDER BY name",
        )
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    names
        .into_iter()
        .map(|name| {
            let rows = table_rows(&conn, &name);
            (name, rows)
        })
        .collect()
}

/// The name a build before schema version 13 gave `table`'s `kind` index
/// `index`.
pub(crate) fn pre_19_index_name(table: &str, kind: IndexKind, index: &str) -> String {
    IndexTable::pre_19(table, kind, index).name().to_string()
}

/// Every row of the SQLite table `name`, sorted, with every column but an
/// index table's digests, and of a data table's key digest the first 6
/// characters: what a build before schema version 15 stored, which the open
/// carries over, the whole key digest starting with the characters such a
/// build stored.
pub(crate) fn table_rows(conn: &Connection, name: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let columns: Vec<String> = table_columns(conn, name)
        .into_iter()
        .map(|column| match column.0.as_str() {
            "hash_prefix" => "substr(\"hash_prefix\", 1, 6)".to_string(),
            name => format!("\"{}\"", escape(name)),
        })
        .collect();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {} FROM \"{}\"",
            columns.join(", "),
            escape(name)
        ))
        .unwrap();
    let width = stmt.column_count();
    let mut rows: Vec<Vec<rusqlite::types::Value>> = stmt
        .query_map([], |r| {
            (0..width).map(|i| r.get(i).map(canonical_json)).collect()
        })
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

/// A text value holding a JSON object or array, rewritten with every object's
/// keys sorted, so two writes of one item compare equal whatever order each
/// wrote its attributes in. Any other value is returned as it is.
fn canonical_json(value: rusqlite::types::Value) -> rusqlite::types::Value {
    use rusqlite::types::Value as Sql;
    let Sql::Text(text) = &value else {
        return value;
    };
    match serde_json::from_str::<Value>(text) {
        Ok(json @ (Value::Object(_) | Value::Array(_))) => Sql::Text(sorted(&json)),
        _ => value,
    }
}

fn sorted(json: &Value) -> String {
    match json {
        Value::Object(map) => {
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            let inner: Vec<String> = entries
                .into_iter()
                .map(|(k, v)| format!("{}:{}", Value::String(k.clone()), sorted(v)))
                .collect();
            format!("{{{}}}", inner.join(","))
        }
        Value::Array(items) => {
            format!(
                "[{}]",
                items.iter().map(sorted).collect::<Vec<_>>().join(",")
            )
        }
        other => other.to_string(),
    }
}

/// The `_tables` columns schema version 12 has, for every row, in table name
/// order.
pub(crate) fn tables_before_13(path: &str) -> Vec<Vec<rusqlite::types::Value>> {
    let conn = Connection::open(path).unwrap();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT {} FROM _tables ORDER BY table_name",
            sql_builders::TABLE_METADATA_COLUMNS_BEFORE_PHYSICAL_NAMES
                .trim_end_matches(", NULL AS physical_name, NULL AS index_tables")
        ))
        .unwrap();
    let width = stmt.column_count();
    stmt.query_map([], |r| (0..width).map(|i| r.get(i)).collect())
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The stored `physical_name` and `index_tables` of `table`, read directly.
pub(crate) fn stored_names(path: &str, table: &str) -> (Option<String>, Option<String>) {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT physical_name, index_tables FROM _tables WHERE table_name = ?1",
            [table],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}

/// The `index_tables` of `table` as a map.
pub(crate) fn index_tables(path: &str, table: &str) -> HashMap<String, String> {
    stored_names(path, table)
        .1
        .map(|json| serde_json::from_str(&json).unwrap())
        .unwrap_or_default()
}

/// The SQLite table names in the file at `path`.
pub(crate) fn sqlite_tables(path: &str) -> HashSet<String> {
    let conn = Connection::open(path).unwrap();
    conn.prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// The recorded schema version of the file at `path`.
pub(crate) fn recorded(path: &str) -> Option<String> {
    Connection::open(path)
        .unwrap()
        .query_row(
            "SELECT value FROM _config WHERE key = 'schema_version'",
            [],
            |r| r.get(0),
        )
        .optional()
        .unwrap()
}

/// Move every table and index a build from 1.9.0 on stored under an encoded
/// name to the name a build before schema version 13 gave it, and clear the
/// names `_tables` records, so a file this build wrote reads as an older one.
/// The SQLite indexes on each moved table are named after it, as an older
/// build named them. The columns stay; the open that adds them leaves ones
/// already there alone.
pub(crate) fn store_under_old_names(conn: &Connection) {
    let rows: Vec<(String, Option<String>, Option<String>)> = conn
        .prepare("SELECT table_name, physical_name, index_tables FROM _tables")
        .unwrap()
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    for (table, physical, mapped) in rows {
        let rename = |from: &str, to: &str| {
            conn.execute_batch(&format!(
                "ALTER TABLE \"{}\" RENAME TO \"{}\"",
                escape(from),
                escape(to)
            ))
            .unwrap();
            // SQLite keeps an index's name when its table is renamed.
            let indexes: Vec<(String, String)> = conn
                .prepare(
                    "SELECT name, sql FROM sqlite_master \
                     WHERE type = 'index' AND tbl_name = ?1 AND sql IS NOT NULL",
                )
                .unwrap()
                .query_map([to], |row| Ok((row.get(0)?, row.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            for (name, sql) in indexes {
                let Some(suffix) = name.strip_prefix(from) else {
                    continue;
                };
                let renamed = format!("{to}{suffix}");
                let sql = sql.replacen(
                    &format!("\"{}\"", escape(&name)),
                    &format!("\"{}\"", escape(&renamed)),
                    1,
                );
                conn.execute_batch(&format!("DROP INDEX \"{}\"; {sql};", escape(&name)))
                    .unwrap();
            }
        };
        if let Some(physical) = physical {
            rename(&physical, &table);
        }
        let mapped: HashMap<String, String> = mapped
            .map(|json| serde_json::from_str(&json).unwrap())
            .unwrap_or_default();
        for (key, stored) in mapped {
            let (kind, index) = key.split_once(':').unwrap();
            let kind = IndexKind::ALL
                .into_iter()
                .find(|k| k.as_str() == kind)
                .unwrap();
            rename(&stored, &pre_19_index_name(&table, kind, index));
        }
    }
    conn.execute_batch("UPDATE _tables SET physical_name = NULL, index_tables = NULL")
        .unwrap();
}
