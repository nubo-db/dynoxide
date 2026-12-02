//! The SQLite tables a DynamoDB table's items and indexes are stored in.
//!
//! A table created before schema version 13 is stored in an SQLite table of
//! its own name, and each of its indexes in `{table}::{kind}::{index}`. SQLite
//! compares table names ignoring case and keeps `sqlite_` names for itself, so
//! those names can clash. A table or index created from schema version 13 on
//! is stored under an encoded name instead (see
//! [`encoded_table_name`](super::sql_builders::encoded_table_name)), recorded
//! in `_tables`.
//!
//! Every method that reads or writes a data or index table takes a
//! [`DataTable`] or [`IndexTable`] rather than a DynamoDB name, and both are
//! made only from a table's metadata row (or, for the open's steps on a file
//! below schema version 13, from the name an older build used). So a DynamoDB
//! name can't reach SQL where a stored name belongs.

use std::borrow::Cow;

use crate::errors::{DynoxideError, Result};

/// The kinds of index a table can have, each kept in SQLite tables of its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum IndexKind {
    Gsi,
    Lsi,
    Vector,
}

impl IndexKind {
    /// Every kind, in the order a table's indexes are visited.
    pub const ALL: [IndexKind; 3] = [IndexKind::Gsi, IndexKind::Lsi, IndexKind::Vector];

    /// The kind as it appears in an index table's name and an `index_tables`
    /// key.
    pub fn as_str(self) -> &'static str {
        match self {
            IndexKind::Gsi => "gsi",
            IndexKind::Lsi => "lsi",
            IndexKind::Vector => "vector",
        }
    }
}

/// The SQLite table a DynamoDB table's items are stored in. Get one from
/// [`TableMetadata::data_table`](crate::storage::TableMetadata::data_table).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DataTable<'a>(&'a str);

impl<'a> DataTable<'a> {
    /// The data table of `table` in a file below schema version 13, where
    /// every table is stored under its own name. Only the open's steps for
    /// such a file, and the fallback in [`data_table`], may call this.
    pub(crate) fn pre_19(table: &'a str) -> Self {
        Self(table)
    }

    /// The data table SQLite holds under `name`, for tests that write to
    /// one directly.
    #[cfg(test)]
    pub(crate) fn named_for_tests(name: &'a str) -> Self {
        Self(name)
    }

    /// The SQLite table's name.
    pub fn name(self) -> &'a str {
        self.0
    }

    /// The name with embedded double quotes doubled, to put between double
    /// quotes in SQL.
    pub(crate) fn escaped(self) -> String {
        escape(self.0)
    }
}

/// The SQLite table one index's entries are stored in. Get one from
/// [`TableMetadata::index_table`](crate::storage::TableMetadata::index_table).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexTable<'a>(Cow<'a, str>);

impl<'a> IndexTable<'a> {
    /// The index table of `table`'s index `index` in a file below schema
    /// version 13: `{table}::{kind}::{index}`. Only the open's steps for such
    /// a file, and the fallback in [`index_table`], may call this.
    pub(crate) fn pre_19(table: &str, kind: IndexKind, index: &str) -> IndexTable<'static> {
        IndexTable(Cow::Owned(format!("{table}::{}::{index}", kind.as_str())))
    }

    /// The SQLite table's name.
    pub fn name(&self) -> &str {
        &self.0
    }

    /// The name with embedded double quotes doubled, to put between double
    /// quotes in SQL.
    pub(crate) fn escaped(&self) -> String {
        escape(&self.0)
    }

    /// The same table, owning its name.
    pub fn into_owned(self) -> IndexTable<'static> {
        IndexTable(Cow::Owned(self.0.into_owned()))
    }
}

/// The SQLite table one on-demand backup's items are kept in:
/// `b::{backup id}`. No DynamoDB name holds a colon and every table Dynoxide
/// stores a DynamoDB table in starts `t::` or is named for the DynamoDB table,
/// so the name can't be taken by anything else. It has no `hash_prefix`
/// column, so nothing that walks data tables takes it for one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupTable(String);

impl BackupTable {
    /// The table backup `backup_id` keeps its items in. The id is the part
    /// of the backup's ARN after `/backup/`: digits, a hyphen and hex.
    pub fn for_backup(backup_id: &str) -> Self {
        BackupTable(format!("b::{backup_id}"))
    }

    /// The SQLite table's name.
    pub fn name(&self) -> &str {
        &self.0
    }

    /// The name with embedded double quotes doubled, to put between double
    /// quotes in SQL.
    pub(crate) fn escaped(&self) -> String {
        escape(&self.0)
    }
}

/// The table SQLite holds under `name` as an index table, when the name is
/// shaped like a GSI's or an LSI's under either naming above: it holds
/// `::gsi::` or `::lsi::`, which no DynamoDB name, no data table and none of
/// Dynoxide's own tables can. For the open, which looks for index tables an
/// earlier build made without reading any table's metadata.
pub(crate) fn secondary_index_table_named(name: &str) -> Option<IndexTable<'_>> {
    [IndexKind::Gsi, IndexKind::Lsi]
        .iter()
        .any(|kind| name.contains(&format!("::{}::", kind.as_str())))
        .then_some(IndexTable(Cow::Borrowed(name)))
}

#[cfg(test)]
impl<'a> DataTable<'a> {
    /// A data table of any name, for tests of the SQL built against it.
    pub(crate) fn named(name: &'a str) -> Self {
        Self(name)
    }
}

#[cfg(test)]
impl IndexTable<'static> {
    /// `table`'s `kind` index `index`, stored as builds before 1.9.0 stored
    /// it, for tests of the SQL built against it.
    pub(crate) fn named(table: &str, kind: IndexKind, index: &str) -> Self {
        IndexTable(Cow::Owned(format!("{table}::{}::{index}", kind.as_str())))
    }
}

/// Escape embedded double quotes so a name is safe to put between double
/// quotes in SQL.
pub(crate) fn escape(name: &str) -> String {
    name.replace('"', "\"\"")
}

/// The data table of the `_tables` row for `table`, whose `physical_name` is
/// `physical`: the stored name, or for a row that has none, as every row
/// recorded before schema version 13 has, the table's own name.
pub(crate) fn data_table<'a>(table: &'a str, physical: Option<&'a str>) -> DataTable<'a> {
    match physical {
        Some(physical) => DataTable(physical),
        None => DataTable::pre_19(table),
    }
}

/// The index table of `table`'s `kind` index `index`, from the row's
/// `physical_name` and `index_tables`.
///
/// The name `index_tables` records for it when there is one. Otherwise, for a
/// row with no `physical_name`, the name a build before schema version 13
/// gave it. A row with a `physical_name` records every one of its indexes, so
/// an index missing from it is an error rather than a reason to fall back:
/// the older name could reach another table's index, since SQLite compares
/// names ignoring case.
pub(crate) fn index_table<'a>(
    table: &str,
    physical: Option<&str>,
    index_tables: Option<&'a str>,
    kind: IndexKind,
    index: &str,
) -> Result<IndexTable<'a>> {
    if let Some(json) = index_tables
        && let Some(name) = lookup(json, kind, index)?
    {
        return Ok(IndexTable(name));
    }
    if physical.is_some() {
        return Err(DynoxideError::InternalServerError(format!(
            "table {table} records no SQLite table for its {} index {index}",
            kind.as_str()
        )));
    }
    Ok(IndexTable::pre_19(table, kind, index))
}

/// The value `index_tables` (a JSON object of strings) holds for
/// `{kind}:{index}`, if any.
///
/// Every request that touches an index asks this, so the usual object, one
/// this build wrote with no escapes in it, is read in place without building
/// a map. Anything else is parsed in full.
fn lookup<'a>(json: &'a str, kind: IndexKind, index: &str) -> Result<Option<Cow<'a, str>>> {
    if !json.contains('\\')
        && let Some(found) = lookup_plain(json, kind, index)
    {
        return Ok(found.map(Cow::Borrowed));
    }
    let map: std::collections::BTreeMap<String, String> = serde_json::from_str(json)
        .map_err(|e| DynoxideError::InternalServerError(format!("Bad index_tables JSON: {e}")))?;
    let key = format!("{}:{index}", kind.as_str());
    Ok(map.get(&key).cloned().map(Cow::Owned))
}

/// [`lookup`] over an object whose strings hold no escapes, without
/// allocating. `None` when `json` isn't such an object, for the caller to
/// parse it in full.
fn lookup_plain<'a>(json: &'a str, kind: IndexKind, index: &str) -> Option<Option<&'a str>> {
    let mut rest = json.trim().strip_prefix('{')?.trim_start();
    if let Some(after) = rest.strip_prefix('}') {
        return after.trim().is_empty().then_some(None);
    }
    let mut found = None;
    loop {
        let (key, after) = plain_string(rest)?;
        let after = after.trim_start().strip_prefix(':')?.trim_start();
        let (value, after) = plain_string(after)?;
        if found.is_none()
            && key
                .strip_prefix(kind.as_str())
                .and_then(|k| k.strip_prefix(':'))
                == Some(index)
        {
            found = Some(value);
        }
        let after = after.trim_start();
        if let Some(after) = after.strip_prefix(',') {
            rest = after.trim_start();
        } else {
            let after = after.strip_prefix('}')?;
            return after.trim().is_empty().then_some(found);
        }
    }
}

/// A JSON string with no escapes at the start of `s`, and what follows it.
fn plain_string(s: &str) -> Option<(&str, &str)> {
    let s = s.strip_prefix('"')?;
    let end = s.find('"')?;
    Some((&s[..end], &s[end + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(json: &str) -> Vec<Option<String>> {
        [
            (IndexKind::Gsi, "byG"),
            (IndexKind::Lsi, "byG"),
            (IndexKind::Gsi, "BYG"),
            (IndexKind::Vector, "v"),
            (IndexKind::Gsi, "by"),
        ]
        .into_iter()
        .map(|(kind, index)| lookup(json, kind, index).unwrap().map(|n| n.into_owned()))
        .collect()
    }

    #[test]
    fn the_plain_reading_agrees_with_a_full_parse() {
        let json = r#"{"gsi:BYG":"b","gsi:byG":"a","lsi:byG":"c","vector:v":"d"}"#;
        let expected = [
            Some("a".to_string()),
            Some("c".to_string()),
            Some("b".to_string()),
            Some("d".to_string()),
            None,
        ];
        assert_eq!(names(json), expected);
        // Spacing, and escapes, which only the full parse reads.
        assert_eq!(
            names(
                " { \"gsi:BYG\" : \"b\" ,\"gsi:byG\":\"a\", \"lsi:byG\":\"c\",\"vector:v\":\"d\" } "
            ),
            expected
        );
        assert_eq!(
            names(r#"{"gsi:BYG":"b","gsi:byG":"a","lsi:byG":"c","vector:v":"d"}"#),
            expected
        );
        assert_eq!(names("{}"), [None, None, None, None, None]);
        assert!(lookup("{\"gsi:byG\":", IndexKind::Gsi, "byG").is_err());
        assert!(lookup("[]", IndexKind::Gsi, "byG").is_err());
    }

    #[test]
    fn a_plain_object_is_read_without_a_full_parse() {
        let json = r#"{"gsi:byG":"a","lsi:byG":"c"}"#;
        assert_eq!(lookup_plain(json, IndexKind::Lsi, "byG"), Some(Some("c")));
        assert_eq!(lookup_plain(json, IndexKind::Gsi, "x"), Some(None));
        assert_eq!(lookup_plain("{\"a\":1}", IndexKind::Gsi, "a"), None);
    }

    /// Index tables under both namings are told from data tables, vector
    /// tables and Dynoxide's own.
    #[test]
    fn a_secondary_index_table_is_told_by_its_name() {
        use crate::storage_backend::sql_builders::{encoded_index_name, encoded_table_name};
        let index = [
            IndexTable::pre_19("Ties", IndexKind::Gsi, "g-all")
                .name()
                .to_string(),
            IndexTable::pre_19("Ties", IndexKind::Lsi, "l-all")
                .name()
                .to_string(),
            encoded_index_name("Ties", IndexKind::Gsi, "g-all"),
            encoded_index_name("Ties", IndexKind::Lsi, "l-all"),
        ];
        for name in &index {
            assert_eq!(
                secondary_index_table_named(name).map(|t| t.name().to_string()),
                Some(name.clone())
            );
        }
        let other = [
            "Ties".to_string(),
            encoded_table_name("Ties"),
            IndexTable::pre_19("Ties", IndexKind::Vector, "v")
                .name()
                .to_string(),
            encoded_index_name("Ties", IndexKind::Vector, "v"),
            "_tables".to_string(),
            "_dynoxide::streams".to_string(),
        ];
        for name in &other {
            assert!(secondary_index_table_named(name).is_none(), "{name}");
        }
    }

    #[test]
    fn a_row_without_a_physical_name_falls_back_and_one_with_it_does_not() {
        let found = index_table("Users", None, Some("{}"), IndexKind::Gsi, "byG").unwrap();
        assert_eq!(found.name(), "Users::gsi::byG");
        let found = index_table("Users", None, None, IndexKind::Lsi, "byL").unwrap();
        assert_eq!(found.name(), "Users::lsi::byL");
        let mapped = r#"{"gsi:byG":"t::55::gsi::62"}"#;
        let found = index_table("Users", None, Some(mapped), IndexKind::Gsi, "byG").unwrap();
        assert_eq!(found.name(), "t::55::gsi::62");
        let found = index_table("U", Some("t::55"), Some(mapped), IndexKind::Gsi, "byG").unwrap();
        assert_eq!(found.name(), "t::55::gsi::62");
        for json in [Some(mapped), Some("{}"), None] {
            let error = index_table("Users", Some("t::55"), json, IndexKind::Gsi, "BYG")
                .unwrap_err()
                .to_string();
            assert!(error.contains("no SQLite table"), "{error}");
        }
        assert_eq!(data_table("Users", None).name(), "Users");
        assert_eq!(data_table("Users", Some("t::55")).name(), "t::55");
    }

    /// Every Rust file under `src`, with its path relative to `src`.
    fn sources() -> Vec<(String, String)> {
        fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut Vec<(String, String)>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(&path, root, out);
                } else if path.extension().is_some_and(|e| e == "rs") {
                    let name = path
                        .strip_prefix(root)
                        .unwrap()
                        .to_string_lossy()
                        .into_owned();
                    out.push((
                        name.replace('\\', "/"),
                        std::fs::read_to_string(&path).unwrap(),
                    ));
                }
            }
        }
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut out = Vec::new();
        walk(&root, &root, &mut out);
        out.sort();
        out
    }

    /// The part of a file outside its unit tests.
    fn without_tests(text: &str) -> &str {
        let end = text.find("\nmod tests {").unwrap_or(text.len());
        &text[..end]
    }

    /// The names builds before 1.9.0 gave are made only by the fallback here
    /// and by the open's steps for files below schema version 13, which run
    /// before any table has a name of its own. A new call site is a request
    /// that can reach another table's SQLite table, since SQLite compares
    /// names ignoring case.
    #[test]
    fn the_names_before_1_9_are_made_only_where_they_are_allowed() {
        let found: Vec<(String, usize)> = sources()
            .iter()
            .map(|(name, text)| (name.clone(), without_tests(text).matches("pre_19(").count()))
            .filter(|(_, count)| *count > 0)
            .collect();
        let expected = [
            // The open's step that rebuilds multi-attribute GSIs.
            ("actions/gsi.rs", 2),
            // The fixtures of files an older build wrote, for tests.
            ("actions/pre_19_files.rs", 5),
            // The open's steps that fill in hash prefixes and give tables
            // names of their own.
            ("actions/schema_migrations.rs", 3),
            // The open's step that recomputes the sizes of tables with vector
            // indexes.
            ("actions/vector_index.rs", 1),
            // The native open's steps for files below schema version 6.
            ("storage.rs", 3),
            // The two constructors and the fallback for a row with no names.
            ("storage_backend/names.rs", 4),
            // The browser harness's fixtures of files older builds wrote.
            ("wasm_harness.rs", 6),
        ]
        .map(|(name, count)| (name.to_string(), count));
        assert_eq!(found, expected);
    }

    /// No SQL outside this module spells an index table's name out, as
    /// `{table}::gsi::{index}` and the like, rather than taking it from a
    /// table's metadata.
    #[test]
    fn no_index_table_name_is_spelt_out_elsewhere() {
        let patterns = ["::gsi::", "::lsi::", "::vector::", "}::{", "::{}::"];
        let mut checked = 0;
        let mut found = Vec::new();
        for (name, text) in sources() {
            if name == "storage_backend/names.rs"
                || name == "actions/pre_19_files.rs"
                || name.ends_with("_tests.rs")
            {
                continue;
            }
            for (number, line) in without_tests(&text).lines().enumerate() {
                let code = line.trim_start();
                if code.starts_with("//") || !code.contains('"') {
                    continue;
                }
                checked += 1;
                if patterns.iter().any(|p| code.contains(p)) {
                    found.push(format!("{name}:{}: {code}", number + 1));
                }
            }
        }
        assert!(
            checked > 1000,
            "only {checked} lines with a string were read"
        );
        assert!(found.is_empty(), "{found:#?}");
    }
}
