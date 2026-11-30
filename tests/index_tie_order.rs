//! The order a secondary index returns rows that share its whole key.
//!
//! DynamoDB orders such rows by a digest of the base table key rather than by
//! the key itself, and a descending read returns the exact reverse. The orders
//! in the `const` tables below were recorded on DynamoDB, and each says where,
//! when and by which operation. An assertion that goes past what was recorded,
//! such as a descending read of a group recorded ascending only or a page that
//! ends inside a group, follows from the rule and says so.

use dynoxide::Database;
use serde_json::{Value, json};

/// A local index on `(pk, l)`: 24 rows of partition `H`, all with `l = t`, by
/// table sort key. Recorded by an ascending Query in eu-west-2 and us-east-1
/// on 12 November 2026; a second partition holding the same sort keys came
/// back in the same order.
const LOCAL_24: [&str; 24] = [
    "k00", "k01", "k07", "k23", "k06", "k02", "k05", "k13", "k12", "k03", "k09", "k14", "k18",
    "k16", "k17", "k11", "k15", "k10", "k19", "k20", "k08", "k21", "k04", "k22",
];

/// The same index: 19 rows of partition `W`, all with `l = t`, with sort keys
/// of mixed lengths. Recorded by an ascending Query in eu-west-2 and us-east-1
/// on 12 November 2026.
const LOCAL_19: [&str; 19] = [
    "row-1", "row-3", "2", "aa", "h", "1", "row-2", "f", "b", "ba", "ab", "0", "c", "d", "row-4",
    "g", "10", "e", "a",
];

/// The same index: six rows of partition `tie`, all with `l = t`. Recorded by
/// Query in both directions and by an ascending PartiQL SELECT, in eu-west-2
/// and us-east-1 and in a second account in eu-west-2, on 5 November 2026. A
/// table holding four of the rows, `row-a` to `row-d`, was recorded the same
/// day in eu-west-2 and us-east-1 by Query and by PartiQL SELECT in both
/// directions, the descending SELECT with `ORDER BY l DESC`: the four came
/// back in the order they hold here, and in its reverse.
const LOCAL_6: [&str; 6] = ["row-b", "row-a", "row-c", "row-f", "row-d", "row-e"];

/// The same index: three rows each of partitions `N` and `O`, all with
/// `l = t`. Recorded by Query in both directions and by an ascending PartiQL
/// SELECT in eu-west-2 on 12 November 2026.
const LOCAL_N: [&str; 3] = ["b2", "b3", "b1"];
const LOCAL_O: [&str; 3] = ["aa", "zz", "mm"];

/// The same index: the two rows of partition `k` with `l = b`. Recorded by an
/// ascending PartiQL SELECT in eu-west-2 and us-east-1 on 3 and 5 November
/// 2026 and by a descending one on 5 November, and for two more partitions
/// holding the same rows by Query in both directions in eu-west-2 on
/// 12 November 2026.
const LOCAL_PAIR: [&str; 2] = ["row-3", "row-2"];

/// A global index on `(g, l)`, which shares no attribute with the table key:
/// the six rows of table partition `tie`, all with `g = tie` and `l = t`.
/// Recorded by Query in both directions in eu-west-2 and us-east-1 and in a
/// second account in eu-west-2 on 5 November 2026. A table holding four of
/// the rows, `row-a` to `row-d`, was recorded the same day in eu-west-2 and
/// us-east-1 by Query in both directions and by an ascending PartiQL SELECT.
const GLOBAL_6: [(&str, &str); 6] = [
    ("tie", "row-a"),
    ("tie", "row-f"),
    ("tie", "row-b"),
    ("tie", "row-e"),
    ("tie", "row-d"),
    ("tie", "row-c"),
];

/// The same index: three rows with `g = tie` and `l = x` that differ in their
/// table partition key alone. Recorded by an ascending Query in the same
/// places on the same day.
const GLOBAL_ACROSS_PARTITIONS: [(&str, &str); 3] =
    [("p-c", "row-x"), ("p-a", "row-x"), ("p-b", "row-x")];

/// The two key values of one partition of the index below, and its rows.
type TwoHashPartition = (
    &'static str,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// A global index whose key is two partition key attributes, `(h1, h2)`, and
/// no sort key: the rows of each of its twelve partitions, by table key.
/// Recorded by a Scan of the index in eu-west-2 and us-east-1 on
/// 6 November 2026. Only the order inside each partition is used here: the
/// order of the partitions themselves is the Scan's own.
const GLOBAL_TWO_HASH: [TwoHashPartition; 12] = [
    (
        "a",
        "0",
        &[
            ("p12", "row-1"),
            ("k", "row-1"),
            ("p00", "row-1"),
            ("p24", "row-1"),
            ("p36", "row-1"),
        ],
    ),
    (
        "a",
        "1",
        &[
            ("k", "row-2"),
            ("p33", "row-1"),
            ("p09", "row-1"),
            ("p21", "row-1"),
        ],
    ),
    (
        "a",
        "2",
        &[
            ("p30", "row-1"),
            ("p06", "row-1"),
            ("k", "row-3"),
            ("p18", "row-1"),
        ],
    ),
    (
        "a",
        "3",
        &[
            ("p15", "row-1"),
            ("k", "row-4"),
            ("p27", "row-1"),
            ("p03", "row-1"),
            ("p39", "row-1"),
        ],
    ),
    (
        "b",
        "0",
        &[("p28", "row-1"), ("p16", "row-1"), ("p04", "row-1")],
    ),
    (
        "b",
        "1",
        &[
            ("p13", "row-1"),
            ("p37", "row-1"),
            ("p01", "row-1"),
            ("p25", "row-1"),
        ],
    ),
    (
        "b",
        "2",
        &[("p22", "row-1"), ("p10", "row-1"), ("p34", "row-1")],
    ),
    (
        "b",
        "3",
        &[("p07", "row-1"), ("p31", "row-1"), ("p19", "row-1")],
    ),
    (
        "c",
        "0",
        &[("p08", "row-1"), ("p32", "row-1"), ("p20", "row-1")],
    ),
    (
        "c",
        "1",
        &[("p17", "row-1"), ("p29", "row-1"), ("p05", "row-1")],
    ),
    (
        "c",
        "2",
        &[
            ("p26", "row-1"),
            ("p14", "row-1"),
            ("p38", "row-1"),
            ("p02", "row-1"),
        ],
    ),
    (
        "c",
        "3",
        &[("p23", "row-1"), ("p11", "row-1"), ("p35", "row-1")],
    ),
];

/// A global index on one attribute, with no sort key: two rows of one table
/// partition. Recorded by an ascending PartiQL SELECT in eu-west-2 on
/// 15 August 2026.
const GLOBAL_HASH_ONLY: [(&str, &str); 2] = [("p", "s1"), ("p", "s4")];

/// A global index whose sort key is the table's sort key: two rows that
/// differ in their table partition key alone. Recorded by an ascending
/// PartiQL SELECT in eu-west-2 and us-east-1 on 3 November 2026. It is the
/// only recording of this shape, and one pair cannot tell the digest of the
/// partition key from the partition key itself.
const GLOBAL_ON_TABLE_SORT_KEY: [(&str, &str); 2] = [("tie-a", "row-2"), ("tie-b", "row-2")];

const TABLE: &str = "Ties";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

fn s(value: &str) -> Value {
    json!({"S": value})
}

/// The table the orders were recorded on, with every index shape on it and
/// no rows.
fn empty_table() -> Database {
    let db = Database::memory().unwrap();
    let string = |name: &str| json!({"AttributeName": name, "AttributeType": "S"});
    let global = |name: &str, keys: Value| json!({"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": "ALL"}});
    db.create_table(request(json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            string("pk"), string("sk"), string("l"), string("g"), string("h1"),
            {"AttributeName": "h2", "AttributeType": "N"},
            string("gh"), string("gs")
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
        "GlobalSecondaryIndexes": [
            global("g-all", json!([
                {"AttributeName": "g", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ])),
            global("two-hash", json!([
                {"AttributeName": "h1", "KeyType": "HASH"},
                {"AttributeName": "h2", "KeyType": "HASH"}
            ])),
            global("hash-only", json!([{"AttributeName": "gh", "KeyType": "HASH"}])),
            global("on-sk", json!([
                {"AttributeName": "gs", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ]))
        ]
    })))
    .unwrap();
    db
}

/// The six rows of partition `tie` and the three that share their global
/// index partition from other table partitions, in neither key order nor
/// the order they come back in.
fn tie_rows() -> Vec<Value> {
    let mut items: Vec<Value> = Vec::new();
    for sk in ["row-d", "row-f", "row-a", "row-c", "row-e", "row-b"] {
        items.push(json!({"pk": s("tie"), "sk": s(sk), "l": s("t"), "g": s("tie")}));
    }
    for pk in ["p-b", "p-c", "p-a"] {
        items.push(json!({"pk": s(pk), "sk": s("row-x"), "l": s("x"), "g": s("tie")}));
    }
    items
}

/// That table with the rows of every recorded group.
fn setup() -> Database {
    let db = empty_table();
    let mut items = tie_rows();
    for (sk, l, h2) in [
        ("row-3", "b", "2"),
        ("row-1", "a", "0"),
        ("row-4", "c", "3"),
        ("row-2", "b", "1"),
    ] {
        items.push(json!({
            "pk": s("k"), "sk": s(sk), "l": s(l), "g": s("k"), "h1": s("a"), "h2": {"N": h2}
        }));
    }
    for (pk, sks) in [
        ("H", LOCAL_24.as_slice()),
        ("W", LOCAL_19.as_slice()),
        ("N", LOCAL_N.as_slice()),
        ("O", LOCAL_O.as_slice()),
    ] {
        let mut sorted = sks.to_vec();
        sorted.sort_unstable();
        for sk in sorted {
            items.push(json!({"pk": s(pk), "sk": s(sk), "l": s("t")}));
        }
    }
    let mut two_hash: Vec<(&str, &str, &str, &str)> = GLOBAL_TWO_HASH
        .iter()
        .flat_map(|(h1, h2, rows)| rows.iter().map(move |(pk, sk)| (*pk, *sk, *h1, *h2)))
        .filter(|(pk, ..)| *pk != "k")
        .collect();
    two_hash.sort_unstable();
    for (pk, sk, h1, h2) in two_hash {
        items.push(json!({"pk": s(pk), "sk": s(sk), "h1": s(h1), "h2": {"N": h2}}));
    }
    for sk in ["s4", "s1"] {
        items.push(json!({"pk": s("p"), "sk": s(sk), "gh": s("x")}));
    }
    for pk in ["tie-b", "tie-a"] {
        items.push(json!({"pk": s(pk), "sk": s("row-2"), "gs": s("tie")}));
    }
    for item in items {
        db.put_item(request(json!({"TableName": TABLE, "Item": item})))
            .unwrap();
    }
    db
}

type Row = (String, String);

fn row(item: &dynoxide::types::Item) -> Row {
    let value = serde_json::to_value(item).unwrap();
    let text = |name: &str| value[name]["S"].as_str().unwrap().to_string();
    (text("pk"), text("sk"))
}

fn rows(pairs: &[(&str, &str)]) -> Vec<Row> {
    pairs
        .iter()
        .map(|(pk, sk)| (pk.to_string(), sk.to_string()))
        .collect()
}

fn in_partition(pk: &str, sks: &[&str]) -> Vec<Row> {
    sks.iter()
        .map(|sk| (pk.to_string(), sk.to_string()))
        .collect()
}

fn reversed(mut rows: Vec<Row>) -> Vec<Row> {
    rows.reverse();
    rows
}

/// The tied groups of `tie_rows`, read through both indexes in both
/// directions. Descending reads of the three rows across partitions weren't
/// recorded: the reverse rule.
fn assert_tie_rows_in_order(db: &Database, written_by: &str) {
    for (read, recorded) in [
        (local("tie", "t"), in_partition("tie", &LOCAL_6)),
        (global("tie", "t"), rows(&GLOBAL_6)),
        (global("tie", "x"), rows(&GLOBAL_ACROSS_PARTITIONS)),
    ] {
        let index = read.index;
        assert_eq!(
            query(db, &read, true, None),
            recorded,
            "{written_by}, {index}"
        );
        assert_eq!(
            query(db, &read, false, None),
            reversed(recorded),
            "{written_by}, {index}, descending"
        );
    }
}

/// One index read: a key condition and its values.
#[derive(Clone)]
struct Read {
    index: &'static str,
    condition: &'static str,
    values: Value,
}

fn local(pk: &str, l: &str) -> Read {
    Read {
        index: "l-all",
        condition: "pk = :p AND l = :l",
        values: json!({":p": s(pk), ":l": s(l)}),
    }
}

fn global(g: &str, l: &str) -> Read {
    Read {
        index: "g-all",
        condition: "g = :g AND l = :l",
        values: json!({":g": s(g), ":l": s(l)}),
    }
}

/// Every page of a Query, each page checked against `limit`, with `between`
/// run on each `LastEvaluatedKey` before the page after it is read.
fn query_pages(
    db: &Database,
    read: &Read,
    forward: bool,
    limit: Option<usize>,
    mut between: impl FnMut(&Value),
) -> Vec<Row> {
    let mut out = Vec::new();
    let mut start: Option<Value> = None;
    loop {
        let mut body = json!({
            "TableName": TABLE,
            "IndexName": read.index,
            "KeyConditionExpression": read.condition,
            "ExpressionAttributeValues": read.values,
            "ScanIndexForward": forward
        });
        if let Some(limit) = limit {
            body["Limit"] = json!(limit);
        }
        if let Some(start) = &start {
            body["ExclusiveStartKey"] = start.clone();
        }
        let page = db.query(request(body)).unwrap();
        let items = page.items.unwrap_or_default();
        if let Some(limit) = limit {
            assert!(items.len() <= limit, "a page of {} rows", items.len());
        }
        out.extend(items.iter().map(row));
        match page.last_evaluated_key {
            Some(key) => {
                let key = serde_json::to_value(key).unwrap();
                between(&key);
                start = Some(key);
            }
            None => return out,
        }
    }
}

fn query(db: &Database, read: &Read, forward: bool, limit: Option<usize>) -> Vec<Row> {
    query_pages(db, read, forward, limit, |_| {})
}

/// Every page of a Scan of an index, as [`query_pages`] reads a Query.
fn scan_pages(
    db: &Database,
    index: &str,
    limit: Option<usize>,
    mut between: impl FnMut(&Value),
) -> Vec<dynoxide::types::Item> {
    let mut out = Vec::new();
    let mut start: Option<Value> = None;
    loop {
        let mut body = json!({"TableName": TABLE, "IndexName": index});
        if let Some(limit) = limit {
            body["Limit"] = json!(limit);
        }
        if let Some(start) = &start {
            body["ExclusiveStartKey"] = start.clone();
        }
        let page = db.scan(request(body)).unwrap();
        let items = page.items.unwrap_or_default();
        if let Some(limit) = limit {
            assert!(items.len() <= limit, "a page of {} rows", items.len());
        }
        out.extend(items);
        match page.last_evaluated_key {
            Some(key) => {
                let key = serde_json::to_value(key).unwrap();
                between(&key);
                start = Some(key);
            }
            None => return out,
        }
    }
}

/// Every page of a PartiQL SELECT, with `between` run before each page after
/// the first, given the last row of the page before it.
fn select_pages(
    db: &Database,
    statement: &str,
    limit: Option<usize>,
    mut between: impl FnMut(&Row),
) -> Vec<Row> {
    let mut out: Vec<Row> = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut body = json!({"Statement": statement});
        if let Some(limit) = limit {
            body["Limit"] = json!(limit);
        }
        if let Some(token) = &token {
            body["NextToken"] = json!(token);
        }
        let page = db.execute_statement(request(body)).unwrap();
        let items = page.items.unwrap_or_default();
        if let Some(limit) = limit {
            assert!(items.len() <= limit, "a page of {} rows", items.len());
        }
        out.extend(items.iter().map(row));
        match page.next_token {
            Some(next) => {
                if let Some(last) = out.last() {
                    between(last);
                }
                token = Some(next);
            }
            None => return out,
        }
    }
}

fn select(db: &Database, statement: &str, limit: Option<usize>) -> Vec<Row> {
    select_pages(db, statement, limit, |_| {})
}

fn delete(db: &Database, pk: &str, sk: &str) {
    db.delete_item(request(json!({
        "TableName": TABLE,
        "Key": {"pk": s(pk), "sk": s(sk)}
    })))
    .unwrap();
}

const LOCAL_SELECT: &str = r#"SELECT * FROM "Ties"."l-all" WHERE pk = 'tie' AND l = 't'"#;
const GLOBAL_SELECT: &str = r#"SELECT * FROM "Ties"."g-all" WHERE g = 'tie' AND l = 't'"#;

#[test]
fn a_local_index_returns_tied_rows_in_the_recorded_order() {
    let db = setup();
    for (pk, l, recorded) in [
        ("tie", "t", LOCAL_6.as_slice()),
        ("N", "t", LOCAL_N.as_slice()),
        ("O", "t", LOCAL_O.as_slice()),
        ("k", "b", LOCAL_PAIR.as_slice()),
        ("H", "t", LOCAL_24.as_slice()),
        ("W", "t", LOCAL_19.as_slice()),
    ] {
        let recorded = in_partition(pk, recorded);
        assert_eq!(query(&db, &local(pk, l), true, None), recorded, "{pk}");
        // Recorded descending for the first four groups; for the two long
        // ones, the reverse rule the others show.
        assert_eq!(
            query(&db, &local(pk, l), false, None),
            reversed(recorded),
            "{pk}, descending"
        );
    }
}

#[test]
fn a_global_index_returns_tied_rows_in_the_recorded_order() {
    let db = setup();
    assert_eq!(query(&db, &global("tie", "t"), true, None), rows(&GLOBAL_6));
    assert_eq!(
        query(&db, &global("tie", "t"), false, None),
        reversed(rows(&GLOBAL_6))
    );
    assert_eq!(
        query(&db, &global("tie", "x"), true, None),
        rows(&GLOBAL_ACROSS_PARTITIONS)
    );
    // Not recorded descending: the reverse rule.
    assert_eq!(
        query(&db, &global("tie", "x"), false, None),
        reversed(rows(&GLOBAL_ACROSS_PARTITIONS))
    );
}

#[test]
fn a_select_qualified_by_an_index_returns_tied_rows_in_the_recorded_order() {
    let db = setup();
    assert_eq!(
        select(&db, LOCAL_SELECT, None),
        in_partition("tie", &LOCAL_6)
    );
    assert_eq!(
        select(&db, &format!("{LOCAL_SELECT} ORDER BY l DESC"), None),
        reversed(in_partition("tie", &LOCAL_6))
    );
    let pair = r#"SELECT * FROM "Ties"."l-all" WHERE pk = 'k' AND l = 'b'"#;
    assert_eq!(select(&db, pair, None), in_partition("k", &LOCAL_PAIR));
    assert_eq!(
        select(&db, &format!("{pair} ORDER BY l DESC"), None),
        reversed(in_partition("k", &LOCAL_PAIR))
    );
    assert_eq!(select(&db, GLOBAL_SELECT, None), rows(&GLOBAL_6));
    assert_eq!(
        select(
            &db,
            r#"SELECT * FROM "Ties"."hash-only" WHERE gh = 'x'"#,
            None
        ),
        rows(&GLOBAL_HASH_ONLY)
    );
    assert_eq!(
        select(
            &db,
            r#"SELECT * FROM "Ties"."on-sk" WHERE gs = 'tie' AND sk = 'row-2'"#,
            None
        ),
        rows(&GLOBAL_ON_TABLE_SORT_KEY)
    );
}

/// The rows of one partition of the two-attribute index, in the order `items`
/// holds them.
fn two_hash_partition(items: &[dynoxide::types::Item], h1: &str, h2: &str) -> Vec<Row> {
    items
        .iter()
        .filter(|item| {
            let value = serde_json::to_value(item).unwrap();
            value["h1"]["S"] == h1 && value["h2"]["N"] == h2
        })
        .map(row)
        .collect()
}

#[test]
fn a_scan_of_an_index_returns_each_tied_group_in_the_recorded_order() {
    let db = setup();
    let scanned = scan_pages(&db, "two-hash", None, |_| {});
    let total: usize = GLOBAL_TWO_HASH
        .iter()
        .map(|(_, _, group)| group.len())
        .sum();
    assert_eq!(scanned.len(), total);
    for (h1, h2, recorded) in GLOBAL_TWO_HASH {
        assert_eq!(
            two_hash_partition(&scanned, h1, h2),
            rows(recorded),
            "({h1}, {h2})"
        );
        // A Query of one partition wasn't recorded: it reads the same rows
        // of the same index, so it gives the Scan's order.
        let read = Read {
            index: "two-hash",
            condition: "h1 = :a AND h2 = :b",
            values: json!({":a": s(h1), ":b": {"N": h2}}),
        };
        assert_eq!(
            query(&db, &read, true, None),
            rows(recorded),
            "({h1}, {h2})"
        );
    }

    // Not recorded by Scan: the groups a Query was recorded for come back
    // from a Scan in the same order.
    let local: Vec<Row> = scan_pages(&db, "l-all", None, |_| {})
        .iter()
        .map(row)
        .collect();
    for (pk, recorded) in [
        ("tie", LOCAL_6.as_slice()),
        ("H", LOCAL_24.as_slice()),
        ("W", LOCAL_19.as_slice()),
    ] {
        let group: Vec<Row> = local.iter().filter(|(p, _)| p == pk).cloned().collect();
        assert_eq!(group, in_partition(pk, recorded), "{pk}");
    }
    let global: Vec<Row> = scan_pages(&db, "g-all", None, |_| {})
        .iter()
        .map(row)
        .filter(|(pk, _)| pk == "tie")
        .collect();
    assert_eq!(global, rows(&GLOBAL_6));
}

/// A page can end anywhere inside a tied group, and the next page carries on
/// from there: the pages of any size, put together, are the unpaged read. Not
/// recorded page by page; it follows from the order being one order.
#[test]
fn pages_cut_inside_a_tied_group_join_up_into_the_whole_order() {
    let db = setup();
    for limit in [1, 2, 5] {
        for (read, recorded) in [
            (local("tie", "t"), in_partition("tie", &LOCAL_6)),
            (local("H", "t"), in_partition("H", &LOCAL_24)),
            (local("W", "t"), in_partition("W", &LOCAL_19)),
            (global("tie", "t"), rows(&GLOBAL_6)),
            (global("tie", "x"), rows(&GLOBAL_ACROSS_PARTITIONS)),
        ] {
            assert_eq!(
                query(&db, &read, true, Some(limit)),
                recorded,
                "{} forwards, {limit} a page",
                read.index
            );
            assert_eq!(
                query(&db, &read, false, Some(limit)),
                reversed(recorded),
                "{} backwards, {limit} a page",
                read.index
            );
        }
        // A Query with no sort key condition crosses from one tied group
        // into the next.
        for (read, forward) in [
            (
                Read {
                    index: "l-all",
                    condition: "pk = :p",
                    values: json!({":p": s("k")}),
                },
                true,
            ),
            (
                Read {
                    index: "g-all",
                    condition: "g = :g",
                    values: json!({":g": s("tie")}),
                },
                false,
            ),
        ] {
            let whole = query(&db, &read, forward, None);
            assert!(whole.len() >= 4);
            assert_eq!(query(&db, &read, forward, Some(limit)), whole);
        }

        for index in ["l-all", "g-all", "two-hash", "hash-only", "on-sk"] {
            let whole = scan_pages(&db, index, None, |_| {});
            assert!(whole.len() >= 2, "{index}");
            assert_eq!(
                scan_pages(&db, index, Some(limit), |_| {}),
                whole,
                "a Scan of {index}, {limit} a page"
            );
        }

        assert_eq!(
            select(&db, LOCAL_SELECT, Some(limit)),
            in_partition("tie", &LOCAL_6)
        );
        assert_eq!(
            select(&db, &format!("{LOCAL_SELECT} ORDER BY l DESC"), Some(limit)),
            reversed(in_partition("tie", &LOCAL_6))
        );
        assert_eq!(select(&db, GLOBAL_SELECT, Some(limit)), rows(&GLOBAL_6));
        let partition = r#"SELECT * FROM "Ties"."l-all" WHERE pk = 'H'"#;
        assert_eq!(
            select(&db, partition, Some(limit)),
            in_partition("H", &LOCAL_24)
        );
    }
}

/// The key a page stops on names its place in the order by itself, so the
/// read carries on from there after that row is deleted: nothing is skipped
/// and nothing comes back twice.
#[test]
fn a_read_resumes_from_a_key_whose_row_has_been_deleted() {
    for forward in [true, false] {
        let db = setup();
        let recorded = if forward {
            in_partition("H", &LOCAL_24)
        } else {
            reversed(in_partition("H", &LOCAL_24))
        };
        let mut deleted = Vec::new();
        let read = query_pages(&db, &local("H", "t"), forward, Some(5), |key| {
            let sk = key["sk"]["S"].as_str().unwrap();
            delete(&db, "H", sk);
            deleted.push(sk.to_string());
        });
        assert_eq!(read, recorded, "forward {forward}");
        assert!(deleted.len() >= 4);
        let left = query(&db, &local("H", "t"), forward, None);
        assert_eq!(left.len(), recorded.len() - deleted.len());
    }

    let db = setup();
    let mut deleted: Vec<Row> = Vec::new();
    let read = query_pages(&db, &global("tie", "t"), true, Some(1), |key| {
        let key = (
            key["pk"]["S"].as_str().unwrap().to_string(),
            key["sk"]["S"].as_str().unwrap().to_string(),
        );
        delete(&db, &key.0, &key.1);
        deleted.push(key);
    });
    assert_eq!(read, rows(&GLOBAL_6));
    assert!(deleted.len() >= 5, "{deleted:?}");
    let left: Vec<Row> = rows(&GLOBAL_6)
        .into_iter()
        .filter(|row| !deleted.contains(row))
        .collect();
    assert_eq!(query(&db, &global("tie", "t"), true, None), left);

    let db = setup();
    let whole: Vec<Row> = scan_pages(&db, "l-all", None, |_| {})
        .iter()
        .map(row)
        .collect();
    let read: Vec<Row> = scan_pages(&db, "l-all", Some(7), |key| {
        delete(
            &db,
            key["pk"]["S"].as_str().unwrap(),
            key["sk"]["S"].as_str().unwrap(),
        );
    })
    .iter()
    .map(row)
    .collect();
    assert_eq!(read, whole);

    for statement in [
        LOCAL_SELECT.to_string(),
        format!("{LOCAL_SELECT} ORDER BY l DESC"),
    ] {
        let db = setup();
        let whole = select(&db, &statement, None);
        let read = select_pages(&db, &statement, Some(2), |(pk, sk)| delete(&db, pk, sk));
        assert_eq!(read, whole, "{statement}");
    }
}

/// Two base keys can give one digest: the bytes of the partition key and the
/// sort key run together, so `ab` + `c` and `a` + `bc` are the same bytes.
/// Such rows fall back to table key order. DynamoDB's order for them was not
/// recorded.
#[test]
fn rows_with_one_digest_fall_back_to_table_key_order() {
    let db = setup();
    for (pk, sk) in [("ab", "c"), ("a", "bc")] {
        db.put_item(request(json!({
            "TableName": TABLE,
            "Item": {"pk": s(pk), "sk": s(sk), "g": s("same"), "l": s("t")}
        })))
        .unwrap();
    }
    let ascending = rows(&[("a", "bc"), ("ab", "c")]);
    for limit in [None, Some(1)] {
        assert_eq!(query(&db, &global("same", "t"), true, limit), ascending);
        assert_eq!(
            query(&db, &global("same", "t"), false, limit),
            reversed(ascending.clone())
        );
    }
}

/// A row keeps its place when its item is written again, and takes its place
/// in another group when its index key changes.
#[test]
fn rewriting_an_item_keeps_its_row_in_digest_order() {
    let db = setup();
    let update = |sk: &str, expression: &str, values: Value| {
        db.update_item(request(json!({
            "TableName": TABLE,
            "Key": {"pk": s("tie"), "sk": s(sk)},
            "UpdateExpression": expression,
            "ExpressionAttributeValues": values
        })))
        .unwrap();
    };
    update("row-c", "SET n = :n", json!({":n": {"N": "1"}}));
    update("row-e", "SET l = :l", json!({":l": s("u")}));
    assert_eq!(
        query(&db, &local("tie", "t"), true, None),
        in_partition("tie", &["row-b", "row-a", "row-c", "row-f", "row-d"])
    );
    update("row-e", "SET l = :l", json!({":l": s("t")}));
    assert_eq!(
        query(&db, &local("tie", "t"), true, None),
        in_partition("tie", &LOCAL_6)
    );
    assert_eq!(query(&db, &global("tie", "t"), true, None), rows(&GLOBAL_6));
}

/// Number and binary base keys, and a table with no sort key, were not
/// recorded. They take the same rule, so what is checked is what any order
/// must give: pages of one row hold every row once, and a descending read is
/// the reverse of an ascending one.
#[test]
fn number_and_binary_base_keys_page_through_a_tied_group() {
    use base64::Engine;
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Numbers",
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "N"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })))
    .unwrap();
    db.create_table(request(json!({
        "TableName": "Blobs",
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "B"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "LocalSecondaryIndexes": [{
            "IndexName": "by-l",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })))
    .unwrap();
    let mut numbers = Vec::new();
    let mut blobs = Vec::new();
    for i in 0..17i32 {
        let number = format!("{}.{}", i * 37 - 200, i % 5);
        db.put_item(request(json!({
            "TableName": "Numbers",
            "Item": {"pk": {"N": number}, "g": s("x")}
        })))
        .unwrap();
        numbers.push(i);
        let bytes: Vec<u8> = (0..=i as u8).map(|b| b.wrapping_mul(53)).collect();
        let blob = base64::engine::general_purpose::STANDARD.encode(&bytes);
        db.put_item(request(json!({
            "TableName": "Blobs",
            "Item": {"pk": s("p"), "sk": {"B": blob}, "l": s("t")}
        })))
        .unwrap();
        blobs.push(i);
    }

    for (table, index, condition, values, key) in [
        ("Numbers", "by-g", "g = :g", json!({":g": s("x")}), "pk"),
        (
            "Blobs",
            "by-l",
            "pk = :p AND l = :l",
            json!({":p": s("p"), ":l": s("t")}),
            "sk",
        ),
    ] {
        let read = |forward: bool, limit: Option<usize>| -> Vec<String> {
            let mut out = Vec::new();
            let mut start: Option<Value> = None;
            loop {
                let mut body = json!({
                    "TableName": table,
                    "IndexName": index,
                    "KeyConditionExpression": condition,
                    "ExpressionAttributeValues": values,
                    "ScanIndexForward": forward
                });
                if let Some(limit) = limit {
                    body["Limit"] = json!(limit);
                }
                if let Some(start) = &start {
                    body["ExclusiveStartKey"] = start.clone();
                }
                let page = db.query(request(body)).unwrap();
                for item in page.items.unwrap_or_default() {
                    out.push(serde_json::to_value(&item).unwrap()[key].to_string());
                }
                match page.last_evaluated_key {
                    Some(k) => start = Some(serde_json::to_value(k).unwrap()),
                    None => return out,
                }
            }
        };
        let ascending = read(true, None);
        assert_eq!(ascending.len(), numbers.len().max(blobs.len()), "{table}");
        let mut distinct = ascending.clone();
        distinct.sort();
        distinct.dedup();
        assert_eq!(distinct.len(), ascending.len(), "{table}");
        assert_ne!(distinct, ascending, "{table}: the rows are in key order");
        assert_eq!(read(true, Some(1)), ascending, "{table}");
        let mut descending = ascending.clone();
        descending.reverse();
        assert_eq!(read(false, None), descending, "{table}");
        assert_eq!(read(false, Some(1)), descending, "{table}");
    }
}

/// An index made by UpdateTable is filled from the rows already in the table,
/// by a different writer from the one a PutItem goes through. The order of
/// the rows was recorded on an index the table was created with; that one
/// made later returns the same order is taken from the rule.
#[test]
fn an_index_added_to_a_table_orders_the_rows_already_in_it() {
    let db = Database::memory().unwrap();
    let string = |name: &str| json!({"AttributeName": name, "AttributeType": "S"});
    db.create_table(request(json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [string("pk"), string("sk")],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ]
    })))
    .unwrap();
    for item in tie_rows() {
        db.put_item(request(json!({"TableName": TABLE, "Item": item})))
            .unwrap();
    }
    db.update_table(request(json!({
        "TableName": TABLE,
        "AttributeDefinitions": [string("pk"), string("sk"), string("g"), string("l")],
        "GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "g-all",
            "KeySchema": [
                {"AttributeName": "g", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }}]
    })))
    .unwrap();

    for (l, recorded) in [
        ("t", rows(&GLOBAL_6)),
        ("x", rows(&GLOBAL_ACROSS_PARTITIONS)),
    ] {
        assert_eq!(query(&db, &global("tie", l), true, None), recorded, "{l}");
        assert_eq!(
            query(&db, &global("tie", l), false, None),
            reversed(recorded),
            "{l}, descending"
        );
    }
}

/// A bulk import writes index rows through a path of its own. Its rows come
/// back in the order the same rows written by PutItem do.
#[test]
fn imported_rows_come_back_in_the_recorded_order() {
    let db = empty_table();
    let items = tie_rows().into_iter().map(request).collect();
    db.import_items(TABLE, items, dynoxide::ImportOptions::default())
        .unwrap();
    assert_tie_rows_in_order(&db, "imported");

    let put = empty_table();
    for item in tie_rows() {
        put.put_item(request(json!({"TableName": TABLE, "Item": item})))
            .unwrap();
    }
    assert_tie_rows_in_order(&put, "put");
}
