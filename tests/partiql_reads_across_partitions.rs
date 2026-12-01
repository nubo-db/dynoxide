//! PartiQL SELECTs whose OR branches name more than one partition, and the
//! pages of a SELECT of the whole table. Captured in eu-west-2 and us-west-2
//! on 30 November 2026, with the same answer on every read and every walk.
use dynoxide::Database;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use dynoxide::errors::DynoxideError;
use dynoxide::types::AttributeValue;
use serde_json::json;

const ZERO: &str = "or-key-0";
const UPPER: &str = "or-key-B";
const LOWER: &str = "or-key-a";
const LAST: &str = "or-key-z";

/// Four small rows, `row-1` to `row-4`, under each of the four partition keys,
/// which sort `0`, `B`, `a`, `z` byte by byte. A hash-only KEYS_ONLY index on
/// `g` holds `row-1` to `row-3` of `or-key-a` under `y`, and `row-4` under
/// `y2`, with `np` set only on the table.
fn setup() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Keys", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "GlobalSecondaryIndexes": [{
                "IndexName": "g-keys",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();
    for pk in [ZERO, UPPER, LOWER, LAST] {
        for n in 1..=4 {
            // 1,500 bytes, so two rows fit one read unit and a whole partition
            // doesn't: a read of the whole table costs more than its keys.
            let mut item = json!({
                "pk": {"S": pk}, "sk": {"S": format!("row-{n}")}, "np": {"S": format!("np{n}")},
                "pad": {"S": "x".repeat(1500)}
            });
            if pk == LOWER {
                item["g"] = json!({"S": if n < 4 { "y" } else { "y2" }});
            }
            db.put_item(
                serde_json::from_value(json!({"TableName": "Keys", "Item": item})).unwrap(),
            )
            .unwrap();
        }
    }
    db
}

/// One page: its rows as `pk/sk`, whether it handed back a token, and its cost.
type Page = (Vec<String>, bool, f64);

fn page(rows: &[&str], token: bool, units: f64) -> Page {
    (rows.iter().map(|r| r.to_string()).collect(), token, units)
}

fn row(pk: &str, sk: &str) -> String {
    format!("{pk}/{sk}")
}

fn text(value: Option<&AttributeValue>) -> &str {
    match value {
        Some(AttributeValue::S(s)) => s,
        _ => "",
    }
}

/// The rows a Query of `g-keys` returns for `g`, as `pk/sk`, in the order it
/// returns them. The index's key names neither table key, so rows sharing a
/// `g` come back in the order the tie rule gives them, which a PartiQL read
/// of the index follows too.
fn index_rows(db: &Database, g: &str) -> Vec<String> {
    let response = db
        .query(
            serde_json::from_value(json!({
                "TableName": "Keys", "IndexName": "g-keys",
                "KeyConditionExpression": "g = :g",
                "ExpressionAttributeValues": {":g": {"S": g}}
            }))
            .unwrap(),
        )
        .unwrap();
    response
        .items
        .unwrap_or_default()
        .iter()
        .map(|item| row(text(item.get("pk")), text(item.get("sk"))))
        .collect()
}

/// Follow `statement` to its end, or to its refusal.
fn walk(
    db: &Database,
    statement: &str,
    limit: Option<usize>,
    consistent: bool,
) -> (Vec<Page>, Option<DynoxideError>) {
    let mut pages = Vec::new();
    let mut token = None;
    for _ in 0..8 {
        let response = match db.execute_statement(ExecuteStatementRequest {
            statement: statement.into(),
            limit,
            next_token: token.take(),
            consistent_read: Some(consistent),
            return_consumed_capacity: Some("TOTAL".into()),
            ..Default::default()
        }) {
            Ok(response) => response,
            Err(e) => return (pages, Some(e)),
        };
        let rows = response
            .items
            .unwrap_or_default()
            .iter()
            .map(|item| format!("{}/{}", text(item.get("pk")), text(item.get("sk"))))
            .collect();
        token = response.next_token;
        pages.push((
            rows,
            token.is_some(),
            response.consumed_capacity.unwrap().capacity_units,
        ));
        if token.is_none() {
            return (pages, None);
        }
    }
    panic!("still handing back a token after eight pages: {statement}");
}

fn pages(db: &Database, where_clause: &str, limit: Option<usize>, consistent: bool) -> Vec<Page> {
    let statement = format!("SELECT * FROM \"Keys\" WHERE {where_clause}");
    let (pages, refusal) = walk(db, &statement, limit, consistent);
    assert!(refusal.is_none(), "{where_clause}: {refusal:?}");
    pages
}

fn key(pk: &str, sk: &str) -> String {
    format!("(pk = '{pk}' AND sk = '{sk}')")
}

fn in_key_order() -> Vec<String> {
    [ZERO, UPPER, LOWER, LAST]
        .iter()
        .map(|pk| row(pk, "row-1"))
        .collect()
}

#[test]
fn keys_in_different_partitions_come_back_in_partition_key_order() {
    let db = setup();
    let rows = in_key_order();
    let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
    for order in [[LAST, LOWER, ZERO, UPPER], [UPPER, LAST, LOWER, ZERO]] {
        let clause = order
            .iter()
            .map(|pk| key(pk, "row-1"))
            .collect::<Vec<_>>()
            .join(" OR ");
        assert_eq!(
            pages(&db, &clause, None, false),
            vec![page(&rows, false, 2.0)]
        );
        assert_eq!(
            pages(&db, &clause, None, true),
            vec![page(&rows, false, 4.0)]
        );
    }
    let clause = format!("pk IN ['{LAST}', '{LOWER}', '{ZERO}', '{UPPER}'] AND sk = 'row-1'");
    assert_eq!(
        pages(&db, &clause, None, false),
        vec![page(&rows, false, 2.0)]
    );
}

#[test]
fn a_partition_key_in_beside_a_sort_key_in_reads_every_pair_partition_by_partition() {
    let db = setup();
    let clause = format!("pk IN ['{LAST}', '{ZERO}'] AND sk IN ['row-2', 'row-1']");
    let rows = [
        row(ZERO, "row-1"),
        row(ZERO, "row-2"),
        row(LAST, "row-1"),
        row(LAST, "row-2"),
    ];
    let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
    assert_eq!(
        pages(&db, &clause, None, false),
        vec![page(&rows, false, 2.0)]
    );
    assert_eq!(
        pages(&db, &clause, None, true),
        vec![page(&rows, false, 4.0)]
    );
}

#[test]
fn a_key_that_finds_nothing_is_charged_like_one_that_finds_a_row() {
    let db = setup();
    let found = row(ZERO, "row-1");
    let clause = format!("{} OR {}", key(LAST, "row-9"), key(ZERO, "row-1"));
    assert_eq!(
        pages(&db, &clause, None, false),
        vec![page(&[&found], false, 1.0)]
    );
    assert_eq!(
        pages(&db, &clause, None, true),
        vec![page(&[&found], false, 2.0)]
    );
    // The missing key in the later partition keeps the token for an empty page.
    assert_eq!(
        pages(&db, &clause, Some(1), false),
        vec![page(&[&found], true, 0.5), page(&[], false, 0.5)]
    );

    let clause = format!("{} OR {}", key(LAST, "row-9"), key(ZERO, "row-9"));
    assert_eq!(
        pages(&db, &clause, None, false),
        vec![page(&[], false, 1.0)]
    );
    assert_eq!(
        pages(&db, &clause, Some(1), false),
        vec![page(&[], false, 1.0)]
    );
}

#[test]
fn a_range_in_each_of_two_partitions_returns_the_lower_partition_key_first() {
    let db = setup();
    let clause = format!("(pk = '{LAST}' AND sk >= 'row-3') OR (pk = '{ZERO}' AND sk <= 'row-2')");
    let rows = [
        row(ZERO, "row-1"),
        row(ZERO, "row-2"),
        row(LAST, "row-3"),
        row(LAST, "row-4"),
    ];
    let rows: Vec<&str> = rows.iter().map(String::as_str).collect();
    assert_eq!(
        pages(&db, &clause, None, false),
        vec![page(&rows, false, 1.0)]
    );
    assert_eq!(
        pages(&db, &clause, None, true),
        vec![page(&rows, false, 2.0)]
    );
}

#[test]
fn under_a_limit_each_page_ends_where_its_rows_run_out() {
    let db = setup();
    let all = in_key_order();
    let clause = format!(
        "{} OR {} OR {}",
        key(LAST, "row-1"),
        key(ZERO, "row-1"),
        key(LOWER, "row-1")
    );
    assert_eq!(
        pages(&db, &clause, Some(1), false),
        vec![
            page(&[&all[0]], true, 0.5),
            page(&[&all[2]], true, 0.5),
            page(&[&all[3]], false, 0.5),
        ]
    );

    let clause = [LAST, LOWER, ZERO, UPPER]
        .iter()
        .map(|pk| key(pk, "row-1"))
        .collect::<Vec<_>>()
        .join(" OR ");
    assert_eq!(
        pages(&db, &clause, Some(3), false),
        vec![
            page(&[&all[0], &all[1], &all[2]], true, 1.5),
            page(&[&all[3]], false, 0.5),
        ]
    );
}

#[test]
fn a_whole_partition_beside_one_key_of_another_returns_the_partition_first() {
    let db = setup();
    let clause = format!("pk = '{ZERO}' OR {}", key(LAST, "row-2"));
    let expected: Vec<String> = (1..=4)
        .map(|n| row(ZERO, &format!("row-{n}")))
        .chain([row(LAST, "row-2")])
        .collect();
    for limit in [None, Some(2)] {
        let walked = pages(&db, &clause, limit, false);
        assert!(!walked.last().unwrap().1);
        let rows: Vec<String> = walked.into_iter().flat_map(|p| p.0).collect();
        assert_eq!(rows, expected, "Limit {limit:?}");
    }
}

#[test]
fn order_by_the_sort_key_across_partitions_is_refused() {
    let db = setup();
    let statement = format!(
        "SELECT * FROM \"Keys\" WHERE {} OR {} ORDER BY sk DESC",
        key(ZERO, "row-1"),
        key(LAST, "row-1")
    );
    let (_, refusal) = walk(&db, &statement, None, false);
    assert!(
        matches!(refusal, Some(DynoxideError::ValidationException(_))),
        "{refusal:?}"
    );
}

/// On a global index, a branch filtered on an attribute the index doesn't
/// project is refused once the other branches have been read: the page that
/// finishes them hands back a token, and the request that uses it is refused.
/// The rows those branches read are the ones a Query of the index returns for
/// the same key, in the same order.
#[test]
fn an_unprojected_filter_in_one_branch_is_refused_after_the_other_branches() {
    let db = setup();
    let refusal = "One or more parameter values were invalid: Secondary index g-keys \
                   does not project one or more filter attributes: [np]";
    // The Query reads every row of each key, so an empty answer can't pass.
    assert_eq!(index_rows(&db, "y").len(), 3);
    assert_eq!(index_rows(&db, "y2"), vec![row(LOWER, "row-4")]);
    for (clause, expected) in [
        (
            "(g = 'y' AND np = 'np1') OR (g = 'y2')".to_string(),
            index_rows(&db, "y2"),
        ),
        (
            "(g = 'y2') OR (g = 'y' AND np = 'np1')".to_string(),
            index_rows(&db, "y2"),
        ),
        (
            "(g = 'y') OR (g = 'y2' AND np = 'np4')".to_string(),
            index_rows(&db, "y"),
        ),
        (
            "(g = 'y' AND np = 'np1') OR (g = 'y2' AND np = 'np4') OR (g = 'none')".to_string(),
            vec![],
        ),
    ] {
        let statement = format!("SELECT pk, sk FROM \"Keys\".\"g-keys\" WHERE {clause}");
        let (walked, error) = walk(&db, &statement, None, false);
        assert!(!walked.is_empty(), "{clause}");
        let rows: Vec<String> = walked.into_iter().flat_map(|p| p.0).collect();
        assert_eq!(rows, expected, "{clause}");
        match error {
            Some(DynoxideError::ValidationException(message)) => {
                assert_eq!(message, refusal, "{clause}")
            }
            other => panic!("{clause}: {other:?}"),
        }
    }

    // With every branch filtered there is nothing to read first.
    let statement = "SELECT pk, sk FROM \"Keys\".\"g-keys\" WHERE (g = 'y' AND np = 'np1') OR (g = 'y2' AND np = 'np4')";
    let (walked, error) = walk(&db, statement, None, false);
    assert!(walked.is_empty());
    assert!(
        matches!(&error, Some(DynoxideError::ValidationException(m)) if m == refusal),
        "{error:?}"
    );

    // A filter on a table key is one the index holds.
    let statement =
        "SELECT pk, sk FROM \"Keys\".\"g-keys\" WHERE (g = 'y' AND sk = 'row-1') OR (g = 'y2')";
    let (walked, error) = walk(&db, statement, None, false);
    assert!(error.is_none(), "{error:?}");
    let rows: Vec<String> = walked.into_iter().flat_map(|p| p.0).collect();
    let lower_row = |n: usize| row(LOWER, &format!("row-{n}"));
    assert_eq!(rows, vec![lower_row(1), lower_row(4)]);
}

/// A SELECT of the whole table costs each partition what it holds, rounded
/// up by itself, and a unit for each empty one, on the page that starts the
/// read. Each later page costs what it read.
/// A read of a global index across two of its partitions, one row a page,
/// resumes inside the rows sharing a key where the page before stopped: the
/// pages put together are the rows one read returns, each once, in the order
/// a Query of each key gives.
#[test]
fn pages_of_one_row_through_rows_sharing_an_index_key_join_up() {
    let db = setup();
    let statement = "SELECT pk, sk FROM \"Keys\".\"g-keys\" WHERE g = 'y' OR g = 'y2'";
    let (whole, error) = walk(&db, statement, None, false);
    assert!(error.is_none(), "{error:?}");
    let whole: Vec<String> = whole.into_iter().flat_map(|p| p.0).collect();
    let mut expected = index_rows(&db, "y");
    expected.extend(index_rows(&db, "y2"));
    assert_eq!(expected.len(), 4);
    assert_eq!(whole, expected);

    let (pages, error) = walk(&db, statement, Some(1), false);
    assert!(error.is_none(), "{error:?}");
    assert!(pages.iter().all(|page| page.0.len() <= 1), "{pages:?}");
    let paged: Vec<String> = pages.into_iter().flat_map(|p| p.0).collect();
    assert_eq!(paged, expected);
}

#[test]
fn a_select_of_the_whole_table_pages_with_the_first_page_charged_by_partition() {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": "Three", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    for n in 1..=3 {
        db.put_item(
            serde_json::from_value(json!({"TableName": "Three", "Item": {
                "pk": {"S": "k"}, "sk": {"S": format!("row-{n}")}
            }}))
            .unwrap(),
        )
        .unwrap();
    }
    let r = |n: usize| row("k", &format!("row-{n}"));
    let walk_all = |limit| walk(&db, "SELECT * FROM \"Three\"", Some(limit), true).0;
    assert_eq!(
        walk_all(1),
        vec![
            page(&[&r(1)], true, 4.0),
            page(&[&r(2)], true, 1.0),
            page(&[&r(3)], true, 1.0),
            page(&[], false, 1.0),
        ]
    );
    assert_eq!(
        walk_all(2),
        vec![page(&[&r(1), &r(2)], true, 4.0), page(&[&r(3)], false, 1.0)]
    );
    assert_eq!(
        walk_all(3),
        vec![
            page(&[&r(1), &r(2), &r(3)], true, 4.0),
            page(&[], false, 1.0)
        ]
    );
    assert_eq!(walk_all(4), vec![page(&[&r(1), &r(2), &r(3)], false, 4.0)]);
}
