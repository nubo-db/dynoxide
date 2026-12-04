//! Where a Query or Scan page ends when nothing but the 1 MB limit stops it.
//!
//! DynamoDB reads items until the data read reaches 1 MB and ends the page on
//! the item that took it there. That item is returned, counted in `Count` and
//! `ScannedCount` and charged for, and its key is the `LastEvaluatedKey`. The
//! limit is on what is read, so a filter, a projection or `Select: COUNT`
//! doesn't move the cut. Captured on DynamoDB in eu-west-2 and us-west-2 on
//! 29 November 2026, on a table by Query and by Scan and on a global
//! secondary index.
//!
//! DynamoDB's cut isn't at a fixed byte. A Query page ended when the items
//! read reached 1,048,576 bytes at the latest and often sooner: the same
//! items under two partition keys of one table were cut about 7 KB apart, and
//! a partition of 250 items was cut about 10 KB short. Dynoxide always cuts at
//! 1,048,576 bytes. Apart from the two tests of that byte, every fixture here
//! keeps 24,576 bytes clear of it on each side: the items before a page's
//! last one total at most 1,024,000 bytes, and the page with its last item at
//! least 1,073,152.
//!
//! When the item that reaches 1 MB is the last one a Query matches, DynamoDB
//! returned a key for some partitions and none for others (four partitions of
//! eleven items, nine reads each, in each region). On strongly consistent
//! reads eu-west-2 gave none for three partitions of the four, ascending and
//! descending, and us-west-2 gave one for three of the four. Dynoxide follows
//! eu-west-2 and returns none. A Scan in that position returned a key on
//! every read in both regions, and the Scan after it came back empty.
//!
//! Three things here were not captured and follow the captures by extension,
//! each marked on its test: the exact byte on a Scan, a page cut on a local
//! secondary index, and the capacity charged for a Scan page cut by size.
use dynoxide::Database;
use serde_json::{Value, json};

const ONE_MB: usize = 1_048_576;
/// Ten of these are 1,000,000 bytes and the eleventh takes a page to 1,100,000.
const ITEM_BYTES: usize = 100_000;
const ITEM_COUNT: usize = 14;
const PAGE_ITEMS: usize = 11;

/// Fourteen 100,000-byte items, nearly all of it one string value.
const EVEN: &str = "even";
/// The same sizes with the bytes in attribute names instead.
const NAMES: &str = "names";
/// Uneven sizes. The first three total 1,024,000 bytes and the fourth, the
/// smallest but one, takes the page to 1,073,152.
const UNEVEN: &str = "uneven";
const UNEVEN_BYTES: [usize; 6] = [400_000, 400_000, 224_000, 49_152, 300_000, 1_000];

/// What a strongly consistent read of 1,100,000 bytes costs. DynamoDB charged
/// this for the eleven-item page of a strongly consistent Query of a table.
const CUT_PAGE_UNITS: f64 = 269.0;
/// Half of it, which DynamoDB charged for the eleven-entry page of a Query of
/// a global secondary index projecting every attribute. No other charge on a
/// page cut by size was captured: a Scan, a local secondary index and an
/// eventually consistent Query of the table use these two figures by
/// extension.
const CUT_PAGE_UNITS_EVENTUAL: f64 = 134.5;

/// Twenty-four 4 KB blocks. Eleven of these are 1,081,344 bytes, and a read
/// that rounds each item up by itself charges them what a read that rounds
/// their sum does.
const WHOLE_BLOCKS_BYTES: usize = 98_304;

fn sk(n: usize) -> String {
    format!("k{n:02}")
}

/// The sort keys from one number to another, counting down when the first is
/// the larger.
fn sks(from: usize, to: usize) -> Vec<String> {
    if from <= to {
        (from..=to).map(sk).collect()
    } else {
        (to..=from).rev().map(sk).collect()
    }
}

fn key(pk: &str, n: usize) -> Value {
    json!({"pk": {"S": pk}, "sk": {"S": sk(n)}})
}

/// DynamoDB's size of an item whose values are all strings: each attribute's
/// name plus its value.
fn item_bytes(item: &Value) -> usize {
    item.as_object()
        .unwrap()
        .iter()
        .map(|(name, value)| name.len() + value["S"].as_str().unwrap().len())
        .sum()
}

fn page_bytes(items: &[Value]) -> usize {
    items.iter().map(item_bytes).sum()
}

/// `base` padded to `bytes` with one string value.
fn item_of_bytes(bytes: usize, mut base: Value) -> Value {
    let pad = bytes - item_bytes(&base) - "pad".len();
    base["pad"] = json!({"S": "x".repeat(pad)});
    assert_eq!(item_bytes(&base), bytes);
    base
}

/// `base` padded to `bytes` with eight attributes whose names carry the
/// padding and whose values are one byte each. Eight keeps each name under
/// the 64 KB a name may be, up to a 400,000-byte item.
fn item_of_name_bytes(bytes: usize, mut base: Value) -> Value {
    let names = bytes - item_bytes(&base) - 8;
    let each = names / 8;
    for (n, first) in ('a'..='h').enumerate() {
        let length = if n == 7 { names - 7 * each } else { each };
        base[format!("{first}{}", "n".repeat(length - 1))] = json!({"S": "v"});
    }
    assert_eq!(item_bytes(&base), bytes);
    base
}

fn put(db: &Database, table: &str, item: Value) {
    db.put_item(serde_json::from_value(json!({"TableName": table, "Item": item})).unwrap())
        .unwrap();
}

/// `request` with each member of `extra` set on it.
fn with(mut request: Value, extra: Value) -> Value {
    for (name, value) in extra.as_object().unwrap() {
        request[name] = value.clone();
    }
    request
}

fn query(db: &Database, request: Value) -> Value {
    serde_json::to_value(db.query(serde_json::from_value(request).unwrap()).unwrap()).unwrap()
}

fn scan(db: &Database, request: Value) -> Value {
    serde_json::to_value(db.scan(serde_json::from_value(request).unwrap()).unwrap()).unwrap()
}

/// Every page of a read, sending each `LastEvaluatedKey` back until there is
/// none.
fn pages(read: impl Fn(Value) -> Value, request: Value) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    let mut start: Option<Value> = None;
    loop {
        let mut request = request.clone();
        if let Some(key) = start.take() {
            request["ExclusiveStartKey"] = key;
        }
        let page = read(request);
        let next = page.get("LastEvaluatedKey").cloned();
        out.push(page);
        match next {
            Some(key) if out.len() < ITEM_COUNT => start = Some(key),
            _ => return out,
        }
    }
}

fn items(page: &Value) -> &[Value] {
    page["Items"].as_array().unwrap()
}

fn strings(page: &Value, attribute: &str) -> Vec<String> {
    items(page)
        .iter()
        .map(|item| item[attribute]["S"].as_str().unwrap().to_string())
        .collect()
}

fn counts(page: &Value) -> (u64, u64) {
    (
        page["Count"].as_u64().unwrap(),
        page["ScannedCount"].as_u64().unwrap(),
    )
}

fn units(page: &Value) -> f64 {
    page["ConsumedCapacity"]["CapacityUnits"].as_f64().unwrap()
}

fn last_key(page: &Value) -> Option<&Value> {
    page.get("LastEvaluatedKey")
}

/// The page is the shortest run of items that reaches 1 MB: at or over it
/// with its last item, under it without.
fn assert_shortest_run_reaching_one_megabyte(page: &Value) {
    let items = items(page);
    assert!(page_bytes(items) >= ONE_MB, "{} bytes", page_bytes(items));
    let without_last = page_bytes(&items[..items.len() - 1]);
    assert!(without_last < ONE_MB, "{without_last} bytes");
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------

const QUERIED: &str = "Queried";

fn queried() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": QUERIED, "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                          {"AttributeName": "sk", "KeyType": "RANGE"}]
        }))
        .unwrap(),
    )
    .unwrap();
    for n in 1..=ITEM_COUNT {
        put(&db, QUERIED, item_of_bytes(ITEM_BYTES, key(EVEN, n)));
        put(&db, QUERIED, item_of_name_bytes(ITEM_BYTES, key(NAMES, n)));
    }
    for (i, bytes) in UNEVEN_BYTES.into_iter().enumerate() {
        put(&db, QUERIED, item_of_bytes(bytes, key(UNEVEN, i + 1)));
    }
    db
}

/// A strongly consistent Query of one partition, with `extra` set on it.
fn of_partition(pk: &str, extra: Value) -> Value {
    with(
        json!({
            "TableName": QUERIED,
            "KeyConditionExpression": "pk = :pk",
            "ExpressionAttributeValues": {":pk": {"S": pk}},
            "ConsistentRead": true,
            "ReturnConsumedCapacity": "TOTAL"
        }),
        extra,
    )
}

fn query_pages(db: &Database, pk: &str, extra: Value) -> Vec<Value> {
    pages(|request| query(db, request), of_partition(pk, extra))
}

#[test]
fn a_query_page_ends_on_the_item_that_reaches_one_megabyte() {
    let db = queried();
    let walked = query_pages(&db, EVEN, json!({}));

    assert_eq!(walked.len(), 2);
    let (first, second) = (&walked[0], &walked[1]);
    assert_eq!(strings(first, "sk"), sks(1, PAGE_ITEMS));
    assert_shortest_run_reaching_one_megabyte(first);
    // No filter, so everything read is returned.
    assert_eq!(counts(first), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(first), Some(&key(EVEN, PAGE_ITEMS)));

    assert_eq!(strings(second, "sk"), sks(PAGE_ITEMS + 1, ITEM_COUNT));
    assert_eq!(counts(second), (3, 3));
    assert_eq!(last_key(second), None);
}

#[test]
fn a_query_cuts_by_size_when_the_items_are_uneven() {
    let db = queried();
    let walked = query_pages(&db, UNEVEN, json!({}));

    // Three items are 24,576 bytes short of 1 MB, so the page runs on to the
    // 49,152-byte fourth and stops there, with a 300,000-byte item unread.
    assert_eq!(walked.len(), 2);
    assert_eq!(strings(&walked[0], "sk"), sks(1, 4));
    assert_eq!(strings(&walked[1], "sk"), sks(5, 6));
    assert_shortest_run_reaching_one_megabyte(&walked[0]);
    assert_eq!(counts(&walked[0]), (4, 4));
    assert_eq!(last_key(&walked[0]), Some(&key(UNEVEN, 4)));
    assert_eq!(last_key(&walked[1]), None);
}

#[test]
fn a_query_counts_attribute_name_bytes_towards_the_megabyte() {
    let db = queried();
    // Each item's values come to a few bytes. Were only values counted, all
    // fourteen items would fit in one page.
    let page = query(&db, of_partition(NAMES, json!({})));

    assert_eq!(strings(&page, "sk"), sks(1, PAGE_ITEMS));
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(last_key(&page), Some(&key(NAMES, PAGE_ITEMS)));
}

#[test]
fn a_query_filter_that_matches_nothing_does_not_move_the_cut() {
    let db = queried();
    let walked = query_pages(
        &db,
        EVEN,
        json!({"FilterExpression": "attribute_exists(absent)"}),
    );

    // The limit is on the items read and the filter runs afterwards: each page
    // is empty but stops where the unfiltered page does.
    assert_eq!(walked.len(), 2);
    assert_eq!(items(&walked[0]), &[] as &[Value]);
    assert_eq!(counts(&walked[0]), (0, PAGE_ITEMS as u64));
    assert_eq!(last_key(&walked[0]), Some(&key(EVEN, PAGE_ITEMS)));
    assert_eq!(units(&walked[0]), CUT_PAGE_UNITS);
    assert_eq!(items(&walked[1]), &[] as &[Value]);
    assert_eq!(counts(&walked[1]), (0, 3));
    assert_eq!(last_key(&walked[1]), None);
}

#[test]
fn a_query_count_pages_at_the_same_item_for_the_same_charge() {
    let db = queried();
    let read = query_pages(&db, EVEN, json!({}));
    let counted = query_pages(&db, EVEN, json!({"Select": "COUNT"}));

    // No item is returned, but the items counted are still read, 1 MB at a
    // time.
    assert_eq!(counted.len(), 2);
    assert_eq!(counts(&counted[0]), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(counts(&counted[1]), (3, 3));
    assert_eq!(last_key(&counted[0]), Some(&key(EVEN, PAGE_ITEMS)));
    assert_eq!(last_key(&counted[1]), None);
    for (counted, read) in counted.iter().zip(&read) {
        assert!(counted.get("Items").is_none(), "{counted}");
        assert_eq!(units(counted), units(read));
    }
}

#[test]
fn a_query_projection_does_not_move_the_cut() {
    let db = queried();
    // The page returned is a few hundred bytes, but the limit is on the stored
    // items it was read from.
    let page = query(
        &db,
        of_partition(EVEN, json!({"ProjectionExpression": "sk"})),
    );

    let projected: Vec<Value> = sks(1, PAGE_ITEMS)
        .into_iter()
        .map(|sk| json!({"sk": {"S": sk}}))
        .collect();
    assert_eq!(items(&page), projected);
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&page), Some(&key(EVEN, PAGE_ITEMS)));
    assert_eq!(units(&page), CUT_PAGE_UNITS);
}

#[test]
fn an_eventually_consistent_query_pages_at_the_same_item() {
    let db = queried();
    let page = query(&db, of_partition(EVEN, json!({"ConsistentRead": false})));

    assert_eq!(strings(&page, "sk"), sks(1, PAGE_ITEMS));
    assert_eq!(last_key(&page), Some(&key(EVEN, PAGE_ITEMS)));
    assert_eq!(units(&page), CUT_PAGE_UNITS_EVENTUAL);
}

#[test]
fn a_descending_query_pages_from_the_other_end_of_the_partition() {
    let db = queried();
    let walked = query_pages(&db, EVEN, json!({"ScanIndexForward": false}));

    assert_eq!(walked.len(), 2);
    assert_eq!(strings(&walked[0], "sk"), sks(14, 4));
    assert_eq!(strings(&walked[1], "sk"), sks(3, 1));
    assert_shortest_run_reaching_one_megabyte(&walked[0]);
    assert_eq!(counts(&walked[0]), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&walked[0]), Some(&key(EVEN, 4)));
    assert_eq!(last_key(&walked[1]), None);
}

#[test]
fn a_query_measures_the_megabyte_from_its_exclusive_start_key() {
    let db = queried();
    let page = query(
        &db,
        of_partition(EVEN, json!({"ExclusiveStartKey": key(EVEN, 2)})),
    );

    assert_eq!(strings(&page, "sk"), sks(3, 13));
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(last_key(&page), Some(&key(EVEN, 13)));
}

/// The key condition `sk <= :last`, ending the read on the item numbered
/// `last`.
fn up_to(last: usize) -> Value {
    json!({
        "KeyConditionExpression": "pk = :pk AND sk <= :last",
        "ExpressionAttributeValues": {":pk": {"S": EVEN}, ":last": {"S": sk(last)}}
    })
}

#[test]
fn ten_items_just_under_the_megabyte_come_back_in_one_query_page() {
    let db = queried();
    // 1,000,000 bytes, 48,576 short of the limit, and the key condition ends
    // the read there.
    let page = query(&db, of_partition(EVEN, up_to(10)));

    assert_eq!(strings(&page, "sk"), sks(1, 10));
    assert_eq!(page_bytes(items(&page)), 10 * ITEM_BYTES);
    assert_eq!(last_key(&page), None);
}

/// The page is charged on every item it read, the one that crossed 1 MB
/// included: DynamoDB charged 269 units for the eleven items read strongly
/// consistent, which is what 1,100,000 bytes cost.
#[test]
fn a_query_page_cut_by_size_is_charged_for_the_item_that_crossed() {
    let db = queried();
    let cut = query(&db, of_partition(EVEN, json!({})));
    let limited = query(&db, of_partition(EVEN, json!({"Limit": PAGE_ITEMS})));

    assert_eq!(units(&cut), CUT_PAGE_UNITS);
    assert_eq!(units(&limited), CUT_PAGE_UNITS);
    assert_eq!(counts(&limited), counts(&cut));
    assert_eq!(last_key(&limited), last_key(&cut));
}

/// A read that looks one row past its `Limit` takes that row off before the
/// page is walked. Ten items sit 48,576 bytes under 1 MB with an eleventh
/// behind them, and the eleventh adds nothing to the count, the charge or the
/// size of the page.
#[test]
fn a_row_read_ahead_adds_nothing_to_a_page_just_under_the_megabyte() {
    let db = queried();
    let whole = query(&db, of_partition(EVEN, up_to(10)));
    let ahead = query(&db, of_partition(EVEN, json!({"Limit": 10})));
    let nothing_ahead = query(
        &db,
        of_partition(EVEN, with(up_to(10), json!({"Limit": 10}))),
    );

    for page in [&ahead, &nothing_ahead] {
        assert_eq!(strings(page, "sk"), sks(1, 10));
        assert_eq!(counts(page), (10, 10));
        assert_eq!(units(page), units(&whole));
    }
    assert_eq!(last_key(&ahead), Some(&key(EVEN, 10)));
    assert_eq!(last_key(&nothing_ahead), None);
}

/// A descending read with the key condition `sk >= :first`, ending the read
/// on the item numbered `first`.
fn down_to(first: usize) -> Value {
    json!({
        "KeyConditionExpression": "pk = :pk AND sk >= :first",
        "ExpressionAttributeValues": {":pk": {"S": EVEN}, ":first": {"S": sk(first)}},
        "ScanIndexForward": false
    })
}

/// DynamoDB gives both answers here. Dynoxide returns no key, as eu-west-2
/// did for most partitions, ascending and descending.
#[test]
fn a_query_whose_last_item_crosses_the_megabyte_returns_no_key() {
    let db = queried();
    let from_k04 = down_to(4);
    let reads = [
        (up_to(PAGE_ITEMS), sks(1, PAGE_ITEMS)),
        (
            with(up_to(PAGE_ITEMS), json!({"Limit": PAGE_ITEMS})),
            sks(1, PAGE_ITEMS),
        ),
        (
            with(up_to(PAGE_ITEMS), json!({"ConsistentRead": false})),
            sks(1, PAGE_ITEMS),
        ),
        (from_k04, sks(14, 4)),
    ];
    for (extra, expected) in reads {
        let page = query(&db, of_partition(EVEN, extra.clone()));
        assert_eq!(strings(&page, "sk"), expected, "{extra}");
        assert_shortest_run_reaching_one_megabyte(&page);
        assert_eq!(
            counts(&page),
            (PAGE_ITEMS as u64, PAGE_ITEMS as u64),
            "{extra}"
        );
        assert_eq!(last_key(&page), None, "{extra}");
    }
}

/// A filter leaves that answer as it is, whether it keeps every item or none.
/// No filtered read was captured in this position: the missing key follows
/// the unfiltered captures by extension.
#[test]
fn a_filtered_query_whose_last_item_crosses_the_megabyte_returns_no_key() {
    let db = queried();
    for (filter, count) in [
        ("attribute_exists(absent)", 0),
        ("attribute_not_exists(absent)", PAGE_ITEMS as u64),
    ] {
        let page = query(
            &db,
            of_partition(
                EVEN,
                with(up_to(PAGE_ITEMS), json!({"FilterExpression": filter})),
            ),
        );
        assert_eq!(counts(&page), (count, PAGE_ITEMS as u64), "{filter}");
        assert_eq!(last_key(&page), None, "{filter}");
        assert_eq!(units(&page), CUT_PAGE_UNITS, "{filter}");
    }
}

/// A descending read never looks a row past its `Limit`. Under a `Limit` its
/// eleven rows don't fill, the page ends because the read ran out, on the
/// item that crossed 1 MB, and returns no key. No read with a `Limit` was
/// captured in this position: the missing key follows the unfiltered
/// descending captures by extension. A `Limit` the rows do fill keeps its
/// key, as a descending read that fills its `Limit` always does.
#[test]
fn a_descending_query_under_a_limit_whose_last_item_crosses_the_megabyte() {
    let db = queried();
    let read = |limit: usize| {
        query(
            &db,
            of_partition(EVEN, with(down_to(4), json!({"Limit": limit}))),
        )
    };

    let unfilled = read(PAGE_ITEMS + 1);
    assert_eq!(strings(&unfilled, "sk"), sks(14, 4));
    assert_eq!(counts(&unfilled), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&unfilled), None);

    let filled = read(PAGE_ITEMS);
    assert_eq!(strings(&filled, "sk"), sks(14, 4));
    assert_eq!(counts(&filled), counts(&unfilled));
    assert_eq!(units(&filled), units(&unfilled));
    assert_eq!(last_key(&filled), Some(&key(EVEN, 4)));
}

// ---------------------------------------------------------------------------
// The exact byte
// ---------------------------------------------------------------------------

const EXACT: &str = "Exact";
const EXACT_PK: &str = "exact";

/// One partition in the shape DynamoDB was read with: three items of
/// 1,048,000 bytes in all with their bytes in attribute names, a fourth of
/// `fourth` bytes, a 300,000-byte fifth and a small sixth.
fn at_the_megabyte(fourth: usize) -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": EXACT, "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                          {"AttributeName": "sk", "KeyType": "RANGE"}]
        }))
        .unwrap(),
    )
    .unwrap();
    for (i, bytes) in [400_000, 400_000, 248_000].into_iter().enumerate() {
        put(&db, EXACT, item_of_name_bytes(bytes, key(EXACT_PK, i + 1)));
    }
    for (i, bytes) in [fourth, 300_000, 100].into_iter().enumerate() {
        put(&db, EXACT, item_of_bytes(bytes, key(EXACT_PK, i + 4)));
    }
    db
}

/// The fourth item's size and the item the first page ends on. A fourth item
/// of 576 bytes brings the items read to exactly 1,048,576, and DynamoDB
/// ended the page on it; with one of 575 bytes it read on to the fifth
/// (captured eu-west-2, 2026-11-29, three reads each). Partitions that were
/// cut sooner were captured too, and none that was cut later.
const AT_THE_MEGABYTE: [(usize, usize); 2] = [(576, 4), (575, 5)];

#[test]
fn a_query_page_ends_when_the_items_read_reach_exactly_one_megabyte() {
    for (fourth, last) in AT_THE_MEGABYTE {
        let db = at_the_megabyte(fourth);
        let page = query(
            &db,
            with(
                of_partition(EXACT_PK, json!({})),
                json!({"TableName": EXACT}),
            ),
        );

        assert_eq!(strings(&page, "sk"), sks(1, last), "{fourth}");
        assert_eq!(counts(&page), (last as u64, last as u64), "{fourth}");
        assert_eq!(last_key(&page), Some(&key(EXACT_PK, last)), "{fourth}");
        if last == 4 {
            assert_eq!(page_bytes(items(&page)), ONE_MB);
        }
    }
}

/// The exact byte was not captured on a Scan: its page is taken to end where
/// a Query's does, by extension.
#[test]
fn a_scan_page_ends_when_the_items_read_reach_exactly_one_megabyte() {
    for (fourth, last) in AT_THE_MEGABYTE {
        let db = at_the_megabyte(fourth);
        let page = scan(&db, of_table(EXACT, json!({})));

        assert_eq!(strings(&page, "sk"), sks(1, last), "{fourth}");
        assert_eq!(counts(&page), (last as u64, last as u64), "{fourth}");
        assert_eq!(last_key(&page), Some(&key(EXACT_PK, last)), "{fourth}");
    }
}

// ---------------------------------------------------------------------------
// Scan
// ---------------------------------------------------------------------------

const SCANNED: &str = "Scanned";
const SCANNED_NAMES: &str = "ScannedNames";

/// Two tables with no sort key that hold nothing but fourteen items of one
/// size, so the eleventh item read is the one that crosses 1 MB whatever
/// order the table scans in.
fn scanned() -> Database {
    let db = Database::memory().unwrap();
    for table in [SCANNED, SCANNED_NAMES] {
        db.create_table(
            serde_json::from_value(json!({
                "TableName": table, "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
            }))
            .unwrap(),
        )
        .unwrap();
    }
    for pk in scanned_keys() {
        put(
            &db,
            SCANNED,
            item_of_bytes(ITEM_BYTES, json!({"pk": {"S": pk}})),
        );
        put(
            &db,
            SCANNED_NAMES,
            item_of_name_bytes(ITEM_BYTES, json!({"pk": {"S": pk}})),
        );
    }
    db
}

fn scanned_keys() -> Vec<String> {
    (1..=ITEM_COUNT).map(|n| format!("scan-{n:02}")).collect()
}

/// A strongly consistent Scan of a table, with `extra` set on it.
fn of_table(table: &str, extra: Value) -> Value {
    with(
        json!({"TableName": table, "ConsistentRead": true, "ReturnConsumedCapacity": "TOTAL"}),
        extra,
    )
}

fn scan_pages(db: &Database, extra: Value) -> Vec<Value> {
    pages(|request| scan(db, request), of_table(SCANNED, extra))
}

/// The partition keys in the order the table scans them.
fn scan_order(db: &Database) -> Vec<String> {
    let order: Vec<String> = scan_pages(db, json!({"ProjectionExpression": "pk"}))
        .iter()
        .flat_map(|page| strings(page, "pk"))
        .collect();
    assert_eq!(order.len(), ITEM_COUNT);
    order
}

fn key_of_last_item(page: &Value) -> Value {
    json!({"pk": items(page).last().unwrap()["pk"]})
}

#[test]
fn a_scan_page_ends_on_the_item_that_reaches_one_megabyte() {
    let db = scanned();
    let page = scan(&db, of_table(SCANNED, json!({})));

    assert_eq!(items(&page).len(), PAGE_ITEMS);
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&page), Some(&key_of_last_item(&page)));
}

#[test]
fn a_scan_returns_every_item_once_across_its_pages() {
    let db = scanned();
    let walked = scan_pages(&db, json!({}));

    assert_eq!(walked.len(), 2);
    assert_eq!(counts(&walked[0]), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(counts(&walked[1]), (3, 3));
    assert_eq!(last_key(&walked[1]), None);
    let mut seen: Vec<String> = walked.iter().flat_map(|page| strings(page, "pk")).collect();
    // The length is what catches an item returned on both pages.
    assert_eq!(seen.len(), ITEM_COUNT);
    seen.sort();
    assert_eq!(seen, scanned_keys());
}

#[test]
fn a_scan_counts_attribute_name_bytes_towards_the_megabyte() {
    let db = scanned();
    // Each item's values come to a few bytes. Were only values counted, the
    // whole table would fit in one page.
    let page = scan(&db, of_table(SCANNED_NAMES, json!({})));

    assert_eq!(items(&page).len(), PAGE_ITEMS);
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(last_key(&page), Some(&key_of_last_item(&page)));
}

#[test]
fn a_scan_filter_that_matches_nothing_does_not_move_the_cut() {
    let db = scanned();
    let unfiltered = scan(&db, of_table(SCANNED, json!({})));
    let walked = scan_pages(&db, json!({"FilterExpression": "attribute_exists(absent)"}));

    assert_eq!(walked.len(), 2);
    assert_eq!(items(&walked[0]), &[] as &[Value]);
    assert_eq!(counts(&walked[0]), (0, PAGE_ITEMS as u64));
    assert_eq!(last_key(&walked[0]), last_key(&unfiltered));
    assert_eq!(units(&walked[0]), units(&unfiltered));
    assert_eq!(items(&walked[1]), &[] as &[Value]);
    assert_eq!(counts(&walked[1]), (0, 3));
    assert_eq!(last_key(&walked[1]), None);
}

#[test]
fn a_scan_count_and_a_projection_page_at_the_same_item() {
    let db = scanned();
    let unfiltered = scan(&db, of_table(SCANNED, json!({})));

    let counted = scan_pages(&db, json!({"Select": "COUNT"}));
    assert_eq!(counted.len(), 2);
    assert_eq!(counts(&counted[0]), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(counts(&counted[1]), (3, 3));
    assert!(counted[0].get("Items").is_none(), "{}", counted[0]);
    assert_eq!(last_key(&counted[0]), last_key(&unfiltered));
    assert_eq!(units(&counted[0]), units(&unfiltered));
    assert_eq!(last_key(&counted[1]), None);

    // The projected page is a few hundred bytes, but the limit is on the
    // stored items it was read from.
    let projected = scan(
        &db,
        of_table(SCANNED, json!({"ProjectionExpression": "pk"})),
    );
    let keys: Vec<Value> = items(&unfiltered)
        .iter()
        .map(|item| json!({"pk": item["pk"]}))
        .collect();
    assert_eq!(items(&projected), keys);
    assert_eq!(counts(&projected), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&projected), last_key(&unfiltered));
}

#[test]
fn a_scan_keeps_its_key_when_the_item_that_crosses_is_the_last_in_the_table() {
    let db = scanned();
    let order = scan_order(&db);

    // Eleven items remain after the third. The eleventh crosses 1 MB, so the
    // page ends on a key although nothing is left to read.
    let page = scan(
        &db,
        of_table(
            SCANNED,
            json!({"ExclusiveStartKey": {"pk": {"S": order[2]}}}),
        ),
    );
    assert_eq!(strings(&page, "pk"), order[3..]);
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(
        last_key(&page),
        Some(&json!({"pk": {"S": order[ITEM_COUNT - 1]}}))
    );

    let after = scan(
        &db,
        of_table(
            SCANNED,
            json!({"ExclusiveStartKey": last_key(&page).unwrap()}),
        ),
    );
    assert_eq!(items(&after), &[] as &[Value]);
    assert_eq!(counts(&after), (0, 0));
    assert_eq!(last_key(&after), None);
}

#[test]
fn ten_items_just_under_the_megabyte_come_back_in_one_scan_page() {
    let db = scanned();
    let order = scan_order(&db);

    // 1,000,000 bytes, 48,576 short of the limit: the Scan runs off the end of
    // the table first.
    let page = scan(
        &db,
        of_table(
            SCANNED,
            json!({"ExclusiveStartKey": {"pk": {"S": order[3]}}}),
        ),
    );
    assert_eq!(strings(&page, "pk"), order[4..]);
    assert_eq!(page_bytes(items(&page)), 10 * ITEM_BYTES);
    assert_eq!(last_key(&page), None);
}

/// The charge on a Scan page cut by size was not captured. It is taken to be
/// what the same bytes cost a Query, by extension: every item read, the one
/// that crossed 1 MB included.
#[test]
fn a_scan_page_cut_by_size_is_charged_for_the_item_that_crossed() {
    let db = scanned();
    let cut = scan(&db, of_table(SCANNED, json!({})));
    let limited = scan(&db, of_table(SCANNED, json!({"Limit": PAGE_ITEMS})));
    let eventual = scan(&db, of_table(SCANNED, json!({"ConsistentRead": false})));

    assert_eq!(units(&cut), CUT_PAGE_UNITS);
    assert_eq!(units(&limited), CUT_PAGE_UNITS);
    assert_eq!(units(&eventual), CUT_PAGE_UNITS_EVENTUAL);
    assert_eq!(counts(&limited), counts(&cut));
    assert_eq!(last_key(&limited), last_key(&cut));
}

/// Forty 100,000-byte items read as two segments. Each segment is walked from
/// the key its size-cut pages hand back, and every item comes back once.
#[test]
fn a_scan_segment_cut_by_size_resumes_from_its_key() {
    const SEGMENTED: &str = "Segmented";
    const SEGMENTED_ITEMS: usize = 40;
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": SEGMENTED, "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}]
        }))
        .unwrap(),
    )
    .unwrap();
    let keys: Vec<String> = (1..=SEGMENTED_ITEMS)
        .map(|n| format!("seg-{n:02}"))
        .collect();
    for pk in &keys {
        put(
            &db,
            SEGMENTED,
            item_of_bytes(ITEM_BYTES, json!({"pk": {"S": pk}})),
        );
    }

    let mut seen: Vec<String> = Vec::new();
    let mut cut_pages = 0;
    for segment in 0..2 {
        let walked = pages(
            |request| scan(&db, request),
            of_table(SEGMENTED, json!({"Segment": segment, "TotalSegments": 2})),
        );
        for page in &walked {
            let (count, scanned) = counts(page);
            assert_eq!(count, scanned, "segment {segment}");
            if last_key(page).is_some() {
                assert_eq!(count, PAGE_ITEMS as u64, "segment {segment}");
                assert_shortest_run_reaching_one_megabyte(page);
                assert_eq!(last_key(page), Some(&key_of_last_item(page)));
                cut_pages += 1;
            } else {
                assert!(page_bytes(items(page)) < ONE_MB, "segment {segment}");
            }
            seen.extend(strings(page, "pk"));
        }
    }

    // However the forty items fall between the two segments, eleven to a page
    // makes at least two pages cut by size.
    assert!(cut_pages >= 2, "{cut_pages} pages cut by size");
    // The length is what catches an item returned on two pages.
    assert_eq!(seen.len(), SEGMENTED_ITEMS);
    seen.sort();
    assert_eq!(seen, keys);
}

// ---------------------------------------------------------------------------
// Index reads
// ---------------------------------------------------------------------------

const INDEXED: &str = "Indexed";
const BASE: &str = "base";
const SHARED: &str = "shared";

/// Fourteen 100,000-byte items sharing one partition of the table and of each
/// index. Each kind of index comes twice: one projecting every attribute and
/// one projecting only the keys.
fn indexed() -> Database {
    indexed_with(ITEM_BYTES)
}

/// The same table with items of another size.
fn indexed_with(item_bytes: usize) -> Database {
    let db = Database::memory().unwrap();
    let by_g = json!([{"AttributeName": "g", "KeyType": "HASH"},
                      {"AttributeName": "sk", "KeyType": "RANGE"}]);
    let by_l = json!([{"AttributeName": "pk", "KeyType": "HASH"},
                      {"AttributeName": "l", "KeyType": "RANGE"}]);
    db.create_table(
        serde_json::from_value(json!({
            "TableName": INDEXED, "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "g", "AttributeType": "S"},
                {"AttributeName": "l", "AttributeType": "S"}
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                          {"AttributeName": "sk", "KeyType": "RANGE"}],
            "GlobalSecondaryIndexes": [
                {"IndexName": "all", "KeySchema": by_g,
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "keys", "KeySchema": by_g,
                 "Projection": {"ProjectionType": "KEYS_ONLY"}}
            ],
            "LocalSecondaryIndexes": [
                {"IndexName": "local-all", "KeySchema": by_l,
                 "Projection": {"ProjectionType": "ALL"}},
                {"IndexName": "local-keys", "KeySchema": by_l,
                 "Projection": {"ProjectionType": "KEYS_ONLY"}}
            ]
        }))
        .unwrap(),
    )
    .unwrap();
    for n in 1..=ITEM_COUNT {
        put(&db, INDEXED, item_of_bytes(item_bytes, indexed_item(n)));
    }
    db
}

fn indexed_item(n: usize) -> Value {
    json!({"pk": {"S": BASE}, "sk": {"S": sk(n)}, "g": {"S": SHARED}, "l": {"S": sk(n)}})
}

/// The key a read of a global index stops on: the index key and the table key.
fn global_key(n: usize) -> Value {
    json!({"pk": {"S": BASE}, "sk": {"S": sk(n)}, "g": {"S": SHARED}})
}

/// The key a read of a local index stops on.
fn local_key(n: usize) -> Value {
    json!({"pk": {"S": BASE}, "sk": {"S": sk(n)}, "l": {"S": sk(n)}})
}

fn of_global_index(index: &str, extra: Value) -> Value {
    with(
        json!({
            "TableName": INDEXED, "IndexName": index,
            "KeyConditionExpression": "g = :g",
            "ExpressionAttributeValues": {":g": {"S": SHARED}},
            "ReturnConsumedCapacity": "INDEXES"
        }),
        extra,
    )
}

fn of_local_index(index: &str, extra: Value) -> Value {
    with(
        json!({
            "TableName": INDEXED, "IndexName": index,
            "KeyConditionExpression": "pk = :pk",
            "ExpressionAttributeValues": {":pk": {"S": BASE}},
            "ConsistentRead": true,
            "ReturnConsumedCapacity": "INDEXES"
        }),
        extra,
    )
}

#[test]
fn a_query_of_an_index_projecting_every_attribute_pages_as_its_table_does() {
    let db = indexed();
    let page = query(&db, of_global_index("all", json!({})));

    assert_eq!(strings(&page, "sk"), sks(1, PAGE_ITEMS));
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&page), Some(&global_key(PAGE_ITEMS)));
    // The index is charged for the eleven entries, eventually consistent, and
    // the table for nothing.
    let capacity = &page["ConsumedCapacity"];
    assert_eq!(capacity["CapacityUnits"], json!(CUT_PAGE_UNITS_EVENTUAL));
    assert_eq!(capacity["Table"]["CapacityUnits"], json!(0.0));
    assert_eq!(
        capacity["GlobalSecondaryIndexes"]["all"]["CapacityUnits"],
        json!(CUT_PAGE_UNITS_EVENTUAL)
    );

    let descending = query(
        &db,
        of_global_index("all", json!({"ScanIndexForward": false})),
    );
    assert_eq!(strings(&descending, "sk"), sks(14, 4));
    assert_eq!(last_key(&descending), Some(&global_key(4)));
}

#[test]
fn a_scan_of_an_index_projecting_every_attribute_pages_as_its_table_does() {
    let db = indexed();
    let page = scan(&db, json!({"TableName": INDEXED, "IndexName": "all"}));

    assert_eq!(strings(&page, "sk"), sks(1, PAGE_ITEMS));
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&page), Some(&global_key(PAGE_ITEMS)));
}

/// The limit is on what the index stores. A keys-only entry is the three key
/// attributes, a few dozen bytes, however large the item it points to.
#[test]
fn a_keys_only_index_returns_every_entry_in_one_page() {
    let db = indexed();
    let entries: Vec<Value> = (1..=ITEM_COUNT).map(global_key).collect();

    let queried = query(&db, of_global_index("keys", json!({})));
    assert_eq!(items(&queried), entries);
    assert_eq!(counts(&queried), (ITEM_COUNT as u64, ITEM_COUNT as u64));
    assert_eq!(last_key(&queried), None);

    let scanned = scan(&db, json!({"TableName": INDEXED, "IndexName": "keys"}));
    assert_eq!(items(&scanned), entries);
    assert_eq!(counts(&scanned), (ITEM_COUNT as u64, ITEM_COUNT as u64));
    assert_eq!(last_key(&scanned), None);
}

/// No page cut on a local secondary index was captured. One projecting every
/// attribute is taken to page, and to be charged, as the table and the global
/// index were, by extension.
#[test]
fn a_local_index_projecting_every_attribute_pages_as_its_table_does() {
    let db = indexed();
    let page = query(&db, of_local_index("local-all", json!({})));

    assert_eq!(strings(&page, "sk"), sks(1, PAGE_ITEMS));
    assert_shortest_run_reaching_one_megabyte(&page);
    assert_eq!(counts(&page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&page), Some(&local_key(PAGE_ITEMS)));
    assert_eq!(
        page["ConsumedCapacity"]["LocalSecondaryIndexes"]["local-all"]["CapacityUnits"],
        json!(CUT_PAGE_UNITS)
    );

    let scanned = scan(
        &db,
        json!({"TableName": INDEXED, "IndexName": "local-all", "ConsistentRead": true}),
    );
    assert_eq!(counts(&scanned), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
    assert_eq!(last_key(&scanned), Some(&local_key(PAGE_ITEMS)));
}

/// A local index that fetches the rest of each item from the table sizes its
/// page on the items fetched, and charges the table and the index for the
/// rows on the page and for no row after it. Nothing captured covers where
/// DynamoDB cuts this read: the page of eleven follows the table captures by
/// extension.
///
/// The items are 98,304 bytes, 24 blocks each, so the table's 264 units are
/// the same whether the fetched items are rounded up one at a time or
/// together. The index is charged one unit for its eleven keys-only entries.
#[test]
fn a_local_index_fetching_from_its_table_charges_only_the_rows_on_the_page() {
    let db = indexed_with(WHOLE_BLOCKS_BYTES);
    let all = json!({"Select": "ALL_ATTRIBUTES"});
    let cut = query(&db, of_local_index("local-keys", all.clone()));
    let limited = query(
        &db,
        of_local_index("local-keys", with(all, json!({"Limit": PAGE_ITEMS}))),
    );

    for page in [&cut, &limited] {
        assert_eq!(strings(page, "sk"), sks(1, PAGE_ITEMS));
        assert_shortest_run_reaching_one_megabyte(page);
        assert_eq!(counts(page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
        assert_eq!(last_key(page), Some(&local_key(PAGE_ITEMS)));
        let capacity = &page["ConsumedCapacity"];
        assert_eq!(capacity["CapacityUnits"], json!(265.0));
        assert_eq!(capacity["Table"]["CapacityUnits"], json!(264.0));
        assert_eq!(
            capacity["LocalSecondaryIndexes"]["local-keys"]["CapacityUnits"],
            json!(1.0)
        );
    }
}

// ---------------------------------------------------------------------------
// Over HTTP
// ---------------------------------------------------------------------------

#[cfg(feature = "http-server")]
mod over_http {
    use super::*;

    async fn start_server() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let db = Database::memory().unwrap();
        tokio::spawn(async move {
            dynoxide::server::serve_on(listener, db).await;
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        url
    }

    async fn send(url: &str, operation: &str, body: Value) -> Value {
        let response = reqwest::Client::new()
            .post(url)
            .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
            .header("content-type", "application/x-amz-json-1.0")
            .header(
                "authorization",
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/aws4_request, \
                 SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
            )
            .header("x-amz-date", "20260101T000000Z")
            .body(body.to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status().as_u16(), 200, "{operation}");
        response.json().await.unwrap()
    }

    #[tokio::test]
    async fn a_page_sent_over_http_ends_on_the_item_that_reaches_one_megabyte() {
        let url = start_server().await;
        send(
            &url,
            "CreateTable",
            json!({
                "TableName": QUERIED, "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"}
                ],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"},
                              {"AttributeName": "sk", "KeyType": "RANGE"}]
            }),
        )
        .await;
        for n in 1..=ITEM_COUNT {
            let item = item_of_bytes(ITEM_BYTES, key(EVEN, n));
            send(&url, "PutItem", json!({"TableName": QUERIED, "Item": item})).await;
        }

        let queried = send(&url, "Query", of_partition(EVEN, json!({}))).await;
        let scanned = send(&url, "Scan", of_table(QUERIED, json!({}))).await;
        for page in [&queried, &scanned] {
            assert_eq!(strings(page, "sk"), sks(1, PAGE_ITEMS));
            assert_eq!(counts(page), (PAGE_ITEMS as u64, PAGE_ITEMS as u64));
            assert_eq!(last_key(page), Some(&key(EVEN, PAGE_ITEMS)));
            assert_eq!(units(page), CUT_PAGE_UNITS);
        }
    }
}
