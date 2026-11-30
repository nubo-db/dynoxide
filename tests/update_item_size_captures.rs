//! The UpdateItem size probes captured against eu-west-2, replayed against
//! the engine: the 90 of 9 October 2026, and the limits measured again on
//! 21 November 2026 for six of the statements the first set covered.
//!
//! Each case of 9 October is an UpdateItem whose padding was bisected against
//! DynamoDB's update gate. eu-west-2 accepted the finished item at
//! `accepted_finished` bytes and refused it one byte larger, every accepted
//! item was read back, and the finished size was calibrated with PutItem,
//! which is flat at 409,600. A case accepted below 409,600 was held there by
//! a charge worked out from the statement: three bytes, a fixed cost for each
//! clause, and the key left out.
//!
//! On 21 November 2026 every region was storing updates that charge refused,
//! and eu-west-2 was measured again on six statements, all given strings: a
//! plain SET of an attribute, a plain SET of a list's first element, one
//! `if_not_exists`, two of them (the second also given a number), and a plain
//! SET beside an `if_not_exists`. For those the charge was gone, leaving the
//! finished item (key included) and what the SET clauses write. So the
//! replay splits the 90 four ways, and every case asserts its own ceiling:
//! accepted there, refused one byte over with nothing changed.
//!
//! - 76 are statements nobody has measured since: ADD, REMOVE, DELETE,
//!   arithmetic, `list_append`, a path as the value, parentheses, a target in
//!   a map or more than one step deep, two plain SET clauses or more, three
//!   clauses, or a value that is not a string. They are replayed exactly as
//!   captured. The charge has probably gone from these too, but which of its
//!   parts went is a guess until someone measures them.
//! - 5 are statements measured again (`MEASURED_AGAIN`). Their acceptances
//!   and stored items still stand; four now stop later, at a ceiling worked
//!   out here from the 21 November rule, and the fifth was held by the
//!   finished item at 409,600 both times.
//! - 5 are one of those statements with something beside it that was not sent
//!   on 21 November (`TAKEN_AS_THE_SAME`): ReturnValues, a
//!   ConditionExpression of another shape, an alias for the plain target, or
//!   an `if_not_exists` whose target the item does not hold. They follow the
//!   21 November rule by inference. On 9 October none of the four moved the
//!   ceiling, and the charge is worked out before the item is read, so no
//!   rule made from the request alone could tell them apart.
//! - 4 use the legacy AttributeUpdates parameter, which was always held by
//!   the finished item alone.
//!
//! The fixture writes the padding as `{"$pad": "<char>"}` wherever it appears
//! (in the request and in the finished item), and this file expands it to the
//! length eu-west-2 accepted (`padding`). The padding comes from the capture,
//! not from the engine's own sizing, so a case also checks that the engine
//! sizes the finished item at the figure DynamoDB measured. Each case runs
//! against a fresh copy of its seed item.

use dynoxide::Database;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::delete_item::DeleteItemRequest;
use dynoxide::actions::describe_table::DescribeTableRequest;
use dynoxide::actions::get_item::GetItemRequest;
use dynoxide::actions::put_item::PutItemRequest;
use dynoxide::actions::update_item::UpdateItemRequest;
use dynoxide::types::*;
use serde_json::{Value, json};
use std::collections::HashMap;

const FIXTURE: &str = include_str!("fixtures/update_item_size_captures.json");
const REFUSAL: &str = "Item size to update has exceeded the maximum allowed size";
const KEY: &str = "a";
const TABLE: &str = "Captures";

/// The cases of 9 October whose statement eu-west-2 was sent again on
/// 21 November 2026, with the padding each is accepted up to now. Every case
/// runs at the key `pk = "a"`, three bytes, and none of these ceilings comes
/// from the engine:
///
/// - `C0`, `SET b = :pad` on no row: the finished item, 409,600 - 3 (key) - 1
///   (`b`).
/// - `C1`, the same beside an untouched `u` of 10 bytes: 409,600 - 3 - 11 - 1.
/// - `P3`, `SET b = :pad, c = if_not_exists(c, :v)` on an item whose `c` is
///   1,000 bytes: the finished item was at 409,600 on 9 October already.
/// - `P3s`, the same with `c` of 10 bytes: the finished item,
///   409,600 - 3 - 11 - 1. What the clauses write (`b`, the padding, `c` and
///   the one-byte `:v`) is 12 bytes short of binding.
/// - `M4`, the same with `:s` of 100 bytes and `c` of one: what the clauses
///   write, 409,600 - 1 (`b`) - 1 (`c`) - 100 (`:s`). The finished item is 96
///   bytes short of binding.
const MEASURED_AGAIN: &[(&str, usize)] = &[
    ("C0", 409_596),
    ("C1", 409_585),
    ("P3", 408_595),
    ("P3s", 409_585),
    ("M4", 409_498),
];

/// The cases of 9 October that are one of those statements with something
/// beside it that 21 November did not send. They follow the same rule by
/// inference, each to the finished item:
///
/// - `F1` (ReturnValues ALL_NEW), `F2` (a ConditionExpression without a
///   value), `F3` (a ConditionExpression with one) and `F4` (the target
///   written as an alias): `SET b = :pad` on no row, 409,600 - 3 - 1.
/// - `P3n`, `SET b = :pad, c = if_not_exists(c, :v)` on an item without `c`,
///   so the 10-byte `:v` is stored: 409,600 - 3 - 1 (`b`) - 11 (`c`).
const TAKEN_AS_THE_SAME: &[(&str, usize)] = &[
    ("F1", 409_596),
    ("F2", 409_596),
    ("F3", 409_596),
    ("F4", 409_596),
    ("P3n", 409_585),
];

/// Which measurement a case of 9 October answers to now.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Ruling {
    /// The 9 October charge: nothing newer has measured this statement.
    AsCaptured,
    /// The 21 November measurement of this statement.
    MeasuredAgain,
    /// The 21 November measurement of this statement without what this case
    /// sends beside it: an inference.
    TakenAsTheSame,
    /// AttributeUpdates: the finished item alone, then and now.
    Legacy,
}

fn make_db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(CreateTableRequest {
        table_name: TABLE.to_string(),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        ..Default::default()
    })
    .unwrap();
    db
}

/// Replace every `{"$pad": "<char>"}` with that character repeated `len` times.
fn expand(value: &Value, len: usize) -> Value {
    match value {
        Value::Object(map) => {
            if let (1, Some(Value::String(ch))) = (map.len(), map.get("$pad")) {
                return Value::String(ch.repeat(len));
            }
            Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), expand(v, len)))
                    .collect(),
            )
        }
        Value::Array(items) => Value::Array(items.iter().map(|v| expand(v, len)).collect()),
        other => other.clone(),
    }
}

fn item_from(value: &Value, len: usize) -> HashMap<String, AttributeValue> {
    let mut item: HashMap<String, AttributeValue> =
        serde_json::from_value(expand(value, len)).expect("fixture item");
    item.insert("pk".to_string(), AttributeValue::S(KEY.to_string()));
    item
}

/// Sets come back in whatever order the engine keeps them, so compare sorted.
fn canonical(value: &AttributeValue) -> AttributeValue {
    match value {
        AttributeValue::SS(v) => AttributeValue::SS(sorted(v)),
        AttributeValue::NS(v) => AttributeValue::NS(sorted(v)),
        AttributeValue::BS(v) => AttributeValue::BS(sorted(v)),
        AttributeValue::L(v) => AttributeValue::L(v.iter().map(canonical).collect()),
        AttributeValue::M(m) => {
            AttributeValue::M(m.iter().map(|(k, v)| (k.clone(), canonical(v))).collect())
        }
        other => other.clone(),
    }
}

fn sorted<T: Clone + Ord>(v: &[T]) -> Vec<T> {
    let mut v = v.to_vec();
    v.sort();
    v
}

fn canonical_item(item: &HashMap<String, AttributeValue>) -> HashMap<String, AttributeValue> {
    item.iter()
        .map(|(k, v)| (k.clone(), canonical(v)))
        .collect()
}

/// The table's `ItemCount` and `TableSizeBytes` as DescribeTable reports them.
fn table_figures(db: &Database) -> (Option<i64>, Option<i64>) {
    let table = db
        .describe_table(DescribeTableRequest {
            table_name: TABLE.to_string(),
        })
        .unwrap()
        .table;
    (table.item_count, table.table_size_bytes)
}

struct Case<'a> {
    id: &'a str,
    what: &'a str,
    seed: &'a Value,
    request: &'a Value,
    finished: &'a Value,
    accepted_finished: usize,
    padding: usize,
}

impl Case<'_> {
    /// Put the seed item back (or clear the key), then send the update padded
    /// to `len`.
    fn run(&self, db: &Database, len: usize) -> Result<(), String> {
        self.reset(db, len);
        self.update(db, len)
    }

    /// Put the seed item back with its padding at `len`, or clear the key.
    fn reset(&self, db: &Database, len: usize) {
        match self.seed {
            Value::Null => {
                db.delete_item(DeleteItemRequest {
                    table_name: TABLE.to_string(),
                    key: HashMap::from([("pk".to_string(), AttributeValue::S(KEY.to_string()))]),
                    ..Default::default()
                })
                .unwrap();
            }
            seed => {
                db.put_item(PutItemRequest {
                    table_name: TABLE.to_string(),
                    item: item_from(seed, len),
                    ..Default::default()
                })
                .unwrap();
            }
        }
    }

    /// Send the update padded to `len`, against whatever is stored.
    fn update(&self, db: &Database, len: usize) -> Result<(), String> {
        let mut request = expand(self.request, len);
        let fields = request.as_object_mut().expect("fixture request");
        fields.insert("TableName".to_string(), json!(TABLE));
        fields.insert("Key".to_string(), json!({ "pk": { "S": KEY } }));
        let request: UpdateItemRequest = serde_json::from_value(request)
            .unwrap_or_else(|e| panic!("{}: fixture request does not parse: {e}", self.id));
        db.update_item(request)
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn stored(&self, db: &Database) -> HashMap<String, AttributeValue> {
        db.get_item(GetItemRequest {
            table_name: TABLE.to_string(),
            key: HashMap::from([("pk".to_string(), AttributeValue::S(KEY.to_string()))]),
            consistent_read: Some(true),
            ..Default::default()
        })
        .unwrap()
        .item
        .unwrap_or_default()
    }

    fn ruling(&self) -> Ruling {
        let listed = |list: &[(&str, usize)]| list.iter().any(|(id, _)| *id == self.id);
        if self.request.get("UpdateExpression").is_none() {
            Ruling::Legacy
        } else if listed(MEASURED_AGAIN) {
            Ruling::MeasuredAgain
        } else if listed(TAKEN_AS_THE_SAME) {
            Ruling::TakenAsTheSame
        } else {
            Ruling::AsCaptured
        }
    }

    /// The largest padding accepted now: the captured one, unless the
    /// statement was measured again and found to stop later.
    fn ceiling(&self) -> usize {
        MEASURED_AGAIN
            .iter()
            .chain(TAKEN_AS_THE_SAME)
            .find(|(id, _)| *id == self.id)
            .map_or(self.padding, |(_, ceiling)| *ceiling)
    }

    /// Accepted at `len` and stored as the capture's finished item padded to
    /// that length.
    fn accepted_and_stored(&self, db: &Database, len: usize, label: &str) -> Option<String> {
        if let Err(e) = self.run(db, len) {
            return Some(format!("{label}: refused at a padding of {len}: {e}"));
        }
        let stored = self.stored(db);
        if canonical_item(&stored) != canonical_item(&item_from(self.finished, len)) {
            return Some(format!(
                "{label}: at a padding of {len} the stored item differs from the one eu-west-2 stored"
            ));
        }
        None
    }

    /// Sized at DynamoDB's figure, accepted at the padding DynamoDB accepted
    /// on 9 October and stored exactly as DynamoDB stored it; accepted the
    /// same way at this case's ceiling, where that is later; and refused one
    /// byte past the ceiling with nothing changed. Returns what went wrong,
    /// if anything.
    fn check(&self, db: &Database) -> Option<String> {
        let label = format!("{} ({})", self.id, self.what);

        let size = item_size(&item_from(self.finished, self.padding));
        if size != self.accepted_finished {
            return Some(format!(
                "{label}: the finished item sizes at {size} bytes, where eu-west-2 measured {}",
                self.accepted_finished
            ));
        }
        let ceiling = self.ceiling();
        if ceiling < self.padding {
            return Some(format!(
                "{label}: a ceiling of {ceiling} is below the {} eu-west-2 accepted",
                self.padding
            ));
        }
        if let Some(failure) = self.accepted_and_stored(db, self.padding, &label) {
            return Some(failure);
        }
        if ceiling != self.padding
            && let Some(failure) = self.accepted_and_stored(db, ceiling, &label)
        {
            return Some(failure);
        }

        self.reset(db, ceiling + 1);
        let before = (canonical_item(&self.stored(db)), table_figures(db));
        match self.update(db, ceiling + 1) {
            Ok(()) => {
                return Some(format!(
                    "{label}: accepted at a padding of {}, one byte past its ceiling",
                    ceiling + 1
                ));
            }
            Err(e) if e != REFUSAL => {
                return Some(format!(
                    "{label}: refused one byte over for the wrong reason: {e}"
                ));
            }
            Err(_) => {}
        }
        let after = (canonical_item(&self.stored(db)), table_figures(db));
        if after != before {
            return Some(format!(
                "{label}: the refused update changed the stored item or the table's figures"
            ));
        }
        None
    }
}

#[test]
fn every_captured_update_answers_to_the_newest_measurement_of_its_statement() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("fixture parses");
    let cases = fixture["cases"].as_array().expect("cases");
    assert!(cases.len() >= 90, "the fixture holds {} cases", cases.len());

    let db = make_db();
    let mut failures = Vec::new();
    let mut rulings: HashMap<(Ruling, bool), usize> = HashMap::new();
    for case in cases {
        let case = Case {
            id: case["id"].as_str().unwrap(),
            what: case["what"].as_str().unwrap(),
            seed: &case["seed"],
            request: &case["request"],
            finished: &case["finished"],
            accepted_finished: case["accepted_finished"].as_u64().unwrap() as usize,
            padding: case["padding"].as_u64().unwrap() as usize,
        };
        *rulings
            .entry((case.ruling(), case.ceiling() > case.padding))
            .or_default() += 1;
        if let Some(failure) = case.check(&db) {
            failures.push(failure);
        }
    }
    assert!(
        failures.is_empty(),
        "{} of {} captured updates disagree with eu-west-2:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
    // How many cases each part of the replay covered, and how many of them
    // stop later than they did on 9 October, so that none can pass over
    // nothing.
    assert_eq!(
        rulings,
        HashMap::from([
            ((Ruling::AsCaptured, false), 76),
            ((Ruling::MeasuredAgain, true), 4),
            ((Ruling::MeasuredAgain, false), 1),
            ((Ruling::TakenAsTheSame, true), 5),
            ((Ruling::Legacy, false), 4),
        ])
    );
}

/// One limit on what the SET clauses write, as eu-west-2 measured it on
/// 21 November 2026: the statement, the item it was sent against, and the
/// largest padded value accepted. One byte more was refused.
struct Measured {
    what: &'static str,
    expression: &'static str,
    names: Value,
    /// The stored item, key apart. Every target of an `if_not_exists` already
    /// holds a value, so the update keeps it and the item stays small.
    seed: Value,
    /// The request's values, the bisected one written as `{"$pad": ..}`.
    values: Value,
    /// What an accepted update adds to the seed, in the same notation.
    writes: Value,
    key: String,
    max: usize,
}

impl Measured {
    fn key(&self) -> HashMap<String, AttributeValue> {
        HashMap::from([("pk".to_string(), AttributeValue::S(self.key.clone()))])
    }

    fn item(&self, extra: &Value, len: usize) -> HashMap<String, AttributeValue> {
        let mut item: HashMap<String, AttributeValue> =
            serde_json::from_value(self.seed.clone()).expect("seed");
        let extra: HashMap<String, AttributeValue> =
            serde_json::from_value(expand(extra, len)).expect("writes");
        item.extend(extra);
        item.extend(self.key());
        item
    }

    /// Store the seed again, then send the update padded to `len`.
    fn run(&self, db: &Database, len: usize) -> Result<(), String> {
        db.put_item(PutItemRequest {
            table_name: TABLE.to_string(),
            item: self.item(&json!({}), 0),
            ..Default::default()
        })
        .unwrap();
        let mut request = json!({
            "TableName": TABLE,
            "Key": { "pk": { "S": self.key } },
            "UpdateExpression": self.expression,
            "ExpressionAttributeValues": expand(&self.values, len),
        });
        if !self.names.is_null() {
            request["ExpressionAttributeNames"] = self.names.clone();
        }
        db.update_item(serde_json::from_value(request).expect("request"))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn stored(&self, db: &Database) -> HashMap<String, AttributeValue> {
        db.get_item(GetItemRequest {
            table_name: TABLE.to_string(),
            key: self.key(),
            consistent_read: Some(true),
            ..Default::default()
        })
        .unwrap()
        .item
        .unwrap_or_default()
    }

    fn check(&self, db: &Database) -> Option<String> {
        let what = self.what;
        if let Err(e) = self.run(db, self.max) {
            return Some(format!(
                "{what}: refused at {}, which eu-west-2 accepts: {e}",
                self.max
            ));
        }
        if self.stored(db) != self.item(&self.writes, self.max) {
            return Some(format!("{what}: the accepted update stored the wrong item"));
        }
        match self.run(db, self.max + 1) {
            Ok(()) => {
                return Some(format!(
                    "{what}: accepted at {}, which eu-west-2 refuses",
                    self.max + 1
                ));
            }
            Err(e) if e != REFUSAL => {
                return Some(format!(
                    "{what}: refused one byte over for the wrong reason: {e}"
                ));
            }
            Err(_) => {}
        }
        if self.stored(db) != self.item(&json!({}), 0) {
            return Some(format!(
                "{what}: the refused update changed the stored item"
            ));
        }
        None
    }
}

#[test]
fn what_the_set_clauses_write_stops_where_eu_west_2_measured_on_21_november_2026() {
    let x = || json!({ "S": "x" });
    let pad = || json!({ "S": { "$pad": "v" } });
    let kept = |expression: &'static str, what: &'static str, seed: Value, max: usize| Measured {
        what,
        expression,
        names: Value::Null,
        seed,
        values: json!({ ":v": pad() }),
        writes: json!({}),
        key: "q".to_string(),
        max,
    };
    let beside_a_plain_set = |unused: usize, max: usize| Measured {
        what: "SET b = :p beside an if_not_exists that keeps c",
        expression: "SET b = :p, c = if_not_exists(c, :v)",
        names: Value::Null,
        seed: json!({ "c": x() }),
        values: json!({ ":p": pad(), ":v": { "S": "u".repeat(unused) } }),
        writes: json!({ "b": pad() }),
        key: "q".to_string(),
        max,
    };
    let cases = [
        kept(
            "SET c = if_not_exists(c, :v)",
            "a one-byte target",
            json!({ "c": x() }),
            409_599,
        ),
        kept(
            "SET cccccccccc = if_not_exists(cccccccccc, :v)",
            "a 10-byte target",
            json!({ "cccccccccc": x() }),
            409_590,
        ),
        kept(
            "SET c = if_not_exists(zzzzzzzzzz, :v)",
            "a 10-byte operand path",
            json!({ "c": x(), "zzzzzzzzzz": x() }),
            409_599,
        ),
        kept(
            "SET c = if_not_exists(c, :v), d = if_not_exists(d, :v)",
            "one value used twice",
            json!({ "c": x(), "d": x() }),
            204_799,
        ),
        Measured {
            key: "k".repeat(100),
            ..kept(
                "SET c = if_not_exists(c, :v)",
                "a 100-byte key value",
                json!({ "c": x() }),
                409_599,
            )
        },
        Measured {
            names: json!({ "#nnnnnnnnn": "c" }),
            ..kept(
                "SET #nnnnnnnnn = if_not_exists(#nnnnnnnnn, :v)",
                "a 10-byte alias for the target",
                json!({ "c": x() }),
                409_599,
            )
        },
        Measured {
            values: json!({ ":vvvvvvvvv": pad() }),
            ..kept(
                "SET c = if_not_exists(c, :vvvvvvvvv)",
                "a 10-byte placeholder name",
                json!({ "c": x() }),
                409_599,
            )
        },
        Measured {
            values: json!({ ":v": pad(), ":one": { "N": "1" } }),
            ..kept(
                "SET c = if_not_exists(c, :v), d = if_not_exists(d, :one)",
                "a second clause given the number 1",
                json!({ "c": x(), "d": x() }),
                409_596,
            )
        },
        beside_a_plain_set(1_000, 408_598),
        beside_a_plain_set(100_000, 309_598),
        beside_a_plain_set(200_000, 209_598),
    ];

    let db = make_db();
    let failures: Vec<String> = cases.iter().filter_map(|case| case.check(&db)).collect();
    assert!(
        failures.is_empty(),
        "{} of {} measured limits disagree with eu-west-2:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
}

#[test]
fn a_value_used_only_in_the_condition_is_not_sized() {
    // Measured the same day: `SET b = :s` under a condition comparing against
    // a 409,700-byte value is applied.
    let db = make_db();
    let key = || HashMap::from([("pk".to_string(), AttributeValue::S("q".to_string()))]);
    let mut item = key();
    item.insert("c".to_string(), AttributeValue::S("x".to_string()));
    db.put_item(PutItemRequest {
        table_name: TABLE.to_string(),
        item: item.clone(),
        ..Default::default()
    })
    .unwrap();

    db.update_item(UpdateItemRequest {
        table_name: TABLE.to_string(),
        key: key(),
        update_expression: Some("SET b = :s".to_string()),
        condition_expression: Some("c <> :v".to_string()),
        expression_attribute_values: Some(HashMap::from([
            (":s".to_string(), AttributeValue::S("x".to_string())),
            (":v".to_string(), AttributeValue::S("v".repeat(409_700))),
        ])),
        ..Default::default()
    })
    .expect("the condition's value does not count");

    item.insert("b".to_string(), AttributeValue::S("x".to_string()));
    let stored = db
        .get_item(GetItemRequest {
            table_name: TABLE.to_string(),
            key: key(),
            consistent_read: Some(true),
            ..Default::default()
        })
        .unwrap()
        .item;
    assert_eq!(stored, Some(item));
}
