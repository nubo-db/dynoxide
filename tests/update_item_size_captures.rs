//! The UpdateItem size captures, replayed against the engine.
//!
//! DynamoDB holds an UpdateItem to two limits, measured in eu-west-2 and
//! us-west-2 on 30 November 2026, where the two regions agreed on every case:
//!
//! - The finished item, key included, is at most 409,600 bytes, with nothing
//!   added for the statement.
//! - The statement is at most 409,600 bytes, summed over its SET and ADD
//!   clauses: the attribute names in each target path (an alias counted as
//!   the name it stands for, a list index free) and each value operand as the
//!   request gives it. A path used as a value, REMOVE and DELETE count
//!   nothing.
//!
//! They replace the charge captured on 9 October 2026 (three bytes, a fixed
//! cost for each clause, and the key left out) and the limits measured on
//! 21 November 2026 for six statements. Three replays follow.
//!
//! - `update_item_size_rule.json` holds every case captured on 30 November
//!   2026. Each is accepted at the padding DynamoDB accepted, with the stored
//!   item the size DynamoDB read back, and refused one byte over, or refused
//!   in the words DynamoDB used.
//! - `update_item_size_captures.json` holds the 90 cases of 9 October 2026,
//!   from eu-west-2. Each is still accepted at the padding eu-west-2 accepted
//!   then and stored as it stored it, and now stops at the ceiling in
//!   [`CEILINGS`], worked out from the rule above apart from the engine: 78
//!   stop later than on 9 October, and 12 were held by the finished item then
//!   as now. [`MEASURED_AGAIN`] lists the 32 whose form was sent again on
//!   30 November 2026, so were measured again then. For the other 54 sent
//!   as an UpdateExpression, the ceiling follows from the rule measured on
//!   30 November. The 4 sent as AttributeUpdates were held by the finished
//!   item alone then and still are.
//! - The limits measured on 21 November 2026 still hold under the rule.
//!
//! A fixture writes the padding as `{"$pad": "<char>"}` wherever it appears
//! (in the request, the seed and the finished item). The 30 November fixture
//! adds `"less": n`, for a string `n` shorter than the padding, and writes a
//! padded binary value as `{"$padB": <byte>, "less": n}`. The padding comes
//! from the capture, not from the engine's own sizing.

use base64::Engine;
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
const RULE_FIXTURE: &str = include_str!("fixtures/update_item_size_rule.json");
const REFUSAL: &str = "Item size to update has exceeded the maximum allowed size";
const KEY: &str = "a";
const TABLE: &str = "Captures";

/// The largest padding each case of 9 October is accepted at under the rule
/// measured on 30 November 2026, every case at the key `pk = "a"` (three
/// bytes). Worked out by bisecting the two limits over the fixture's finished
/// item and request, outside the engine. For example:
///
/// - `C0`, `SET b = :pad` on no row: the finished item, 409,600 - 3 (key) - 1
///   (`b`).
/// - `M4`, `SET b = :pad, c = if_not_exists(c, :s)` with `:s` of 100 bytes
///   and `c` of one: the statement, 409,600 - 1 (`b`) - 1 (`c`) - 100 (`:s`).
///   The finished item is 96 bytes short of binding.
/// - `V2`, the same with a second `if_not_exists` given `:s` too: the
///   statement counts `:s` twice.
const CEILINGS: &[(&str, usize)] = &[
    ("C0", 409_596),
    ("C1", 409_585),
    ("P1a", 407_592),
    ("P1b", 407_592),
    ("P2", 408_595),
    ("P3", 408_595),
    ("P4", 408_591),
    ("P5", 408_595),
    ("P6", 408_593),
    ("P7r", 409_593),
    ("P7a", 409_593),
    ("P7b", 409_590),
    ("P7c", 409_593),
    ("P7d", 409_594),
    ("P8a", 409_596),
    ("P8b", 409_585),
    ("P9", 408_590),
    ("P3s", 409_585),
    ("P3n", 409_585),
    ("P4s", 409_581),
    ("P5s", 409_589),
    ("P6s", 409_089),
    ("P6n", 409_593),
    ("P9s", 409_083),
    ("P7e", 409_593),
    ("P7f", 409_593),
    ("P7g", 409_584),
    ("P7h", 409_584),
    ("P7i", 409_593),
    ("P7j", 409_593),
    ("P1s", 409_572),
    ("P1t", 409_565),
    ("P7k", 409_584),
    ("P1u", 409_569),
    ("N1", 409_389),
    ("N1b", 409_549),
    ("N2", 409_565),
    ("N3", 409_565),
    ("N4", 409_564),
    ("N5", 409_570),
    ("N6", 409_550),
    ("T1", 409_581),
    ("T2", 409_561),
    ("T3", 409_572),
    ("T4", 409_569),
    ("T5", 409_573),
    ("RM1", 409_596),
    ("RM2", 409_580),
    ("RM3", 409_580),
    ("RM4", 409_572),
    ("RM5", 409_572),
    ("RM6", 409_584),
    ("D1", 409_581),
    ("D2", 409_584),
    ("D3", 409_589),
    ("G1", 409_593),
    ("A1", 409_584),
    ("A2", 409_588),
    ("V2", 409_397),
    ("P8c", 409_566),
    ("X2", 409_566),
    ("TY1", 409_498),
    ("TY2", 409_594),
    ("TY3", 409_594),
    ("TY4", 409_591),
    ("TY5", 409_448),
    ("TY6", 409_579),
    ("P8d", 409_593),
    ("L1", 409_579),
    ("L2", 409_579),
    ("L3", 409_579),
    ("L4", 409_573),
    ("L5", 409_579),
    ("M1", 409_493),
    ("M2", 409_491),
    ("M3", 409_539),
    ("M4", 409_498),
    ("X1", 409_575),
    ("F1", 409_596),
    ("F2", 409_596),
    ("F3", 409_596),
    ("F4", 409_596),
    ("F5", 409_584),
    ("F6", 409_565),
    ("NA1", 409_580),
    ("NA2", 409_584),
    ("NA3", 409_572),
    ("NA4", 409_569),
    ("NA5", 409_582),
    ("T6", 409_567),
];

/// The cases of 9 October whose form was sent again on 30 November 2026,
/// each with the case of `update_item_size_rule.json` that has it: the same
/// kinds of clause, each target at the same depth and each value of the same
/// type, with the padding in a plain SET. Names, sizes, the order of the
/// clauses and whether a target was already there may differ.
const MEASURED_AGAIN: &[(&str, &str)] = &[
    ("C0", "A1"),
    ("C1", "A3"),
    ("P1a", "L2"),
    ("P1s", "L2"),
    ("P1t", "L2"),
    ("P1b", "B1"),
    ("P2", "B2"),
    ("P7r", "K7"),
    ("P3", "J2"),
    ("P3s", "J2"),
    ("P3n", "J2"),
    ("M4", "J2"),
    ("RM1", "E3"),
    ("P5", "H2"),
    ("P5s", "H2"),
    ("D1", "H2"),
    ("D3", "H2"),
    ("P6", "G2"),
    ("P6s", "G2"),
    ("P6n", "F3"),
    ("A1", "F3"),
    ("P7a", "I2"),
    ("P7g", "I2"),
    ("P7h", "I2"),
    ("P7k", "I2"),
    ("P9s", "C4"),
    ("T4", "C4"),
    ("T1", "D5"),
    ("T2", "D5"),
    ("T6", "D5"),
    ("TY6", "D5"),
    ("L1", "J4"),
];

/// How a case of 9 October comes by its ceiling now.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Ruling {
    /// Its form was sent again on 30 November 2026.
    MeasuredAgain,
    /// Its form was not sent again: the ceiling follows from the rule
    /// measured on 30 November 2026.
    FollowsFromTheRule,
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
        if self.request.get("UpdateExpression").is_none() {
            Ruling::Legacy
        } else if MEASURED_AGAIN.iter().any(|(id, _)| *id == self.id) {
            Ruling::MeasuredAgain
        } else {
            Ruling::FollowsFromTheRule
        }
    }

    /// The largest padding accepted now.
    fn ceiling(&self) -> usize {
        CEILINGS
            .iter()
            .find(|(id, _)| *id == self.id)
            .unwrap_or_else(|| panic!("{} has no ceiling", self.id))
            .1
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
fn every_case_of_9_october_stops_where_the_rule_of_30_november_puts_it() {
    let fixture: Value = serde_json::from_str(FIXTURE).expect("fixture parses");
    let cases = fixture["cases"].as_array().expect("cases");
    assert_eq!(cases.len(), 90, "the fixture holds {} cases", cases.len());
    assert_eq!(CEILINGS.len(), cases.len(), "one ceiling for each case");

    // Every form said to have been sent again is a case of 30 November.
    let rule: Value = serde_json::from_str(RULE_FIXTURE).expect("fixture parses");
    let measured: Vec<&str> = rule["cases"]
        .as_array()
        .expect("cases")
        .iter()
        .map(|case| case["id"].as_str().unwrap())
        .collect();
    for (id, shape) in MEASURED_AGAIN {
        assert!(
            measured.iter().any(|m| m.starts_with(&format!("{shape} "))),
            "{id} is matched to {shape}, which 30 November did not send"
        );
    }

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
        "{} of {} cases of 9 October disagree with the capture or the rule:\n{}",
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
            ((Ruling::MeasuredAgain, true), 27),
            ((Ruling::MeasuredAgain, false), 5),
            ((Ruling::FollowsFromTheRule, true), 51),
            ((Ruling::FollowsFromTheRule, false), 3),
            ((Ruling::Legacy, false), 4),
        ])
    );
}

/// One limit on an update, as eu-west-2 measured it on 21 November 2026,
/// which still holds under the rule measured on 30 November 2026: the
/// statement, the item it was sent against, and the largest padded value
/// accepted. One byte more was refused.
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
fn the_limits_measured_on_21_november_2026_still_hold() {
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

/// Expand a template of `update_item_size_rule.json` at a padding of `x`:
/// `{"$pad": c, "less": n}` is `c` repeated `x - n` times, and
/// `{"$padB": b, "less": n}` is `x - n` bytes of `b`, in base64.
fn expand_rule(value: &Value, x: usize) -> Value {
    match value {
        Value::Object(map) => {
            let less = map.get("less").and_then(Value::as_u64).map(|n| n as usize);
            if let (Some(Value::String(ch)), Some(less)) = (map.get("$pad"), less) {
                return Value::String(ch.repeat(x - less));
            }
            if let (Some(byte), Some(less)) = (map.get("$padB").and_then(Value::as_u64), less) {
                let bytes = vec![u8::try_from(byte).expect("a byte"); x - less];
                return Value::String(base64::engine::general_purpose::STANDARD.encode(bytes));
            }
            Value::Object(
                map.iter()
                    .map(|(k, v)| (k.clone(), expand_rule(v, x)))
                    .collect(),
            )
        }
        Value::Array(items) => Value::Array(items.iter().map(|v| expand_rule(v, x)).collect()),
        other => other.clone(),
    }
}

/// A case of `update_item_size_rule.json`, run against a fresh copy of its
/// seed item on a table keyed as the capture's was.
struct RuleCase<'a>(&'a Value);

impl RuleCase<'_> {
    fn id(&self) -> &str {
        self.0["id"].as_str().unwrap()
    }

    fn table(&self) -> &'static str {
        if self.0["key"].get("sk").is_some() {
            "Composite"
        } else {
            "Hash"
        }
    }

    fn seeded(&self, x: usize) -> HashMap<String, AttributeValue> {
        let mut item = expand_rule(&self.0["seed"], x);
        for (name, value) in self.0["key"].as_object().unwrap() {
            item[name] = value.clone();
        }
        serde_json::from_value(item).expect("seed")
    }

    fn stored(&self, db: &Database) -> HashMap<String, AttributeValue> {
        db.get_item(
            serde_json::from_value(json!({
                "TableName": self.table(),
                "Key": self.0["key"],
                "ConsistentRead": true,
            }))
            .unwrap(),
        )
        .unwrap()
        .item
        .unwrap_or_default()
    }

    /// Store the seed at a padding of `x`, then send the update at it.
    fn send(&self, db: &Database, x: usize) -> Result<(), String> {
        db.put_item(PutItemRequest {
            table_name: self.table().to_string(),
            item: self.seeded(x),
            ..Default::default()
        })
        .map_err(|e| format!("the seed was refused: {e}"))?;
        let mut request = json!({
            "TableName": self.table(),
            "Key": self.0["key"],
            "UpdateExpression": self.0["expression"],
        });
        if let Some(names) = self.0.get("names") {
            request["ExpressionAttributeNames"] = names.clone();
        }
        if let Some(values) = self.0.get("values") {
            request["ExpressionAttributeValues"] = expand_rule(values, x);
        }
        serde_json::from_value::<UpdateItemRequest>(request)
            .map_err(|e| e.to_string())
            .and_then(|request| db.update_item(request).map_err(|e| e.to_string()))
            .map(|_| ())
    }

    fn check(&self, db: &Database) -> Option<String> {
        let id = self.id();
        let at = |field: &str| self.0[field].as_u64().map(|x| x as usize);
        if let Some(error) = self.0["error"].as_str() {
            return match self.send(db, at("at").unwrap()) {
                Err(e) if e == error => None,
                other => Some(format!("{id}: expected `{error}`, got {other:?}")),
            };
        }
        let accepted = at("accepted").unwrap();
        if let Err(e) = self.send(db, accepted) {
            return Some(format!("{id}: refused at {accepted}: {e}"));
        }
        let size = item_size(&self.stored(db));
        if Some(size) != at("finished_bytes") {
            return Some(format!(
                "{id}: stored {size} bytes at {accepted}, where DynamoDB stored {:?}",
                at("finished_bytes")
            ));
        }
        let refused = at("refused")?;
        match self.send(db, refused) {
            Err(e) if e == REFUSAL => {}
            other => {
                return Some(format!(
                    "{id}: at {refused} expected the refusal, got {other:?}"
                ));
            }
        }
        if canonical_item(&self.stored(db)) != canonical_item(&self.seeded(refused)) {
            return Some(format!("{id}: the refused update changed the stored item"));
        }
        None
    }
}

#[test]
fn every_case_captured_on_30_november_2026_gets_dynamodbs_answer() {
    let fixture: Value = serde_json::from_str(RULE_FIXTURE).expect("fixture parses");
    let cases = fixture["cases"].as_array().expect("cases");

    let db = Database::memory().unwrap();
    for (table, sort_key) in [("Hash", false), ("Composite", true)] {
        let mut key_schema = vec![json!({"AttributeName": "pk", "KeyType": "HASH"})];
        let mut definitions = vec![json!({"AttributeName": "pk", "AttributeType": "S"})];
        if sort_key {
            key_schema.push(json!({"AttributeName": "sk", "KeyType": "RANGE"}));
            definitions.push(json!({"AttributeName": "sk", "AttributeType": "S"}));
        }
        db.create_table(
            serde_json::from_value(json!({
                "TableName": table,
                "KeySchema": key_schema,
                "AttributeDefinitions": definitions,
                "BillingMode": "PAY_PER_REQUEST",
            }))
            .unwrap(),
        )
        .unwrap();
    }

    let failures: Vec<String> = cases
        .iter()
        .filter_map(|case| RuleCase(case).check(&db))
        .collect();
    assert!(
        failures.is_empty(),
        "{} of {} cases disagree with DynamoDB:\n{}",
        failures.len(),
        cases.len(),
        failures.join("\n")
    );
    // So that the replay cannot pass over nothing: every case, the two
    // refused in other words, and the twenty with nothing larger to send.
    let count = |field: &str| cases.iter().filter(|c| c.get(field).is_some()).count();
    let unrefused = cases
        .iter()
        .filter(|c| c["refused"].is_null() && c.get("error").is_none());
    assert_eq!(
        (cases.len(), count("error"), unrefused.count()),
        (196, 2, 20)
    );
}
