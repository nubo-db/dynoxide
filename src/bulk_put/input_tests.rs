//! The object reader and the record decoder, driven through PutItem.
//!
//! The bulk put worker writes each record through PutItem with the table
//! pinned; until it exists, [`load`] stands in for it with plain PutItem
//! calls, which is enough to see what each record does.

use super::input::*;
use crate::Database;
use crate::errors::DynoxideError;
use serde_json::{Value as Json, json};
use std::io::Read;
use std::io::Write;

const TABLE: &str = "bulk";

fn request<T: serde::de::DeserializeOwned>(value: Json) -> T {
    serde_json::from_value(value).unwrap()
}

/// A table keyed on `pk` (S), as the captures' tables were.
fn table() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": TABLE,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db
}

fn get(db: &Database, pk: &str) -> Option<Json> {
    db.get_item(request(
        json!({"TableName": TABLE, "Key": {"pk": {"S": pk}}}),
    ))
    .unwrap()
    .item
    .map(|item| serde_json::to_value(item).unwrap())
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Written(u64),
    ConditionFailed(u64),
    Error(u64, String),
    Stopped(String),
}
use Outcome::*;

fn compress(text: &str, compression: Compression) -> Vec<u8> {
    match compression {
        Compression::None => text.as_bytes().to_vec(),
        Compression::Gzip => {
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
            encoder.write_all(text.as_bytes()).unwrap();
            encoder.finish().unwrap()
        }
        Compression::Zstd => zstd::encode_all(text.as_bytes(), 0).unwrap(),
    }
}

/// Read every line of `reader` and write each record through PutItem.
fn drive<R: Read + 'static>(db: &Database, reader: &mut ObjectReader<R>) -> Vec<Outcome> {
    let mut outcomes = Vec::new();
    while let Some(line) = reader.next_line().unwrap() {
        outcomes.push(match line {
            Line::Record(record) => {
                match decode_put_item(&record.put_item_body(TABLE))
                    .and_then(|request| db.put_item(request))
                {
                    Ok(_) => Written(record.index),
                    Err(DynoxideError::ConditionalCheckFailedException(..)) => {
                        ConditionFailed(record.index)
                    }
                    Err(e) => Error(record.index, error_message(&e)),
                }
            }
            Line::RecordFault { index, message } => Error(index, message),
            Line::Stop { message } => Stopped(message),
        });
    }
    outcomes
}

/// Load `text` as one object, returning what each line did and the
/// manifest's ranges.
fn load(
    db: &Database,
    text: &str,
    format: Format,
    compression: Compression,
) -> (Vec<Outcome>, Vec<[u64; 2]>) {
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(compress(text, compression)),
        format,
        compression,
    );
    let outcomes = drive(db, &mut reader);
    (outcomes, reader.processed_ranges())
}

fn load_json(db: &Database, text: &str) -> (Vec<Outcome>, Vec<[u64; 2]>) {
    load(db, text, Format::DynamoDbJson, Compression::None)
}

fn stopped(reason: &str) -> Outcome {
    Stopped(format!(
        "{reason} Remainder of the file will not be processed."
    ))
}

const COMPRESSIONS: [Compression; 3] = [Compression::None, Compression::Gzip, Compression::Zstd];

#[test]
fn each_compression_round_trips_dynamodb_json_records() {
    for compression in COMPRESSIONS {
        let db = table();
        let text = "{\"Item\":{\"pk\":{\"S\":\"a\"},\"n\":{\"N\":\"1.50\"}}}\n\
                    {\"Item\":{\"pk\":{\"S\":\"b\"},\"l\":{\"L\":[{\"S\":\"x\"},{\"BOOL\":true}]}}}\n";
        let (outcomes, ranges) = load(&db, text, Format::DynamoDbJson, compression);
        assert_eq!(outcomes, [Written(0), Written(1)], "{compression:?}");
        assert_eq!(ranges, [[0, 1]]);
        assert_eq!(
            get(&db, "a").unwrap(),
            json!({"pk": {"S": "a"}, "n": {"N": "1.5"}})
        );
        assert_eq!(
            get(&db, "b").unwrap(),
            json!({"pk": {"S": "b"}, "l": {"L": [{"S": "x"}, {"BOOL": true}]}})
        );
    }
}

#[cfg(feature = "bulk-put-ion")]
#[test]
fn each_compression_round_trips_ion_records() {
    for compression in COMPRESSIONS {
        let db = table();
        let text = "$ion_1_0 {Item:{pk:\"a\",n:1.50}}\n{Item:{pk:\"b\",l:[\"x\",true]}}\n";
        let (outcomes, _) = load(&db, text, Format::Ion, compression);
        assert_eq!(outcomes, [Written(0), Written(1)], "{compression:?}");
        assert_eq!(
            get(&db, "a").unwrap(),
            json!({"pk": {"S": "a"}, "n": {"N": "1.5"}})
        );
        assert_eq!(
            get(&db, "b").unwrap(),
            json!({"pk": {"S": "b"}, "l": {"L": [{"S": "x"}, {"BOOL": true}]}})
        );
    }
}

#[test]
fn an_empty_object_has_no_records_unless_it_cant_be_decompressed() {
    // Not captured: what DynamoDB does with an empty object. A compressed
    // stream of no text, and a zero-byte file read as is, have no records and
    // no ranges. A zero-byte file named as GZIP or ZSTD holds no stream to
    // decompress, so it stops as a damaged object does.
    let empty_file = |compression| {
        let db = table();
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(Vec::new()),
            Format::DynamoDbJson,
            compression,
        );
        let outcomes = drive(&db, &mut reader);
        assert_eq!(reader.processed_ranges(), Vec::<[u64; 2]>::new());
        assert_eq!(reader.finish_all().unwrap().bytes, 0);
        outcomes
    };
    assert_eq!(empty_file(Compression::None), []);
    assert_eq!(
        empty_file(Compression::Gzip),
        [stopped("Unable to decompress the object.")]
    );
    assert_eq!(
        empty_file(Compression::Zstd),
        [stopped("Unable to decompress the object.")]
    );
    for compression in [Compression::Gzip, Compression::Zstd] {
        let db = table();
        let bytes = compress("", compression);
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(bytes),
            Format::DynamoDbJson,
            compression,
        );
        assert_eq!(drive(&db, &mut reader), [], "{compression:?}");
        assert_eq!(reader.processed_ranges(), Vec::<[u64; 2]>::new());
    }
}

#[test]
fn a_gzip_object_of_several_members_reads_every_member() {
    // Not captured: gzip files concatenated, as `cat a.gz b.gz` makes, are
    // one valid gzip file, and every member is read.
    let db = table();
    let mut bytes = compress("{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n", Compression::Gzip);
    bytes.extend(compress(
        "{\"Item\":{\"pk\":{\"S\":\"b\"}}}\n",
        Compression::Gzip,
    ));
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(bytes),
        Format::DynamoDbJson,
        Compression::Gzip,
    );
    assert_eq!(drive(&db, &mut reader), [Written(0), Written(1)]);
    assert!(get(&db, "b").is_some());
}

/// An object of a good record, `bad`, and a good record.
fn good_bad_good(bad: &str) -> String {
    format!(
        "{{\"Item\":{{\"pk\":{{\"S\":\"first\"}}}}}}\n{bad}\n{{\"Item\":{{\"pk\":{{\"S\":\"third\"}}}}}}\n"
    )
}

#[test]
fn the_four_captured_dynamodb_json_faults_stop_the_object_after_its_first_record() {
    // Captured eu-west-2 and us-west-2, 2 December 2026: each object wrote its
    // first record, stopped at the bad line with no item index, and never
    // wrote the third.
    let cases = [
        ("{\"Item\":{\"pk\":{\"S\":\"x\"}}", "Unexpected token."),
        (
            "{\"Item\":{\"pk\":{\"S\":\"x\"}},\"Foo\":1}",
            "Unexpected top-level field. Expected one of [Item, ConditionExpression, \
             ExpressionAttributeNames, ExpressionAttributeValues].",
        ),
        (
            "{\"ConditionExpression\":\"attribute_not_exists(pk)\"}",
            "Expected 'Item' top level container.",
        ),
        (
            "{\"Item\":{\"pk\":{\"S\":\"x\"}},\"Item\":{\"pk\":{\"S\":\"y\"}}}",
            "Expected character }.",
        ),
    ];
    for (bad, reason) in cases {
        let db = table();
        let (outcomes, ranges) = load_json(&db, &good_bad_good(bad));
        assert_eq!(outcomes, [Written(0), stopped(reason)], "{bad}");
        assert_eq!(ranges, [[0, 0]], "{bad}");
        assert!(get(&db, "first").is_some());
        assert!(
            get(&db, "third").is_none(),
            "{bad}: the third record must not be written"
        );
    }
}

#[test]
fn json_faults_not_captured_stop_the_object_as_unexpected_tokens() {
    // Inference: invalid UTF-8, and valid JSON that isn't an object, take the
    // message captured for an unterminated line.
    for bad in [
        &b"{\"Item\":{\"pk\":{\"S\":\"\xff\"}}}"[..],
        b"[1]",
        b"\"Item\"",
        b"5",
    ] {
        let db = table();
        let mut text = b"{\"Item\":{\"pk\":{\"S\":\"first\"}}}\n".to_vec();
        text.extend_from_slice(bad);
        text.extend_from_slice(b"\n{\"Item\":{\"pk\":{\"S\":\"third\"}}}\n");
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(text),
            Format::DynamoDbJson,
            Compression::None,
        );
        assert_eq!(
            drive(&db, &mut reader),
            [Written(0), stopped("Unexpected token.")],
            "{}",
            String::from_utf8_lossy(bad)
        );
    }
    // Inference: two of any other top-level member stop it as two Items do.
    let db = table();
    let (outcomes, _) = load_json(
        &db,
        &good_bad_good(
            "{\"Item\":{\"pk\":{\"S\":\"x\"}},\"ConditionExpression\":\"attribute_exists(a)\",\
             \"ConditionExpression\":\"attribute_exists(b)\"}",
        ),
    );
    assert_eq!(outcomes, [Written(0), stopped("Expected character }.")]);
}

#[test]
fn the_captured_record_faults_keep_their_index_and_the_object_carries_on() {
    // The shape of the captured object (eu-west-2 and us-west-2, 2 December
    // 2026): 17 lines, a blank one after the record at index 2 and a
    // whitespace-only one after index 11, so 15 records indexed 0 to 14. Six
    // records are refused, each with PutItem's message less the
    // `Invalid ConditionExpression: ` prefix on the two condition expression
    // faults, and two conditions fail.
    let db = table();
    db.put_item(request(
        json!({"TableName": TABLE, "Item": {"pk": {"S": "existing"}}}),
    ))
    .unwrap();
    let big = "x".repeat(400 * 1024);
    let lines = [
        r#"{"Item":{"pk":{"S":"r0"}}}"#.to_string(),
        r#"{"Item":{"pk":{"S":"r1"}},"ConditionExpression":"attribute_not_exists(pk)"}"#.into(),
        r#"{"Item":{"pk":{"S":"existing"},"v":{"S":"new"}},"ConditionExpression":"attribute_not_exists(pk)"}"#.into(),
        String::new(),
        r#"{"Item":{"pk":{"S":"r3"}}}"#.into(),
        r#"{"Item":{"other":{"S":"no key"}}}"#.into(),
        r#"{"Item":{"pk":{"N":"5"}}}"#.into(),
        format!(r#"{{"Item":{{"pk":{{"S":"r6"}},"big":{{"S":"{big}"}}}}}}"#),
        r#"{"Item":{"pk":{"S":"r7"}},"ConditionExpression":"attribute_not_exists("}"#.into(),
        r#"{"Item":{"pk":{"S":"r8"}},"ConditionExpression":"a = :nope"}"#.into(),
        r#"{"Item":{}}"#.into(),
        r#"{"Item":{"pk":{"S":"r10"}}}"#.into(),
        r#"{"Item":{"pk":{"S":"r11"}},"ConditionExpression":"attribute_exists(pk)"}"#.into(),
        " \t ".into(),
        r##"{"Item":{"pk":{"S":"r12"}},"ConditionExpression":"attribute_not_exists(#p)","ExpressionAttributeNames":{"#p":"pk"}}"##.into(),
        r#"{"Item":{"pk":{"S":"r13"}},"ConditionExpression":"attribute_not_exists(pk) OR v = :v","ExpressionAttributeValues":{":v":{"S":"x"}}}"#.into(),
        r#"{"Item":{"pk":{"S":"r14"}}}"#.into(),
    ];
    assert_eq!(lines.len(), 17);
    let (outcomes, ranges) = load_json(&db, &lines.join("\n"));
    let missing_key = "One or more parameter values were invalid: Missing the key pk in the item";
    assert_eq!(
        outcomes,
        [
            Written(0),
            Written(1),
            ConditionFailed(2),
            Written(3),
            Error(4, missing_key.into()),
            Error(
                5,
                "One or more parameter values were invalid: Type mismatch for key pk expected: S \
                 actual: N"
                    .into()
            ),
            Error(6, "Item size has exceeded the maximum allowed size".into()),
            Error(7, "Syntax error; token: \"<EOF>\", near: \"(\"".into()),
            Error(
                8,
                "An expression attribute value used in expression is not defined; attribute \
                 value: :nope"
                    .into()
            ),
            Error(9, missing_key.into()),
            Written(10),
            ConditionFailed(11),
            Written(12),
            Written(13),
            Written(14),
        ]
    );
    assert_eq!(ranges, [[0, 14]]);
    for written in ["r0", "r1", "r3", "r10", "r12", "r13", "r14"] {
        assert!(get(&db, written).is_some(), "{written}");
    }
    assert_eq!(
        get(&db, "existing").unwrap(),
        json!({"pk": {"S": "existing"}})
    );
    assert!(get(&db, "r11").is_none());
}

#[test]
fn a_mistyped_attribute_value_or_an_empty_string_key_is_confined_to_its_record() {
    let db = table();
    let text = "{\"Item\":{\"pk\":{\"S\":5}}}\n{\"Item\":{\"pk\":{\"S\":\"\"}}}\n\
                {\"Item\":{\"pk\":{\"S\":\"after\"}}}\n";
    let (outcomes, ranges) = load_json(&db, text);
    assert_eq!(outcomes.len(), 3, "{outcomes:?}");
    assert!(matches!(outcomes[0], Error(0, _)), "{outcomes:?}");
    assert!(matches!(outcomes[1], Error(1, _)), "{outcomes:?}");
    assert_eq!(outcomes[2], Written(2));
    assert_eq!(ranges, [[0, 2]]);
}

#[test]
fn a_line_over_4_mib_is_confined_to_its_record() {
    // Not captured: Dynoxide refuses it as an item over the size limit, the
    // only way a valid record gets that long.
    let db = table();
    let long = format!(
        "{{\"Item\":{{\"pk\":{{\"S\":\"long\"}},\"v\":{{\"S\":\"{}\"}}}}}}",
        "x".repeat(4 * 1024 * 1024)
    );
    let text = format!("{long}\n{{\"Item\":{{\"pk\":{{\"S\":\"after\"}}}}}}\n");
    let (outcomes, _) = load_json(&db, &text);
    assert_eq!(
        outcomes,
        [
            Error(0, "Item size has exceeded the maximum allowed size".into()),
            Written(1)
        ]
    );
    #[cfg(feature = "bulk-put-ion")]
    {
        let long = format!(
            "{{Item:{{pk:\"long\",v:\"{}\"}}}}",
            "x".repeat(4 * 1024 * 1024)
        );
        let text = format!("{long}\n{{Item:{{pk:\"after-ion\"}}}}\n");
        let (outcomes, _) = load(&db, &text, Format::Ion, Compression::None);
        assert_eq!(
            outcomes,
            [
                Error(0, "Item size has exceeded the maximum allowed size".into()),
                Written(1)
            ]
        );
    }
}

#[test]
fn a_damaged_compressed_object_stops_after_the_records_before_the_damage() {
    let text = "{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n".repeat(2000);
    for compression in [Compression::Gzip, Compression::Zstd] {
        let db = table();
        let mut bytes = compress(&text, compression);
        let at = bytes.len() / 2;
        bytes.truncate(at);
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(bytes),
            Format::DynamoDbJson,
            compression,
        );
        let outcomes = drive(&db, &mut reader);
        assert_eq!(
            outcomes.last(),
            Some(&stopped("Unable to decompress the object.")),
            "{compression:?}"
        );
        assert!(
            outcomes[..outcomes.len() - 1]
                .iter()
                .all(|o| matches!(o, Written(_)))
        );
    }
    // Not compressed at all.
    let db = table();
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(text.into_bytes()),
        Format::DynamoDbJson,
        Compression::Gzip,
    );
    assert_eq!(
        drive(&db, &mut reader),
        [stopped("Unable to decompress the object.")]
    );
}

#[test]
fn a_gzip_stream_inflating_past_the_cap_stops_the_object() {
    let db = table();
    let mut text = "{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n".to_string();
    text.push_str(&" ".repeat(1024 * 1024));
    text.push_str("\n{\"Item\":{\"pk\":{\"S\":\"b\"}}}\n");
    let bytes = compress(&text, Compression::Gzip);
    assert!(bytes.len() < 64 * 1024, "small on disk");
    let mut reader = ObjectReader::with_cap(
        std::io::Cursor::new(bytes.clone()),
        Format::DynamoDbJson,
        Compression::Gzip,
        512 * 1024,
    );
    assert_eq!(
        drive(&db, &mut reader),
        [Written(0), stopped("Unable to decompress the object.")]
    );
    assert!(get(&db, "b").is_none());
    // Under a cap it fits, it reads whole.
    let db = table();
    let mut reader = ObjectReader::with_cap(
        std::io::Cursor::new(bytes),
        Format::DynamoDbJson,
        Compression::Gzip,
        2 * 1024 * 1024,
    );
    assert_eq!(drive(&db, &mut reader), [Written(0), Written(1)]);
}

/// Yields `good` and then fails, as a file that can't be read part way does.
struct BreaksAfter {
    good: std::io::Cursor<Vec<u8>>,
}

impl Read for BreaksAfter {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self.good.read(buf)? {
            0 => Err(std::io::Error::other("the disk went away")),
            n => Ok(n),
        }
    }
}

#[test]
fn a_file_that_cant_be_read_is_an_error_not_a_stopped_object() {
    for compression in COMPRESSIONS {
        let full = compress(
            &"{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n".repeat(50),
            compression,
        );
        let half = full[..full.len() / 2].to_vec();
        let mut reader = ObjectReader::new(
            BreaksAfter {
                good: std::io::Cursor::new(half),
            },
            Format::DynamoDbJson,
            compression,
        );
        let err = loop {
            match reader.next_line() {
                Ok(Some(Line::Record(_))) => continue,
                Ok(other) => panic!("{compression:?}: expected a read error, got {other:?}"),
                Err(e) => break e,
            }
        };
        assert_eq!(err.to_string(), "the disk went away", "{compression:?}");
    }
}

#[test]
fn the_etag_is_the_md5_of_the_whole_stored_object_however_far_it_was_read() {
    let text = good_bad_good("not json");
    for compression in COMPRESSIONS {
        let bytes = compress(&text, compression);
        let expected = ObjectEnd {
            etag: format!("{:x}", md5::compute(&bytes)),
            bytes: bytes.len() as u64,
        };
        // Read to the stop.
        let db = table();
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(bytes.clone()),
            Format::DynamoDbJson,
            compression,
        );
        drive(&db, &mut reader);
        assert_eq!(reader.finish_all().unwrap(), expected, "{compression:?}");
        // Never read at all.
        let reader = ObjectReader::new(
            std::io::Cursor::new(bytes.clone()),
            Format::DynamoDbJson,
            compression,
        );
        assert_eq!(reader.finish_all().unwrap(), expected, "{compression:?}");
    }
    // Read to its end.
    let bytes = compress("{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n", Compression::None);
    let db = table();
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(bytes.clone()),
        Format::DynamoDbJson,
        Compression::None,
    );
    assert_eq!(drive(&db, &mut reader), [Written(0)]);
    assert_eq!(reader.records_read(), 1);
    assert_eq!(
        reader.finish_all().unwrap().etag,
        format!("{:x}", md5::compute(&bytes))
    );
}

#[test]
fn a_record_body_names_the_table_and_keeps_each_member_as_written() {
    let record = Record {
        index: 0,
        fields: Fields {
            item: r#"{"pk":{"S":"a"},"pk":{"S":"b"}}"#.into(),
            condition_expression: Some(r#""attribute_not_exists(pk)""#.into()),
            names: None,
            values: Some(r#"{":v":{"N":"1.0"}}"#.into()),
        },
    };
    assert_eq!(
        record.put_item_body("t\"1"),
        r#"{"TableName":"t\"1","Item":{"pk":{"S":"a"},"pk":{"S":"b"}},"ConditionExpression":"attribute_not_exists(pk)","ExpressionAttributeValues":{":v":{"N":"1.0"}},"ReturnValuesOnConditionCheckFailure":"ALL_OLD","ReturnConsumedCapacity":"INDEXES"}"#
    );
    assert_eq!(record.item_json(), r#"{"pk":{"S":"a"},"pk":{"S":"b"}}"#);
}

#[cfg(feature = "bulk-put-ion")]
mod ion {
    use super::*;

    fn load_ion(db: &Database, text: &str) -> (Vec<Outcome>, Vec<[u64; 2]>) {
        load(db, text, Format::Ion, Compression::None)
    }

    #[test]
    fn the_format_tables_types_are_written_as_their_dynamodb_types() {
        // Captured eu-west-2 and us-west-2, 2 December 2026.
        let db = table();
        let text = r#"$ion_1_0 {Item:{pk:"types",s:"text",b:true,n:1.5,bin:{{aGk=}},l:["x",2.0,{m:"y"}],m:{inner:false},nul:null,ss:$dynamodb_SS::["a","b"],ns:$dynamodb_NS::[1.0,2.5],bs:$dynamodb_BS::[{{aGk=}}]}}

{Item:{pk:"no-marker"}}
{Item:{pk:"cond"},ConditionExpression:"attribute_not_exists(pk)"}
"#;
        let (outcomes, ranges) = load_ion(&db, text);
        assert_eq!(outcomes, [Written(0), Written(1), Written(2)]);
        assert_eq!(ranges, [[0, 2]]);
        let item = get(&db, "types").unwrap();
        assert_eq!(item["s"], json!({"S": "text"}));
        assert_eq!(item["b"], json!({"BOOL": true}));
        assert_eq!(item["n"], json!({"N": "1.5"}));
        assert_eq!(item["bin"], json!({"B": "aGk="}));
        assert_eq!(
            item["l"],
            json!({"L": [{"S": "x"}, {"N": "2"}, {"M": {"m": {"S": "y"}}}]})
        );
        assert_eq!(item["m"], json!({"M": {"inner": {"BOOL": false}}}));
        assert_eq!(item["nul"], json!({"NULL": true}));
        assert_eq!(item["ss"], json!({"SS": ["a", "b"]}));
        assert_eq!(item["ns"]["NS"].as_array().unwrap().len(), 2);
        assert_eq!(item["bs"], json!({"BS": ["aGk="]}));
        assert!(get(&db, "no-marker").is_some());
        assert!(get(&db, "cond").is_some());
        // The condition is applied: the same record again fails it.
        let (outcomes, _) = load_ion(
            &db,
            r#"{Item:{pk:"cond"},ConditionExpression:"attribute_not_exists(pk)"}"#,
        );
        assert_eq!(outcomes, [ConditionFailed(0)]);
    }

    #[test]
    fn names_and_values_in_an_ion_condition_are_applied() {
        // Not captured: how Ion gives the two maps is an inference.
        let db = table();
        let text = r##"{Item:{pk:"a",v:"one"}}
{Item:{pk:"a",v:"two"},ConditionExpression:"#v = :v",ExpressionAttributeNames:{'#v':"v"},ExpressionAttributeValues:{':v':"one"}}
{Item:{pk:"a",v:"three"},ConditionExpression:"#v = :v",ExpressionAttributeNames:{'#v':"v"},ExpressionAttributeValues:{':v':"one"}}
"##;
        let (outcomes, _) = load_ion(&db, text);
        assert_eq!(outcomes, [Written(0), Written(1), ConditionFailed(2)]);
        assert_eq!(get(&db, "a").unwrap()["v"], json!({"S": "two"}));
    }

    /// An object of `bad` first and a good record after it.
    fn bad_then_good(bad: &str) -> String {
        format!("{bad}\n{{Item:{{pk:\"after\"}}}}\n")
    }

    fn assert_stops(bad: &str, reason: &str) {
        let db = table();
        let (outcomes, ranges) = load_ion(&db, &bad_then_good(bad));
        assert_eq!(outcomes, [stopped(reason)], "{bad}");
        assert_eq!(ranges, Vec::<[u64; 2]>::new(), "{bad}");
        assert!(
            get(&db, "after").is_none(),
            "{bad}: the next record must not be written"
        );
    }

    const UNSUPPORTED: &str = "Unsupported Ion type. Supported types - [string, decimal, bool, blob, null, list, struct].";
    const NULLS: &str = "Null values are only allowed for DynamoDB types [NULL, L, M, NS, BS, SS].";
    const ANNOTATION: &str = "Unexpected Ion annotation.";

    #[test]
    fn the_captured_ion_faults_stop_the_object() {
        // Captured eu-west-2 and us-west-2, 2 December 2026, each with the
        // bad record first, so nothing in the object was processed.
        for value in [
            "5",
            "1.5e0",
            "sym",
            "2026-12-02T00:00:00Z",
            "(a b)",
            "{{\"clob\"}}",
        ] {
            assert_stops(&format!("{{Item:{{pk:\"x\",v:{value}}}}}"), UNSUPPORTED);
        }
        assert_stops("{Item:{pk:\"x\",v:null.string}}", NULLS);
        assert_stops("{Item:{pk:\"x\",v:foo::\"a\"}}", ANNOTATION);
        assert_stops("foo::{Item:{pk:\"x\"}}", ANNOTATION);
        assert_stops("{Item:foo::{pk:\"x\"}}", ANNOTATION);
        assert_stops(
            "{Item:{pk:\"x\"},Item:{pk:\"y\"}}",
            "Expected Ion struct start character {.",
        );
    }

    #[test]
    fn a_stop_after_a_record_leaves_that_record_written_and_in_the_range() {
        let db = table();
        let text = "{Item:{pk:\"first\"}}\n{Item:{pk:\"x\",v:5}}\n{Item:{pk:\"third\"}}\n";
        let (outcomes, ranges) = load_ion(&db, text);
        assert_eq!(outcomes, [Written(0), stopped(UNSUPPORTED)]);
        assert_eq!(ranges, [[0, 0]]);
        assert!(get(&db, "third").is_none());
    }

    #[test]
    fn the_captured_ion_record_faults_let_the_object_carry_on() {
        // Captured eu-west-2 and us-west-2, 2 December 2026.
        let db = table();
        let (outcomes, _) = load_ion(&db, &bad_then_good(r#"{Item:{pk:"dup",a:"1",a:"2"}}"#));
        assert_eq!(
            outcomes,
            [
                Error(
                    0,
                    "One or more parameter values were invalid: Value for Item.a is ambiguous"
                        .into()
                ),
                Written(1)
            ]
        );
        assert!(get(&db, "dup").is_none());
        let db = table();
        let (outcomes, _) = load_ion(&db, &bad_then_good(r#"{Item:{pk:"e",s:$dynamodb_SS::[]}}"#));
        assert_eq!(
            outcomes,
            [
                Error(
                    0,
                    "One or more parameter values were invalid: An string set  may not be empty"
                        .into()
                ),
                Written(1)
            ]
        );
    }

    #[test]
    fn ion_cases_not_captured_follow_the_captured_messages() {
        // Inferences, each from the message DynamoDB gave for the captured
        // case beside it.
        for null in [
            "null.bool",
            "null.decimal",
            "null.blob",
            "null.int",
            "null.symbol",
        ] {
            assert_stops(&format!("{{Item:{{pk:\"x\",v:{null}}}}}"), NULLS);
        }
        let db = table();
        let text = "{Item:{pk:\"nl\",l:null.list,m:null.struct,s:$dynamodb_SS::null.list}}\n";
        assert_eq!(load_ion(&db, text).0, [Written(0)]);
        let item = get(&db, "nl").unwrap();
        for attribute in ["l", "m", "s"] {
            assert_eq!(item[attribute], json!({"NULL": true}), "{attribute}");
        }
        // Two values on one line, a `$ion_1_1` marker, and text that isn't Ion.
        for bad in [
            "{Item:{pk:\"x\"}} {Item:{pk:\"y\"}}",
            "$ion_1_1 {Item:{pk:\"x\"}}",
            "{Item:{pk:\"x\"",
        ] {
            assert_stops(bad, "Invalid Ion text.");
        }
        // A duplicate name inside a nested struct names its path.
        let db = table();
        let (outcomes, _) = load_ion(&db, r#"{Item:{pk:"x",m:{a:"1",a:"2"}}}"#);
        assert_eq!(
            outcomes,
            [Error(
                0,
                "One or more parameter values were invalid: Value for Item.m.a is ambiguous".into()
            )]
        );
        // A fault that stops the object outranks a duplicate name before it.
        assert_stops(r#"{Item:{pk:"x",a:"1",a:"2",v:5}}"#, UNSUPPORTED);
        // An unknown member, no Item, and a record that isn't a struct.
        assert_stops(
            "{Item:{pk:\"x\"},Foo:1.0}",
            "Unexpected top-level field. Expected one of [Item, ConditionExpression, \
             ExpressionAttributeNames, ExpressionAttributeValues].",
        );
        assert_stops(
            "{ConditionExpression:\"attribute_exists(pk)\"}",
            "Expected 'Item' top level container.",
        );
        assert_stops(
            "\"just a string\"",
            "Expected Ion struct start character {.",
        );
        assert_stops("{Item:\"x\"}", "Expected Ion struct start character {.");
    }

    #[test]
    fn a_line_holding_only_the_version_marker_is_skipped_without_an_index() {
        // Not captured: treated as a blank line.
        let db = table();
        let text = "$ion_1_0\n{Item:{pk:\"a\"}}\n  $ion_1_0  \n{Item:{pk:\"b\"}}\n";
        let (outcomes, ranges) = load_ion(&db, text);
        assert_eq!(outcomes, [Written(0), Written(1)]);
        assert_eq!(ranges, [[0, 1]]);
    }

    #[test]
    fn nesting_past_the_limit_is_refused_unread() {
        let db = table();
        let deep = format!(
            "{{Item:{{pk:\"x\",v:{}\"a\"{}}}}}",
            "[".repeat(200_000),
            "]".repeat(200_000)
        );
        assert_eq!(load_ion(&db, &deep).0, [stopped("Invalid Ion text.")]);
        // Inside a string, brackets don't count.
        let quoted = format!("{{Item:{{pk:\"x\",v:\"{}\"}}}}", "[".repeat(500));
        assert_eq!(load_ion(&db, &quoted).0, [Written(0)]);
    }

    #[test]
    fn ion_decimals_are_stored_as_putitem_stores_the_same_number() {
        // Captured: `1.5` is stored as 1.5 and `100d-2` as 1 (eu-west-2 and
        // us-west-2, 2 December 2026). The rest compare with the same number
        // written as DynamoDB JSON.
        let cases = [
            ("1.5", "1.5"),
            ("100d-2", "1"),
            ("1.5d3", "1500"),
            ("1d-40", "1E-40"),
            ("100.", "100"),
            ("-0.0", "-0.0"),
        ];
        let db = table();
        for (i, (ion, json_number)) in cases.iter().enumerate() {
            let (outcomes, _) = load_ion(&db, &format!("{{Item:{{pk:\"ion{i}\",n:{ion}}}}}"));
            assert_eq!(outcomes, [Written(0)], "{ion}");
            db.put_item(request(json!({
                "TableName": TABLE,
                "Item": {"pk": {"S": format!("json{i}")}, "n": {"N": json_number}}
            })))
            .unwrap();
            assert_eq!(
                get(&db, &format!("ion{i}")).unwrap()["n"],
                get(&db, &format!("json{i}")).unwrap()["n"],
                "{ion} against {json_number}"
            );
        }
        assert_eq!(get(&db, "ion0").unwrap()["n"], json!({"N": "1.5"}));
        assert_eq!(get(&db, "ion1").unwrap()["n"], json!({"N": "1"}));
    }

    #[test]
    fn a_decimal_of_more_than_1000_digits_stops_the_object() {
        // The Ion reader misreads a decimal of 65,536 digits or so: 65,537
        // sevens were stored as 7. Every decimal of more than 1,000 digits is
        // refused before it is read, as text that isn't Ion is. Dynoxide's
        // own limit; a number DynamoDB stores needs far fewer.
        let db = table();
        let invalid = || [stopped("Invalid Ion text.")];
        let line = |pk: &str, n: &str| format!("{{Item:{{pk:\"{pk}\",n:{n}}}}}");
        let cases = [
            (format!("{}.", "7".repeat(65_537)), false),
            (format!("1.{}", "0".repeat(65_535)), false),
            (format!("1.{}", "0".repeat(1_000)), false),
            (format!("1d{}", "0".repeat(1_000)), false),
            (format!("-1.{}", "0".repeat(1_000)), false),
            (format!("1.{}", "0".repeat(999)), true),
            (format!("1d{}", "0".repeat(999)), true),
            (format!("-1.{}", "0".repeat(999)), true),
        ];
        for (i, (n, runs)) in cases.iter().enumerate() {
            let pk = format!("d{i}");
            let (outcomes, _) = load_ion(&db, &line(&pk, n));
            if *runs {
                assert_eq!(outcomes, [Written(0)], "{i}");
                let stored = get(&db, &pk).unwrap()["n"]["N"].clone();
                assert!(stored.as_str().unwrap().len() < 10, "{i}: {stored}");
            } else {
                assert_eq!(outcomes, invalid(), "{i}");
                assert!(get(&db, &pk).is_none(), "{i}");
            }
        }
        // Digits in a string, a blob or a name are not a decimal's.
        let long = "1".repeat(2_000);
        let (outcomes, _) = load_ion(
            &db,
            &format!("{{Item:{{pk:\"s\",s:\"{long}\",a{long}:\"x\",b:{{{{MTEx}}}}}}}}"),
        );
        assert_eq!(outcomes, [Written(0)]);
    }
}

/// Step through `reader` with `budget`, counting the pauses before each line
/// and the end.
fn steps<R: Read + 'static>(reader: &mut ObjectReader<R>, budget: u64) -> Vec<(usize, String)> {
    let mut seen = Vec::new();
    let mut pauses = 0;
    loop {
        match reader.step(budget).unwrap() {
            Step::Pause => pauses += 1,
            Step::End => {
                seen.push((pauses, "end".to_string()));
                return seen;
            }
            Step::Line(line) => {
                let what = match line {
                    Line::Record(record) => format!("record {}", record.index),
                    Line::RecordFault { index, message } => format!("fault {index}: {message}"),
                    Line::Stop { message } => format!("stop: {message}"),
                };
                seen.push((std::mem::take(&mut pauses), what));
            }
        }
    }
}

#[test]
fn a_run_of_blank_lines_is_read_a_budget_at_a_time() {
    let text = format!(
        "{}{{\"Item\":{{\"pk\":{{\"S\":\"a\"}}}}}}\n",
        "\n".repeat(1 << 20)
    );
    for compression in COMPRESSIONS {
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(compress(&text, compression)),
            Format::DynamoDbJson,
            compression,
        );
        let seen = steps(&mut reader, 64 * 1024);
        assert_eq!(seen.len(), 2, "{compression:?}: {seen:?}");
        assert_eq!(seen[0].1, "record 0", "{compression:?}");
        // A megabyte of newlines in 64 KiB steps.
        assert!(seen[0].0 >= 15, "{compression:?}: {seen:?}");
        assert_eq!(seen[1], (0, "end".to_string()), "{compression:?}");
    }
}

#[test]
fn a_line_over_the_limit_read_in_steps_is_still_one_record() {
    let text = format!(
        "{}\n{{\"Item\":{{\"pk\":{{\"S\":\"a\"}}}}}}\n",
        // Twice the limit, so steps go on reading it after it is known to be
        // too long.
        "x".repeat(2 * crate::line_reader::MAX_LINE_LENGTH + 10)
    );
    for compression in COMPRESSIONS {
        let mut reader = ObjectReader::new(
            std::io::Cursor::new(compress(&text, compression)),
            Format::DynamoDbJson,
            compression,
        );
        let seen = steps(&mut reader, 256 * 1024);
        let what: Vec<&str> = seen.iter().map(|(_, what)| what.as_str()).collect();
        assert_eq!(
            what,
            [
                "fault 0: Item size has exceeded the maximum allowed size",
                "record 1",
                "end"
            ],
            "{compression:?}"
        );
        // Over 4 MiB in steps of 256 KiB, give or take the decompressor's
        // chunks.
        assert!(seen[0].0 >= 8, "{compression:?}: {seen:?}");
    }
}

#[test]
fn finishing_an_object_ends_at_the_first_stop_between_reads() {
    let bytes = vec![b'x'; 4 << 20];
    let reader = ObjectReader::new(
        std::io::Cursor::new(bytes),
        Format::DynamoDbJson,
        Compression::None,
    );
    let mut calls = 0;
    let ended = reader.finish(
        64 * 1024,
        |e| e.to_string(),
        || {
            calls += 1;
            Err("stopped".to_string())
        },
    );
    assert_eq!(ended, Err("stopped".to_string()));
    assert_eq!(calls, 1);
}

#[test]
fn the_rest_of_an_object_is_drained_a_budget_at_a_time_and_hashed_whole() {
    let mut text = "{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n{\"Item\":\n".to_string();
    text.push_str(&"{\"Item\":{\"pk\":{\"S\":\"b\"}}}\n".repeat(40_000));
    let bytes = text.into_bytes();
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(bytes.clone()),
        Format::DynamoDbJson,
        Compression::None,
    );
    // Read to the stop on the second line, then drain the rest.
    while !matches!(reader.next_line().unwrap(), Some(Line::Stop { .. })) {}
    let mut calls = 1;
    while !reader.drain(64 * 1024).unwrap() {
        calls += 1;
    }
    assert!(calls >= 10, "{calls}");
    assert_eq!(
        reader.finish_all().unwrap(),
        ObjectEnd {
            etag: format!("{:x}", md5::compute(&bytes)),
            bytes: bytes.len() as u64,
        }
    );
}

#[test]
fn the_budget_runs_across_lines_so_short_runs_of_blank_lines_still_pause() {
    // Each record follows 3,000 blank lines, under the 4 KiB budget, so a
    // count that started again at each line would never pause.
    let text = format!(
        "{}{{\"Item\":{{\"pk\":{{\"S\":\"a\"}}}}}}\n",
        "\n".repeat(3000)
    )
    .repeat(200);
    let mut reader = ObjectReader::new(
        std::io::Cursor::new(text.into_bytes()),
        Format::DynamoDbJson,
        Compression::None,
    );
    let seen = steps(&mut reader, 4096);
    let pauses: usize = seen.iter().map(|(pauses, _)| pauses).sum();
    assert_eq!(seen.len(), 201);
    // About 600 KiB in 4 KiB steps.
    assert!(pauses >= 100, "{pauses}");
}

const ONE_RECORD: &str = "{\"Item\":{\"pk\":{\"S\":\"a\"}}}\n";

/// Empty gzip members joined together to about `size` bytes, then a member
/// holding one record.
fn empty_gzip_members(size: usize) -> Vec<u8> {
    let empty = compress("", Compression::Gzip);
    let mut out = Vec::with_capacity(size + 64);
    while out.len() < size {
        out.extend_from_slice(&empty);
    }
    out.extend_from_slice(&compress(ONE_RECORD, Compression::Gzip));
    out
}

/// One gzip member whose deflate stream is about `size` bytes of empty
/// stored blocks, then a last stored block holding one record.
fn empty_stored_blocks(size: usize) -> Vec<u8> {
    let mut out = vec![0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff];
    while out.len() < size {
        out.extend_from_slice(&[0x00, 0x00, 0x00, 0xff, 0xff]);
    }
    let data = ONE_RECORD.as_bytes();
    let len = data.len() as u16;
    out.push(0x01);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&(!len).to_le_bytes());
    out.extend_from_slice(data);
    let mut crc = flate2::Crc::new();
    crc.update(data);
    out.extend_from_slice(&crc.sum().to_le_bytes());
    out.extend_from_slice(&(data.len() as u32).to_le_bytes());
    out
}

/// A zstd skippable frame of `size` bytes, then a frame holding one record.
fn zstd_skippable_frame(size: usize) -> Vec<u8> {
    let mut out = vec![0x50, 0x2a, 0x4d, 0x18];
    out.extend_from_slice(&(size as u32).to_le_bytes());
    out.resize(8 + size, 0);
    out.extend_from_slice(&compress(ONE_RECORD, Compression::Zstd));
    out
}

/// Every record `reader` gives, as its index and item, with the pauses.
fn records_and_pauses<R: Read + 'static>(
    reader: &mut ObjectReader<R>,
    budget: u64,
) -> (Vec<(u64, String)>, u64) {
    let mut records = Vec::new();
    let mut pauses = 0;
    loop {
        match reader.step(budget).unwrap() {
            Step::Pause => pauses += 1,
            Step::End => return (records, pauses),
            Step::Line(Line::Record(record)) => records.push((record.index, record.fields.item)),
            Step::Line(Line::RecordFault { index, message }) => panic!("fault {index}: {message}"),
            Step::Line(Line::Stop { message }) => panic!("stop: {message}"),
        }
    }
}

#[test]
fn stored_bytes_that_decompress_to_nothing_are_read_a_budget_at_a_time() {
    const BUDGET: u64 = 32 * 1024;
    let size = 2 << 20;
    let mut short = Vec::new();
    for (what, bytes, compression) in [
        (
            "empty gzip members",
            empty_gzip_members(size),
            Compression::Gzip,
        ),
        (
            "empty stored blocks",
            empty_stored_blocks(size),
            Compression::Gzip,
        ),
        (
            "a zstd skippable frame",
            zstd_skippable_frame(size),
            Compression::Zstd,
        ),
    ] {
        let stored = bytes.len() as u64;
        let etag = format!("{:x}", md5::compute(&bytes));
        let open = || {
            ObjectReader::new(
                std::io::Cursor::new(bytes.clone()),
                Format::DynamoDbJson,
                compression,
            )
        };
        let (whole, _) = records_and_pauses(&mut open(), u64::MAX);
        assert_eq!(whole.len(), 1, "{what}");

        let mut reader = open();
        let (records, pauses) = records_and_pauses(&mut reader, BUDGET);
        // Nothing decompressed counts towards the budget, so every pause
        // here is the stored bytes reaching it.
        if pauses < stored / BUDGET - 1 {
            short.push(format!(
                "{what}: {pauses} pauses over {stored} stored bytes"
            ));
        }
        assert_eq!(records, whole, "{what}");
        let end = reader.finish_all().unwrap();
        assert_eq!((end.etag, end.bytes), (etag, stored), "{what}");
    }
    assert!(short.is_empty(), "{short:#?}");
}
