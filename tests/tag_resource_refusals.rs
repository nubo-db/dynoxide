//! TagResource requests DynamoDB refuses whole: one carrying more than 50
//! keys or taking the table past 50 tags, one carrying a key with the
//! reserved `aws:` prefix, and one carrying a key twice.
//!
//! Each was observed in eu-west-2 and us-west-2 on 30 November 2026, on a
//! table that exists and on one that doesn't, and none of the refused
//! requests applied any of its tags. The tests that go further than that say
//! so.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Tagged";

const TOO_MANY: &str = "Number of Tags exceed the current limit for the provided ResourceArn";

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn validation(message: &str) -> Refusal {
    ("ValidationException".to_string(), message.to_string())
}

fn reserved(key: &str) -> Refusal {
    validation(&format!("Tag Key cannot be prefixed with aws:, Key: {key}"))
}

fn repeated(key: &str) -> Refusal {
    validation(&format!(
        "Duplicate Tag Keys provided as input: Duplicate Tag Key found {key}"
    ))
}

fn arn() -> String {
    format!("arn:aws:dynamodb:dynoxide:000000000000:table/{TABLE}")
}

const MISSING: &str = "arn:aws:dynamodb:dynoxide:000000000000:table/Nope";

/// An on-demand table holding one tag.
fn tagged() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST"
        }))
        .unwrap(),
    )
    .unwrap();
    tag(&db, json!([{"Key": "team", "Value": "blue"}])).unwrap();
    db
}

/// `tagged` with its one tag taken off.
fn untagged() -> Database {
    let db = tagged();
    db.untag_resource(
        serde_json::from_value(json!({"ResourceArn": arn(), "TagKeys": ["team"]})).unwrap(),
    )
    .unwrap();
    db
}

fn tag(db: &Database, tags: Value) -> Result<(), Refusal> {
    tag_at(db, &arn(), tags)
}

fn tag_at(db: &Database, arn: &str, tags: Value) -> Result<(), Refusal> {
    db.tag_resource(serde_json::from_value(json!({"ResourceArn": arn, "Tags": tags})).unwrap())
        .map(|_| ())
        .map_err(|e| {
            let code = e.error_type().rsplit('#').next().unwrap().to_string();
            (code, e.to_string())
        })
}

/// The tags `numbered` gives, with `first` ahead of them.
fn after(first: Value, count: usize) -> Value {
    let mut tags = vec![first];
    tags.extend(numbered(count).as_array().unwrap().iter().cloned());
    Value::Array(tags)
}

/// `count` tags `<prefix>0` to `<prefix>{count - 1}`.
fn named(prefix: &str, count: usize) -> Value {
    Value::Array(
        (0..count)
            .map(|n| json!({"Key": format!("{prefix}{n}"), "Value": format!("v{n}")}))
            .collect(),
    )
}

fn numbered(count: usize) -> Value {
    named("k", count)
}

/// `tags` with `more` after them.
fn joined(tags: Value, more: Value) -> Value {
    let mut tags = tags.as_array().unwrap().clone();
    tags.extend(more.as_array().unwrap().iter().cloned());
    Value::Array(tags)
}

const KEY_LENGTH: &str =
    "One or more parameter values were invalid: Tag key must be between 1 and 128 characters";
const VALUE_LENGTH: &str =
    "One or more parameter values were invalid: Tag value must be between 0 and 256 characters";

/// The table's tags as a map of key to value.
fn listed(db: &Database) -> Value {
    let response = db
        .list_tags_of_resource(serde_json::from_value(json!({"ResourceArn": arn()})).unwrap())
        .unwrap();
    let tags = serde_json::to_value(response).unwrap()["Tags"].clone();
    let mut map = serde_json::Map::new();
    for tag in tags.as_array().into_iter().flatten() {
        map.insert(
            tag["Key"].as_str().unwrap().to_string(),
            tag["Value"].clone(),
        );
    }
    Value::Object(map)
}

#[test]
fn a_request_with_fifty_one_tags_is_refused_and_applies_none() {
    let db = tagged();
    assert_eq!(tag(&db, numbered(51)), Err(validation(TOO_MANY)));
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

#[test]
fn a_request_with_fifty_tags_is_taken_by_a_table_with_none() {
    let db = untagged();
    assert_eq!(tag(&db, numbered(50)), Ok(()));
    assert_eq!(listed(&db).as_object().unwrap().len(), 50);
}

#[test]
fn a_key_with_the_aws_prefix_is_refused_with_the_key_named() {
    let db = tagged();
    assert_eq!(
        tag(&db, json!([{"Key": "aws:owner", "Value": "lab"}])),
        Err(reserved("aws:owner"))
    );
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// The prefix is matched in any case, and the key is named as it was sent.
#[test]
fn the_prefix_is_matched_in_any_case() {
    let db = tagged();
    for key in ["AWS:owner", "Aws:owner"] {
        assert_eq!(
            tag(&db, json!([{"Key": key, "Value": "lab"}])),
            Err(reserved(key))
        );
    }
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// The reserved key was observed listed first. Listed second is the same
/// rule applied to the other order.
#[test]
fn a_valid_key_beside_a_reserved_one_is_not_applied() {
    let db = tagged();
    for tags in [
        json!([{"Key": "aws:owner", "Value": "lab"}, {"Key": "stage", "Value": "test"}]),
        json!([{"Key": "stage", "Value": "test"}, {"Key": "aws:owner", "Value": "lab"}]),
    ] {
        assert_eq!(tag(&db, tags), Err(reserved("aws:owner")));
        assert_eq!(listed(&db), json!({"team": "blue"}));
    }

    // The valid key sent alone is then taken, beside the tag already there.
    assert_eq!(tag(&db, json!([{"Key": "stage", "Value": "test"}])), Ok(()));
    assert_eq!(listed(&db), json!({"team": "blue", "stage": "test"}));
}

/// Not observed: the refusal speaks of a prefix, so a key that holds `aws:`
/// further in is left alone.
#[test]
fn a_key_that_only_contains_the_prefix_is_an_ordinary_key() {
    let db = tagged();
    assert_eq!(
        tag(&db, json!([{"Key": "team:aws:owner", "Value": "lab"}])),
        Ok(())
    );
    assert_eq!(listed(&db)["team:aws:owner"], "lab");
}

/// A key sent twice is refused, whether or not its values match, and a
/// request of 51 entries naming 50 keys is refused for the repeat, not for
/// its count.
#[test]
fn a_key_sent_twice_is_refused_with_the_key_named() {
    let db = untagged();
    for tags in [
        json!([{"Key": "dup", "Value": "a"}, {"Key": "dup", "Value": "a"}]),
        json!([{"Key": "dup", "Value": "a"}, {"Key": "dup", "Value": "b"}]),
    ] {
        assert_eq!(tag(&db, tags), Err(repeated("dup")));
    }
    for value in ["v0", "again"] {
        let tags = joined(numbered(50), json!([{"Key": "k0", "Value": value}]));
        assert_eq!(tag(&db, tags), Err(repeated("k0")));
    }
    assert_eq!(listed(&db), json!({}));
}

/// The tags are read in the order they were sent, and the first that is
/// reserved or repeats an earlier key is the one reported.
#[test]
fn the_first_reserved_or_repeated_key_in_the_request_is_reported() {
    let db = tagged();
    let dup = |value: &str| json!({"Key": "dup", "Value": value});
    let aws = json!({"Key": "aws:reserved", "Value": "x"});
    for (tags, refusal) in [
        (json!([dup("a"), dup("b"), aws]), repeated("dup")),
        (json!([aws, dup("a"), dup("b")]), reserved("aws:reserved")),
        (json!([dup("a"), aws, dup("b")]), reserved("aws:reserved")),
        (
            json!([aws, {"Key": "aws:reserved", "Value": "y"}]),
            reserved("aws:reserved"),
        ),
    ] {
        assert_eq!(tag(&db, tags.clone()), Err(refusal), "{tags}");
    }
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// Either comes ahead of the count: 51 keys with one sent again, or with a
/// reserved one among them, are refused for that.
#[test]
fn a_reserved_or_repeated_key_is_reported_ahead_of_the_count() {
    let db = tagged();
    let k0 = json!({"Key": "k0", "Value": "v0"});
    assert_eq!(
        tag(&db, joined(numbered(51), json!([k0]))),
        Err(repeated("k0"))
    );
    assert_eq!(
        tag(&db, joined(json!([k0, k0]), named("m", 50))),
        Err(repeated("k0"))
    );
    assert_eq!(
        tag(&db, after(json!({"Key": "aws:reserved", "Value": "x"}), 50)),
        Err(reserved("aws:reserved"))
    );
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// A table that doesn't exist is named by its ARN, and is reported only for a
/// request with none of the faults above, which are checked first.
#[test]
fn a_table_that_does_not_exist_is_reported_after_the_tags_are_checked() {
    let db = tagged();
    let not_found = (
        "ResourceNotFoundException".to_string(),
        format!("Requested resource not found: ResourceArn: {MISSING} not found"),
    );
    assert_eq!(tag_at(&db, MISSING, numbered(50)), Err(not_found));
    assert_eq!(
        tag_at(&db, MISSING, numbered(51)),
        Err(validation(TOO_MANY))
    );
    assert_eq!(
        tag_at(
            &db,
            MISSING,
            after(json!({"Key": "aws:reserved", "Value": "x"}), 50)
        ),
        Err(reserved("aws:reserved"))
    );
    assert_eq!(
        tag_at(
            &db,
            MISSING,
            joined(numbered(51), json!([{"Key": "k0", "Value": "v0"}]))
        ),
        Err(repeated("k0"))
    );
    assert_eq!(
        tag_at(
            &db,
            MISSING,
            json!([{"Key": "dup", "Value": "a"}, {"Key": "dup", "Value": "b"}])
        ),
        Err(repeated("dup"))
    );
}

/// Not observed: a fault above beside a key or value of the wrong length.
/// The length is reported, as it was before the faults above were checked.
#[test]
fn a_key_or_value_of_the_wrong_length_is_reported_ahead_of_the_other_faults() {
    let db = tagged();
    let long_key = "k".repeat(129);
    let long_value = "v".repeat(257);
    for (case, tags, message) in [
        (
            "51 tags, one with a key of 129",
            after(json!({"Key": long_key, "Value": "1"}), 50),
            KEY_LENGTH,
        ),
        (
            "a reserved key of 129",
            json!([{"Key": format!("aws:{}", "k".repeat(125)), "Value": "1"}]),
            KEY_LENGTH,
        ),
        (
            "a reserved key with a value of 257",
            json!([{"Key": "aws:owner", "Value": long_value}]),
            VALUE_LENGTH,
        ),
        (
            "a reserved key, then a value of 257",
            json!([{"Key": "aws:owner", "Value": "1"}, {"Key": "x", "Value": long_value}]),
            VALUE_LENGTH,
        ),
        (
            "a repeated key, then a value of 257",
            json!([
                {"Key": "dup", "Value": "1"},
                {"Key": "dup", "Value": "1"},
                {"Key": "x", "Value": long_value}
            ]),
            VALUE_LENGTH,
        ),
    ] {
        assert_eq!(tag(&db, tags), Err(validation(message)), "{case}");
        assert_eq!(listed(&db), json!({"team": "blue"}), "{case}");
    }
}

/// A table holds at most 50 tags. A request that would take it past that is
/// refused whole, and keys the table already holds count only once.
#[test]
fn a_request_that_takes_the_table_past_fifty_is_refused_whole() {
    let db = untagged();
    assert_eq!(tag(&db, named("a", 30)), Ok(()));

    // 30 new keys on 30 is refused, and the 30 are kept.
    assert_eq!(tag(&db, named("b", 30)), Err(validation(TOO_MANY)));
    let held = listed(&db);
    assert_eq!(held.as_object().unwrap().len(), 30);
    assert!(held.get("b0").is_none());

    // 30 of which 10 are held makes 50, and is taken.
    assert_eq!(tag(&db, joined(named("a", 10), named("c", 20))), Ok(()));
    assert_eq!(listed(&db).as_object().unwrap().len(), 50);

    // One more key at 50 is refused; overwriting a held one is taken.
    assert_eq!(
        tag(&db, json!([{"Key": "d0", "Value": "1"}])),
        Err(validation(TOO_MANY))
    );
    assert_eq!(tag(&db, json!([{"Key": "a0", "Value": "changed"}])), Ok(()));
    let full = listed(&db);
    assert_eq!(full.as_object().unwrap().len(), 50);
    assert_eq!(full["a0"], "changed");
    assert_eq!(full["a1"], "v1");
}

/// Not observed: a reserved key in a request that would take a full table
/// past 50. The reserved key is checked first, as it is ahead of the count of
/// the request.
#[test]
fn a_reserved_key_is_reported_ahead_of_a_full_table() {
    let db = tagged();
    assert_eq!(tag(&db, numbered(49)), Ok(()));
    let full = listed(&db);
    assert_eq!(full.as_object().unwrap().len(), 50);

    for tags in [
        json!([{"Key": "aws:owner", "Value": "lab"}]),
        json!([{"Key": "aws:owner", "Value": "lab"}, {"Key": "stage", "Value": "test"}]),
    ] {
        assert_eq!(tag(&db, tags), Err(reserved("aws:owner")));
        assert_eq!(listed(&db), full);
    }
    assert_eq!(
        tag(&db, json!([{"Key": "stage", "Value": "test"}])),
        Err(validation(TOO_MANY))
    );
    assert_eq!(listed(&db), full);
}

/// A tag the refused request would have overwritten keeps its value.
#[test]
fn an_overwrite_beside_a_reserved_key_is_not_applied() {
    let db = tagged();
    assert_eq!(
        tag(
            &db,
            json!([
                {"Key": "team", "Value": "red"},
                {"Key": "aws:b", "Value": "1"},
                {"Key": "aws:a", "Value": "1"}
            ])
        ),
        Err(reserved("aws:b"))
    );
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

#[test]
fn a_request_with_no_tags_is_refused() {
    let db = tagged();
    assert_eq!(
        tag(&db, json!([])),
        Err(validation("Atleast one Tag needs to be provided as Input."))
    );
}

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

    /// The HTTP status and the body of the answer to a request.
    async fn send(url: &str, operation: &str, body: Value) -> (u16, Value) {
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
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (status, serde_json::from_str(&text).unwrap_or(Value::Null))
    }

    #[tokio::test]
    async fn the_refusals_reach_a_client_as_validation_errors() {
        let url = start_server().await;
        let (status, created) = send(
            &url,
            "CreateTable",
            json!({
                "TableName": TABLE,
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
        )
        .await;
        assert_eq!(status, 200, "{created}");
        // The ARN the table reports, as a client would use it.
        let arn = created["TableDescription"]["TableArn"].clone();

        for (tags, message) in [
            (numbered(51), TOO_MANY.to_string()),
            (
                json!([{"Key": "aws:owner", "Value": "lab"}, {"Key": "stage", "Value": "test"}]),
                reserved("aws:owner").1,
            ),
            (
                json!([{"Key": "dup", "Value": "a"}, {"Key": "dup", "Value": "b"}]),
                repeated("dup").1,
            ),
        ] {
            let (status, answer) = send(
                &url,
                "TagResource",
                json!({"ResourceArn": arn, "Tags": tags}),
            )
            .await;
            assert_eq!(status, 400, "{answer}");
            assert_eq!(
                answer["__type"],
                "com.amazon.coral.validate#ValidationException"
            );
            assert_eq!(answer["message"], message);
        }

        let (status, answer) = send(&url, "ListTagsOfResource", json!({"ResourceArn": arn})).await;
        assert_eq!(status, 200, "{answer}");
        assert_eq!(answer["Tags"], json!([]));

        let (status, answer) = send(
            &url,
            "TagResource",
            json!({"ResourceArn": MISSING, "Tags": numbered(1)}),
        )
        .await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(
            answer["__type"],
            "com.amazonaws.dynamodb.v20120810#ResourceNotFoundException"
        );
        assert_eq!(
            answer["message"],
            format!("Requested resource not found: ResourceArn: {MISSING} not found")
        );
    }
}
