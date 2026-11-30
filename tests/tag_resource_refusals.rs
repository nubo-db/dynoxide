//! Two TagResource requests DynamoDB refuses whole: one carrying more than 50
//! tags, and one carrying a key with the reserved `aws:` prefix.
//!
//! Both were observed in eu-west-2 on 29 November 2026 on an on-demand table
//! that already had one tag: a request of 51 tags, and one whose first key was
//! `aws:owner` and whose second was an ordinary one. Neither request applied
//! any of its tags, the valid one included, and the ordinary key sent alone
//! afterwards was taken. The tests that go further than that say so.
//!
//! Neither was observed in a request with a second fault. Where the second
//! fault is one that was already reported before these two were checked, a
//! key or value of the wrong length, a table that doesn't exist or a table
//! that would hold more than 50 tags, that fault is still the one reported.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Tagged";

const TOO_MANY: &str = "Number of Tags exceed the current limit for the provided ResourceArn";

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn validation(message: &str) -> Refusal {
    ("ValidationException".to_string(), message.to_string())
}

fn arn() -> String {
    format!("arn:aws:dynamodb:dynoxide:000000000000:table/{TABLE}")
}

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

const KEY_LENGTH: &str =
    "One or more parameter values were invalid: Tag key must be between 1 and 128 characters";
const VALUE_LENGTH: &str =
    "One or more parameter values were invalid: Tag value must be between 0 and 256 characters";
const TABLE_FULL: &str =
    "One or more parameter values were invalid: Too many tags: tag limit is 50";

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

fn numbered(count: usize) -> Value {
    Value::Array(
        (0..count)
            .map(|n| json!({"Key": format!("k{n}"), "Value": format!("v{n}")}))
            .collect(),
    )
}

#[test]
fn a_request_with_fifty_one_tags_is_refused_and_applies_none() {
    let db = tagged();
    assert_eq!(tag(&db, numbered(51)), Err(validation(TOO_MANY)));
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// Not observed: 50 is the limit DynamoDB documents for a table's tags.
#[test]
fn a_request_with_fifty_tags_is_within_the_limit_of_one_request() {
    // On a table with no tags, so the table's own limit is not reached either.
    let db = tagged();
    db.untag_resource(
        serde_json::from_value(json!({"ResourceArn": arn(), "TagKeys": ["team"]})).unwrap(),
    )
    .unwrap();
    assert_eq!(tag(&db, numbered(50)), Ok(()));
    assert_eq!(listed(&db).as_object().unwrap().len(), 50);
}

/// The reserved key on its own was not observed, only beside another.
#[test]
fn a_key_with_the_aws_prefix_is_refused_with_the_key_named() {
    let db = tagged();
    assert_eq!(
        tag(&db, json!([{"Key": "aws:owner", "Value": "lab"}])),
        Err(validation(
            "Tag Key cannot be prefixed with aws:, Key: aws:owner"
        ))
    );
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
        assert_eq!(
            tag(&db, tags),
            Err(validation(
                "Tag Key cannot be prefixed with aws:, Key: aws:owner"
            ))
        );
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

/// Not observed: the limit of one request is counted in distinct keys, by
/// inference from the 51 different keys DynamoDB refused. A request of 51
/// entries that repeats one key names 50, and is taken as it was before, with
/// the later value for the repeated key.
#[test]
fn a_request_that_repeats_a_key_counts_it_once() {
    let db = tagged();
    db.untag_resource(
        serde_json::from_value(json!({"ResourceArn": arn(), "TagKeys": ["team"]})).unwrap(),
    )
    .unwrap();

    let mut tags = numbered(50);
    tags.as_array_mut()
        .unwrap()
        .push(json!({"Key": "k0", "Value": "again"}));
    assert_eq!(tags.as_array().unwrap().len(), 51);
    assert_eq!(tag(&db, tags), Ok(()));
    let listed = listed(&db);
    assert_eq!(listed.as_object().unwrap().len(), 50);
    assert_eq!(listed["k0"], "again");
}

/// Not observed: either refusal for a table that doesn't exist. DynamoDB's
/// choice between the two faults wasn't captured, so the missing table is
/// reported, as it was before.
#[test]
fn a_table_that_does_not_exist_is_reported_ahead_of_the_count_and_the_prefix() {
    let db = tagged();
    let missing = "arn:aws:dynamodb:dynoxide:000000000000:table/Nope";
    let not_found = (
        "ResourceNotFoundException".to_string(),
        format!("Requested resource not found: ResourcArn: {missing} not found"),
    );
    assert_eq!(tag_at(&db, missing, numbered(51)), Err(not_found.clone()));
    assert_eq!(
        tag_at(&db, missing, json!([{"Key": "aws:owner", "Value": "lab"}])),
        Err(not_found)
    );
}

/// Not observed: either refusal beside a key or value of the wrong length.
/// DynamoDB's choice between the two faults wasn't captured, so the length
/// is reported, as it was before.
#[test]
fn a_key_or_value_of_the_wrong_length_is_reported_ahead_of_the_count_and_the_prefix() {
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
    ] {
        assert_eq!(tag(&db, tags), Err(validation(message)), "{case}");
        assert_eq!(listed(&db), json!({"team": "blue"}), "{case}");
    }
}

/// Not observed: a reserved key in a request that would take the table past
/// the 50 tags it can hold. That limit was refused before the prefix was
/// checked at all, and still is, with nothing applied.
#[test]
fn a_table_that_would_hold_too_many_tags_is_reported_ahead_of_the_prefix() {
    let db = tagged();
    assert_eq!(tag(&db, numbered(49)), Ok(()));
    let full = listed(&db);
    assert_eq!(full.as_object().unwrap().len(), 50);

    for tags in [
        json!([{"Key": "aws:owner", "Value": "lab"}]),
        json!([{"Key": "aws:owner", "Value": "lab"}, {"Key": "stage", "Value": "test"}]),
        json!([{"Key": "stage", "Value": "test"}]),
    ] {
        assert_eq!(tag(&db, tags), Err(validation(TABLE_FULL)));
        assert_eq!(listed(&db), full);
    }

    // A request that only overwrites adds no tag, and is still taken.
    assert_eq!(tag(&db, json!([{"Key": "team", "Value": "red"}])), Ok(()));
    assert_eq!(listed(&db)["team"], "red");
}

/// Not observed: a request with both of the new faults, more than 50 keys
/// and a reserved one. Which DynamoDB reports wasn't captured. The count is
/// reported here.
#[test]
fn fifty_one_tags_with_a_reserved_key_among_them_report_the_count() {
    let db = tagged();
    assert_eq!(
        tag(&db, after(json!({"Key": "aws:owner", "Value": "lab"}), 50)),
        Err(validation(TOO_MANY))
    );
    assert_eq!(listed(&db), json!({"team": "blue"}));
}

/// Not observed: a request with two reserved keys. The first in the
/// request's order is named. And a tag the request would have overwritten
/// keeps its value.
#[test]
fn the_first_reserved_key_is_named_and_an_overwrite_beside_it_is_not_applied() {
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
        Err(validation(
            "Tag Key cannot be prefixed with aws:, Key: aws:b"
        ))
    );
    assert_eq!(listed(&db), json!({"team": "blue"}));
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
    async fn both_refusals_reach_a_client_as_validation_errors() {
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
            (numbered(51), TOO_MANY),
            (
                json!([{"Key": "aws:owner", "Value": "lab"}, {"Key": "stage", "Value": "test"}]),
                "Tag Key cannot be prefixed with aws:, Key: aws:owner",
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
    }
}
