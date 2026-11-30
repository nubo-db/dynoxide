//! A Query's legacy `AttributesToGet` list must name at least one attribute.
//!
//! Captured on a Query of a global secondary index through `KeyConditions` on
//! DynamoDB in eu-west-2, 2026-11-29, in a request with nothing else wrong.
//! Dynoxide accepted an empty list and returned each item with no attributes.
//!
//! The same answer on a Query of the table itself is inferred, and so is the
//! list's place among a request's other faults: see
//! `an_empty_attributes_to_get_is_reported_where_a_limit_of_zero_is`.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::actions::query::QueryRequest;
use serde_json::{Value, json};

const EMPTY_LIST: &str = "1 validation error detected: Value at 'AttributesToGet' failed to \
    satisfy constraint: Member must have length greater than or equal to 1";

fn request<T: serde::de::DeserializeOwned>(value: Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Table `Tbl` keyed on `pk` and `sk`, with a global secondary index `gsi1`
/// on `gsipk` that projects `kept`, holding one item.
fn db() -> Database {
    let db = Database::memory().unwrap();
    db.create_table(request(json!({
        "TableName": "Tbl",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "gsipk", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1",
            "KeySchema": [{"AttributeName": "gsipk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["kept"]}
        }],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    db.put_item(request(json!({
        "TableName": "Tbl",
        "Item": {
            "pk": {"S": "ITEM#1"}, "sk": {"S": "S1"}, "gsipk": {"S": "BUCKET#A"},
            "kept": {"S": "kept-value"}, "dropped": {"S": "excluded-value"}
        }
    })))
    .unwrap();
    db
}

/// A Query of the index, or of the table, through `KeyConditions`.
fn query(index: bool, attributes_to_get: Value) -> Value {
    let mut query = if index {
        json!({
            "TableName": "Tbl", "IndexName": "gsi1",
            "KeyConditions": {"gsipk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "BUCKET#A"}]
            }}
        })
    } else {
        json!({
            "TableName": "Tbl",
            "KeyConditions": {"pk": {
                "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "ITEM#1"}]
            }}
        })
    };
    query["AttributesToGet"] = attributes_to_get;
    query
}

#[test]
fn a_query_built_in_code_with_an_empty_attributes_to_get_is_refused() {
    let db = db();
    for index in [true, false] {
        // Built field by field, so nothing but `execute` has looked at it.
        let mut built: QueryRequest = request(query(index, json!(["kept"])));
        built.attributes_to_get = Some(Vec::new());
        let err = db.query(built).unwrap_err();
        assert_eq!(
            err.error_type(),
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(err.to_string(), EMPTY_LIST, "index: {index}");
    }
}

#[test]
fn a_query_with_attributes_to_get_returns_those_attributes() {
    let db = db();
    let got = db.query(request(query(true, json!(["kept"])))).unwrap();
    assert_eq!(
        serde_json::to_value(got.items.unwrap()).unwrap(),
        json!([{"kept": {"S": "kept-value"}}])
    );
    let err = db
        .query(request(query(true, json!(["kept", "kept"]))))
        .unwrap_err();
    assert_eq!(
        err.to_string(),
        "One or more parameter values were invalid: Duplicate value in attribute name: kept"
    );
}

async fn start_server() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let db = db();
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

/// The status and body a Query answers with.
async fn send(url: &str, body: &Value) -> (u16, Value) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", "DynamoDB_20120810.Query")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    (status, resp.json().await.unwrap())
}

/// The capture itself (DynamoDB in eu-west-2, 2026-11-29): a Query of a
/// global secondary index through `KeyConditions`, its `AttributesToGet` an
/// empty list, with nothing else wrong. The same Query naming the projected
/// attribute returns it.
#[tokio::test]
async fn a_query_of_a_global_index_with_an_empty_attributes_to_get_is_refused_as_captured() {
    let url = start_server().await;
    let (status, body) = send(&url, &query(true, json!(["kept"]))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["Items"], json!([{"kept": {"S": "kept-value"}}]));
    let (status, body) = send(&url, &query(true, json!([]))).await;
    assert_eq!(status, 400, "{body}");
    assert_eq!(
        body["__type"],
        "com.amazon.coral.validate#ValidationException"
    );
    assert_eq!(body["message"], EMPTY_LIST);
}

/// The Query of the table itself is inferred from the capture above.
#[tokio::test]
async fn a_query_sent_with_an_empty_attributes_to_get_is_refused() {
    let url = start_server().await;
    for index in [true, false] {
        let (status, body) = send(&url, &query(index, json!([]))).await;
        assert_eq!(status, 400, "{body}");
        assert_eq!(
            body["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(body["message"], EMPTY_LIST, "index: {index}");
    }
    let (status, body) = send(&url, &query(true, json!(["kept"]))).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["Items"], json!([{"kept": {"S": "kept-value"}}]));
}

/// Not captured: which fault is reported when a request has an empty list and
/// something else wrong. The captured message is worded as a `Limit` below 1
/// is (`Value at 'Limit' ...`, the member capitalised and no value echoed),
/// and that one is reported ahead of everything a Query checks afterwards, so
/// the empty list is reported with it, ahead of the same faults. Each fault
/// below is sent with an empty list, then with a `Limit` of 0 in its place,
/// then alone, to show the list sits exactly where `Limit` does.
///
/// With both, the two are reported together, the list first: that order is a
/// guess, the members' alphabetical order, which is also the order the
/// captured pair of `Limit` and an empty `TableName` come in.
#[tokio::test]
async fn an_empty_attributes_to_get_is_reported_where_a_limit_of_zero_is() {
    const ZERO_LIMIT: &str = "1 validation error detected: Value at 'Limit' failed to satisfy \
        constraint: Member must have value greater than or equal to 1";
    let url = start_server().await;
    let key_conditions = json!({"pk": {
        "ComparisonOperator": "EQ", "AttributeValueList": [{"S": "ITEM#1"}]
    }});
    // (what else is wrong, the request, what it is refused for on its own)
    let others = [
        (
            "a table name shorter than 3",
            json!({"TableName": "ab", "KeyConditions": key_conditions}),
            "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy \
             constraint: Member must have length greater than or equal to 3",
        ),
        (
            "a table that doesn't exist",
            json!({"TableName": "Nope", "KeyConditions": key_conditions}),
            "Requested resource not found",
        ),
        (
            "no key condition",
            json!({"TableName": "Tbl"}),
            "Either the KeyConditions or KeyConditionExpression parameter must be specified in \
             the request.",
        ),
        (
            "an index that doesn't exist",
            json!({"TableName": "Tbl", "IndexName": "nope", "KeyConditions": key_conditions}),
            "The table does not have the specified index: nope",
        ),
    ];
    for (what, body, alone) in &others {
        let (status, answer) = send(&url, body).await;
        assert_eq!(status, 400, "{what}: {answer}");
        assert_eq!(answer["message"], *alone, "{what}");

        let mut with_list = body.clone();
        with_list["AttributesToGet"] = json!([]);
        let (_, answer) = send(&url, &with_list).await;
        assert_eq!(answer["message"], EMPTY_LIST, "an empty list and {what}");

        let mut with_limit = body.clone();
        with_limit["Limit"] = json!(0);
        let (_, answer) = send(&url, &with_limit).await;
        assert_eq!(answer["message"], ZERO_LIMIT, "a Limit of 0 and {what}");
    }

    // Faults that need the list to be there: counting, and a projection
    // written both ways. A list naming an attribute is refused for them; an
    // empty one is refused for being empty, as a `Limit` of 0 beside either
    // is refused for the `Limit`.
    let conflicts = [
        (
            json!({"Select": "COUNT"}),
            "1 validation error detected: Cannot specify the AttributesToGet when choosing to \
             get only the Count",
        ),
        (
            json!({"ProjectionExpression": "kept"}),
            "Can not use both expression and non-expression parameters in the same request: \
             Non-expression parameters: {AttributesToGet} Expression parameters: \
             {ProjectionExpression}",
        ),
    ];
    for (extra, alone) in &conflicts {
        let build = |list: Value| {
            let mut body = query(false, list);
            for (member, value) in extra.as_object().unwrap() {
                body[member.as_str()] = value.clone();
            }
            body
        };
        let (status, answer) = send(&url, &build(json!(["kept"]))).await;
        assert_eq!(status, 400, "{extra}: {answer}");
        assert_eq!(answer["message"], *alone, "{extra}");
        let (_, answer) = send(&url, &build(json!([]))).await;
        assert_eq!(answer["message"], EMPTY_LIST, "an empty list and {extra}");
        let mut with_limit = build(json!(["kept"]));
        with_limit["Limit"] = json!(0);
        let (_, answer) = send(&url, &with_limit).await;
        assert_eq!(answer["message"], ZERO_LIMIT, "a Limit of 0 and {extra}");
    }

    // The list, the `Limit` and an empty table name are reported together.
    let mut both = query(false, json!([]));
    both["Limit"] = json!(0);
    let (_, answer) = send(&url, &both).await;
    assert_eq!(
        answer["message"],
        "2 validation errors detected: Value at 'AttributesToGet' failed to satisfy constraint: \
         Member must have length greater than or equal to 1; Value at 'Limit' failed to satisfy \
         constraint: Member must have value greater than or equal to 1"
    );
    both["TableName"] = json!("");
    let (_, answer) = send(&url, &both).await;
    assert_eq!(
        answer["message"],
        "3 validation errors detected: Value at 'AttributesToGet' failed to satisfy constraint: \
         Member must have length greater than or equal to 1; Value at 'Limit' failed to satisfy \
         constraint: Member must have value greater than or equal to 1; Value at 'TableName' \
         failed to satisfy constraint: Member must have length greater than or equal to 1"
    );

    // A request with no TableName at all is answered about that, as it was.
    let mut nameless = query(false, json!([]));
    nameless.as_object_mut().unwrap().remove("TableName");
    let (_, answer) = send(&url, &nameless).await;
    assert_eq!(
        answer["message"],
        "1 validation error detected: Value null at 'tableName' failed to satisfy constraint: \
         Member must not be null"
    );

    // Built in code, so only `execute` has looked at it.
    let db = db();
    let mut built: QueryRequest = request(query(false, json!(["kept"])));
    built.attributes_to_get = Some(Vec::new());
    built.limit = Some(0);
    assert_eq!(
        db.query(built).unwrap_err().to_string(),
        "2 validation errors detected: Value at 'AttributesToGet' failed to satisfy constraint: \
         Member must have length greater than or equal to 1; Value at 'Limit' failed to satisfy \
         constraint: Member must have value greater than or equal to 1"
    );
}
