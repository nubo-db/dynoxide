//! PutResourcePolicy, GetResourcePolicy and DeleteResourcePolicy.
//!
//! A table's policy is kept with its revision and enforced nowhere. The
//! answers follow the conformance suite's resource policy file, which was run
//! on DynamoDB: the messages, the revision conditions with `NO_POLICY`, the
//! 20,480-byte limit counted as sent, and the stored document's form.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

async fn start_server() -> String {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    url
}

async fn call(url: &str, operation: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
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
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

async fn ok(url: &str, operation: &str, body: Value) -> Value {
    let (status, answer) = call(url, operation, body).await;
    assert_eq!(status, 200, "{operation}: {answer}");
    answer
}

async fn refused(url: &str, operation: &str, body: Value, error: &str, message: &str) {
    let (status, answer) = call(url, operation, body).await;
    assert_eq!(status, 400, "{operation}: {answer}");
    assert!(
        answer["__type"].as_str().unwrap().ends_with(error),
        "{operation}: {answer}"
    );
    assert_eq!(answer["message"], message, "{operation}");
}

/// A table, and its ARN.
async fn table(url: &str, name: &str) -> String {
    ok(
        url,
        "CreateTable",
        json!({
            "TableName": name,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    let described = ok(url, "DescribeTable", json!({"TableName": name})).await;
    described["Table"]["TableArn"].as_str().unwrap().to_string()
}

/// A compact policy, written in the order DynamoDB stores one in.
fn policy(arn: &str, action: &str) -> String {
    format!(
        r#"{{"Version":"2012-10-17","Statement":[{{"Sid":"conformance","Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::000000000000:root"}},"Action":"{action}","Resource":"{arn}"}}]}}"#
    )
}

const NOT_FOUND: &str = "Resource-based policy not found for the provided ResourceArn: ";

#[tokio::test]
async fn a_policy_round_trips_and_its_revision_moves_only_when_it_changes() {
    let url = start_server().await;
    let arn = table(&url, "policies").await;

    refused(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": arn}),
        "PolicyNotFoundException",
        &format!("{NOT_FOUND}{arn}"),
    )
    .await;

    let first = policy(&arn, "dynamodb:GetItem");
    let put = ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": first, "ExpectedRevisionId": "NO_POLICY"}),
    )
    .await;
    let revision = put["RevisionId"].as_str().unwrap().to_string();
    assert!(revision.parse::<u64>().is_ok(), "{revision}");

    let got = ok(&url, "GetResourcePolicy", json!({"ResourceArn": arn})).await;
    assert_eq!(got, json!({"Policy": first, "RevisionId": revision}));

    // The same document again changes nothing.
    let again = ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": first}),
    )
    .await;
    assert_eq!(again["RevisionId"], revision.as_str());

    // Another document gets a later revision.
    let second = ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": policy(&arn, "dynamodb:Query"),
               "ExpectedRevisionId": revision}),
    )
    .await;
    let newer = second["RevisionId"].as_str().unwrap().to_string();
    assert!(newer.parse::<u64>().unwrap() > revision.parse::<u64>().unwrap());

    // A stale revision is refused and leaves the policy as it was.
    refused(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": first, "ExpectedRevisionId": revision}),
        "PolicyNotFoundException",
        &format!(
            "{NOT_FOUND}Requested update for policy with revision id {revision}, but the policy \
             associated to target table policies has revision id {newer}."
        ),
    )
    .await;
    refused(
        &url,
        "DeleteResourcePolicy",
        json!({"ResourceArn": arn, "ExpectedRevisionId": "NO_POLICY"}),
        "PolicyNotFoundException",
        &format!(
            "{NOT_FOUND}Requested update for policy with revision id NO_POLICY, but the policy \
             associated to target table policies has revision id {newer}."
        ),
    )
    .await;

    let deleted = ok(
        &url,
        "DeleteResourcePolicy",
        json!({"ResourceArn": arn, "ExpectedRevisionId": newer}),
    )
    .await;
    assert_eq!(deleted, json!({"RevisionId": newer}));

    // Nothing attached: a plain delete and NO_POLICY succeed with no revision,
    // and any other revision is refused.
    assert_eq!(
        ok(&url, "DeleteResourcePolicy", json!({"ResourceArn": arn})).await,
        json!({})
    );
    assert_eq!(
        ok(
            &url,
            "DeleteResourcePolicy",
            json!({"ResourceArn": arn, "ExpectedRevisionId": "NO_POLICY"})
        )
        .await,
        json!({})
    );
    refused(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": first, "ExpectedRevisionId": "1700000000000"}),
        "PolicyNotFoundException",
        &format!(
            "{NOT_FOUND}Requested update for policy with revision id 1700000000000, but table \
             policies has no associated policy."
        ),
    )
    .await;

    // A revision after a delete still comes after the one deleted.
    let third = ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": first}),
    )
    .await;
    assert!(
        third["RevisionId"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > newer.parse::<u64>().unwrap()
    );
}

#[tokio::test]
async fn the_document_comes_back_compact_in_the_fixed_order() {
    let url = start_server().await;
    let arn = table(&url, "policies").await;
    let sent = format!(
        r#"{{
  "Statement": [
    {{"Resource": "{arn}", "Action": ["dynamodb:Query"],
      "Principal": {{"AWS": "arn:aws:iam::000000000000:root"}}, "Effect": "Allow", "Sid": "s1"}}
  ],
  "Version": "2012-10-17"
}}"#
    );
    ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": sent}),
    )
    .await;
    let got = ok(&url, "GetResourcePolicy", json!({"ResourceArn": arn})).await;
    assert_eq!(
        got["Policy"],
        format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Sid":"s1","Effect":"Allow","Principal":{{"AWS":"arn:aws:iam::000000000000:root"}},"Action":"dynamodb:Query","Resource":"{arn}"}}]}}"#
        )
    );
}

#[tokio::test]
async fn the_size_is_counted_as_sent() {
    let url = start_server().await;
    let arn = table(&url, "policies").await;
    let small = policy(&arn, "dynamodb:GetItem");
    let at_limit = format!("{{{}{}", " ".repeat(20_480 - small.len()), &small[1..]);
    assert_eq!(at_limit.len(), 20_480);
    ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": at_limit}),
    )
    .await;
    let over = format!(" {at_limit}");
    refused(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": over}),
        "ValidationException",
        "One or more parameter values were invalid: Maximum policy size of 20480 bytes exceeded",
    )
    .await;
}

#[tokio::test]
async fn an_arn_that_names_no_table_is_refused_by_its_fault() {
    let url = start_server().await;
    let arn = table(&url, "policies").await;
    let absent = arn.replace("table/policies", "table/absent");
    let body_for =
        |arn: &str| json!({"ResourceArn": arn, "Policy": policy(arn, "dynamodb:GetItem")});
    for operation in [
        "GetResourcePolicy",
        "PutResourcePolicy",
        "DeleteResourcePolicy",
    ] {
        refused(
            &url,
            operation,
            body_for(&absent),
            "ResourceNotFoundException",
            "Requested resource not found: Table: absent not found",
        )
        .await;
        refused(
            &url,
            operation,
            body_for("not-a-valid-arn"),
            "ValidationException",
            "One or more parameter values were invalid: ARNs must start with 'arn:': not-a-valid-arn",
        )
        .await;
        let iam = "arn:aws:iam::000000000000:role/not-a-dynamodb-resource";
        refused(
            &url,
            operation,
            body_for(iam),
            "ValidationException",
            &format!("One or more parameter values were invalid: Invalid resource Arn: {iam}"),
        )
        .await;
        // Another region's ARN is not this server's table.
        let elsewhere = arn.replace("us-east-1", "eu-west-2");
        refused(
            &url,
            operation,
            body_for(&elsewhere),
            "ValidationException",
            &format!(
                "One or more parameter values were invalid: Invalid resource Arn: {elsewhere}"
            ),
        )
        .await;
    }
}

#[tokio::test]
async fn a_policy_goes_with_its_table() {
    let url = start_server().await;
    let arn = table(&url, "policies").await;
    ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": arn, "Policy": policy(&arn, "dynamodb:GetItem")}),
    )
    .await;
    ok(&url, "DeleteTable", json!({"TableName": "policies"})).await;
    let arn = table(&url, "policies").await;
    refused(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": arn}),
        "PolicyNotFoundException",
        &format!("{NOT_FOUND}{arn}"),
    )
    .await;
}

/// A stream takes a policy of its own, beside its table's, and an index
/// doesn't take one. Following DynamoDB's documentation, not a capture: the
/// wording for a stream label the table never had and for an index ARN is
/// Dynoxide's.
#[tokio::test]
async fn a_stream_takes_a_policy_of_its_own_and_an_index_takes_none() {
    let url = start_server().await;
    let created = ok(
        &url,
        "CreateTable",
        json!({
            "TableName": "streamed",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_IMAGE"}
        }),
    )
    .await;
    let table_arn = created["TableDescription"]["TableArn"]
        .as_str()
        .unwrap()
        .to_string();
    let stream_arn = created["TableDescription"]["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();

    let on_stream = policy(&stream_arn, "dynamodb:GetRecords");
    let put = ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": stream_arn, "Policy": on_stream}),
    )
    .await;
    let revision = put["RevisionId"].as_str().unwrap().to_string();
    let got = ok(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": stream_arn}),
    )
    .await;
    assert_eq!(got["RevisionId"], revision.as_str());
    assert!(
        got["Policy"]
            .as_str()
            .unwrap()
            .contains("dynamodb:GetRecords")
    );

    // The table's policy is separate.
    refused(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": table_arn}),
        "PolicyNotFoundException",
        &format!("{NOT_FOUND}{table_arn}"),
    )
    .await;

    // A revision condition on the stream is held to the stream's revision.
    refused(
        &url,
        "DeleteResourcePolicy",
        json!({"ResourceArn": stream_arn, "ExpectedRevisionId": "1"}),
        "PolicyNotFoundException",
        &format!(
            "Resource-based policy not found for the provided ResourceArn: Requested update for \
             policy with revision id 1, but the policy associated to target stream {stream_arn} \
             has revision id {revision}."
        ),
    )
    .await;
    let deleted = ok(
        &url,
        "DeleteResourcePolicy",
        json!({"ResourceArn": stream_arn, "ExpectedRevisionId": revision}),
    )
    .await;
    assert_eq!(deleted["RevisionId"], revision.as_str());
    refused(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": stream_arn}),
        "PolicyNotFoundException",
        &format!("{NOT_FOUND}{stream_arn}"),
    )
    .await;

    // A label the table has never had names no stream.
    let other = format!("{table_arn}/stream/2000-01-01T00:00:00.000");
    refused(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": other, "Policy": policy(&other, "dynamodb:GetRecords")}),
        "ResourceNotFoundException",
        &format!("Requested resource not found: Stream: {other} not found"),
    )
    .await;

    // An index's ARN is not a resource a policy is attached to.
    let index = format!("{table_arn}/index/byStatus");
    refused(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": index, "Policy": policy(&index, "dynamodb:Query")}),
        "ValidationException",
        &format!("One or more parameter values were invalid: Invalid resource Arn: {index}"),
    )
    .await;

    // The stream's policy goes with its table.
    ok(
        &url,
        "PutResourcePolicy",
        json!({"ResourceArn": stream_arn, "Policy": on_stream}),
    )
    .await;
    ok(&url, "DeleteTable", json!({"TableName": "streamed"})).await;
    refused(
        &url,
        "GetResourcePolicy",
        json!({"ResourceArn": stream_arn}),
        "ResourceNotFoundException",
        "Requested resource not found: Table: streamed not found",
    )
    .await;
}
