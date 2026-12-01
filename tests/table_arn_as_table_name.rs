//! A table's ARN is taken wherever a request names its table.
//!
//! DynamoDB takes `arn:aws:dynamodb:<region>:<account>:table/<name>` in every
//! `TableName`, and as a key of a batch request's `RequestItems`, and
//! addresses the table the bare name does. The ARN must name the request's
//! own region and account. An answer that names the request's table
//! (`ConsumedCapacity`, a batch's `Responses`) spells it the way the request
//! did; one that describes a table gives the bare name. A PartiQL statement
//! takes no ARN.
//!
//! Most of the answers here were captured on DynamoDB in eu-west-2 and
//! us-west-2 on 2026-11-29, against a table keyed on a partition key alone.
//! The ones that were not follow a captured one:
//!
//! - Another account's ARN was captured refused on GetItem, PutItem and
//!   DescribeTable; the other operations follow those. Where it falls beside
//!   a second fault on the item operations, the batch operations and the
//!   transactions, and ListStreams' refusal of an ARN, were captured on
//!   2026-11-30.
//! - Every fault in an ARN tested here was sent to GetItem, PutItem and
//!   DescribeTable. Five (another region, an unknown resource type, an
//!   index's ARN, a stream's ARN, an empty vendor) were also sent to the
//!   other item operations, the batch operations, the transactions,
//!   UpdateTable and DescribeTimeToLive. CreateTable, UpdateTimeToLive and
//!   DeleteTable were captured taking a sound ARN (DeleteTable also refusing
//!   another region's, in us-west-2), and SearchVectors was not captured
//!   with an ARN at all.
//! - A batch's `UnprocessedKeys` and `UnprocessedItems` were only ever
//!   captured empty, so nothing shows how DynamoDB keys them for a table
//!   named by ARN. BatchWriteItem's `ItemCollectionMetrics` was captured
//!   keyed by the ARN on 2026-11-30.
//! - A test marked "Not captured" pins what Dynoxide does today.
//!
//! The HTTP tests sign for eu-west-2; the typed API has no signature, so its
//! region is `dynoxide`.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::errors::DynoxideError;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};

const REGION: &str = "eu-west-2";
const TABLE: &str = "Orders";
const ARN: &str = "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders";
/// The table's ARN for a request with no signature.
const LOCAL_ARN: &str = "arn:aws:dynamodb:dynoxide:000000000000:table/Orders";

const ARN_FORMAT: &str = "Valid ARN format is \
     'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
     where Resource name must have length less than or equal to 255, \
     Resource name must have length greater than or equal to 3, \
     Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
const NAME_PATTERN: &str = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";
const BATCH_ARN_KEY: &str = "Map keys must satisfy constraint: \
     [Valid resource name or resource arn must be given. Valid resource arn format is \
     'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
     where Resource name must have length less than or equal to 255, \
     Resource name must have length greater than or equal to 3, \
     Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";
const BATCH_NAME_KEY: &str = "Map keys must satisfy constraint: \
     [Member must have length less than or equal to 255, Member must have length greater \
     than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";
const STATEMENT_NAME_RULE: &str = "Table name should be within the length [3, 255] and only \
     contain 'a-z', 'A-Z', '0-9', '-', '_', '.'.";

/// `arn` with one of its six colon-separated segments replaced.
fn with_segment(arn: &str, index: usize, value: &str) -> String {
    arn.splitn(6, ':')
        .enumerate()
        .map(|(i, segment)| if i == index { value } else { segment })
        .collect::<Vec<_>>()
        .join(":")
}

/// Each fault an ARN can carry, with the constraint the item operations and
/// the transactions name for it.
fn faulty_arns(arn: &str) -> Vec<(String, &'static str)> {
    let region = arn.split(':').nth(3).unwrap();
    let elsewhere = if region == "us-east-1" {
        "us-west-2"
    } else {
        "us-east-1"
    };
    vec![
        (with_segment(arn, 3, elsewhere), "Invalid AWS region"),
        (with_segment(arn, 3, "xx-nowhere-9"), "Invalid AWS region"),
        (with_segment(arn, 3, ""), ARN_FORMAT),
        (with_segment(arn, 1, "aws-cn"), "Invalid AWS partition"),
        (with_segment(arn, 1, ""), ARN_FORMAT),
        (with_segment(arn, 2, "s3"), "Invalid vendor code"),
        (with_segment(arn, 2, ""), ARN_FORMAT),
        (with_segment(arn, 4, ""), "Invalid subscriber ID"),
        (with_segment(arn, 4, "12345"), "Invalid subscriber ID"),
        (
            with_segment(arn, 4, "abcdefghijkl"),
            "Invalid subscriber ID",
        ),
        (
            with_segment(arn, 5, "dummy/Orders"),
            "Invalid resource type",
        ),
        (
            with_segment(arn, 5, "stream/Orders"),
            "Invalid resource type",
        ),
        (
            with_segment(arn, 5, "Table/Orders"),
            "Invalid resource type",
        ),
        (
            with_segment(arn, 5, "table/"),
            "Table name of ARN must have length greater than or equal to 3",
        ),
        (
            with_segment(arn, 5, "table/ab"),
            "Table name of ARN must have length greater than or equal to 3",
        ),
        (
            with_segment(arn, 5, "table/a*b"),
            "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
        ),
        (
            with_segment(arn, 5, "table/Orders:x"),
            "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+",
        ),
        (with_segment(arn, 5, "tableOrders"), ARN_FORMAT),
        (with_segment(arn, 5, "table/Orders/"), ARN_FORMAT),
        (format!("{arn}/index/by-g"), ARN_FORMAT),
        (format!("{arn}/stream/2026-01-01T00:00:00.000"), ARN_FORMAT),
        (arn.rsplit_once(':').unwrap().0.to_string(), ARN_FORMAT),
    ]
}

/// Values that are not ARNs, since they do not start `arn:`, and so are held
/// to the table-name pattern as they always were.
fn not_arns(arn: &str) -> Vec<String> {
    vec![
        "not/a/name".to_string(),
        "Orders/x".to_string(),
        arn.replacen("arn:", "ARN:", 1),
        arn.replacen("arn:", "urn:", 1),
    ]
}

/// One request for each item operation against `table`. None of them finds
/// or leaves an item unless it says so.
fn item_requests(table: &str) -> Vec<(&'static str, Value)> {
    let key = json!({"pk": {"S": "refused"}});
    vec![
        ("GetItem", json!({"TableName": table, "Key": key})),
        (
            "PutItem",
            json!({"TableName": table, "Item": {"pk": {"S": "refused"}, "v": {"S": "never"}}}),
        ),
        (
            "UpdateItem",
            json!({
                "TableName": table, "Key": key,
                "UpdateExpression": "SET v = :v",
                "ExpressionAttributeValues": {":v": {"S": "never"}}
            }),
        ),
        ("DeleteItem", json!({"TableName": table, "Key": key})),
        (
            "Query",
            json!({
                "TableName": table,
                "KeyConditionExpression": "pk = :p",
                "ExpressionAttributeValues": {":p": {"S": "refused"}}
            }),
        ),
        ("Scan", json!({"TableName": table})),
    ]
}

fn orders_table(name: &str) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    })
}

fn key(pk: &str) -> Value {
    json!({"pk": {"S": pk}})
}

fn item(pk: &str, v: &str) -> Value {
    json!({"pk": {"S": pk}, "v": {"S": v}})
}

// ---------------------------------------------------------------------------
// Over HTTP
// ---------------------------------------------------------------------------

async fn start_server() -> (String, Database) {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db.clone()));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (url, db)
}

async fn send(url: &str, operation: &str, body: &Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/{REGION}/dynamodb/aws4_request, \
                 SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig"
            ),
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

/// A request that must succeed.
async fn call(url: &str, operation: &str, body: Value) -> Value {
    let (status, answer) = send(url, operation, &body).await;
    assert_eq!(status, 200, "{operation} {body}: {answer}");
    answer
}

/// A request that must be refused: the error's name and its message.
async fn refused(url: &str, operation: &str, body: Value) -> (String, String) {
    let (status, answer) = send(url, operation, &body).await;
    assert_eq!(status, 400, "{operation} {body}: {answer}");
    let name = answer["__type"]
        .as_str()
        .unwrap()
        .rsplit('#')
        .next()
        .unwrap();
    let message = answer["message"]
        .as_str()
        .or(answer["Message"].as_str())
        .unwrap_or_default();
    (name.to_string(), message.to_string())
}

fn validation(message: impl Into<String>) -> (String, String) {
    ("ValidationException".to_string(), message.into())
}

/// A server holding the table, with the ARN DescribeTable gives for it.
async fn server_with_orders() -> (String, Database) {
    let (url, db) = start_server().await;
    call(&url, "CreateTable", orders_table(TABLE)).await;
    let described = call(&url, "DescribeTable", json!({"TableName": TABLE})).await;
    assert_eq!(described["Table"]["TableArn"], ARN);
    (url, db)
}

async fn read(url: &str, pk: &str) -> Value {
    call(
        url,
        "GetItem",
        json!({"TableName": TABLE, "Key": key(pk), "ConsistentRead": true}),
    )
    .await["Item"]
        .clone()
}

#[tokio::test]
async fn the_item_operations_read_and_write_by_arn_what_the_name_does() {
    let (url, _db) = server_with_orders().await;

    call(
        &url,
        "PutItem",
        json!({"TableName": ARN, "Item": item("by-arn", "1")}),
    )
    .await;
    assert_eq!(read(&url, "by-arn").await, item("by-arn", "1"));

    call(
        &url,
        "PutItem",
        json!({"TableName": TABLE, "Item": item("by-name", "2")}),
    )
    .await;
    let got = call(
        &url,
        "GetItem",
        json!({"TableName": ARN, "Key": key("by-name")}),
    )
    .await;
    assert_eq!(got["Item"], item("by-name", "2"));

    let queried = call(
        &url,
        "Query",
        json!({
            "TableName": ARN,
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "by-name"}}
        }),
    )
    .await;
    assert_eq!(queried["Items"], json!([item("by-name", "2")]));

    for table in [ARN, TABLE] {
        let counted = call(&url, "Scan", json!({"TableName": table, "Select": "COUNT"})).await;
        assert_eq!(counted["Count"], 2, "{table}");
    }

    let updated = call(
        &url,
        "UpdateItem",
        json!({
            "TableName": ARN, "Key": key("by-name"),
            "UpdateExpression": "SET v = :v",
            "ExpressionAttributeValues": {":v": {"S": "changed"}},
            "ReturnValues": "ALL_NEW"
        }),
    )
    .await;
    assert_eq!(updated["Attributes"], item("by-name", "changed"));
    assert_eq!(read(&url, "by-name").await, item("by-name", "changed"));

    call(
        &url,
        "DeleteItem",
        json!({"TableName": ARN, "Key": key("by-arn")}),
    )
    .await;
    assert_eq!(read(&url, "by-arn").await, Value::Null);
}

#[tokio::test]
async fn an_arn_reaches_the_table_whose_name_it_spells_of_a_case_only_pair() {
    // Not captured with an ARN. Table names that differ only in case are two
    // tables, and the name inside an ARN is held to the same rule.
    let (url, _db) = server_with_orders().await;
    call(&url, "CreateTable", orders_table("orders")).await;
    let lower_arn = "arn:aws:dynamodb:eu-west-2:000000000000:table/orders";

    for (arn, v) in [(ARN, "upper"), (lower_arn, "lower")] {
        call(
            &url,
            "PutItem",
            json!({"TableName": arn, "Item": item("same", v)}),
        )
        .await;
    }
    for (name, arn, v) in [(TABLE, ARN, "upper"), ("orders", lower_arn, "lower")] {
        for table in [name, arn] {
            let got = call(
                &url,
                "GetItem",
                json!({"TableName": table, "Key": key("same"), "ConsistentRead": true}),
            )
            .await;
            assert_eq!(got["Item"], item("same", v), "{table}");
        }
    }

    // One batch keyed by both ARNs reads each table under its own key.
    let got = call(
        &url,
        "BatchGetItem",
        json!({"RequestItems": {
            ARN: {"Keys": [key("same")], "ConsistentRead": true},
            lower_arn: {"Keys": [key("same")], "ConsistentRead": true}
        }}),
    )
    .await;
    assert_eq!(
        got["Responses"],
        json!({ARN: [item("same", "upper")], lower_arn: [item("same", "lower")]})
    );
}

#[tokio::test]
async fn consumed_capacity_names_the_table_the_way_the_request_did() {
    let (url, _db) = server_with_orders().await;

    for table in [ARN, TABLE] {
        for (operation, mut body) in item_requests(table) {
            body["ReturnConsumedCapacity"] = json!("TOTAL");
            let answer = call(&url, operation, body).await;
            assert_eq!(
                answer["ConsumedCapacity"]["TableName"], table,
                "{operation}"
            );
        }
    }
}

#[tokio::test]
async fn an_item_operation_names_the_faulty_part_of_an_arn() {
    let (url, _db) = server_with_orders().await;

    for (bad, constraint) in faulty_arns(ARN) {
        for (operation, body) in item_requests(&bad) {
            assert_eq!(
                refused(&url, operation, body).await,
                validation(format!(
                    "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                     satisfy constraint: {constraint}"
                )),
                "{operation}"
            );
        }
    }
    // Nothing was written by a refused request.
    assert_eq!(read(&url, "refused").await, Value::Null);
}

#[tokio::test]
async fn a_value_that_does_not_start_arn_is_held_to_the_table_name_rules() {
    // A guard: these values got these answers before an ARN was taken, and
    // taking one must not move them. The ARN they are each one edit away
    // from is taken by the same server.
    let (url, _db) = server_with_orders().await;
    for (operation, body) in item_requests(ARN) {
        let (status, answer) = send(&url, operation, &body).await;
        assert_eq!(status, 200, "{operation}: {answer}");
    }

    for bad in not_arns(ARN) {
        for (operation, body) in item_requests(&bad) {
            assert_eq!(
                refused(&url, operation, body).await,
                validation(format!(
                    "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                     satisfy constraint: {NAME_PATTERN}"
                )),
                "{operation}"
            );
        }
        assert_eq!(
            refused(&url, "DescribeTable", json!({"TableName": bad})).await,
            validation(format!(
                "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                 satisfy constraint: {NAME_PATTERN}"
            )),
        );
    }
}

#[tokio::test]
async fn a_sound_arn_for_no_table_or_another_account_is_not_a_validation_error() {
    let (url, _db) = server_with_orders().await;

    let absent = with_segment(ARN, 5, "table/Absent");
    let other_account = with_segment(ARN, 4, "123456789012");
    for (operation, body) in item_requests(&absent) {
        assert_eq!(
            refused(&url, operation, body).await,
            (
                "ResourceNotFoundException".to_string(),
                "Requested resource not found".to_string()
            ),
            "{operation}"
        );
    }
    for (operation, body) in item_requests(&other_account) {
        assert_eq!(
            refused(&url, operation, body).await,
            (
                "AccessDeniedException".to_string(),
                "The caller is not authorized to access the specified resource.".to_string()
            ),
            "{operation}"
        );
    }
    assert_eq!(read(&url, "refused").await, Value::Null);
}

#[tokio::test]
async fn the_table_operations_take_the_arn_and_answer_with_the_bare_name() {
    let (url, _db) = server_with_orders().await;

    let described = call(&url, "DescribeTable", json!({"TableName": ARN})).await;
    assert_eq!(described["Table"]["TableName"], TABLE);
    assert_eq!(described["Table"]["TableArn"], ARN);

    // CreateTable given an ARN creates the table the ARN names.
    let carts = with_segment(ARN, 5, "table/Carts");
    let created = call(&url, "CreateTable", orders_table(&carts)).await;
    assert_eq!(created["TableDescription"]["TableName"], "Carts");
    assert_eq!(created["TableDescription"]["TableArn"], carts);
    let listed = call(&url, "ListTables", json!({})).await;
    assert_eq!(listed["TableNames"], json!(["Carts", "Orders"]));

    // UpdateTable by ARN, here turning a stream on.
    let updated = call(
        &url,
        "UpdateTable",
        json!({
            "TableName": carts,
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
        }),
    )
    .await;
    assert_eq!(updated["TableDescription"]["TableName"], "Carts");
    assert_eq!(updated["TableDescription"]["TableArn"], carts);
    let by_name = call(&url, "DescribeTable", json!({"TableName": "Carts"})).await;
    assert_eq!(
        by_name["Table"]["StreamSpecification"]["StreamEnabled"],
        true
    );

    // Both time-to-live operations.
    let before = call(&url, "DescribeTimeToLive", json!({"TableName": carts})).await;
    assert_eq!(
        before["TimeToLiveDescription"]["TimeToLiveStatus"],
        "DISABLED"
    );
    let specification = json!({"Enabled": true, "AttributeName": "ttl"});
    let set = call(
        &url,
        "UpdateTimeToLive",
        json!({"TableName": carts, "TimeToLiveSpecification": specification}),
    )
    .await;
    assert_eq!(set["TimeToLiveSpecification"], specification);
    let after = call(&url, "DescribeTimeToLive", json!({"TableName": "Carts"})).await;
    assert_eq!(after["TimeToLiveDescription"]["AttributeName"], "ttl");

    let deleted = call(&url, "DeleteTable", json!({"TableName": carts})).await;
    assert_eq!(deleted["TableDescription"]["TableName"], "Carts");
    let listed = call(&url, "ListTables", json!({})).await;
    assert_eq!(listed["TableNames"], json!(["Orders"]));
}

/// One request for each table operation against `table`.
fn table_requests(table: &str) -> Vec<(&'static str, Value)> {
    vec![
        ("DescribeTable", json!({"TableName": table})),
        ("DeleteTable", json!({"TableName": table})),
        (
            "UpdateTable",
            json!({"TableName": table, "TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        ),
        ("DescribeTimeToLive", json!({"TableName": table})),
        (
            "UpdateTimeToLive",
            json!({
                "TableName": table,
                "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}
            }),
        ),
        ("CreateTable", orders_table(table)),
    ]
}

#[tokio::test]
async fn a_table_operation_words_a_faulty_arn_its_own_way() {
    let (url, _db) = server_with_orders().await;

    // A faulty partition, vendor, region or resource type is named first,
    // with the ARN after it. A fault in the ARN's shape or its table name is
    // a constraint on the member, as it is for an item operation. An empty
    // region is a wrong region here, and any fault in the account is a
    // refusal of access.
    let named_first = [
        "Invalid AWS region",
        "Invalid AWS partition",
        "Invalid vendor code",
        "Invalid resource type",
    ];
    for (bad, constraint) in faulty_arns(ARN) {
        let empty_region = bad == with_segment(ARN, 3, "");
        let expected = if constraint == "Invalid subscriber ID" {
            (
                "AccessDeniedException".to_string(),
                "Access is denied".to_string(),
            )
        } else if empty_region {
            validation(format!(
                "1 validation error detected: Invalid AWS region in '{bad}'"
            ))
        } else if named_first.contains(&constraint) {
            validation(format!(
                "1 validation error detected: {constraint} in '{bad}'"
            ))
        } else {
            validation(format!(
                "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                 satisfy constraint: {constraint}"
            ))
        };
        for (operation, body) in table_requests(&bad) {
            assert_eq!(
                refused(&url, operation, body).await,
                expected,
                "{operation}"
            );
        }
    }

    let other_account = with_segment(ARN, 4, "123456789012");
    for (operation, body) in table_requests(&other_account) {
        assert_eq!(
            refused(&url, operation, body).await,
            (
                "AccessDeniedException".to_string(),
                "Access is denied".to_string()
            ),
            "{operation}"
        );
    }

    // Nothing was created, changed or deleted.
    let listed = call(&url, "ListTables", json!({})).await;
    assert_eq!(listed["TableNames"], json!(["Orders"]));
    let described = call(&url, "DescribeTable", json!({"TableName": TABLE})).await;
    assert_eq!(described["Table"]["TableClassSummary"], Value::Null);
}

#[tokio::test]
async fn a_table_operation_names_a_missing_or_existing_table_by_its_bare_name() {
    let (url, _db) = server_with_orders().await;

    let absent = with_segment(ARN, 5, "table/Absent");
    for (operation, body) in table_requests(&absent) {
        if operation == "CreateTable" {
            continue;
        }
        assert_eq!(
            refused(&url, operation, body).await,
            (
                "ResourceNotFoundException".to_string(),
                "Requested resource not found: Table: Absent not found".to_string()
            ),
            "{operation}"
        );
    }
    assert_eq!(
        refused(&url, "CreateTable", orders_table(ARN)).await,
        (
            "ResourceInUseException".to_string(),
            "Table already exists: Orders".to_string()
        ),
    );
}

#[tokio::test]
async fn a_batch_keys_its_answer_by_the_spelling_it_was_given() {
    let (url, _db) = server_with_orders().await;

    let written = call(
        &url,
        "BatchWriteItem",
        json!({
            "RequestItems": {ARN: [
                {"PutRequest": {"Item": item("one", "1")}},
                {"PutRequest": {"Item": item("two", "2")}}
            ]},
            "ReturnConsumedCapacity": "TOTAL"
        }),
    )
    .await;
    assert_eq!(written["UnprocessedItems"], json!({}));
    assert_eq!(written["ConsumedCapacity"][0]["TableName"], ARN);
    assert_eq!(written["ConsumedCapacity"].as_array().unwrap().len(), 1);
    assert_eq!(read(&url, "one").await, item("one", "1"));

    call(
        &url,
        "BatchWriteItem",
        json!({"RequestItems": {ARN: [{"DeleteRequest": {"Key": key("two")}}]}}),
    )
    .await;
    assert_eq!(read(&url, "two").await, Value::Null);

    let keys = json!({"Keys": [key("one"), key("missing")], "ConsistentRead": true});
    for table in [ARN, TABLE] {
        let got = call(
            &url,
            "BatchGetItem",
            json!({"RequestItems": {table: keys}, "ReturnConsumedCapacity": "TOTAL"}),
        )
        .await;
        assert_eq!(got["Responses"], json!({table: [item("one", "1")]}));
        assert_eq!(got["UnprocessedKeys"], json!({}));
        assert_eq!(got["ConsumedCapacity"][0]["TableName"], table);
        assert_eq!(got["ConsumedCapacity"].as_array().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn a_batch_does_not_say_what_is_wrong_with_an_arn_key() {
    let (url, _db) = server_with_orders().await;

    // Whatever the fault, the answer is the one constraint on the map's keys.
    for (bad, _) in faulty_arns(ARN) {
        let (name, message) = refused(
            &url,
            "BatchGetItem",
            json!({"RequestItems": {&bad: {"Keys": [key("refused")]}}}),
        )
        .await;
        assert_eq!(name, "ValidationException", "{bad}");
        assert!(
            message.starts_with("1 validation error detected: Value '{")
                && message.ends_with(&format!(
                    "' at 'requestItems' failed to satisfy constraint: {BATCH_ARN_KEY}"
                )),
            "{bad}: {message}"
        );

        let (name, message) = refused(
            &url,
            "BatchWriteItem",
            json!({"RequestItems": {&bad: [{"PutRequest": {"Item": key("refused")}}]}}),
        )
        .await;
        assert_eq!(name, "ValidationException", "{bad}");
        assert!(
            message.ends_with(&format!(
                "' at 'requestItems' failed to satisfy constraint: {BATCH_ARN_KEY}"
            )),
            "{bad}: {message}"
        );
    }

    // A malformed name that is no ARN keeps the table-name constraint.
    for bad in ["bad!name", "Orders/x"] {
        let (_, message) = refused(
            &url,
            "BatchGetItem",
            json!({"RequestItems": {bad: {"Keys": [key("refused")]}}}),
        )
        .await;
        assert!(
            message.ends_with(&format!(
                "' at 'requestItems' failed to satisfy constraint: {BATCH_NAME_KEY}"
            )),
            "{bad}: {message}"
        );
    }
    assert_eq!(read(&url, "refused").await, Value::Null);
}

#[tokio::test]
async fn a_batch_write_echoes_its_request_in_its_java_form_for_a_faulty_arn_key() {
    // Captured on 2026-11-29 for a put of one item under each of these five
    // keys, the key being the request's only fault. DynamoDB printed the
    // item's value as an object identity (`AttributeValue@...`), which
    // nothing can reproduce, so the value is printed here with its fields,
    // as it is in the echo for a malformed table name.
    let (url, _db) = server_with_orders().await;
    let value = "AttributeValue(s=refused, n=null, b=null, iNT=null, dECIMAL=null, \
                 dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, \
                 dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)";
    let faulty = [
        with_segment(ARN, 3, "us-east-1"),
        with_segment(ARN, 5, "dummy/Orders"),
        format!("{ARN}/index/by-g"),
        format!("{ARN}/stream/2026-01-01T00:00:00.000"),
        with_segment(ARN, 2, ""),
    ];
    for bad in &faulty {
        assert_eq!(
            refused(
                &url,
                "BatchWriteItem",
                json!({"RequestItems": {bad: [{"PutRequest": {"Item": key("refused")}}]}}),
            )
            .await,
            validation(format!(
                "1 validation error detected: Value '{{{bad}=[WriteRequest(\
                 putRequest=PutRequest(item={{pk={value}}}, workloadProfileName=null), \
                 deleteRequest=null)]}}' at 'requestItems' failed to satisfy constraint: \
                 {BATCH_ARN_KEY}"
            )),
            "{bad}"
        );
    }

    // Not captured. Beside a ReturnConsumedCapacity outside its enum, the
    // request is echoed as JSON, as it is for a malformed table name there.
    let bad = &faulty[0];
    let (name, message) = refused(
        &url,
        "BatchWriteItem",
        json!({
            "RequestItems": {bad: [{"PutRequest": {"Item": key("refused")}}]},
            "ReturnConsumedCapacity": "SOME"
        }),
    )
    .await;
    assert_eq!(name, "ValidationException");
    let echo = json!({bad: [{"PutRequest": {"Item": key("refused")}}]});
    assert!(
        message.starts_with(&format!(
            "2 validation errors detected: Value '{echo}' at 'requestItems' failed to \
             satisfy constraint: {BATCH_ARN_KEY}; "
        )),
        "{message}"
    );
    assert_eq!(read(&url, "refused").await, Value::Null);
}

#[tokio::test]
async fn a_batch_write_over_25_echoes_its_table_the_way_the_request_spelled_it() {
    // Not captured with an ARN. One list of more than 25 is refused with the
    // request echoed, and an echo prints the request as it was sent: the
    // captured echoes for a faulty ARN key print the key as sent.
    let (url, _db) = server_with_orders().await;
    let puts: Vec<Value> = (0..26)
        .map(|n| json!({"PutRequest": {"Item": key(&format!("k{n}"))}}))
        .collect();

    for table in [ARN, TABLE] {
        let (name, message) = refused(
            &url,
            "BatchWriteItem",
            json!({"RequestItems": {table: puts}}),
        )
        .await;
        assert_eq!(name, "ValidationException", "{table}");
        assert!(
            message.starts_with(&format!(
                "1 validation error detected: Value '{{{table}=[WriteRequest(\
                 putRequest=PutRequest(item={{pk=AttributeValue(s=k0, "
            )),
            "{table}: {message}"
        );
        assert!(
            message.ends_with(
                "]}' at 'requestItems' failed to satisfy constraint: Map value must satisfy \
                 constraint: [Member must have length less than or equal to 25, Member must \
                 have length greater than or equal to 1]"
            ),
            "{table}: {message}"
        );
        assert_eq!(message.matches("WriteRequest(").count(), 26, "{table}");
    }
    assert_eq!(read(&url, "k0").await, Value::Null);
}

#[tokio::test]
async fn a_batch_naming_one_table_both_ways_works_on_one_entry() {
    let (url, _db) = server_with_orders().await;
    for pk in ["one", "two"] {
        call(
            &url,
            "PutItem",
            json!({"TableName": TABLE, "Item": item(pk, pk)}),
        )
        .await;
    }

    // DynamoDB keeps one of the two entries and drops the other without a
    // word. Which one it kept varied between captures; here it is the ARN's.
    let got = call(
        &url,
        "BatchGetItem",
        json!({
            "RequestItems": {TABLE: {"Keys": [key("one")]}, ARN: {"Keys": [key("two")]}},
            "ReturnConsumedCapacity": "TOTAL"
        }),
    )
    .await;
    assert_eq!(got["Responses"], json!({ARN: [item("two", "two")]}));
    assert_eq!(got["ConsumedCapacity"].as_array().unwrap().len(), 1);

    // The same key under both spellings is no duplicate: one write is made.
    let written = call(
        &url,
        "BatchWriteItem",
        json!({
            "RequestItems": {
                TABLE: [{"PutRequest": {"Item": item("same", "by-name")}}],
                ARN: [{"PutRequest": {"Item": item("same", "by-arn")}}]
            },
            "ReturnConsumedCapacity": "TOTAL"
        }),
    )
    .await;
    assert_eq!(written["UnprocessedItems"], json!({}));
    assert_eq!(written["ConsumedCapacity"].as_array().unwrap().len(), 1);
    assert_eq!(read(&url, "same").await, item("same", "by-arn"));
}

#[tokio::test]
async fn a_transaction_takes_the_arn_in_every_action() {
    let (url, _db) = server_with_orders().await;
    for pk in ["update", "delete", "check"] {
        call(
            &url,
            "PutItem",
            json!({"TableName": TABLE, "Item": item(pk, "seed")}),
        )
        .await;
    }

    let request = json!({
        "TransactItems": [
            {"Put": {"TableName": ARN, "Item": item("put", "put")}},
            {"Update": {
                "TableName": ARN, "Key": key("update"),
                "UpdateExpression": "SET v = :v",
                "ExpressionAttributeValues": {":v": {"S": "updated"}}
            }},
            {"Delete": {"TableName": ARN, "Key": key("delete")}},
            {"ConditionCheck": {
                "TableName": ARN, "Key": key("check"),
                "ConditionExpression": "attribute_exists(pk)"
            }}
        ],
        "ReturnConsumedCapacity": "TOTAL",
        "ClientRequestToken": "arn-transaction"
    });
    let written = call(&url, "TransactWriteItems", request.clone()).await;
    assert_eq!(written["ConsumedCapacity"][0]["TableName"], ARN);
    assert_eq!(written["ConsumedCapacity"].as_array().unwrap().len(), 1);
    assert_eq!(read(&url, "put").await, item("put", "put"));
    assert_eq!(read(&url, "update").await, item("update", "updated"));
    assert_eq!(read(&url, "delete").await, Value::Null);

    // The same request again, answered from the token, names the table the
    // same way.
    let replayed = call(&url, "TransactWriteItems", request).await;
    assert_eq!(replayed["ConsumedCapacity"][0]["TableName"], ARN);
    assert_eq!(replayed["ConsumedCapacity"].as_array().unwrap().len(), 1);

    let got = call(
        &url,
        "TransactGetItems",
        json!({
            "TransactItems": [{"Get": {"TableName": ARN, "Key": key("put")}}],
            "ReturnConsumedCapacity": "TOTAL"
        }),
    )
    .await;
    assert_eq!(got["Responses"], json!([{"Item": item("put", "put")}]));
    assert_eq!(got["ConsumedCapacity"][0]["TableName"], ARN);

    // Beside the name: one table, named the way the request named it first.
    let mixed = call(
        &url,
        "TransactGetItems",
        json!({
            "TransactItems": [
                {"Get": {"TableName": ARN, "Key": key("put")}},
                {"Get": {"TableName": TABLE, "Key": key("update")}},
                {"Get": {"TableName": ARN, "Key": key("missing")}}
            ],
            "ReturnConsumedCapacity": "TOTAL"
        }),
    )
    .await;
    assert_eq!(
        mixed["Responses"],
        json!([{"Item": item("put", "put")}, {"Item": item("update", "updated")}, {}])
    );
    assert_eq!(mixed["ConsumedCapacity"].as_array().unwrap().len(), 1);
    assert_eq!(mixed["ConsumedCapacity"][0]["TableName"], ARN);
}

#[tokio::test]
async fn a_transaction_keys_its_item_collection_metrics_by_the_spelling_it_was_given() {
    // Not captured. DynamoDB's metrics for a transaction were captured for a
    // table given by name. For one given by ARN they are keyed as a batch's
    // answer is, by the request's spelling, so one answer spells its table
    // one way.
    let (url, _db) = start_server().await;
    call(
        &url,
        "CreateTable",
        json!({
            "TableName": "Ledger",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "alt", "AttributeType": "S"}
            ],
            "LocalSecondaryIndexes": [{
                "IndexName": "alt-index",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "alt", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "BillingMode": "PAY_PER_REQUEST"
        }),
    )
    .await;
    let arn = "arn:aws:dynamodb:eu-west-2:000000000000:table/Ledger";
    let put = |table: &str, pk: &str| {
        json!({"Put": {
            "TableName": table,
            "Item": {"pk": {"S": pk}, "sk": {"S": "1"}, "alt": {"S": "a"}}
        }})
    };
    let collection = |pk: &str| {
        json!([{
            "ItemCollectionKey": {"pk": {"S": pk}},
            "SizeEstimateRangeGB": [0.0, 1.0]
        }])
    };

    for (table, pk) in [(arn, "by-arn"), ("Ledger", "by-name")] {
        let request = json!({
            "TransactItems": [put(table, pk)],
            "ReturnItemCollectionMetrics": "SIZE",
            "ReturnConsumedCapacity": "TOTAL",
            "ClientRequestToken": format!("metrics-{pk}")
        });
        let written = call(&url, "TransactWriteItems", request.clone()).await;
        assert_eq!(
            written["ItemCollectionMetrics"],
            json!({table: collection(pk)}),
            "{table}"
        );
        assert_eq!(written["ConsumedCapacity"][0]["TableName"], table);

        // The same request again, answered from the token, keys the metrics
        // the same way.
        let replayed = call(&url, "TransactWriteItems", request.clone()).await;
        assert_eq!(
            replayed["ItemCollectionMetrics"],
            json!({table: collection(pk)}),
            "{table}"
        );

        // Respelt, it is still a replay, and keys the metrics the way the
        // replay named the table, as its ConsumedCapacity does. Only the
        // ConsumedCapacity was captured.
        let respelt = if table == arn { "Ledger" } else { arn };
        let mut request = request;
        request["TransactItems"][0]["Put"]["TableName"] = json!(respelt);
        let replayed = call(&url, "TransactWriteItems", request).await;
        assert_eq!(replayed["ConsumedCapacity"][0]["TableName"], respelt);
        assert_eq!(
            replayed["ItemCollectionMetrics"],
            json!({respelt: collection(pk)}),
            "{table}"
        );
    }

    // Named both ways it is one table, under the spelling the request used
    // first, which is how ConsumedCapacity names it.
    for (first, second, pk) in [(arn, "Ledger", "arn-first"), ("Ledger", arn, "name-first")] {
        let written = call(
            &url,
            "TransactWriteItems",
            json!({
                "TransactItems": [put(first, pk), put(second, &format!("{pk}-2"))],
                "ReturnItemCollectionMetrics": "SIZE",
                "ReturnConsumedCapacity": "TOTAL"
            }),
        )
        .await;
        let metrics = written["ItemCollectionMetrics"].as_object().unwrap();
        assert_eq!(metrics.keys().collect::<Vec<_>>(), [first], "{first}");
        assert_eq!(metrics[first].as_array().unwrap().len(), 2, "{first}");
        assert_eq!(written["ConsumedCapacity"].as_array().unwrap().len(), 1);
        assert_eq!(written["ConsumedCapacity"][0]["TableName"], first);
    }
}

#[tokio::test]
async fn a_retried_transaction_that_respells_its_table_is_the_same_request() {
    // A ClientRequestToken matches the table, not how the request spelt it,
    // so a retry that names the table by its ARN where the first try gave
    // its name, or the other way round, is a replay. The replay is billed in
    // read units and names the table the way the retry did (captured
    // eu-west-2 and us-west-2, 2026-11-30, for an ADD each way round).
    let (url, _db) = server_with_orders().await;

    for (n, (first, retry)) in [(ARN, TABLE), (TABLE, ARN)].into_iter().enumerate() {
        let pk = format!("retried-{n}");
        let transaction = |table: &str| {
            json!({
                "TransactItems": [{"Update": {
                    "TableName": table, "Key": key(&pk),
                    "UpdateExpression": "ADD n :one",
                    "ExpressionAttributeValues": {":one": {"N": "1"}}
                }}],
                "ReturnConsumedCapacity": "TOTAL",
                "ClientRequestToken": format!("respelled-{n}")
            })
        };
        let written = call(&url, "TransactWriteItems", transaction(first)).await;
        assert_eq!(written["ConsumedCapacity"][0]["TableName"], first);
        assert!(written["ConsumedCapacity"][0]["WriteCapacityUnits"].is_number());

        let replayed = call(&url, "TransactWriteItems", transaction(retry)).await;
        assert_eq!(
            replayed["ConsumedCapacity"][0]["TableName"], retry,
            "{first}"
        );
        assert!(
            replayed["ConsumedCapacity"][0]["ReadCapacityUnits"].is_number(),
            "{first}: {replayed}"
        );
        // Applied once.
        assert_eq!(read(&url, &pk).await["n"], json!({"N": "1"}), "{first}");
    }
}

#[tokio::test]
async fn a_retry_that_respells_its_table_and_a_number_is_still_the_same_request() {
    // The two ways a token matches a retry hold together: the table is matched
    // as the table it is, and a number an Update's expression uses is matched
    // by its value. A retry that changes both spellings at once is a replay,
    // and one that also changes the number's value is a mismatch. Each rule
    // was captured alone (eu-west-2 and us-west-2, 2026-11-30); both in one
    // retry is not captured.
    let (url, _db) = server_with_orders().await;

    for (n, (first, retry)) in [(ARN, TABLE), (TABLE, ARN)].into_iter().enumerate() {
        let pk = format!("respelt-both-{n}");
        let transaction = |table: &str, one: &str| {
            json!({
                "TransactItems": [{"Update": {
                    "TableName": table, "Key": key(&pk),
                    "UpdateExpression": "ADD n :one",
                    "ExpressionAttributeValues": {":one": {"N": one}}
                }}],
                "ReturnConsumedCapacity": "TOTAL",
                "ClientRequestToken": format!("respelt-both-{n}")
            })
        };
        call(&url, "TransactWriteItems", transaction(first, "1")).await;

        for respelt in ["1.0", "1e0"] {
            let replayed = call(&url, "TransactWriteItems", transaction(retry, respelt)).await;
            assert_eq!(
                replayed["ConsumedCapacity"][0]["TableName"], retry,
                "{first} {respelt}"
            );
            assert!(
                replayed["ConsumedCapacity"][0]["ReadCapacityUnits"].is_number(),
                "{first} {respelt}: {replayed}"
            );
        }
        assert_eq!(
            refused(&url, "TransactWriteItems", transaction(retry, "2"))
                .await
                .0,
            "IdempotentParameterMismatchException",
            "{first}"
        );
        // Applied once.
        assert_eq!(read(&url, &pk).await["n"], json!({"N": "1"}), "{first}");
    }
}

#[tokio::test]
async fn a_transaction_naming_one_item_by_arn_and_by_name_names_it_twice() {
    let (url, _db) = server_with_orders().await;

    for (first, second) in [(ARN, TABLE), (TABLE, ARN)] {
        assert_eq!(
            refused(
                &url,
                "TransactWriteItems",
                json!({"TransactItems": [
                    {"Put": {"TableName": first, "Item": key("same")}},
                    {"Put": {"TableName": second, "Item": key("same")}}
                ]}),
            )
            .await,
            validation("Transaction request cannot include multiple operations on one item"),
        );
    }
    assert_eq!(read(&url, "same").await, Value::Null);
}

#[tokio::test]
async fn a_transaction_names_the_faulty_part_of_an_arn_at_its_member() {
    let (url, _db) = server_with_orders().await;

    for (bad, constraint) in faulty_arns(ARN) {
        assert_eq!(
            refused(
                &url,
                "TransactGetItems",
                json!({"TransactItems": [{"Get": {"TableName": bad, "Key": key("refused")}}]}),
            )
            .await,
            validation(format!(
                "1 validation error detected: Value '{bad}' at \
                 'transactItems.1.member.get.tableName' failed to satisfy constraint: \
                 {constraint}"
            )),
        );
        assert_eq!(
            refused(
                &url,
                "TransactWriteItems",
                json!({"TransactItems": [
                    {"Put": {"TableName": ARN, "Item": item("refused", "never")}},
                    {"Delete": {"TableName": bad, "Key": key("other")}}
                ]}),
            )
            .await,
            validation(format!(
                "1 validation error detected: Value '{bad}' at \
                 'transactItems.2.member.delete.tableName' failed to satisfy constraint: \
                 {constraint}"
            )),
        );
    }
    assert_eq!(read(&url, "refused").await, Value::Null);

    let absent = with_segment(ARN, 5, "table/Absent");
    assert_eq!(
        refused(
            &url,
            "TransactGetItems",
            json!({"TransactItems": [{"Get": {"TableName": absent, "Key": key("refused")}}]}),
        )
        .await,
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found".to_string()
        ),
    );
}

#[tokio::test]
async fn a_partiql_statement_takes_no_arn() {
    let (url, _db) = server_with_orders().await;
    call(
        &url,
        "PutItem",
        json!({"TableName": TABLE, "Item": item("row", "kept")}),
    )
    .await;

    let select = format!("SELECT * FROM \"{ARN}\" WHERE pk = 'row'");
    for statement in [
        select.clone(),
        format!("INSERT INTO \"{ARN}\" VALUE {{'pk': 'inserted'}}"),
        format!("UPDATE \"{ARN}\" SET v = 'changed' WHERE pk = 'row'"),
        format!("DELETE FROM \"{ARN}\" WHERE pk = 'row'"),
        format!("SELECT * FROM \"{ARN}\".\"by-g\" WHERE pk = 'row'"),
    ] {
        assert_eq!(
            refused(&url, "ExecuteStatement", json!({"Statement": statement})).await,
            validation(STATEMENT_NAME_RULE),
            "{statement}"
        );
    }
    assert_eq!(read(&url, "inserted").await, Value::Null);
    assert_eq!(read(&url, "row").await, item("row", "kept"));

    // Unquoted, the ARN is not a statement at all.
    let (name, message) = refused(
        &url,
        "ExecuteStatement",
        json!({"Statement": format!("SELECT * FROM {ARN} WHERE pk = 'row'")}),
    )
    .await;
    assert_eq!(name, "ValidationException");
    assert!(
        message.starts_with("Statement wasn't well formed, can't be processed:"),
        "{message}"
    );

    // A batch runs, and reports the refusal in the statement's own place.
    let by_name = format!("SELECT * FROM \"{TABLE}\" WHERE pk = 'row'");
    let batch = call(
        &url,
        "BatchExecuteStatement",
        json!({"Statements": [{"Statement": select}, {"Statement": by_name}]}),
    )
    .await;
    assert_eq!(
        batch["Responses"],
        json!([
            {"Error": {"Code": "ValidationError", "Message": STATEMENT_NAME_RULE}},
            {"TableName": TABLE, "Item": item("row", "kept")}
        ])
    );

    assert_eq!(
        refused(
            &url,
            "ExecuteTransaction",
            json!({"TransactStatements": [{"Statement": select}]}),
        )
        .await,
        validation(format!(
            "Validation failed in TransactStatements[0]: {STATEMENT_NAME_RULE}"
        )),
    );

    // The name still works.
    let rows = call(&url, "ExecuteStatement", json!({"Statement": by_name})).await;
    assert_eq!(rows["Items"], json!([item("row", "kept")]));
}

#[tokio::test]
async fn an_exists_statement_takes_no_arn() {
    // Not captured. An EXISTS statement in a transaction holds its table to
    // the table-name rules as the other statements do.
    let (url, _db) = server_with_orders().await;
    call(
        &url,
        "PutItem",
        json!({"TableName": TABLE, "Item": item("row", "kept")}),
    )
    .await;
    let transaction = |table: &str| {
        json!({"TransactStatements": [
            {"Statement": format!(
                "EXISTS(SELECT * FROM \"{table}\" WHERE pk = 'row' AND v = 'kept')"
            )},
            {"Statement": format!("INSERT INTO \"{TABLE}\" VALUE {{'pk': 'beside'}}")}
        ]})
    };

    assert_eq!(
        refused(&url, "ExecuteTransaction", transaction(ARN)).await,
        validation(format!(
            "Validation failed in TransactStatements[0]: {STATEMENT_NAME_RULE}"
        )),
    );
    assert_eq!(read(&url, "beside").await, Value::Null);

    // The name still works.
    call(&url, "ExecuteTransaction", transaction(TABLE)).await;
    assert_eq!(read(&url, "beside").await, key("beside"));
}

#[tokio::test]
async fn a_vector_search_takes_the_arn() {
    let (url, _db) = start_server().await;
    let mut table = orders_table(TABLE);
    table["VectorIndexes"] = json!([{
        "IndexName": "cosine",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    }]);
    call(&url, "CreateTable", table).await;
    for (pk, vector) in [("a", ["1", "0", "0"]), ("b", ["0", "1", "0"])] {
        call(
            &url,
            "PutItem",
            json!({"TableName": ARN, "Item": {
                "pk": {"S": pk},
                "embedding": {"L": vector.map(|n| json!({"N": n})).to_vec()}
            }}),
        )
        .await;
    }

    let search = |table: &str| {
        json!({
            "TableName": table,
            "IndexName": "cosine",
            "SearchVector": [{"N": "1"}, {"N": "0"}, {"N": "0"}],
            "TopK": 10
        })
    };
    let by_name = call(&url, "SearchVectors", search(TABLE)).await;
    assert_eq!(by_name["SearchResults"].as_array().unwrap().len(), 2);
    assert_eq!(call(&url, "SearchVectors", search(ARN)).await, by_name);

    // DynamoDB's answer to a faulty ARN is not captured for this operation.
    // It gets the item operations' wording, bare, as this operation reports
    // a malformed table name.
    let elsewhere = with_segment(ARN, 3, "us-east-1");
    assert_eq!(
        refused(&url, "SearchVectors", search(&elsewhere)).await,
        validation(format!(
            "Value '{elsewhere}' at 'tableName' failed to satisfy constraint: \
             Invalid AWS region"
        )),
    );
}

#[tokio::test]
async fn a_body_nested_too_deep_is_answered_alike_by_arn_and_by_name() {
    let (url, _db) = server_with_orders().await;

    let mut deep = json!({"S": "bottom"});
    for _ in 0..40 {
        deep = json!({"M": {"a": deep}});
    }
    let put = |table: &str| json!({"TableName": table, "Item": {"pk": {"S": "deep"}, "d": deep}});
    let by_name = refused(&url, "PutItem", put(TABLE)).await;
    assert_eq!(refused(&url, "PutItem", put(ARN)).await, by_name);

    let elsewhere = with_segment(ARN, 3, "us-east-1");
    let (name, message) = refused(&url, "PutItem", put(&elsewhere)).await;
    assert_eq!(name, "ValidationException");
    assert_eq!(
        message,
        format!(
            "1 validation error detected: Value '{elsewhere}' at 'tableName' failed to \
             satisfy constraint: Invalid AWS region"
        )
    );
}

// ---------------------------------------------------------------------------
// Another account's ARN beside a second fault. Captured on DynamoDB in
// eu-west-2 and us-west-2, 2026-11-30, with the same answers for a table
// name that exists in the caller's account and for one that does not.
// ---------------------------------------------------------------------------

const DENIED: &str = "The caller is not authorized to access the specified resource.";
const SINGLE_ACCOUNT: &str =
    "Invalid request! All tables in the request must be from a single account.";
const CAPACITY_ENUM: &str = "Value 'BOGUS' at 'returnConsumedCapacity' failed to satisfy \
     constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]";

fn denied() -> (String, String) {
    ("AccessDeniedException".to_string(), DENIED.to_string())
}

/// The table's ARN under another account.
fn other_account() -> String {
    with_segment(ARN, 4, "123456789012")
}

/// The item operations report a fault the request shows by itself (an
/// expression that does not parse, a value the expression does not define, a
/// missing key condition, an unknown ReturnConsumedCapacity) ahead of the
/// account, and never reach a fault that needs the table's key schema.
#[tokio::test]
async fn another_accounts_arn_comes_after_a_fault_the_item_request_shows_by_itself() {
    let (url, _db) = server_with_orders().await;
    let other = other_account();
    let values = json!({":v": {"S": "x"}});

    let ahead: Vec<(&str, Value, &str)> = vec![
        (
            "GetItem",
            json!({"TableName": other, "Key": key("k"), "ProjectionExpression": "a,,b"}),
            r#"Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b""#,
        ),
        (
            "PutItem",
            json!({"TableName": other, "Item": key("k"), "ConditionExpression": "a = = b"}),
            r#"Invalid ConditionExpression: Syntax error; token: "=", near: "= = b""#,
        ),
        (
            "UpdateItem",
            json!({
                "TableName": other, "Key": key("k"),
                "UpdateExpression": "SET v = = :v", "ExpressionAttributeValues": values
            }),
            r#"Invalid UpdateExpression: Syntax error; token: "=", near: "= = :v""#,
        ),
        (
            "UpdateItem",
            json!({"TableName": other, "Key": key("k"), "UpdateExpression": "SET v = :missing"}),
            "Invalid UpdateExpression: An expression attribute value used in expression is \
             not defined; attribute value: :missing",
        ),
        (
            "Scan",
            json!({"TableName": other, "FilterExpression": "a = = b"}),
            r#"Invalid FilterExpression: Syntax error; token: "=", near: "= = b""#,
        ),
        (
            "Query",
            json!({"TableName": other}),
            "Either the KeyConditions or KeyConditionExpression parameter must be specified \
             in the request.",
        ),
    ];
    for (operation, body, message) in ahead {
        let (name, answer) = refused(&url, operation, body.clone()).await;
        assert_eq!(name, "ValidationException", "{operation} {body}: {answer}");
        assert!(answer.ends_with(message), "{operation} {body}: {answer}");
    }
    for (operation, mut body) in item_requests(&other) {
        body["ReturnConsumedCapacity"] = json!("BOGUS");
        let (name, answer) = refused(&url, operation, body.clone()).await;
        assert_eq!(name, "ValidationException", "{operation}: {answer}");
        assert!(answer.ends_with(CAPACITY_ENUM), "{operation}: {answer}");
    }

    // Each of these is a fault about the key on the caller's own table.
    let not_reached: Vec<(&str, Value)> = vec![
        ("GetItem", json!({"TableName": other, "Key": {}})),
        (
            "GetItem",
            json!({"TableName": other, "Key": {"nope": {"S": "x"}}}),
        ),
        ("GetItem", json!({"TableName": other, "Key": key("")})),
        (
            "PutItem",
            json!({"TableName": other, "Item": {"nope": {"S": "x"}}}),
        ),
        (
            "UpdateItem",
            json!({
                "TableName": other, "Key": {},
                "UpdateExpression": "SET v = :v", "ExpressionAttributeValues": values
            }),
        ),
        (
            "UpdateItem",
            json!({
                "TableName": other, "Key": key("k"),
                "UpdateExpression": "SET pk = :v", "ExpressionAttributeValues": values
            }),
        ),
        ("DeleteItem", json!({"TableName": other, "Key": {}})),
        (
            "Query",
            json!({
                "TableName": other,
                "KeyConditionExpression": "nope = :v", "ExpressionAttributeValues": values
            }),
        ),
    ];
    for (operation, body) in not_reached {
        assert_eq!(
            refused(&url, operation, body.clone()).await,
            denied(),
            "{operation} {body}"
        );
    }
    assert_eq!(read(&url, "k").await, Value::Null);

    // Not captured: a Query with no key condition on a table of the caller's
    // own that doesn't exist keeps the answer from the lookup.
    let (name, _) = refused(&url, "Query", json!({"TableName": "Missing"})).await;
    assert_eq!(name, "ResourceNotFoundException");
}

/// BatchGetItem reports a fault the request shows by itself ahead of the
/// account, naming a Keys list by the ARN the request used. BatchWriteItem
/// refuses the account ahead of every other fault in the request.
#[tokio::test]
async fn a_batch_reports_another_accounts_arn_where_the_operation_does() {
    let (url, _db) = server_with_orders().await;
    let other = other_account();
    let keys = |n: usize| -> Vec<Value> { (0..n).map(|i| key(&format!("many-{i}"))).collect() };

    let get_faults: Vec<(Value, String)> = vec![
        (
            json!({"RequestItems": {&other: {"Keys": [key("a")]}}, "ReturnConsumedCapacity": "BOGUS"}),
            format!("1 validation error detected: {CAPACITY_ENUM}"),
        ),
        (
            json!({"RequestItems": {&other: {"Keys": [key("a"), key("a")]}}}),
            "Provided list of item keys contains duplicates".to_string(),
        ),
        (
            json!({"RequestItems": {&other: {"Keys": [key("a")], "ProjectionExpression": "a,,b"}}}),
            r#"Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b""#.to_string(),
        ),
        (
            json!({"RequestItems": {&other: {"Keys": keys(101)}}}),
            format!(
                "1 validation error detected: Value at 'RequestItems.{other}.member.Keys' failed \
                 to satisfy constraint: Member must have length less than or equal to 100"
            ),
        ),
        (
            json!({"RequestItems": {&other: {"Keys": []}}}),
            format!(
                "1 validation error detected: Value at 'RequestItems.{other}.member.Keys' failed \
                 to satisfy constraint: Member must have length greater than or equal to 1"
            ),
        ),
    ];
    for (body, message) in get_faults {
        assert_eq!(
            refused(&url, "BatchGetItem", body.clone()).await,
            validation(message),
            "{body}"
        );
    }
    // A key of the wrong type needs the table's schema.
    assert_eq!(
        refused(
            &url,
            "BatchGetItem",
            json!({"RequestItems": {&other: {"Keys": [{"pk": {"N": "1"}}]}}})
        )
        .await,
        denied()
    );

    let put = |pk: &str| json!({"PutRequest": {"Item": key(pk)}});
    let puts: Vec<Value> = (0..26).map(|i| put(&format!("many-{i}"))).collect();
    for body in [
        json!({"RequestItems": {&other: [put("w")]}, "ReturnConsumedCapacity": "BOGUS"}),
        json!({"RequestItems": {&other: [put("w")]}, "ReturnItemCollectionMetrics": "BOGUS2"}),
        json!({"RequestItems": {&other: []}}),
        json!({"RequestItems": {&other: puts}}),
        json!({"RequestItems": {&other: [put("w"), put("w")]}}),
        json!({"RequestItems": {&other: [{"PutRequest": {"Item": {"nope": {"S": "x"}}}}]}}),
    ] {
        assert_eq!(
            refused(&url, "BatchWriteItem", body.clone()).await,
            denied(),
            "{body}"
        );
    }
    assert_eq!(read(&url, "w").await, Value::Null);
}

/// A batch or a transaction naming tables of two accounts is refused, the
/// caller's own table beside another account's and two other accounts alike,
/// and writes to neither.
#[tokio::test]
async fn a_request_naming_tables_of_two_accounts_is_refused() {
    let (url, _db) = server_with_orders().await;
    let other = other_account();
    let another = with_segment(ARN, 4, "210987654321");

    for beside in [TABLE.to_string(), ARN.to_string(), another] {
        let requests = [
            (
                "BatchGetItem",
                json!({"RequestItems": {&other: {"Keys": [key("mixed")]}, &beside: {"Keys": [key("mixed")]}}}),
            ),
            (
                "BatchWriteItem",
                json!({"RequestItems": {
                    &other: [{"PutRequest": {"Item": key("mixed")}}],
                    &beside: [{"PutRequest": {"Item": key("mixed")}}]
                }}),
            ),
            (
                "TransactWriteItems",
                json!({"TransactItems": [
                    {"Put": {"TableName": beside, "Item": key("mixed")}},
                    {"Put": {"TableName": other, "Item": key("mixed-2")}}
                ]}),
            ),
            (
                "TransactGetItems",
                json!({"TransactItems": [
                    {"Get": {"TableName": beside, "Key": key("mixed")}},
                    {"Get": {"TableName": other, "Key": key("mixed")}}
                ]}),
            ),
        ];
        for (operation, body) in requests {
            assert_eq!(
                refused(&url, operation, body).await,
                validation(SINGLE_ACCOUNT),
                "{operation} beside {beside}"
            );
        }
    }
    assert_eq!(read(&url, "mixed").await, Value::Null);
    assert_eq!(read(&url, "mixed-2").await, Value::Null);
}

/// The transactions report a fault the request shows by itself ahead of the
/// account, and never reach a fault about a key.
#[tokio::test]
async fn a_transaction_reports_another_accounts_arn_after_a_fault_it_shows_by_itself() {
    let (url, _db) = server_with_orders().await;
    let other = other_account();

    assert_eq!(
        refused(
            &url,
            "TransactWriteItems",
            json!({
                "TransactItems": [{"Put": {"TableName": other, "Item": key("tx")}}],
                "ReturnConsumedCapacity": "BOGUS"
            })
        )
        .await,
        validation(format!("1 validation error detected: {CAPACITY_ENUM}"))
    );
    assert_eq!(
        refused(
            &url,
            "TransactGetItems",
            json!({
                "TransactItems": [{"Get": {"TableName": other, "Key": key("tx")}}],
                "ReturnConsumedCapacity": "BOGUS"
            })
        )
        .await,
        validation(format!("1 validation error detected: {CAPACITY_ENUM}"))
    );
    assert_eq!(
        refused(
            &url,
            "TransactWriteItems",
            json!({"TransactItems": [{"Put": {
                "TableName": other, "Item": key("tx"), "ConditionExpression": "a = = b"
            }}]})
        )
        .await,
        validation(r#"Invalid ConditionExpression: Syntax error; token: "=", near: "= = b""#)
    );

    for (operation, body) in [
        (
            "TransactWriteItems",
            json!({"TransactItems": [{"Put": {"TableName": other, "Item": {"nope": {"S": "x"}}}}]}),
        ),
        (
            "TransactWriteItems",
            json!({"TransactItems": [
                {"Put": {"TableName": other, "Item": key("tx")}},
                {"Delete": {"TableName": other, "Key": key("tx")}}
            ]}),
        ),
        (
            "TransactGetItems",
            json!({"TransactItems": [{"Get": {"TableName": other, "Key": {}}}]}),
        ),
    ] {
        assert_eq!(
            refused(&url, operation, body.clone()).await,
            denied(),
            "{body}"
        );
    }
    assert_eq!(read(&url, "tx").await, Value::Null);
}

const LIST_STREAMS_NAME_RULE: &str =
    "TableName must be at least 3 characters long and at most 255 characters long";

/// A table with a stream, as CreateTable takes it.
fn streamed_table(name: &str) -> Value {
    let mut table = orders_table(name);
    table["StreamSpecification"] = json!({"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"});
    table
}

/// ListStreams over HTTP, under the Streams API's own target.
async fn list_streams(url: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", "DynamoDBStreams_20120810.ListStreams")
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            format!(
                "AWS4-HMAC-SHA256 Credential=fakekey/20260101/{REGION}/dynamodb/aws4_request, \
                 SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig"
            ),
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

/// ListStreams filters on a table name and takes no ARN. A table's ARN, with
/// or without a stream, a stream's ARN, and an ARN for a missing table or
/// another account are each refused with one sentence about length (captured
/// on DynamoDB in eu-west-2 and us-west-2, 2026-11-30). Not captured: a plain
/// name outside the table-name rules gets the same sentence, as the rules
/// AWS's API reference gives for this member say it should.
#[tokio::test]
async fn list_streams_takes_a_table_name_and_refuses_an_arn() {
    let (url, _db) = server_with_orders().await;
    let described = call(&url, "CreateTable", streamed_table("Streamed")).await;
    let streamed_arn = described["TableDescription"]["TableArn"]
        .as_str()
        .unwrap()
        .to_string();
    let stream_arn = described["TableDescription"]["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();

    let (status, by_name) = list_streams(&url, json!({"TableName": "Streamed"})).await;
    assert_eq!(status, 200, "{by_name}");
    assert_eq!(by_name["Streams"][0]["StreamArn"], json!(stream_arn));
    assert_eq!(by_name["Streams"].as_array().unwrap().len(), 1);
    let (status, without) = list_streams(&url, json!({"TableName": TABLE})).await;
    assert_eq!(status, 200, "{without}");
    assert_eq!(without["Streams"], json!([]));

    for table_name in [
        streamed_arn.clone(),
        ARN.to_string(),
        stream_arn,
        with_segment(&streamed_arn, 5, "table/Absent"),
        with_segment(&streamed_arn, 4, "123456789012"),
        "ab".to_string(),
        "bad!name".to_string(),
    ] {
        let (status, answer) = list_streams(&url, json!({"TableName": table_name})).await;
        assert_eq!(status, 400, "{table_name}: {answer}");
        assert!(
            answer["__type"]
                .as_str()
                .unwrap()
                .ends_with("#ValidationException"),
            "{table_name}: {answer}"
        );
        assert_eq!(
            answer["message"], LIST_STREAMS_NAME_RULE,
            "{table_name}: {answer}"
        );
    }
}

// ---------------------------------------------------------------------------
// The typed API, which checks a request in `execute`
// ---------------------------------------------------------------------------

/// ListStreams built in code refuses an ARN as one read from a body does.
#[test]
fn list_streams_built_in_code_refuses_an_arn() {
    let db = database_with_orders();
    db.create_table(request(streamed_table("Streamed")))
        .unwrap();
    let streamed_arn = with_segment(LOCAL_ARN, 5, "table/Streamed");

    let listed = db
        .list_streams(request(json!({"TableName": "Streamed"})))
        .unwrap();
    assert_eq!(listed.streams.len(), 1);
    for table_name in [streamed_arn.as_str(), LOCAL_ARN, "ab"] {
        assert_eq!(
            refusal(db.list_streams(request(json!({"TableName": table_name})))),
            validation(LIST_STREAMS_NAME_RULE),
            "{table_name}"
        );
    }
}

/// A table whose stream was disabled and enabled again has two streams in its
/// history, and ListStreams by its name lists both, while its ARN is still
/// refused. Beside a Limit over 100 the ARN is the fault reported; nothing
/// captured orders the two.
#[test]
fn list_streams_refuses_an_arn_for_a_table_with_more_than_one_stream() {
    let db = database_with_orders();
    db.create_table(request(streamed_table("Streamed")))
        .unwrap();
    for enabled in [false, true] {
        let specification = if enabled {
            json!({"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"})
        } else {
            json!({"StreamEnabled": false})
        };
        db.update_table(request(json!({
            "TableName": "Streamed", "StreamSpecification": specification
        })))
        .unwrap();
    }
    let streamed_arn = with_segment(LOCAL_ARN, 5, "table/Streamed");

    let listed = db
        .list_streams(request(json!({"TableName": "Streamed"})))
        .unwrap();
    assert_eq!(listed.streams.len(), 2);
    assert_eq!(
        refusal(db.list_streams(request(json!({"TableName": streamed_arn})))),
        validation(LIST_STREAMS_NAME_RULE)
    );
    assert_eq!(
        refusal(db.list_streams(request(json!({"TableName": streamed_arn, "Limit": 101})))),
        validation(LIST_STREAMS_NAME_RULE)
    );
}

fn request<T: DeserializeOwned>(body: Value) -> T {
    serde_json::from_value(body).unwrap()
}

fn database_with_orders() -> Database {
    let db = Database::memory().unwrap();
    let created = db.create_table(request(orders_table(TABLE))).unwrap();
    let description = serde_json::to_value(&created).unwrap();
    assert_eq!(description["TableDescription"]["TableArn"], LOCAL_ARN);
    db
}

fn refusal<T>(result: dynoxide::Result<T>) -> (String, String) {
    match result {
        Ok(_) => panic!("the request was accepted"),
        Err(error) => (
            error.error_type().rsplit('#').next().unwrap().to_string(),
            match &error {
                DynoxideError::ValidationException(message)
                | DynoxideError::ResourceNotFoundException(message)
                | DynoxideError::AccessDeniedException(message) => message.clone(),
                other => other.to_string(),
            },
        ),
    }
}

/// Run one item operation built in code, with `table` put in place after the
/// request is built so nothing but `execute` checks it. The answer's
/// `ConsumedCapacity.TableName`, or the refusal.
fn run_item_operation(
    db: &Database,
    operation: &str,
    mut body: Value,
    table: &str,
) -> Result<Value, (String, String)> {
    body["TableName"] = json!(TABLE);
    body["ReturnConsumedCapacity"] = json!("TOTAL");
    fn capacity<R: serde::Serialize>(
        result: dynoxide::Result<R>,
    ) -> Result<Value, (String, String)> {
        match result {
            Ok(answer) => {
                Ok(serde_json::to_value(&answer).unwrap()["ConsumedCapacity"]["TableName"].clone())
            }
            Err(error) => Err(refusal::<()>(Err(error))),
        }
    }
    match operation {
        "GetItem" => {
            let mut built: dynoxide::actions::get_item::GetItemRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.get_item(built))
        }
        "PutItem" => {
            let mut built: dynoxide::actions::put_item::PutItemRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.put_item(built))
        }
        "UpdateItem" => {
            let mut built: dynoxide::actions::update_item::UpdateItemRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.update_item(built))
        }
        "DeleteItem" => {
            let mut built: dynoxide::actions::delete_item::DeleteItemRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.delete_item(built))
        }
        "Query" => {
            let mut built: dynoxide::actions::query::QueryRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.query(built))
        }
        "Scan" => {
            let mut built: dynoxide::actions::scan::ScanRequest = request(body);
            built.table_name = table.to_string();
            capacity(db.scan(built))
        }
        other => panic!("{other}"),
    }
}

#[test]
fn a_request_built_in_code_takes_the_arn_in_the_local_region() {
    let db = database_with_orders();

    for table in [LOCAL_ARN, TABLE] {
        for (operation, body) in item_requests(TABLE) {
            assert_eq!(
                run_item_operation(&db, operation, body, table),
                Ok(json!(table)),
                "{operation}"
            );
        }
    }

    // An ARN for the region an HTTP request might sign for is another
    // region's here.
    for (operation, body) in item_requests(TABLE) {
        assert_eq!(
            run_item_operation(&db, operation, body, ARN),
            Err(validation(format!(
                "1 validation error detected: Value '{ARN}' at 'tableName' failed to \
                 satisfy constraint: Invalid AWS region"
            ))),
            "{operation}"
        );
    }
}

#[test]
fn a_request_built_in_code_gets_the_same_refusals() {
    let db = database_with_orders();

    for (bad, constraint) in faulty_arns(LOCAL_ARN) {
        for (operation, body) in item_requests(TABLE) {
            assert_eq!(
                run_item_operation(&db, operation, body, &bad),
                Err(validation(format!(
                    "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                     satisfy constraint: {constraint}"
                ))),
                "{operation}"
            );
        }
    }
    for bad in not_arns(LOCAL_ARN) {
        for (operation, body) in item_requests(TABLE) {
            assert_eq!(
                run_item_operation(&db, operation, body, &bad),
                Err(validation(format!(
                    "1 validation error detected: Value '{bad}' at 'tableName' failed to \
                     satisfy constraint: {NAME_PATTERN}"
                ))),
                "{operation}"
            );
        }
    }

    let absent = with_segment(LOCAL_ARN, 5, "table/Absent");
    let other_account = with_segment(LOCAL_ARN, 4, "123456789012");
    for (operation, body) in item_requests(TABLE) {
        assert_eq!(
            run_item_operation(&db, operation, body.clone(), &absent),
            Err((
                "ResourceNotFoundException".to_string(),
                "Requested resource not found".to_string()
            )),
            "{operation}"
        );
        assert_eq!(
            run_item_operation(&db, operation, body, &other_account),
            Err((
                "AccessDeniedException".to_string(),
                "The caller is not authorized to access the specified resource.".to_string()
            )),
            "{operation}"
        );
    }
    let stored = db
        .get_item(request(json!({"TableName": TABLE, "Key": key("refused")})))
        .unwrap();
    // The accepted PutItem and UpdateItem above never ran here: nothing
    // refused wrote the item.
    assert!(stored.item.is_none());
}

/// Run one table operation built in code. `body` names a table plainly, and
/// `table` is put in its place after the request is built, so nothing but
/// `execute` checks it. The answer, or the refusal.
fn run_table_operation(
    db: &Database,
    operation: &str,
    body: Value,
    table: &str,
) -> Result<Value, (String, String)> {
    fn answer<R: serde::Serialize>(result: dynoxide::Result<R>) -> Result<Value, (String, String)> {
        match result {
            Ok(answer) => Ok(serde_json::to_value(&answer).unwrap()),
            Err(error) => Err(refusal::<()>(Err(error))),
        }
    }
    match operation {
        "DescribeTable" => {
            let mut built: dynoxide::actions::describe_table::DescribeTableRequest = request(body);
            built.table_name = table.to_string();
            answer(db.describe_table(built))
        }
        "CreateTable" => {
            let mut built: dynoxide::actions::create_table::CreateTableRequest = request(body);
            built.table_name = table.to_string();
            answer(db.create_table(built))
        }
        "UpdateTable" => {
            let mut built: dynoxide::actions::update_table::UpdateTableRequest = request(body);
            built.table_name = table.to_string();
            answer(db.update_table(built))
        }
        "DeleteTable" => {
            let mut built: dynoxide::actions::delete_table::DeleteTableRequest = request(body);
            built.table_name = table.to_string();
            answer(db.delete_table(built))
        }
        "DescribeTimeToLive" => {
            let mut built: dynoxide::actions::describe_time_to_live::DescribeTimeToLiveRequest =
                request(body);
            built.table_name = table.to_string();
            answer(db.describe_time_to_live(built))
        }
        "UpdateTimeToLive" => {
            let mut built: dynoxide::actions::update_time_to_live::UpdateTimeToLiveRequest =
                request(body);
            built.table_name = table.to_string();
            answer(db.update_time_to_live(built))
        }
        other => panic!("{other}"),
    }
}

#[test]
fn the_table_operations_built_in_code_take_the_arn() {
    let db = database_with_orders();

    let described =
        run_table_operation(&db, "DescribeTable", json!({"TableName": TABLE}), LOCAL_ARN).unwrap();
    assert_eq!(described["Table"]["TableName"], TABLE);
    assert_eq!(described["Table"]["TableArn"], LOCAL_ARN);

    let carts = with_segment(LOCAL_ARN, 5, "table/Carts");
    let created = run_table_operation(&db, "CreateTable", orders_table("Other"), &carts).unwrap();
    assert_eq!(created["TableDescription"]["TableName"], "Carts");
    assert_eq!(created["TableDescription"]["TableArn"], carts);

    let updated = run_table_operation(
        &db,
        "UpdateTable",
        json!({
            "TableName": "Other",
            "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"}
        }),
        &carts,
    )
    .unwrap();
    assert_eq!(updated["TableDescription"]["TableName"], "Carts");
    assert_eq!(
        updated["TableDescription"]["StreamSpecification"]["StreamEnabled"],
        true
    );

    run_table_operation(
        &db,
        "UpdateTimeToLive",
        json!({
            "TableName": "Other",
            "TimeToLiveSpecification": {"Enabled": true, "AttributeName": "ttl"}
        }),
        &carts,
    )
    .unwrap();
    let ttl = run_table_operation(
        &db,
        "DescribeTimeToLive",
        json!({"TableName": "Other"}),
        &carts,
    )
    .unwrap();
    assert_eq!(ttl["TimeToLiveDescription"]["AttributeName"], "ttl");

    let deleted =
        run_table_operation(&db, "DeleteTable", json!({"TableName": "Other"}), &carts).unwrap();
    assert_eq!(deleted["TableDescription"]["TableName"], "Carts");
    let listed = db.list_tables(request(json!({}))).unwrap();
    assert_eq!(listed.table_names, vec![TABLE.to_string()]);
}

#[test]
fn the_table_operations_built_in_code_get_the_same_refusals() {
    let db = database_with_orders();

    // Another region's ARN, another account's, and a sound one for no table,
    // each given to every table operation in place of the name it was built
    // with.
    let elsewhere = with_segment(LOCAL_ARN, 3, "eu-west-2");
    let other_account = with_segment(LOCAL_ARN, 4, "123456789012");
    let absent = with_segment(LOCAL_ARN, 5, "table/Absent");
    for (operation, body) in table_requests(TABLE) {
        assert_eq!(
            run_table_operation(&db, operation, body.clone(), &elsewhere),
            Err(validation(format!(
                "1 validation error detected: Invalid AWS region in '{elsewhere}'"
            ))),
            "{operation}"
        );
        assert_eq!(
            run_table_operation(&db, operation, body.clone(), &other_account),
            Err((
                "AccessDeniedException".to_string(),
                "Access is denied".to_string()
            )),
            "{operation}"
        );
        if operation != "CreateTable" {
            assert_eq!(
                run_table_operation(&db, operation, body, &absent),
                Err((
                    "ResourceNotFoundException".to_string(),
                    "Requested resource not found: Table: Absent not found".to_string()
                )),
                "{operation}"
            );
        }
    }

    // Nothing was created, changed or deleted.
    let listed = db.list_tables(request(json!({}))).unwrap();
    assert_eq!(listed.table_names, vec![TABLE.to_string()]);
    let described =
        run_table_operation(&db, "DescribeTable", json!({"TableName": TABLE}), TABLE).unwrap();
    assert_eq!(described["Table"]["TableClassSummary"], Value::Null);
    let ttl = run_table_operation(
        &db,
        "DescribeTimeToLive",
        json!({"TableName": TABLE}),
        TABLE,
    )
    .unwrap();
    assert_eq!(ttl["TimeToLiveDescription"]["TimeToLiveStatus"], "DISABLED");
}

#[test]
fn a_vector_search_built_in_code_takes_the_arn() {
    let db = Database::memory().unwrap();
    let mut table = orders_table(TABLE);
    table["VectorIndexes"] = json!([{
        "IndexName": "cosine",
        "VectorAttribute": {"AttributeName": "embedding"},
        "Dimensions": 3,
        "DistanceFunction": "COSINE",
        "Projection": {"ProjectionType": "ALL"}
    }]);
    db.create_table(request(table)).unwrap();
    for (pk, vector) in [("a", ["1", "0", "0"]), ("b", ["0", "1", "0"])] {
        db.put_item(request(json!({"TableName": TABLE, "Item": {
            "pk": {"S": pk},
            "embedding": {"L": vector.map(|n| json!({"N": n})).to_vec()}
        }})))
        .unwrap();
    }

    // The request is a plain struct, so the ARN in it meets `execute` and
    // nothing else.
    let search = |table: &str| dynoxide::actions::search_vectors::SearchVectorsRequest {
        table_name: table.to_string(),
        index_name: "cosine".to_string(),
        search_vector: request(json!([{"N": "1"}, {"N": "0"}, {"N": "0"}])),
        top_k: 10,
        ..Default::default()
    };
    let found = |table: &str| serde_json::to_value(db.search_vectors(search(table)).unwrap());
    let by_name = found(TABLE).unwrap();
    assert_eq!(by_name["SearchResults"].as_array().unwrap().len(), 2);
    assert_eq!(found(LOCAL_ARN).unwrap(), by_name);

    // DynamoDB's answers to these are not captured for this operation. A
    // faulty ARN gets the item operations' wording, bare, as this operation
    // reports a malformed table name.
    assert_eq!(
        refusal(db.search_vectors(search(ARN))),
        validation(format!(
            "Value '{ARN}' at 'tableName' failed to satisfy constraint: Invalid AWS region"
        )),
    );
    let other = with_segment(LOCAL_ARN, 4, "123456789012");
    assert_eq!(
        refusal(db.search_vectors(search(&other))),
        (
            "AccessDeniedException".to_string(),
            "The caller is not authorized to access the specified resource.".to_string()
        ),
    );
    // Another account's ARN is refused ahead of the request's other faults.
    let mut bogus = search(&other);
    bogus.return_consumed_capacity = Some("BOGUS".to_string());
    assert_eq!(refusal(db.search_vectors(bogus)).0, "AccessDeniedException");
    assert_eq!(
        refusal(db.search_vectors(search(&with_segment(LOCAL_ARN, 5, "table/Absent")))),
        (
            "ResourceNotFoundException".to_string(),
            "Requested resource not found".to_string()
        ),
    );
}

/// Name the one table `by_table` is keyed by as `table`, after the request
/// holding the map is built.
fn rekeyed<V>(
    mut by_table: std::collections::HashMap<String, V>,
    table: &str,
) -> std::collections::HashMap<String, V> {
    assert_eq!(by_table.len(), 1);
    let (_, entry) = by_table.drain().next().unwrap();
    std::collections::HashMap::from([(table.to_string(), entry)])
}

#[test]
fn batches_and_transactions_built_in_code_take_the_arn() {
    use dynoxide::actions::{
        batch_get_item, batch_write_item, transact_get_items, transact_write_items,
    };
    let db = database_with_orders();

    // Each request is built naming the table plainly, and the ARN is put in
    // afterwards, so nothing but `execute` reads it.
    let batch_write = |pk: &str, table: &str| {
        let mut built: batch_write_item::BatchWriteItemRequest = request(json!({
            "RequestItems": {TABLE: [{"PutRequest": {"Item": item(pk, "1")}}]},
            "ReturnConsumedCapacity": "TOTAL"
        }));
        built.request_items = rekeyed(built.request_items, table);
        built
    };
    let batch_get = |table: &str| {
        let mut built: batch_get_item::BatchGetItemRequest =
            request(json!({"RequestItems": {TABLE: {"Keys": [key("one")]}}}));
        built.request_items = rekeyed(built.request_items, table);
        built
    };
    let transact_write = |pk: &str, table: &str| {
        let mut built: transact_write_items::TransactWriteItemsRequest = request(json!({
            "TransactItems": [{"Put": {"TableName": TABLE, "Item": item(pk, "2")}}],
            "ReturnConsumedCapacity": "TOTAL"
        }));
        built.transact_items[0].put.as_mut().unwrap().table_name = table.to_string();
        built
    };
    let transact_get = |table: &str| {
        let mut built: transact_get_items::TransactGetItemsRequest = request(json!({
            "TransactItems": [{"Get": {"TableName": TABLE, "Key": key("two")}}],
            "ReturnConsumedCapacity": "TOTAL"
        }));
        built.transact_items[0].get.table_name = table.to_string();
        built
    };

    let written =
        serde_json::to_value(db.batch_write_item(batch_write("one", LOCAL_ARN)).unwrap()).unwrap();
    assert_eq!(written["ConsumedCapacity"][0]["TableName"], LOCAL_ARN);

    let got = serde_json::to_value(db.batch_get_item(batch_get(LOCAL_ARN)).unwrap()).unwrap();
    assert_eq!(got["Responses"], json!({LOCAL_ARN: [item("one", "1")]}));

    let (_, message) = refusal(db.batch_get_item(batch_get(ARN)));
    assert!(message.ends_with(BATCH_ARN_KEY), "{message}");
    let (_, message) = refusal(db.batch_write_item(batch_write("never", ARN)));
    assert!(message.ends_with(BATCH_ARN_KEY), "{message}");

    let transacted = serde_json::to_value(
        db.transact_write_items(transact_write("two", LOCAL_ARN))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(transacted["ConsumedCapacity"][0]["TableName"], LOCAL_ARN);

    let read =
        serde_json::to_value(db.transact_get_items(transact_get(LOCAL_ARN)).unwrap()).unwrap();
    assert_eq!(read["Responses"], json!([{"Item": item("two", "2")}]));
    assert_eq!(read["ConsumedCapacity"][0]["TableName"], LOCAL_ARN);

    assert_eq!(
        refusal(db.transact_write_items(transact_write("never", ARN))),
        validation(format!(
            "1 validation error detected: Value '{ARN}' at \
             'transactItems.1.member.put.tableName' failed to satisfy constraint: \
             Invalid AWS region"
        )),
    );
    assert_eq!(
        refusal(db.transact_get_items(transact_get(ARN))),
        validation(format!(
            "1 validation error detected: Value '{ARN}' at \
             'transactItems.1.member.get.tableName' failed to satisfy constraint: \
             Invalid AWS region"
        )),
    );

    // Another account's ARN is refused by each of the four.
    let other_account = with_segment(LOCAL_ARN, 4, "123456789012");
    let denied = (
        "AccessDeniedException".to_string(),
        "The caller is not authorized to access the specified resource.".to_string(),
    );
    assert_eq!(
        refusal(db.batch_get_item(batch_get(&other_account))),
        denied
    );
    assert_eq!(
        refusal(db.batch_write_item(batch_write("never", &other_account))),
        denied
    );
    assert_eq!(
        refusal(db.transact_get_items(transact_get(&other_account))),
        denied
    );
    assert_eq!(
        refusal(db.transact_write_items(transact_write("never", &other_account))),
        denied
    );
    let stored = db
        .get_item(request(json!({"TableName": TABLE, "Key": key("never")})))
        .unwrap();
    assert!(stored.item.is_none());

    // A statement is a string, so there is nothing to build around.
    assert_eq!(
        refusal(db.execute_statement(request(json!({
            "Statement": format!("SELECT * FROM \"{LOCAL_ARN}\" WHERE pk = 'one'")
        })))),
        validation(STATEMENT_NAME_RULE),
    );
}

/// Another account's ARN in a request built in code is refused where the
/// table would be looked up, after a fault the request shows by itself, as it
/// is in one read from a body. BatchWriteItem refuses it ahead of the rest, and
/// a request naming tables of two accounts is refused for that.
#[test]
fn another_accounts_arn_built_in_code_comes_where_it_does_over_http() {
    use dynoxide::actions::{
        batch_get_item, batch_write_item, get_item, query, transact_get_items, transact_write_items,
    };
    let db = database_with_orders();
    let other = with_segment(LOCAL_ARN, 4, "123456789012");
    let ends_with = |(name, message): (String, String), expected: &str| {
        assert_eq!(name, "ValidationException", "{message}");
        assert!(message.ends_with(expected), "{message}");
    };

    let get = |body: Value| {
        let mut built: get_item::GetItemRequest = request(body);
        built.table_name = other.clone();
        built
    };
    ends_with(
        refusal(db.get_item(get(json!({
            "TableName": TABLE, "Key": key("k"), "ProjectionExpression": "a,,b"
        })))),
        r#"Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b""#,
    );
    assert_eq!(
        refusal(db.get_item(get(json!({"TableName": TABLE, "Key": {}})))),
        denied()
    );

    let mut no_condition: query::QueryRequest = request(json!({"TableName": TABLE}));
    no_condition.table_name = other.clone();
    assert_eq!(
        refusal(db.query(no_condition)),
        validation(
            "Either the KeyConditions or KeyConditionExpression parameter must be specified in \
             the request."
        )
    );

    let batch_get = |keys: Value| {
        let mut built: batch_get_item::BatchGetItemRequest =
            request(json!({"RequestItems": {TABLE: {"Keys": keys}}}));
        built.request_items = rekeyed(built.request_items, &other);
        built
    };
    assert_eq!(
        refusal(db.batch_get_item(batch_get(json!([key("a"), key("a")])))),
        validation("Provided list of item keys contains duplicates")
    );
    assert_eq!(
        refusal(db.batch_get_item(batch_get(json!([{"pk": {"N": "1"}}])))),
        denied()
    );
    let mut repeated: batch_write_item::BatchWriteItemRequest = request(json!({
        "RequestItems": {TABLE: [
            {"PutRequest": {"Item": key("w")}}, {"PutRequest": {"Item": key("w")}}
        ]}
    }));
    repeated.request_items = rekeyed(repeated.request_items, &other);
    assert_eq!(refusal(db.batch_write_item(repeated)), denied());

    let mut transact_get: transact_get_items::TransactGetItemsRequest = request(json!({
        "TransactItems": [{"Get": {"TableName": TABLE, "Key": key("t")}}]
    }));
    transact_get.transact_items[0].get.table_name = other.clone();
    transact_get.return_consumed_capacity = Some("BOGUS".to_string());
    ends_with(refusal(db.transact_get_items(transact_get)), CAPACITY_ENUM);
    let transact_write = |body: Value| {
        let mut built: transact_write_items::TransactWriteItemsRequest = request(body);
        for item in &mut built.transact_items {
            if let Some(put) = item.put.as_mut() {
                put.table_name = other.clone();
            }
            if let Some(delete) = item.delete.as_mut() {
                delete.table_name = other.clone();
            }
        }
        built
    };
    ends_with(
        refusal(
            db.transact_write_items(transact_write(json!({"TransactItems": [
                {"Put": {"TableName": TABLE, "Item": key("t"), "ConditionExpression": "a = = b"}}
            ]}))),
        ),
        r#"Invalid ConditionExpression: Syntax error; token: "=", near: "= = b""#,
    );
    assert_eq!(
        refusal(
            db.transact_write_items(transact_write(json!({"TransactItems": [
                {"Put": {"TableName": TABLE, "Item": key("t")}},
                {"Delete": {"TableName": TABLE, "Key": key("t")}}
            ]})))
        ),
        denied()
    );

    // The caller's own table beside another account's.
    let mut mixed: batch_get_item::BatchGetItemRequest =
        request(json!({"RequestItems": {TABLE: {"Keys": [key("m")]}}}));
    mixed
        .request_items
        .insert(other.clone(), request(json!({"Keys": [key("m")]})));
    assert_eq!(
        refusal(db.batch_get_item(mixed)),
        validation(SINGLE_ACCOUNT)
    );
    let mut mixed: transact_write_items::TransactWriteItemsRequest = request(json!({
        "TransactItems": [
            {"Put": {"TableName": TABLE, "Item": key("m")}},
            {"Put": {"TableName": TABLE, "Item": key("m2")}}
        ]
    }));
    mixed.transact_items[1].put.as_mut().unwrap().table_name = other.clone();
    assert_eq!(
        refusal(db.transact_write_items(mixed)),
        validation(SINGLE_ACCOUNT)
    );
    let stored = db
        .get_item(request(json!({"TableName": TABLE, "Key": key("m")})))
        .unwrap();
    assert!(stored.item.is_none());
}
