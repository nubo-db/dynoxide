//! Where a table and its indexes are stored is never sent to a client. Every
//! response body, success or error, is free of the stored names and of the
//! `_tables` columns that record them, for tables whose names differ only in
//! case and for indexes whose names differ only in case.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

/// Words that only a stored name, or the column holding one, would put in a
/// body.
const STORED: [&str; 3] = ["t::", "physical_name", "index_tables"];

async fn send(url: &str, operation: &str, body: Value) -> (u16, String) {
    let resp = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", format!("DynamoDB_20120810.{operation}"))
        .header("content-type", "application/x-amz-json-1.0")
        .header(
            "authorization",
            "AWS4-HMAC-SHA256 Credential=fakekey/20260101/us-east-1/dynamodb/aws4_request, SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig",
        )
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    (status, resp.text().await.unwrap())
}

/// Send `body`, check the response names nothing stored, and return its status
/// and parsed body.
async fn checked(url: &str, operation: &str, body: Value) -> (u16, Value) {
    let (status, text) = send(url, operation, body).await;
    for word in STORED {
        assert!(!text.contains(word), "{operation}: {word} in {text}");
    }
    (status, serde_json::from_str(&text).unwrap())
}

fn gsi(name: &str, attribute: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [{"AttributeName": attribute, "KeyType": "HASH"}],
        "Projection": {"ProjectionType": "ALL"}
    })
}

fn lsi(name: &str) -> Value {
    json!({
        "IndexName": name,
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "l", "KeyType": "RANGE"}
        ],
        "Projection": {"ProjectionType": "ALL"}
    })
}

#[tokio::test]
async fn no_response_names_where_a_table_or_index_is_stored() {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        dynoxide::server::serve_on(listener, db).await;
    });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let attributes = json!([
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "S"},
        {"AttributeName": "g", "AttributeType": "S"},
        {"AttributeName": "l", "AttributeType": "S"}
    ]);
    let keys = json!([
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"}
    ]);
    for table in ["Users", "users"] {
        let (status, _) = checked(
            &url,
            "CreateTable",
            json!({
                "TableName": table,
                "BillingMode": "PAY_PER_REQUEST",
                "AttributeDefinitions": attributes,
                "KeySchema": keys,
                "GlobalSecondaryIndexes": [gsi("byG", "g"), gsi("BYG", "g")],
                "LocalSecondaryIndexes": [lsi("byL"), lsi("BYL")]
            }),
        )
        .await;
        assert_eq!(status, 200, "{table}");
        let item = json!({
            "pk": {"S": "k"}, "sk": {"S": "s"}, "g": {"S": "x"}, "l": {"S": "y"},
            "v": {"S": table}
        });
        let (status, _) = checked(&url, "PutItem", json!({"TableName": table, "Item": item})).await;
        assert_eq!(status, 200);
    }

    // The same name again: an error naming the table.
    let (status, body) = checked(
        &url,
        "CreateTable",
        json!({
            "TableName": "Users",
            "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"}
            ],
            "KeySchema": keys
        }),
    )
    .await;
    assert_eq!(status, 400);
    assert!(
        body["__type"]
            .as_str()
            .unwrap()
            .ends_with("ResourceInUseException")
    );

    let (status, body) = checked(
        &url,
        "UpdateTable",
        json!({
            "TableName": "Users",
            "AttributeDefinitions": [{"AttributeName": "h", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": gsi("byH", "h")}]
        }),
    )
    .await;
    assert_eq!(status, 200, "{body}");

    for table in ["Users", "users"] {
        let (status, body) = checked(&url, "DescribeTable", json!({"TableName": table})).await;
        assert_eq!(status, 200);
        assert_eq!(body["Table"]["TableName"], table);
    }
    let (status, body) = checked(&url, "ListTables", json!({})).await;
    assert_eq!(status, 200);
    assert_eq!(body["TableNames"], json!(["Users", "users"]));

    // Each index, by its exact name, holds its own table's item.
    for table in ["Users", "users"] {
        let on_g = json!({":v": {"S": "x"}});
        let on_l = json!({":k": {"S": "k"}, ":v": {"S": "y"}});
        for (index, condition, values) in [
            ("byG", "g = :v", &on_g),
            ("BYG", "g = :v", &on_g),
            ("byL", "pk = :k AND l = :v", &on_l),
            ("BYL", "pk = :k AND l = :v", &on_l),
        ] {
            let (status, body) = checked(
                &url,
                "Query",
                json!({
                    "TableName": table,
                    "IndexName": index,
                    "KeyConditionExpression": condition,
                    "ExpressionAttributeValues": values
                }),
            )
            .await;
            assert_eq!(status, 200, "{table} {index}: {body}");
            assert_eq!(body["Items"][0]["v"]["S"], table, "{table} {index}");
        }
    }

    // An index name in a case neither index has, for a GSI and for an LSI.
    let on_g = json!({":v": {"S": "x"}});
    let on_l = json!({":k": {"S": "k"}, ":v": {"S": "y"}});
    for (index, condition, values) in [
        ("byg", "g = :v", &on_g),
        ("Byl", "pk = :k AND l = :v", &on_l),
    ] {
        let (status, body) = checked(
            &url,
            "Query",
            json!({
                "TableName": "Users",
                "IndexName": index,
                "KeyConditionExpression": condition,
                "ExpressionAttributeValues": values
            }),
        )
        .await;
        assert_eq!(status, 400, "{index}: {body}");
        assert!(
            body["__type"]
                .as_str()
                .unwrap()
                .ends_with("ValidationException"),
            "{index}: {body}"
        );
    }

    // A table in a case no table has.
    let (status, body) = checked(
        &url,
        "GetItem",
        json!({"TableName": "USERS", "Key": {"pk": {"S": "k"}, "sk": {"S": "s"}}}),
    )
    .await;
    assert_eq!(status, 400);
    assert!(
        body["__type"]
            .as_str()
            .unwrap()
            .ends_with("ResourceNotFoundException")
    );
}
