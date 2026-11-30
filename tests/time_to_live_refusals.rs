//! UpdateTimeToLive requests DynamoDB refuses: an attribute name longer than
//! 255 characters, and a second attribute while time to live is enabled on
//! another.
//!
//! Each was observed in eu-west-2 on 29 November 2026 on an on-demand table
//! keyed on `pk`, and each left the table's time to live as it was. The
//! over-long name was 256 ASCII characters, sent with `Enabled: true` to a
//! table whose time to live was off. A request with two faults wasn't
//! observed: the tests of those say which fault is reported and why.

use dynoxide::Database;
use serde_json::{Value, json};

const TABLE: &str = "Expiring";

/// A code and message, as `(String, String)`.
type Refusal = (String, String);

fn validation(message: &str) -> Refusal {
    ("ValidationException".to_string(), message.to_string())
}

fn too_long(name: &str) -> String {
    format!(
        "1 validation error detected: Value '{name}' at 'timeToLiveSpecification.attributeName' \
         failed to satisfy constraint: Member must have length less than or equal to 255"
    )
}

fn create_table(db: &Database) {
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
}

fn update(db: &Database, enabled: bool, attribute: &str) -> Result<Value, Refusal> {
    db.update_time_to_live(
        serde_json::from_value(json!({
            "TableName": TABLE,
            "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": attribute}
        }))
        .unwrap(),
    )
    .map(|response| serde_json::to_value(response).unwrap()["TimeToLiveSpecification"].clone())
    .map_err(|e| {
        let code = e.error_type().rsplit('#').next().unwrap().to_string();
        (code, e.to_string())
    })
}

fn described(db: &Database) -> Value {
    let response = db
        .describe_time_to_live(serde_json::from_value(json!({"TableName": TABLE})).unwrap())
        .unwrap();
    serde_json::to_value(response).unwrap()["TimeToLiveDescription"].clone()
}

#[test]
fn an_attribute_name_of_256_characters_is_refused_and_one_of_255_is_taken() {
    let db = Database::memory().unwrap();
    create_table(&db);

    let over = "a".repeat(256);
    assert_eq!(update(&db, true, &over), Err(validation(&too_long(&over))));
    assert_eq!(described(&db), json!({"TimeToLiveStatus": "DISABLED"}));

    let at_limit = "a".repeat(255);
    assert_eq!(
        update(&db, true, &at_limit),
        Ok(json!({"Enabled": true, "AttributeName": at_limit}))
    );
    assert_eq!(
        described(&db),
        json!({"TimeToLiveStatus": "ENABLED", "AttributeName": at_limit})
    );
}

/// Not observed: a disable naming an over-long attribute. The limit is on
/// the member, whatever `Enabled` says, so it is refused the same way.
#[test]
fn a_disable_with_an_attribute_name_of_256_characters_is_refused_too() {
    let db = Database::memory().unwrap();
    create_table(&db);
    let over = "a".repeat(256);
    assert_eq!(update(&db, false, &over), Err(validation(&too_long(&over))));
}

/// Not observed: the length is counted in UTF-16 units, as a table name's
/// is. Only ASCII was sent to DynamoDB.
#[test]
fn the_length_is_counted_in_utf16_units() {
    let db = Database::memory().unwrap();
    create_table(&db);
    // 128 characters outside the basic plane are 256 units.
    let over = "\u{1F600}".repeat(128);
    assert_eq!(update(&db, true, &over), Err(validation(&too_long(&over))));
    // 255 two-byte characters are 255 units, and 510 bytes.
    let at_limit = "\u{e9}".repeat(255);
    assert!(update(&db, true, &at_limit).is_ok());
}

/// Not observed: an over-long name for a table that doesn't exist. DynamoDB's
/// choice between the two faults wasn't captured, so the missing table is
/// reported, as it was before the length was checked.
#[test]
fn a_missing_table_is_reported_ahead_of_the_length() {
    let db = Database::memory().unwrap();
    let over = "a".repeat(256);
    assert_eq!(
        update(&db, true, &over),
        Err((
            "ResourceNotFoundException".to_string(),
            "Requested resource not found: Table: Expiring not found".to_string()
        ))
    );
}

/// Not observed: an over-long name while time to live is enabled on another
/// attribute. DynamoDB's choice between the two faults wasn't captured, so
/// the attribute in use is reported, as it was before the length was checked.
#[test]
fn a_second_attribute_is_reported_ahead_of_its_length() {
    let db = Database::memory().unwrap();
    create_table(&db);
    update(&db, true, "expires_at").unwrap();

    let over = "b".repeat(256);
    assert_eq!(
        update(&db, true, &over),
        Err(validation(
            "TimeToLive is active on a different AttributeName: current AttributeName is \
             expires_at"
        ))
    );
    assert_eq!(
        described(&db),
        json!({"TimeToLiveStatus": "ENABLED", "AttributeName": "expires_at"})
    );
}

#[test]
fn a_second_attribute_is_refused_with_the_first_named() {
    let db = Database::memory().unwrap();
    create_table(&db);
    update(&db, true, "expires_at").unwrap();

    assert_eq!(
        update(&db, true, "purge_after"),
        Err(validation(
            "TimeToLive is active on a different AttributeName: current AttributeName is \
             expires_at"
        ))
    );
    assert_eq!(
        described(&db),
        json!({"TimeToLiveStatus": "ENABLED", "AttributeName": "expires_at"})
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
        (status, response.json().await.unwrap())
    }

    fn ttl(enabled: bool, attribute: &str) -> Value {
        json!({
            "TableName": TABLE,
            "TimeToLiveSpecification": {"Enabled": enabled, "AttributeName": attribute}
        })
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

        let over = "a".repeat(256);
        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(true, &over)).await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(
            answer["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(answer["message"], too_long(&over));

        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(true, "expires_at")).await;
        assert_eq!(status, 200, "{answer}");

        let (status, answer) = send(&url, "UpdateTimeToLive", ttl(true, "purge_after")).await;
        assert_eq!(status, 400, "{answer}");
        assert_eq!(
            answer["__type"],
            "com.amazon.coral.validate#ValidationException"
        );
        assert_eq!(
            answer["message"],
            "TimeToLive is active on a different AttributeName: current AttributeName is \
             expires_at"
        );

        let (_, answer) = send(&url, "DescribeTimeToLive", json!({"TableName": TABLE})).await;
        assert_eq!(
            answer["TimeToLiveDescription"],
            json!({"TimeToLiveStatus": "ENABLED", "AttributeName": "expires_at"})
        );
    }
}
