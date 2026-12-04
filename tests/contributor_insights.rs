//! DescribeContributorInsights, UpdateContributorInsights and
//! ListContributorInsights.
//!
//! A missing table is refused by all three with `ResourceNotFoundException`
//! "Requested resource not found: Table: <name> not found". Captured on
//! DynamoDB in eu-west-2 and us-west-2 on 3 December 2026: an ENABLE answers
//! `ENABLING`, and ListContributorInsights naming a table whose contributor
//! insights were never enabled lists nothing, neither the table nor its
//! index. The rest follows DynamoDB's API reference: a table starts DISABLED,
//! a describe after an ENABLE says `ENABLED`, and a list names only the tables
//! and indexes that are on.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use dynoxide::actions::contributor_insights::{
    DescribeContributorInsightsRequest, ListContributorInsightsRequest,
    UpdateContributorInsightsRequest,
};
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

fn table(name: &str) -> Value {
    json!({
        "TableName": name,
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST",
        "GlobalSecondaryIndexes": [{
            "IndexName": "by-g",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }]
    })
}

#[tokio::test]
async fn a_table_starts_disabled_and_an_enable_applies_at_once() {
    let url = start_server().await;
    ok(&url, "CreateTable", table("insights")).await;

    let described = ok(
        &url,
        "DescribeContributorInsights",
        json!({"TableName": "insights"}),
    )
    .await;
    assert_eq!(
        described,
        json!({"TableName": "insights", "ContributorInsightsStatus": "DISABLED"})
    );

    let updated = ok(
        &url,
        "UpdateContributorInsights",
        json!({"TableName": "insights", "ContributorInsightsAction": "ENABLE"}),
    )
    .await;
    // Captured: the answer to an ENABLE says ENABLING.
    assert_eq!(
        updated,
        json!({
            "TableName": "insights",
            "ContributorInsightsStatus": "ENABLING",
            "ContributorInsightsMode": "ACCESSED_AND_THROTTLED_KEYS"
        })
    );

    let described = ok(
        &url,
        "DescribeContributorInsights",
        json!({"TableName": "insights"}),
    )
    .await;
    assert_eq!(described["ContributorInsightsStatus"], "ENABLED");
    assert!(described["LastUpdateDateTime"].is_number(), "{described}");

    // The index is a switch of its own, still off.
    let index = ok(
        &url,
        "DescribeContributorInsights",
        json!({"TableName": "insights", "IndexName": "by-g"}),
    )
    .await;
    assert_eq!(index["ContributorInsightsStatus"], "DISABLED");
    assert_eq!(index["IndexName"], "by-g");
}

#[tokio::test]
async fn a_list_names_only_what_is_on_with_or_without_a_table() {
    let url = start_server().await;
    ok(&url, "CreateTable", table("aaa")).await;
    ok(&url, "CreateTable", table("bbb")).await;
    ok(
        &url,
        "UpdateContributorInsights",
        json!({"TableName": "bbb", "IndexName": "by-g", "ContributorInsightsAction": "ENABLE",
               "ContributorInsightsMode": "THROTTLED_KEYS"}),
    )
    .await;
    ok(
        &url,
        "UpdateContributorInsights",
        json!({"TableName": "aaa", "ContributorInsightsAction": "ENABLE"}),
    )
    .await;

    let all = ok(&url, "ListContributorInsights", json!({})).await;
    assert_eq!(
        all,
        json!({"ContributorInsightsSummaries": [
            {"TableName": "aaa", "ContributorInsightsStatus": "ENABLED",
             "ContributorInsightsMode": "ACCESSED_AND_THROTTLED_KEYS"},
            {"TableName": "bbb", "IndexName": "by-g", "ContributorInsightsStatus": "ENABLED",
             "ContributorInsightsMode": "THROTTLED_KEYS"}
        ]})
    );

    // The table itself was never enabled, so only its index is listed.
    let of_b = ok(&url, "ListContributorInsights", json!({"TableName": "bbb"})).await;
    assert_eq!(
        of_b,
        json!({"ContributorInsightsSummaries": [
            {"TableName": "bbb", "IndexName": "by-g", "ContributorInsightsStatus": "ENABLED",
             "ContributorInsightsMode": "THROTTLED_KEYS"}
        ]})
    );

    // A page of one, then the rest.
    let first = ok(&url, "ListContributorInsights", json!({"MaxResults": 1})).await;
    assert_eq!(
        first["ContributorInsightsSummaries"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let token = first["NextToken"].as_str().unwrap().to_string();
    let rest = ok(&url, "ListContributorInsights", json!({"NextToken": token})).await;
    assert_eq!(rest["ContributorInsightsSummaries"][0]["TableName"], "bbb");
    assert!(rest.get("NextToken").is_none(), "{rest}");

    // Turned off, the table leaves the list.
    ok(
        &url,
        "UpdateContributorInsights",
        json!({"TableName": "aaa", "ContributorInsightsAction": "DISABLE"}),
    )
    .await;
    let all = ok(&url, "ListContributorInsights", json!({})).await;
    let names: Vec<&str> = all["ContributorInsightsSummaries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["TableName"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["bbb"]);
    // Leaving out a table that was enabled and then disabled is inference:
    // DynamoDB was not asked, and a never-enabled table is left out.
    let of_a = ok(&url, "ListContributorInsights", json!({"TableName": "aaa"})).await;
    assert_eq!(of_a, json!({"ContributorInsightsSummaries": []}));
}

/// Captured on DynamoDB in eu-west-2 and us-west-2 on 3 December 2026: a
/// table with a global secondary index, neither ever enabled, is listed
/// with an empty `ContributorInsightsSummaries` when the list names it.
#[tokio::test]
async fn a_list_naming_a_table_never_enabled_is_empty() {
    let url = start_server().await;
    ok(&url, "CreateTable", table("quiet")).await;
    let listed = ok(
        &url,
        "ListContributorInsights",
        json!({"TableName": "quiet"}),
    )
    .await;
    assert_eq!(listed, json!({"ContributorInsightsSummaries": []}));
    let all = ok(&url, "ListContributorInsights", json!({})).await;
    assert_eq!(all, json!({"ContributorInsightsSummaries": []}));
}

/// The answer to an ENABLE says ENABLING, as captured on DynamoDB in
/// eu-west-2 and us-west-2 on 3 December 2026. A describe straight after
/// says ENABLED with strict timing on or off: nothing captured says how long
/// ENABLING lasts or what it refuses. The ENABLING answer for an index, the
/// mode it reports, and a DISABLE still answering DISABLED are inference.
#[tokio::test]
async fn an_enable_answers_enabling_and_a_describe_after_it_says_enabled() {
    for strict in [false, true] {
        let db = Database::memory().unwrap().with_strict_timing(strict);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(dynoxide::server::serve_on(listener, db));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        ok(&url, "CreateTable", table("insights")).await;
        for index in [None, Some("by-g")] {
            let mut body = json!({"TableName": "insights", "ContributorInsightsAction": "ENABLE"});
            let mut describe = json!({"TableName": "insights"});
            if let Some(index) = index {
                body["IndexName"] = json!(index);
                describe["IndexName"] = json!(index);
            }
            let updated = ok(&url, "UpdateContributorInsights", body.clone()).await;
            assert_eq!(
                updated["ContributorInsightsStatus"], "ENABLING",
                "{strict} {updated}"
            );
            let described = ok(&url, "DescribeContributorInsights", describe.clone()).await;
            assert_eq!(
                described["ContributorInsightsStatus"], "ENABLED",
                "{strict} {described}"
            );

            body["ContributorInsightsAction"] = json!("DISABLE");
            let updated = ok(&url, "UpdateContributorInsights", body).await;
            assert_eq!(
                updated["ContributorInsightsStatus"], "DISABLED",
                "{strict} {updated}"
            );
        }
    }
}

#[test]
fn an_enable_through_the_rust_api_answers_enabling() {
    let db = Database::memory().unwrap();
    db.create_table(serde_json::from_value(table("insights")).unwrap())
        .unwrap();
    let updated = db
        .update_contributor_insights(UpdateContributorInsightsRequest {
            table_name: "insights".to_string(),
            contributor_insights_action: "ENABLE".to_string(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(updated.contributor_insights_status, "ENABLING");
    let described = db
        .describe_contributor_insights(DescribeContributorInsightsRequest {
            table_name: "insights".to_string(),
            index_name: None,
        })
        .unwrap();
    assert_eq!(described.contributor_insights_status, "ENABLED");
    let listed = db
        .list_contributor_insights(ListContributorInsightsRequest {
            table_name: Some("insights".to_string()),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(listed.contributor_insights_summaries.len(), 1);
    assert_eq!(listed.contributor_insights_summaries[0].index_name, None);
}

#[tokio::test]
async fn every_operation_refuses_a_table_that_does_not_exist() {
    let url = start_server().await;
    let not_found = "Requested resource not found: Table: absent not found";
    for (operation, body) in [
        (
            "DescribeContributorInsights",
            json!({"TableName": "absent"}),
        ),
        (
            "UpdateContributorInsights",
            json!({"TableName": "absent", "ContributorInsightsAction": "ENABLE"}),
        ),
        (
            "UpdateContributorInsights",
            json!({"TableName": "absent", "ContributorInsightsAction": "DISABLE"}),
        ),
        ("ListContributorInsights", json!({"TableName": "absent"})),
    ] {
        let (status, answer) = call(&url, operation, body).await;
        assert_eq!(status, 400, "{operation}: {answer}");
        assert!(
            answer["__type"]
                .as_str()
                .unwrap()
                .ends_with("ResourceNotFoundException"),
            "{operation}: {answer}"
        );
        assert_eq!(answer["message"], not_found, "{operation}");
    }
}

#[tokio::test]
async fn an_action_outside_the_enum_and_an_unknown_index_are_refused() {
    let url = start_server().await;
    ok(&url, "CreateTable", table("insights")).await;
    let (status, answer) = call(
        &url,
        "UpdateContributorInsights",
        json!({"TableName": "insights", "ContributorInsightsAction": "PAUSE"}),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        answer["message"],
        "1 validation error detected: Value 'PAUSE' at 'contributorInsightsAction' failed to \
         satisfy constraint: Member must satisfy enum value set: [ENABLE, DISABLE]"
    );
    let (status, answer) = call(
        &url,
        "DescribeContributorInsights",
        json!({"TableName": "insights", "IndexName": "nope"}),
    )
    .await;
    assert_eq!(status, 400);
    assert_eq!(
        answer["message"],
        "Requested resource not found: Index: nope not found"
    );
}

#[test]
fn a_new_table_of_the_same_name_starts_disabled() {
    let db = Database::memory().unwrap();
    let create = || {
        db.create_table(serde_json::from_value(table("insights")).unwrap())
            .unwrap()
    };
    create();
    db.update_contributor_insights(UpdateContributorInsightsRequest {
        table_name: "insights".to_string(),
        contributor_insights_action: "ENABLE".to_string(),
        ..Default::default()
    })
    .unwrap();
    db.delete_table(serde_json::from_value(json!({"TableName": "insights"})).unwrap())
        .unwrap();
    create();
    let described = db
        .describe_contributor_insights(DescribeContributorInsightsRequest {
            table_name: "insights".to_string(),
            index_name: None,
        })
        .unwrap();
    assert_eq!(described.contributor_insights_status, "DISABLED");
    assert_eq!(described.last_update_date_time, None);
    let listed = db
        .list_contributor_insights(ListContributorInsightsRequest::default())
        .unwrap();
    assert!(listed.contributor_insights_summaries.is_empty());
}
