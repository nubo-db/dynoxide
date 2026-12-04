//! ARNs and stream records carry the region a request was signed for.
//!
//! DynamoDB puts the region a request was signed for in the ARNs it builds
//! and in each stream record's `awsRegion` (a record written and read in
//! eu-west-2 on 2026-11-29 carried that region). A record stores no region
//! here, so Dynoxide gives the region of the request that reads it; what
//! DynamoDB gives when the writer and the reader differ is not captured. The
//! HTTP server reads the request's SigV4 credential scope; a request with no
//! signature (the typed Rust API here) is answered for the region `dynoxide`,
//! as every request was before. A stream ARN passed in is echoed as sent.

#![cfg(feature = "http-server")]

use dynoxide::Database;
use serde_json::{Value, json};

async fn start_server() -> (String, Database) {
    let db = Database::memory().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(dynoxide::server::serve_on(listener, db.clone()));
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    (url, db)
}

/// A header signed for `region`, as an SDK writes one.
fn signed_for(region: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/{region}/dynamodb/aws4_request, \
         SignedHeaders=host;x-amz-date;x-amz-target, Signature=fakesig"
    )
}

async fn call_with(url: &str, target: &str, authorization: &str, body: Value) -> (u16, Value) {
    let response = reqwest::Client::new()
        .post(url)
        .header("x-amz-target", target)
        .header("content-type", "application/x-amz-json-1.0")
        .header("authorization", authorization)
        .header("x-amz-date", "20260101T000000Z")
        .body(body.to_string())
        .send()
        .await
        .unwrap();
    let status = response.status().as_u16();
    (status, response.json().await.unwrap())
}

/// A DynamoDB operation signed for `region`, which must succeed.
async fn call(url: &str, region: &str, operation: &str, body: Value) -> Value {
    let target = format!("DynamoDB_20120810.{operation}");
    let (status, answer) = call_with(url, &target, &signed_for(region), body).await;
    assert_eq!(status, 200, "{operation}: {answer}");
    answer
}

/// A DynamoDB Streams operation signed for `region`, which must succeed.
async fn streams_call(url: &str, region: &str, operation: &str, body: Value) -> Value {
    let target = format!("DynamoDBStreams_20120810.{operation}");
    let (status, answer) = call_with(url, &target, &signed_for(region), body).await;
    assert_eq!(status, 200, "{operation}: {answer}");
    answer
}

fn table_with_index_and_stream(name: &str) -> Value {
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
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "KEYS_ONLY"},
        "SSESpecification": {"Enabled": true}
    })
}

#[tokio::test]
async fn every_arn_names_the_region_the_request_was_signed_for() {
    let (url, _db) = start_server().await;

    let created = call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Regional"),
    )
    .await;
    let description = &created["TableDescription"];
    assert_eq!(
        description["TableArn"],
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Regional"
    );
    assert_eq!(
        description["GlobalSecondaryIndexes"][0]["IndexArn"],
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Regional/index/by-g"
    );
    let label = description["LatestStreamLabel"].as_str().unwrap();
    assert_eq!(
        description["LatestStreamArn"],
        format!("arn:aws:dynamodb:eu-west-2:000000000000:table/Regional/stream/{label}")
    );
    let key_arn = description["SSEDescription"]["KMSMasterKeyArn"]
        .as_str()
        .unwrap();
    assert!(
        key_arn.starts_with("arn:aws:kms:eu-west-2:000000000000:key/"),
        "{key_arn}"
    );

    // The same table read by a client signing for another region: one store,
    // and each answer names its own request's region.
    let described = call(
        &url,
        "us-west-2",
        "DescribeTable",
        json!({"TableName": "Regional"}),
    )
    .await;
    assert_eq!(
        described["Table"]["TableArn"],
        "arn:aws:dynamodb:us-west-2:000000000000:table/Regional"
    );
    assert_eq!(
        described["Table"]["LatestStreamArn"],
        format!("arn:aws:dynamodb:us-west-2:000000000000:table/Regional/stream/{label}")
    );
    // The generated key is the same key, in the region of this request.
    let key_id = key_arn.rsplit('/').next().unwrap();
    assert_eq!(
        described["Table"]["SSEDescription"]["KMSMasterKeyArn"],
        format!("arn:aws:kms:us-west-2:000000000000:key/{key_id}")
    );
    let listed = streams_call(&url, "ap-south-1", "ListStreams", json!({})).await;
    assert_eq!(
        listed["Streams"][0]["StreamArn"],
        format!("arn:aws:dynamodb:ap-south-1:000000000000:table/Regional/stream/{label}")
    );
}

/// The `KMSMasterKeyArn` each of two regions is told for a table created with
/// `key` as its `KMSMasterKeyId`, or with no key when `key` is `None`.
async fn key_arns_seen_from_two_regions(url: &str, table: &str, key: Option<&str>) -> [String; 2] {
    let mut sse = json!({"Enabled": true});
    if let Some(key) = key {
        sse["KMSMasterKeyId"] = json!(key);
    }
    call(
        url,
        "eu-west-2",
        "CreateTable",
        json!({
            "TableName": table,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingMode": "PAY_PER_REQUEST",
            "SSESpecification": sse
        }),
    )
    .await;
    let mut seen = Vec::new();
    for region in ["eu-west-2", "us-east-1"] {
        let described = call(url, region, "DescribeTable", json!({"TableName": table})).await;
        seen.push(
            described["Table"]["SSEDescription"]["KMSMasterKeyArn"]
                .as_str()
                .unwrap()
                .to_string(),
        );
    }
    [seen[0].clone(), seen[1].clone()]
}

#[tokio::test]
async fn a_tables_key_arn_follows_the_request_unless_the_caller_gave_a_whole_arn() {
    let (url, _db) = start_server().await;

    // No key given: one is generated, and its ARN names each request's region.
    let [here, there] = key_arns_seen_from_two_regions(&url, "Generated", None).await;
    let key_id = here
        .strip_prefix("arn:aws:kms:eu-west-2:000000000000:key/")
        .unwrap_or_else(|| panic!("{here}"));
    assert_eq!(key_id.len(), 36, "{here}");
    assert_eq!(
        there,
        format!("arn:aws:kms:us-east-1:000000000000:key/{key_id}")
    );

    // A bare key id is wrapped the same way.
    let [here, there] = key_arns_seen_from_two_regions(&url, "BareId", Some("my-key")).await;
    assert_eq!(here, "arn:aws:kms:eu-west-2:000000000000:key/my-key");
    assert_eq!(there, "arn:aws:kms:us-east-1:000000000000:key/my-key");

    // A whole ARN is the caller's, and comes back as it was given.
    let supplied = "arn:aws:kms:ap-south-1:123456789012:key/their-key";
    let [here, there] = key_arns_seen_from_two_regions(&url, "WholeArn", Some(supplied)).await;
    assert_eq!(here, supplied);
    assert_eq!(there, supplied);
}

#[tokio::test]
async fn a_generated_key_stored_by_an_earlier_release_follows_the_request_too() {
    // Earlier releases stored a generated key as a whole ARN in the fixed
    // region `dynoxide`, in the field a caller's key is stored in. Giving
    // that ARN as the key puts the same value in the store, and a table
    // holding it is answered like one created today.
    let (url, _db) = start_server().await;
    let stored = "arn:aws:kms:dynoxide:000000000000:key/0f8fad5b-d9cb-469f-a165-70867728950e";
    let [here, there] = key_arns_seen_from_two_regions(&url, "Earlier", Some(stored)).await;
    assert_eq!(
        here,
        "arn:aws:kms:eu-west-2:000000000000:key/0f8fad5b-d9cb-469f-a165-70867728950e"
    );
    assert_eq!(
        there,
        "arn:aws:kms:us-east-1:000000000000:key/0f8fad5b-d9cb-469f-a165-70867728950e"
    );
}

#[tokio::test]
async fn a_stream_record_names_the_region_of_the_request_that_reads_it() {
    // A record stores no region. DynamoDB's own records were captured with
    // the writer and the reader in one region, so which of the two it names
    // is not known: naming the reader's is Dynoxide's choice.
    let (url, _db) = start_server().await;
    let region = "us-west-2";

    let created = call(
        &url,
        region,
        "CreateTable",
        table_with_index_and_stream("Events"),
    )
    .await;
    let stream_arn = created["TableDescription"]["LatestStreamArn"]
        .as_str()
        .unwrap()
        .to_string();
    call(
        &url,
        region,
        "PutItem",
        json!({"TableName": "Events", "Item": {"pk": {"S": "a"}}}),
    )
    .await;

    let described = streams_call(
        &url,
        region,
        "DescribeStream",
        json!({"StreamArn": stream_arn}),
    )
    .await;
    let shard = described["StreamDescription"]["Shards"][0]["ShardId"]
        .as_str()
        .unwrap();
    let iterator = streams_call(
        &url,
        region,
        "GetShardIterator",
        json!({"StreamArn": stream_arn, "ShardId": shard, "ShardIteratorType": "TRIM_HORIZON"}),
    )
    .await;
    let records = streams_call(
        &url,
        region,
        "GetRecords",
        json!({"ShardIterator": iterator["ShardIterator"]}),
    )
    .await;

    assert_eq!(records["Records"].as_array().unwrap().len(), 1, "{records}");
    assert_eq!(records["Records"][0]["awsRegion"], "us-west-2");
    assert_eq!(records["Records"][0]["eventSource"], "aws:dynamodb");
}

#[tokio::test]
async fn a_stream_arn_resolves_whatever_region_it_carries() {
    let (url, _db) = start_server().await;

    let created = call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Lenient"),
    )
    .await;
    let label = created["TableDescription"]["LatestStreamLabel"]
        .as_str()
        .unwrap()
        .to_string();

    // The ARN as this request's region spells it, as another client's region
    // does, and as releases that put `dynoxide` in every ARN handed it out.
    for arn_region in ["eu-west-2", "us-east-1", "dynoxide"] {
        let stream_arn =
            format!("arn:aws:dynamodb:{arn_region}:000000000000:table/Lenient/stream/{label}");
        let described = streams_call(
            &url,
            "eu-west-2",
            "DescribeStream",
            json!({"StreamArn": stream_arn}),
        )
        .await;
        // The ARN is echoed as it was sent.
        assert_eq!(
            described["StreamDescription"]["StreamArn"],
            stream_arn.as_str()
        );
        assert_eq!(described["StreamDescription"]["TableName"], "Lenient");
        let shard = described["StreamDescription"]["Shards"][0]["ShardId"]
            .as_str()
            .unwrap();
        let iterator = streams_call(
            &url,
            "eu-west-2",
            "GetShardIterator",
            json!({"StreamArn": stream_arn, "ShardId": shard, "ShardIteratorType": "LATEST"}),
        )
        .await;
        assert!(
            iterator["ShardIterator"].is_string(),
            "{arn_region}: {iterator}"
        );

        // ListStreams continues from it too: this table's stream is the only
        // one, so nothing follows it.
        let rest = streams_call(
            &url,
            "eu-west-2",
            "ListStreams",
            json!({"ExclusiveStartStreamArn": stream_arn}),
        )
        .await;
        assert_eq!(rest["Streams"], json!([]), "{arn_region}");
    }
}

#[tokio::test]
async fn the_tag_operations_take_a_table_arn_carrying_any_region() {
    // A guard, not a change: the tag operations matched an ARN on its table
    // name alone before ARNs carried the request's region, and must go on
    // doing so now that a client's ARNs name its own region.
    let (url, _db) = start_server().await;
    call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Tagged"),
    )
    .await;

    for (n, arn_region) in ["eu-west-2", "us-east-1", "dynoxide"]
        .into_iter()
        .enumerate()
    {
        let arn = format!("arn:aws:dynamodb:{arn_region}:000000000000:table/Tagged");
        let key = format!("k{n}");
        call(
            &url,
            "eu-west-2",
            "TagResource",
            json!({"ResourceArn": arn, "Tags": [{"Key": key, "Value": "v"}]}),
        )
        .await;
        let listed = call(
            &url,
            "eu-west-2",
            "ListTagsOfResource",
            json!({"ResourceArn": arn}),
        )
        .await;
        let keys: Vec<&str> = listed["Tags"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tag| tag["Key"].as_str().unwrap())
            .collect();
        assert!(keys.contains(&key.as_str()), "{arn_region}: {listed}");
        call(
            &url,
            "eu-west-2",
            "UntagResource",
            json!({"ResourceArn": arn, "TagKeys": [key]}),
        )
        .await;
    }
}

#[tokio::test]
async fn a_credential_scope_that_names_no_usable_region_falls_back_to_dynoxide() {
    let (url, _db) = start_server().await;
    call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Fallback"),
    )
    .await;

    // The same table through a scope that does name a region, so the
    // fallback below is seen against a request that did not fall back.
    let described = call(
        &url,
        "eu-west-2",
        "DescribeTable",
        json!({"TableName": "Fallback"}),
    )
    .await;
    assert_eq!(
        described["Table"]["TableArn"],
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Fallback"
    );

    let too_long = format!(
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/{}/dynamodb/aws4_request, \
         SignedHeaders=host, Signature=fakesig",
        "a".repeat(65)
    );
    let scopes = [
        // Too few parts.
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101, SignedHeaders=host, Signature=fakesig",
        // An empty region.
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101//dynamodb/aws4_request, SignedHeaders=host, Signature=fakesig",
        // A region that could not sit in an ARN.
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu:west:2/dynamodb/aws4_request, SignedHeaders=host, Signature=fakesig",
        // The wrong terminator.
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/eu-west-2/dynamodb/nonsense, SignedHeaders=host, Signature=fakesig",
        // A region outside lower-case letters, digits and hyphens.
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/EU-WEST-2/dynamodb/aws4_request, SignedHeaders=host, Signature=fakesig",
        "AWS4-HMAC-SHA256 Credential=fakekey/20260101/local_dev/dynamodb/aws4_request, SignedHeaders=host, Signature=fakesig",
        // A region of more than 64 characters.
        too_long.as_str(),
    ];
    for scope in scopes {
        // Accepted, as it was before: the scope is not a new reason to refuse.
        let (status, described) = call_with(
            &url,
            "DynamoDB_20120810.DescribeTable",
            scope,
            json!({"TableName": "Fallback"}),
        )
        .await;
        assert_eq!(status, 200, "{scope}: {described}");
        assert_eq!(
            described["Table"]["TableArn"], "arn:aws:dynamodb:dynoxide:000000000000:table/Fallback",
            "{scope}"
        );
    }

    // A client whose region is not usable is answered for `dynoxide`, so a
    // table ARN it builds from its own region names another region to the
    // server and is refused. The ARN the server gave it is taken.
    let local_dev = signed_for("local_dev");
    let get = |table: &str| json!({"TableName": table, "Key": {"pk": {"S": "a"}}});
    let (status, refused) = call_with(
        &url,
        "DynamoDB_20120810.GetItem",
        &local_dev,
        get("arn:aws:dynamodb:local_dev:000000000000:table/Fallback"),
    )
    .await;
    assert_eq!(status, 400, "{refused}");
    assert_eq!(
        refused["message"],
        "1 validation error detected: Value \
         'arn:aws:dynamodb:local_dev:000000000000:table/Fallback' at 'tableName' failed to \
         satisfy constraint: Invalid AWS region"
    );
    let (status, found) = call_with(
        &url,
        "DynamoDB_20120810.GetItem",
        &local_dev,
        get("arn:aws:dynamodb:dynoxide:000000000000:table/Fallback"),
    )
    .await;
    assert_eq!(status, 200, "{found}");
}

#[tokio::test]
async fn a_request_signed_in_its_query_string_is_answered_for_dynoxide() {
    let (url, _db) = start_server().await;
    let created = call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Presigned"),
    )
    .await;
    // Signed in its header, the request that made the table was answered for
    // its own region. The same scope in a query string is not read.
    assert_eq!(
        created["TableDescription"]["TableArn"],
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Presigned"
    );

    let presigned = format!(
        "{url}/?X-Amz-Algorithm=AWS4-HMAC-SHA256\
         &X-Amz-Credential=fakekey%2F20260101%2Feu-west-2%2Fdynamodb%2Faws4_request\
         &X-Amz-Date=20260101T000000Z&X-Amz-SignedHeaders=host&X-Amz-Signature=fakesig"
    );
    let response = reqwest::Client::new()
        .post(&presigned)
        .header("x-amz-target", "DynamoDB_20120810.DescribeTable")
        .header("content-type", "application/x-amz-json-1.0")
        .body(json!({"TableName": "Presigned"}).to_string())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    let described: Value = response.json().await.unwrap();
    assert_eq!(
        described["Table"]["TableArn"],
        "arn:aws:dynamodb:dynoxide:000000000000:table/Presigned"
    );
}

#[tokio::test]
async fn the_region_of_one_request_does_not_stay_on_the_thread_that_answered_it() {
    // This runtime has one thread, so the server answers each request on the
    // thread this test runs on. A region left behind by a request would turn
    // up in the typed call made straight after it, which signs nothing and
    // must be answered for `dynoxide`.
    let (url, db) = start_server().await;
    call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Reused"),
    )
    .await;

    let typed_arn = || {
        let request = serde_json::from_value(json!({"TableName": "Reused"})).unwrap();
        db.describe_table(request).unwrap().table.table_arn
    };
    for round in 0..12 {
        let region = ["eu-west-2", "us-east-1", "ap-southeast-2"][round % 3];
        let signed = call(
            &url,
            region,
            "DescribeTable",
            json!({"TableName": "Reused"}),
        )
        .await;
        assert_eq!(
            signed["Table"]["TableArn"],
            format!("arn:aws:dynamodb:{region}:000000000000:table/Reused")
        );
        assert_eq!(
            typed_arn(),
            "arn:aws:dynamodb:dynoxide:000000000000:table/Reused",
            "after a request answered for {region}"
        );

        // A refused request leaves its region's scope early.
        let (status, _) = call_with(
            &url,
            "DynamoDB_20120810.DescribeTable",
            &signed_for(region),
            json!({"TableName": "NoSuchTable"}),
        )
        .await;
        assert_eq!(status, 400);
        assert_eq!(
            typed_arn(),
            "arn:aws:dynamodb:dynoxide:000000000000:table/Reused",
            "after a request refused for {region}"
        );
    }
}

#[tokio::test]
async fn the_typed_api_is_answered_for_dynoxide_beside_a_signed_client() {
    let (url, db) = start_server().await;
    let created = call(
        &url,
        "eu-west-2",
        "CreateTable",
        table_with_index_and_stream("Typed"),
    )
    .await;
    call(
        &url,
        "eu-west-2",
        "PutItem",
        json!({"TableName": "Typed", "Item": {"pk": {"S": "a"}}}),
    )
    .await;
    // The signed client is told its own region for the table and its stream.
    assert_eq!(
        created["TableDescription"]["TableArn"],
        "arn:aws:dynamodb:eu-west-2:000000000000:table/Typed"
    );
    let listed = streams_call(&url, "eu-west-2", "ListStreams", json!({})).await;
    let signed_stream_arn = listed["Streams"][0]["StreamArn"].as_str().unwrap();
    assert!(
        signed_stream_arn
            .starts_with("arn:aws:dynamodb:eu-west-2:000000000000:table/Typed/stream/"),
        "{signed_stream_arn}"
    );

    // The same database through the Rust API, which signs nothing.
    let described = tokio::task::spawn_blocking(move || {
        let request = serde_json::from_value(json!({"TableName": "Typed"})).unwrap();
        let described = db.describe_table(request).unwrap();
        let streams = db
            .list_streams(serde_json::from_value(json!({})).unwrap())
            .unwrap();
        (described, streams)
    })
    .await
    .unwrap();
    let (described, streams) = described;
    assert_eq!(
        described.table.table_arn,
        "arn:aws:dynamodb:dynoxide:000000000000:table/Typed"
    );
    let stream_arn = &streams.streams[0].stream_arn;
    assert!(
        stream_arn.starts_with("arn:aws:dynamodb:dynoxide:000000000000:table/Typed/stream/"),
        "{stream_arn}"
    );
}
