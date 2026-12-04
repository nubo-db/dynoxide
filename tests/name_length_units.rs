//! The unit a table or index name's length is counted in, position by
//! position.
//!
//! DynamoDB counts the length of a name in UTF-16 units in some positions and
//! in characters in others; never in UTF-8 bytes. Only a name with a
//! non-ASCII character can tell the units apart, and such a name always breaks
//! the name pattern too, so what changes is which faults the refusal lists.
//!
//! `ROWS` holds twelve names in eighteen positions, sent to DynamoDB in
//! eu-west-2 and us-east-1 on 12 November 2026, with the answer each region
//! gave. No table existed for any of them. They are data captured from
//! DynamoDB, not written by hand. The names are `e2`, `e200`, `e255` and
//! `e256`, that many `é` (one UTF-16 unit, two bytes each); `m2`, `m127`,
//! `m128`, `m255` and `m256`, that many `😀` (two UTF-16 units, four bytes
//! each); `ae`, which is `aé`; and `a2` and `a256`, which are ASCII. A long
//! name is written in the data as its label in angle brackets (`<m256>`) and
//! spelled out before it is sent or compared.
//!
//! Where the regions differ, which they do only in the order of the same two
//! faults, eu-west-2's answer is asserted and us-east-1's is held beside it.
//! DynamoDB's order of the length and pattern faults isn't stable: on a
//! CreateTable global index name it differs from name to name within
//! eu-west-2, and a capture across every region on 5 November 2026 saw the
//! same split. Dynoxide lists them in one fixed order per position, the order
//! eu-west-2 gives most often there. A row eu-west-2 answered in the other
//! order holds both orders, and passes with either.
//!
//! Every row is sent, in order, to one server with no tables, and each answer
//! is compared with DynamoDB's as JSON, along with the HTTP status. A row in
//! `LEFT_OUT` is still sent, and must give the answer it gives today, which
//! differs from DynamoDB's, for the reason given there. The twelve
//! BatchWriteItem rows are left out: eu-west-2 has echoed the request in
//! another form since they were captured.

#![cfg(feature = "http-server")]

use dynoxide::Database;

/// One captured request: where the name sits, which name it is, the
/// operation and body, and the answers.
struct Row {
    /// The position the name is in, such as `CreateTable.GSI` for a global
    /// secondary index's name on CreateTable.
    position: &'static str,
    /// The name's label.
    name: &'static str,
    operation: &'static str,
    body: &'static str,
    /// eu-west-2's answer, the one asserted.
    eu_west_2: &'static str,
    /// us-east-1's answer, where it differs from eu-west-2's.
    us_east_1: Option<&'static str>,
    /// eu-west-2's answer with its two faults the other way round, for a row
    /// eu-west-2 answered in the order Dynoxide doesn't use at that position.
    other_order: Option<&'static str>,
}

/// A row left out of the comparison, with why and the answer it gets today.
struct LeftOut {
    position: &'static str,
    name: &'static str,
    reason: &'static str,
    today: &'static str,
}

/// The long names, by the label the data writes them as.
const LONG_NAMES: [(&str, char, usize); 8] = [
    ("<e200>", 'é', 200),
    ("<e255>", 'é', 255),
    ("<e256>", 'é', 256),
    ("<m127>", '😀', 127),
    ("<m128>", '😀', 128),
    ("<m255>", '😀', 255),
    ("<m256>", '😀', 256),
    ("<a256>", 'a', 256),
];

/// `text` with each long name's label spelled out.
fn spelled_out(text: &str) -> String {
    let mut text = text.to_string();
    for (label, c, count) in LONG_NAMES {
        text = text.replace(label, &c.to_string().repeat(count));
    }
    text
}

/// `text` with each long name written as its label again, longest first, so
/// a failure stays readable.
fn labelled(text: &str) -> String {
    let mut text = text.to_string();
    let mut names = LONG_NAMES;
    names.sort_by_key(|&(_, _, count)| std::cmp::Reverse(count));
    for (label, c, count) in names {
        text = text.replace(&c.to_string().repeat(count), label);
    }
    text
}

fn json(text: &str) -> serde_json::Value {
    serde_json::from_str(&spelled_out(text)).unwrap()
}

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
async fn answer(url: &str, operation: &str, body: &str) -> (u16, serde_json::Value) {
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

/// Every captured answer is an error, which DynamoDB sends with a 400.
const ERROR_STATUS: u16 = 400;

/// Every row gets eu-west-2's answer, or the other order where a row holds
/// both, apart from the rows in `LEFT_OUT`, which get the answer they get
/// today. The counts of rows sent, compared, holding two orders and left out
/// are printed and pinned.
#[tokio::test]
async fn every_name_is_counted_in_dynamodb_unit_for_its_position() {
    let url = start_server().await;
    let mut sent = 0;
    let mut compared = 0;
    let mut two_orders = 0;
    let mut left_out = 0;
    let mut wrong = Vec::new();
    for row in ROWS {
        sent += 1;
        let (status, got) = answer(&url, row.operation, &spelled_out(row.body)).await;
        let expected = json(row.eu_west_2);
        let at = format!("{} {}", row.position, row.name);
        let shown = labelled(&got.to_string());
        if let Some(out) = LEFT_OUT
            .iter()
            .find(|out| out.position == row.position && out.name == row.name)
        {
            left_out += 1;
            if got == expected && status == ERROR_STATUS {
                wrong.push(format!(
                    "{at}: left out ({}) but now matches DynamoDB: move it back",
                    out.reason
                ));
            } else if got != json(out.today) || status != ERROR_STATUS {
                wrong.push(format!(
                    "{at}: left out ({})\n  answered {status} {shown}\n  where it answered {}",
                    out.reason, out.today
                ));
            }
            continue;
        }
        compared += 1;
        let other = row.other_order.map(json);
        if other.is_some() {
            two_orders += 1;
        }
        if status != ERROR_STATUS || (got != expected && Some(&got) != other.as_ref()) {
            wrong.push(format!(
                "{at}\n  expected {ERROR_STATUS} {}\n  got      {status} {shown}",
                row.eu_west_2
            ));
        }
    }
    println!(
        "{sent} rows sent: {compared} compared, {two_orders} of them holding two orders; \
         {left_out} left out"
    );
    assert!(
        wrong.is_empty(),
        "{} of {sent} rows wrong:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert_eq!(left_out, LEFT_OUT.len(), "a left-out row matches no row");
    assert_eq!((sent, compared, two_orders, left_out), COUNTS);
}

/// The two regions differ only in the order of the same two faults, and only
/// on the rows that hold us-east-1's answer.
#[test]
fn the_regions_differ_only_in_fault_order() {
    let faults = |answer: &str| {
        let message = json(answer)["message"].as_str().unwrap().to_string();
        let (head, rest) = message.split_once(": ").unwrap();
        let mut faults: Vec<String> = rest.split("; ").map(String::from).collect();
        faults.sort();
        (head.to_string(), faults)
    };
    let mut differing = 0;
    for row in ROWS {
        let Some(us_east_1) = row.us_east_1 else {
            continue;
        };
        differing += 1;
        assert_ne!(json(us_east_1), json(row.eu_west_2));
        assert_eq!(faults(us_east_1), faults(row.eu_west_2), "{}", row.name);
    }
    assert_eq!(differing, 10);
    for row in ROWS {
        if let Some(other) = row.other_order {
            assert_eq!(faults(other), faults(row.eu_west_2), "{}", row.name);
        }
    }
}

/// Rows sent, rows compared, compared rows holding two orders, rows left out.
const COUNTS: (usize, usize, usize, usize) = (216, 204, 3, 12);

/// Why the BatchWriteItem rows are left out. On 12 November 2026 both regions
/// echoed the request as JSON for a table name that breaks its constraints.
/// On 29 November 2026 eu-west-2 echoed it in its Java model's form, for a put
/// of an empty item to the name `ab`, and Dynoxide follows the later answer.
/// None of these twelve requests was sent again, so the answers below are
/// Dynoxide's own, in that form, and not captured ones. The faults listed, and
/// so the unit the name is counted in, are the same in both forms.
const JAVA_ECHO: &str = "eu-west-2 echoed the request in its Java model's form on 29 November 2026";

/// The rows left out of the comparison.
const LEFT_OUT: &[LeftOut] = &[
    LeftOut {
        position: "BatchWriteItem",
        name: "e2",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{éé=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "e200",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<e200>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "e255",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<e255>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "e256",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<e256>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "m2",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{😀😀=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "m127",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<m127>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "m128",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<m128>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "m255",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<m255>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "m256",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<m256>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "ae",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{aé=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "a2",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{ab=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
    LeftOut {
        position: "BatchWriteItem",
        name: "a256",
        reason: JAVA_ECHO,
        today: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{<a256>=[WriteRequest(putRequest=PutRequest(item={pk=AttributeValue(s=a, n=null, b=null, iNT=null, dECIMAL=null, dOUBLE=null, sS=null, nS=null, bS=null, iNTSET=null, dECIMALSET=null, dOUBLESET=null, m=null, l=null, nULL=null, bOOL=null)}, workloadProfileName=null), deleteRequest=null)]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
    },
];

/// Twelve names in eighteen positions, in the order they were sent.
const ROWS: &[Row] = &[
    Row {
        position: "CreateTable.TableName",
        name: "e2",
        operation: "CreateTable",
        body: r#"{"TableName":"éé","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "e200",
        operation: "CreateTable",
        body: r#"{"TableName":"<e200>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "e255",
        operation: "CreateTable",
        body: r#"{"TableName":"<e255>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "e256",
        operation: "CreateTable",
        body: r#"{"TableName":"<e256>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "m2",
        operation: "CreateTable",
        body: r#"{"TableName":"😀😀","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "m127",
        operation: "CreateTable",
        body: r#"{"TableName":"<m127>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "m128",
        operation: "CreateTable",
        body: r#"{"TableName":"<m128>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "m255",
        operation: "CreateTable",
        body: r#"{"TableName":"<m255>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "m256",
        operation: "CreateTable",
        body: r#"{"TableName":"<m256>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "ae",
        operation: "CreateTable",
        body: r#"{"TableName":"aé","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "a2",
        operation: "CreateTable",
        body: r#"{"TableName":"ab","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.TableName",
        name: "a256",
        operation: "CreateTable",
        body: r#"{"TableName":"<a256>","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "e2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"éé","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'éé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        ),
    },
    Row {
        position: "CreateTable.GSI",
        name: "e200",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<e200>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "e255",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<e255>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "e256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<e256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<e256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "m2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"😀😀","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '😀😀' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "m127",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<m127>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "m128",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<m128>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "m255",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<m255>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "m256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<m256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        ),
        other_order: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        ),
    },
    Row {
        position: "CreateTable.GSI",
        name: "ae",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"aé","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'aé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        ),
    },
    Row {
        position: "CreateTable.GSI",
        name: "a2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"ab","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.GSI",
        name: "a256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST","GlobalSecondaryIndexes":[{"IndexName":"<a256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'globalSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "e2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"éé","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'éé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "e200",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<e200>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "e255",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<e255>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "e256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<e256>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<e256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "m2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"😀😀","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '😀😀' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "m127",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<m127>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "m128",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<m128>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "m255",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<m255>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "m256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<m256>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "ae",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"aé","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'aé' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "a2",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"ab","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "CreateTable.LSI",
        name: "a256",
        operation: "CreateTable",
        body: r#"{"TableName":"_capture_20261111_317_nonex","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"BillingMode":"PAY_PER_REQUEST","LocalSecondaryIndexes":[{"IndexName":"<a256>","KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"g","KeyType":"RANGE"}],"Projection":{"ProjectionType":"ALL"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'localSecondaryIndexes.1.member.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "e2",
        operation: "DescribeTable",
        body: r#"{"TableName":"éé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "e200",
        operation: "DescribeTable",
        body: r#"{"TableName":"<e200>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "e255",
        operation: "DescribeTable",
        body: r#"{"TableName":"<e255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "e256",
        operation: "DescribeTable",
        body: r#"{"TableName":"<e256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "m2",
        operation: "DescribeTable",
        body: r#"{"TableName":"😀😀"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "m127",
        operation: "DescribeTable",
        body: r#"{"TableName":"<m127>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "m128",
        operation: "DescribeTable",
        body: r#"{"TableName":"<m128>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "m255",
        operation: "DescribeTable",
        body: r#"{"TableName":"<m255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "m256",
        operation: "DescribeTable",
        body: r#"{"TableName":"<m256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "ae",
        operation: "DescribeTable",
        body: r#"{"TableName":"aé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "a2",
        operation: "DescribeTable",
        body: r#"{"TableName":"ab"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTable",
        name: "a256",
        operation: "DescribeTable",
        body: r#"{"TableName":"<a256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "e2",
        operation: "DeleteTable",
        body: r#"{"TableName":"éé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "e200",
        operation: "DeleteTable",
        body: r#"{"TableName":"<e200>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "e255",
        operation: "DeleteTable",
        body: r#"{"TableName":"<e255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "e256",
        operation: "DeleteTable",
        body: r#"{"TableName":"<e256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "m2",
        operation: "DeleteTable",
        body: r#"{"TableName":"😀😀"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "m127",
        operation: "DeleteTable",
        body: r#"{"TableName":"<m127>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "m128",
        operation: "DeleteTable",
        body: r#"{"TableName":"<m128>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "m255",
        operation: "DeleteTable",
        body: r#"{"TableName":"<m255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "m256",
        operation: "DeleteTable",
        body: r#"{"TableName":"<m256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "ae",
        operation: "DeleteTable",
        body: r#"{"TableName":"aé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "a2",
        operation: "DeleteTable",
        body: r#"{"TableName":"ab"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DeleteTable",
        name: "a256",
        operation: "DeleteTable",
        body: r#"{"TableName":"<a256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "e2",
        operation: "UpdateTable",
        body: r#"{"TableName":"éé","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "e200",
        operation: "UpdateTable",
        body: r#"{"TableName":"<e200>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "e255",
        operation: "UpdateTable",
        body: r#"{"TableName":"<e255>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "e256",
        operation: "UpdateTable",
        body: r#"{"TableName":"<e256>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "m2",
        operation: "UpdateTable",
        body: r#"{"TableName":"😀😀","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "m127",
        operation: "UpdateTable",
        body: r#"{"TableName":"<m127>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "m128",
        operation: "UpdateTable",
        body: r#"{"TableName":"<m128>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "m255",
        operation: "UpdateTable",
        body: r#"{"TableName":"<m255>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "m256",
        operation: "UpdateTable",
        body: r#"{"TableName":"<m256>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "ae",
        operation: "UpdateTable",
        body: r#"{"TableName":"aé","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "a2",
        operation: "UpdateTable",
        body: r#"{"TableName":"ab","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.TableName",
        name: "a256",
        operation: "UpdateTable",
        body: r#"{"TableName":"<a256>","BillingMode":"PAY_PER_REQUEST"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "e2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"éé","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "e200",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<e200>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "e255",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<e255>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "e256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<e256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "m2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"😀😀","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '😀😀' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "m127",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<m127>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "m128",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<m128>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "m255",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<m255>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "m256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<m256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "ae",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"aé","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "a2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"ab","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Create",
        name: "a256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"g","AttributeType":"S"}],"GlobalSecondaryIndexUpdates":[{"Create":{"IndexName":"<a256>","KeySchema":[{"AttributeName":"g","KeyType":"HASH"}],"Projection":{"ProjectionType":"ALL"}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'globalSecondaryIndexUpdates.1.member.create.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "e2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"éé"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'éé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "e200",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<e200>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "e255",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<e255>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "e256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<e256>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "m2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"😀😀"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '😀😀' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "m127",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<m127>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "m128",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<m128>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "m255",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<m255>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "m256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<m256>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<m256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "ae",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"aé"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'aé' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "a2",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"ab"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTable.GSI.Delete",
        name: "a256",
        operation: "UpdateTable",
        body: r#"{"TableName":"_capture_20261111_317_none","GlobalSecondaryIndexUpdates":[{"Delete":{"IndexName":"<a256>"}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'globalSecondaryIndexUpdates.1.member.delete.indexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "e2",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"éé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "e200",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<e200>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "e255",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<e255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "e256",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<e256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "m2",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"😀😀"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value '😀😀' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: Some(
            r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '😀😀' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        ),
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "m127",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<m127>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "m128",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<m128>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "m255",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<m255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "m256",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<m256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "ae",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"aé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'exclusiveStartTableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "a2",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"ab"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "ListTables.Start",
        name: "a256",
        operation: "ListTables",
        body: r#"{"ExclusiveStartTableName":"<a256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'exclusiveStartTableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "e2",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"éé":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"éé\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "e200",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<e200>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e200>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "e255",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<e255>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e255>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "e256",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<e256>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e256>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "m2",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"😀😀":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"😀😀\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "m127",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<m127>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m127>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "m128",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<m128>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m128>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "m255",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<m255>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m255>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "m256",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<m256>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m256>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "ae",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"aé":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"aé\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "a2",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"ab":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"ab\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchGetItem",
        name: "a256",
        operation: "BatchGetItem",
        body: r#"{"RequestItems":{"<a256>":{"Keys":[{"pk":{"S":"a"}}]}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<a256>\":{\"Keys\":[{\"pk\":{\"S\":\"a\"}}]}}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "e2",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"éé":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"éé\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "e200",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<e200>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e200>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "e255",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<e255>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e255>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "e256",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<e256>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<e256>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "m2",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"😀😀":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"😀😀\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "m127",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<m127>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m127>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "m128",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<m128>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m128>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "m255",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<m255>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m255>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "m256",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<m256>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<m256>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "ae",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"aé":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"aé\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "a2",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"ab":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"ab\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "BatchWriteItem",
        name: "a256",
        operation: "BatchWriteItem",
        body: r#"{"RequestItems":{"<a256>":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '{\"<a256>\":[{\"PutRequest\":{\"Item\":{\"pk\":{\"S\":\"a\"}}}}]}' at 'requestItems' failed to satisfy constraint: Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "e2",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"éé","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'éé' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "e200",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<e200>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "e255",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<e255>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "e256",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<e256>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<e256>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "m2",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"😀😀","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '😀😀' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "m127",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<m127>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "m128",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<m128>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "m255",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<m255>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "m256",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<m256>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<m256>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "ae",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"aé","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'aé' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "a2",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"ab","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactWriteItems",
        name: "a256",
        operation: "TransactWriteItems",
        body: r#"{"TransactItems":[{"Put":{"TableName":"<a256>","Item":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'transactItems.1.member.put.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "e2",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"éé","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'éé' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "e200",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<e200>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "e255",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<e255>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "e256",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<e256>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<e256>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "m2",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"😀😀","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '😀😀' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '😀😀' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "m127",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<m127>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "m128",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<m128>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "m255",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<m255>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "m256",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<m256>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value '<m256>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "ae",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"aé","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+; Value 'aé' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "a2",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"ab","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "TransactGetItems",
        name: "a256",
        operation: "TransactGetItems",
        body: r#"{"TransactItems":[{"Get":{"TableName":"<a256>","Key":{"pk":{"S":"a"}}}}]}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'transactItems.1.member.get.tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "e2",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"éé","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "e200",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e200>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "e255",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e255>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "e256",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e256>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "m2",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"😀😀","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "m127",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m127>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "m128",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m128>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "m255",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m255>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "m256",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m256>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "ae",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"aé","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "a2",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"ab","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Query.IndexName",
        name: "a256",
        operation: "Query",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<a256>","KeyConditionExpression":"pk = :a","ExpressionAttributeValues":{":a":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "e2",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"éé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "e200",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e200>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "e255",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "e256",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<e256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "m2",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"😀😀"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "m127",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m127>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "m128",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m128>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "m255",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'indexName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "m256",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<m256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "ae",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"aé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "a2",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"ab"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "Scan.IndexName",
        name: "a256",
        operation: "Scan",
        body: r#"{"TableName":"_capture_20261111_317_none","IndexName":"<a256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "e2",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"éé","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "e200",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<e200>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "e255",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<e255>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "e256",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<e256>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "m2",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"😀😀","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "m127",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<m127>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "m128",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<m128>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "m255",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<m255>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "m256",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<m256>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "ae",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"aé","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "a2",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"ab","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "UpdateTimeToLive",
        name: "a256",
        operation: "UpdateTimeToLive",
        body: r#"{"TableName":"<a256>","TimeToLiveSpecification":{"Enabled":true,"AttributeName":"ttl"}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "e2",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"éé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'éé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "e200",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<e200>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "e255",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<e255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "e256",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<e256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<e256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "m2",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"😀😀"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "m127",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<m127>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "m128",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<m128>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "m255",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<m255>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "m256",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<m256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255; Value '<m256>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "ae",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"aé"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"2 validation errors detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3; Value 'aé' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "a2",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"ab"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "DescribeTimeToLive",
        name: "a256",
        operation: "DescribeTimeToLive",
        body: r#"{"TableName":"<a256>"}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "e2",
        operation: "PutItem",
        body: r#"{"TableName":"éé","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'éé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "e200",
        operation: "PutItem",
        body: r#"{"TableName":"<e200>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e200>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "e255",
        operation: "PutItem",
        body: r#"{"TableName":"<e255>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "e256",
        operation: "PutItem",
        body: r#"{"TableName":"<e256>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<e256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "m2",
        operation: "PutItem",
        body: r#"{"TableName":"😀😀","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '😀😀' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "m127",
        operation: "PutItem",
        body: r#"{"TableName":"<m127>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m127>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "m128",
        operation: "PutItem",
        body: r#"{"TableName":"<m128>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m128>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "m255",
        operation: "PutItem",
        body: r#"{"TableName":"<m255>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m255>' at 'tableName' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "m256",
        operation: "PutItem",
        body: r#"{"TableName":"<m256>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<m256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "ae",
        operation: "PutItem",
        body: r#"{"TableName":"aé","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'aé' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "a2",
        operation: "PutItem",
        body: r#"{"TableName":"ab","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3"}"#,
        us_east_1: None,
        other_order: None,
    },
    Row {
        position: "PutItem (control)",
        name: "a256",
        operation: "PutItem",
        body: r#"{"TableName":"<a256>","Item":{"pk":{"S":"a"}}}"#,
        eu_west_2: r#"{"__type":"com.amazon.coral.validate#ValidationException","message":"1 validation error detected: Value '<a256>' at 'tableName' failed to satisfy constraint: Member must have length less than or equal to 255"}"#,
        us_east_1: None,
        other_order: None,
    },
];
