use dynoxide::Database;
use dynoxide::DynoxideError;
use dynoxide::actions::create_table::CreateTableRequest;
use dynoxide::actions::execute_statement::ExecuteStatementRequest;
use dynoxide::actions::execute_transaction::{ExecuteTransactionRequest, ParameterizedStatement};
use dynoxide::types::{
    AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
};

fn create_test_table(db: &Database, table_name: &str) {
    let request = CreateTableRequest {
        table_name: table_name.to_string(),
        billing_mode: Some("PAY_PER_REQUEST".to_string()),
        key_schema: vec![KeySchemaElement {
            attribute_name: "pk".to_string(),
            key_type: KeyType::HASH,
        }],
        attribute_definitions: vec![AttributeDefinition {
            attribute_name: "pk".to_string(),
            attribute_type: ScalarAttributeType::S,
        }],
        ..Default::default()
    };
    db.create_table(request).unwrap();
}

fn select_all(
    db: &Database,
    table_name: &str,
) -> Vec<std::collections::HashMap<String, AttributeValue>> {
    let resp = db
        .execute_statement(ExecuteStatementRequest {
            statement: format!("SELECT * FROM \"{}\"", table_name),
            parameters: None,
            ..Default::default()
        })
        .unwrap();
    resp.items.unwrap_or_default()
}

// -----------------------------------------------------------------------
// Multiple INSERTs in a transaction all succeed
// -----------------------------------------------------------------------

#[test]
fn test_multiple_inserts_all_succeed() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2', 'name': 'Bob'}".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u3', 'name': 'Charlie'}"
                    .to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let resp = db.execute_transaction(request).unwrap();
    // A transaction of writes answers with an empty Responses list (captured
    // eu-west-2, us-east-1, eu-west-1 and us-west-2, 2026-10-09).
    assert_eq!(resp.responses.map(|r| r.len()), Some(0));

    // Verify all items exist
    let items = select_all(&db, "Users");
    assert_eq!(items.len(), 3);
}

// -----------------------------------------------------------------------
// INSERT with duplicate key causes transaction rollback
// -----------------------------------------------------------------------

#[test]
fn test_insert_failure_rolls_back_entire_transaction() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    // Try to insert items where one targets a non-existent table, causing failure
    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                // This fails because the table does not exist
                statement: "INSERT INTO \"NonExistent\" VALUE {'pk': 'u2', 'name': 'Bob'}"
                    .to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u3', 'name': 'Charlie'}"
                    .to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let result = db.execute_transaction(request);
    assert!(result.is_err());

    let err = result.unwrap_err();
    let err_str = err.to_string();
    assert!(
        err_str.contains("Transaction cancelled"),
        "Expected TransactionCanceledException, got: {}",
        err_str
    );

    // Verify that u1 and u3 were NOT inserted (rollback happened)
    let items = select_all(&db, "Users");
    assert_eq!(
        items.len(),
        0,
        "No items should exist: entire transaction rolled back"
    );
}

// -----------------------------------------------------------------------
// Mix of SELECT and INSERT works (SELECT returns items)
// -----------------------------------------------------------------------

#[test]
fn test_mixed_select_and_insert() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    // Pre-insert an item to SELECT
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    // Captured against real DynamoDB: a transaction is all-read or all-write,
    // and a mixed set is rejected before any statement runs.
    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "SELECT * FROM \"Users\" WHERE pk = 'u1'".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2', 'name': 'Bob'}".to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let err = db
        .execute_transaction(request)
        .expect_err("a mixed read/write transaction is rejected");
    assert!(
        err.to_string()
            .contains("does not support both read and write operations in the same request"),
        "unexpected error: {err}"
    );

    // Nothing ran, so the INSERT left nothing behind.
    let items = select_all(&db, "Users");
    assert!(
        !items.iter().any(|i| match i.get("pk") {
            Some(AttributeValue::S(s)) => s == "u2",
            _ => false,
        }),
        "a rejected transaction must not write"
    );
}

// -----------------------------------------------------------------------
// Two statements against one item are rejected, matching TransactWriteItems.
// -----------------------------------------------------------------------

#[test]
fn test_duplicate_target_rejected() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'dup', 'name': 'One'}".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "UPDATE \"Users\" SET name = 'Two' WHERE pk = 'dup'".to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let err = db
        .execute_transaction(request)
        .expect_err("two statements against one item are rejected");
    assert!(
        err.to_string()
            .contains("Transaction request cannot include multiple operations on one item"),
        "unexpected error: {err}"
    );
}

// -----------------------------------------------------------------------
// More than 100 statements returns ValidationException
// -----------------------------------------------------------------------

#[test]
fn test_over_100_statements_rejected() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let statements: Vec<ParameterizedStatement> = (0..101)
        .map(|i| ParameterizedStatement {
            statement: format!(
                "INSERT INTO \"Users\" VALUE {{'pk': 'u{}', 'name': 'User{}'}}",
                i, i
            ),
            parameters: None,
            ..Default::default()
        })
        .collect();

    let request = ExecuteTransactionRequest {
        transact_statements: statements,
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let result = db.execute_transaction(request);
    assert!(result.is_err());
    let err_str = result.unwrap_err().to_string();
    assert!(
        err_str.contains("less than or equal to 100"),
        "Expected validation error about 100 limit, got: {}",
        err_str
    );
}

// -----------------------------------------------------------------------
// Empty transaction returns ValidationException
// -----------------------------------------------------------------------

#[test]
fn test_empty_transaction_rejected() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let request = ExecuteTransactionRequest {
        transact_statements: vec![],
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let result = db.execute_transaction(request);
    assert!(result.is_err());
    let err_str = result.unwrap_err().to_string();
    assert!(
        err_str.contains("greater than or equal to 1"),
        "Expected validation error about minimum 1, got: {}",
        err_str
    );
}

// -----------------------------------------------------------------------
// Syntax error in statement is caught before execution
// -----------------------------------------------------------------------

#[test]
fn test_syntax_error_rejected_before_execution() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INVALID STATEMENT HERE".to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        client_request_token: None,
        return_consumed_capacity: None,
    };

    let result = db.execute_transaction(request);
    assert!(result.is_err());

    // The first INSERT should not have been executed because parsing
    // happens before execution begins
    let items = select_all(&db, "Users");
    assert_eq!(
        items.len(),
        0,
        "No items should be inserted when parsing fails"
    );
}

// -----------------------------------------------------------------------
// UPDATE within a transaction
// -----------------------------------------------------------------------

#[test]
fn test_update_within_transaction() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    // Pre-insert an item
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "UPDATE \"Users\" SET name = 'Alice Updated' WHERE pk = 'u1'"
                    .to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2', 'name': 'Bob'}".to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    db.execute_transaction(request).unwrap();

    let items = select_all(&db, "Users");
    assert_eq!(items.len(), 2);

    // Verify update took effect
    let u1 = items.iter().find(|i| match i.get("pk") {
        Some(AttributeValue::S(s)) => s == "u1",
        _ => false,
    });
    assert!(u1.is_some());
    match u1.unwrap().get("name") {
        Some(AttributeValue::S(s)) => assert_eq!(s, "Alice Updated"),
        other => panic!("Expected updated name, got {:?}", other),
    }
}

// -----------------------------------------------------------------------
// DELETE within a transaction
// -----------------------------------------------------------------------

#[test]
fn test_delete_within_transaction() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    // Pre-insert items
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2', 'name': 'Bob'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "DELETE FROM \"Users\" WHERE pk = 'u1'".to_string(),
                parameters: None,
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u3', 'name': 'Charlie'}"
                    .to_string(),
                parameters: None,
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    db.execute_transaction(request).unwrap();

    let items = select_all(&db, "Users");
    assert_eq!(items.len(), 2); // u2 + u3, u1 deleted
    let pks: Vec<String> = items
        .iter()
        .filter_map(|i| match i.get("pk") {
            Some(AttributeValue::S(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert!(pks.contains(&"u2".to_string()));
    assert!(pks.contains(&"u3".to_string()));
    assert!(!pks.contains(&"u1".to_string()));
}

// -----------------------------------------------------------------------
// Parameterised statements with ? placeholders in WHERE clauses
// -----------------------------------------------------------------------

#[test]
fn test_parameterised_statements() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    // Pre-insert items
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2', 'name': 'Bob'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    // Parameterised WHERE clauses in a transaction, updating both items. An
    // all-write set, since a transaction mixing reads and writes is rejected
    // (see test_mixed_select_and_insert).
    let request = ExecuteTransactionRequest {
        transact_statements: vec![
            ParameterizedStatement {
                statement: "UPDATE \"Users\" SET name = 'Alice V2' WHERE pk = ?".to_string(),
                parameters: Some(vec![AttributeValue::S("u1".to_string())]),
                ..Default::default()
            },
            ParameterizedStatement {
                statement: "UPDATE \"Users\" SET name = 'Bob V2' WHERE pk = ?".to_string(),
                parameters: Some(vec![AttributeValue::S("u2".to_string())]),
                ..Default::default()
            },
        ],
        ..Default::default()
    };

    let resp = db.execute_transaction(request).unwrap();
    // A transaction of writes answers with an empty Responses list (captured
    // eu-west-2, us-east-1, eu-west-1 and us-west-2, 2026-10-09).
    assert_eq!(resp.responses.map(|r| r.len()), Some(0));

    // Both parameters resolved to the item they named.
    let items = select_all(&db, "Users");
    let name_of = |pk: &str| {
        items
            .iter()
            .find(|i| matches!(i.get("pk"), Some(AttributeValue::S(s)) if s == pk))
            .and_then(|i| i.get("name"))
            .cloned()
    };
    assert_eq!(
        name_of("u1"),
        Some(AttributeValue::S("Alice V2".to_string()))
    );
    assert_eq!(name_of("u2"), Some(AttributeValue::S("Bob V2".to_string())));
}

// -----------------------------------------------------------------------
// An empty-string key inside ExecuteTransaction keeps the "ValidationError"
// cancellation reason - it must not regress to "InternalError".
// -----------------------------------------------------------------------

#[test]
fn test_empty_string_key_insert_keeps_validation_error_reason() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let request = ExecuteTransactionRequest {
        transact_statements: vec![ParameterizedStatement {
            statement: "INSERT INTO \"Users\" VALUE {'pk': ''}".to_string(),
            parameters: None,
            ..Default::default()
        }],
        ..Default::default()
    };

    let err = db.execute_transaction(request).unwrap_err();
    match err {
        DynoxideError::TransactionCanceledException(_, reasons) => {
            assert_eq!(
                reasons[0].code, "ValidationError",
                "empty-string key must keep the ValidationError reason, not InternalError: {:?}",
                reasons[0]
            );
        }
        other => panic!("expected TransactionCanceledException, got {other:?}"),
    }
}

// -----------------------------------------------------------------------
// ClientRequestToken idempotency and transactional capacity
// -----------------------------------------------------------------------

fn seed_counter(db: &Database, table: &str, pk: &str) {
    db.execute_statement(ExecuteStatementRequest {
        statement: format!("INSERT INTO \"{table}\" VALUE {{'pk': '{pk}', 'n': 0}}"),
        parameters: None,
        ..Default::default()
    })
    .unwrap();
}

fn counter_value(db: &Database, table: &str, pk: &str) -> i64 {
    let resp = db
        .execute_statement(ExecuteStatementRequest {
            statement: format!("SELECT * FROM \"{table}\" WHERE pk = '{pk}'"),
            parameters: None,
            ..Default::default()
        })
        .unwrap();
    let items = resp.items.unwrap_or_default();
    let item = items.first().expect("counter row must exist");
    match item.get("n") {
        Some(AttributeValue::N(n)) => n.parse().expect("n must be numeric"),
        other => panic!("expected numeric n, got {other:?}"),
    }
}

fn increment_counter(pk: &str) -> Vec<ParameterizedStatement> {
    vec![ParameterizedStatement {
        statement: format!("UPDATE \"Counters\" SET n = n + 1 WHERE pk = '{pk}'"),
        parameters: None,
        ..Default::default()
    }]
}

fn stmt(statement: &str) -> ParameterizedStatement {
    ParameterizedStatement {
        statement: statement.to_string(),
        parameters: None,
        ..Default::default()
    }
}

/// A same-token replay returns the stored result without re-applying the
/// statements: the counter moves exactly once. The first call reports
/// transactional WRITE capacity, the in-window replay transactional READ.
#[test]
fn test_execute_transaction_same_token_replays_without_reapplying() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");

    let make_request = || ExecuteTransactionRequest {
        transact_statements: increment_counter("c1"),
        client_request_token: Some("counter-token".to_string()),
        return_consumed_capacity: Some("INDEXES".to_string()),
    };

    let first = db.execute_transaction(make_request()).unwrap();
    let first_cap = &first.consumed_capacity.unwrap()[0];
    assert_eq!(first_cap.capacity_units, 2.0);
    assert_eq!(first_cap.write_capacity_units, Some(2.0));
    assert_eq!(first_cap.read_capacity_units, None);

    let replay = db.execute_transaction(make_request()).unwrap();
    let replay_cap = &replay.consumed_capacity.unwrap()[0];
    assert_eq!(replay_cap.capacity_units, 2.0);
    assert_eq!(replay_cap.read_capacity_units, Some(2.0));
    assert_eq!(replay_cap.write_capacity_units, None);

    assert_eq!(
        counter_value(&db, "Counters", "c1"),
        1,
        "the replay must not re-apply the statement"
    );
}

const TOKEN_MISMATCH: &str = "Specified idempotent token was used with different request parameters within the idempotency window";

fn assert_token_mismatch<T: std::fmt::Debug>(result: Result<T, DynoxideError>, case: &str) {
    match result {
        Err(DynoxideError::IdempotentParameterMismatchException(message)) => {
            assert_eq!(message, TOKEN_MISMATCH, "{case}")
        }
        other => panic!("{case}: expected IdempotentParameterMismatchException, got {other:?}"),
    }
}

/// A same-token call whose ReturnConsumedCapacity changes is a mismatch, and
/// the first request sent again still replays, in the shape it asked for. Left
/// out and NONE are the same request. Captured in eu-west-2 and us-west-2,
/// 2026-11-30, for each of these ordered pairs.
#[test]
fn test_execute_transaction_replay_with_a_changed_capacity_mode_is_a_mismatch() {
    const REFUSED: &[(Option<&str>, Option<&str>)] = &[
        (Some("INDEXES"), Some("TOTAL")),
        (Some("INDEXES"), Some("NONE")),
        (Some("INDEXES"), None),
        (Some("TOTAL"), Some("INDEXES")),
        (Some("TOTAL"), Some("NONE")),
        (Some("TOTAL"), None),
        (Some("NONE"), Some("INDEXES")),
        (Some("NONE"), Some("TOTAL")),
        (None, Some("INDEXES")),
        (None, Some("TOTAL")),
    ];
    const REPLAYED: &[(Option<&str>, Option<&str>)] = &[(Some("NONE"), None), (None, Some("NONE"))];

    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    let call = |pk: &str, token: &str, mode: Option<&str>| {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: increment_counter(pk),
            client_request_token: Some(token.to_string()),
            return_consumed_capacity: mode.map(str::to_string),
        })
    };
    for (n, (from, to)) in REFUSED.iter().chain(REPLAYED).enumerate() {
        let (pk, token, case) = (
            format!("c{n}"),
            format!("mode-{n}"),
            format!("{from:?} then {to:?}"),
        );
        seed_counter(&db, "Counters", &pk);
        call(&pk, &token, *from).unwrap();
        if n < REFUSED.len() {
            assert_token_mismatch(call(&pk, &token, *to), &case);
            let again = call(&pk, &token, *from).unwrap();
            if let Some(entry) = again.consumed_capacity.as_ref().map(|c| &c[0]) {
                assert_eq!(entry.read_capacity_units, Some(2.0), "{case}");
                assert_eq!(entry.write_capacity_units, None, "{case}");
                assert_eq!(entry.table.is_some(), *from == Some("INDEXES"), "{case}");
            } else {
                assert!(matches!(from, Some("NONE") | None), "{case}");
            }
        } else {
            let replay = call(&pk, &token, *to).unwrap();
            assert!(replay.consumed_capacity.is_none(), "{case}");
        }
        assert_eq!(counter_value(&db, "Counters", &pk), 1, "{case}");
    }
}

/// A number among a statement's parameters, or written in the statement, is
/// matched by its value: `1`, `1.0`, `1e0` and `1.00` are one number and `2`
/// is another. Captured in eu-west-2 and us-west-2, 2026-11-30.
#[test]
fn test_execute_transaction_token_matches_a_number_by_value() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    let parameter = |pk: &str, amount: &str| ParameterizedStatement {
        parameters: Some(vec![
            AttributeValue::N(amount.to_string()),
            AttributeValue::S(pk.to_string()),
        ]),
        ..stmt("UPDATE \"Counters\" SET n = n + ? WHERE pk = ?")
    };
    let literal = |pk: &str, amount: &str| {
        stmt(&format!(
            "UPDATE \"Counters\" SET n = n + {amount} WHERE pk = '{pk}'"
        ))
    };
    let call = |token: &str, statement: ParameterizedStatement| {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![statement],
            client_request_token: Some(token.to_string()),
            return_consumed_capacity: None,
        })
    };
    type Build = fn(&str, &str) -> ParameterizedStatement;
    let forms: [(&str, Build); 2] = [("parameter", parameter), ("literal", literal)];
    for (form, build) in forms {
        for (first, second) in [("1", "1.0"), ("1.0", "1"), ("1", "1e0"), ("1", "1.00")] {
            let pk = format!("{form}-{first}-{second}");
            seed_counter(&db, "Counters", &pk);
            call(&pk, build(&pk, first)).unwrap();
            call(&pk, build(&pk, second)).unwrap_or_else(|e| panic!("{pk}: {e:?}"));
            assert_eq!(counter_value(&db, "Counters", &pk), 1, "{pk}");
        }
        let pk = format!("{form}-changed");
        seed_counter(&db, "Counters", &pk);
        call(&pk, build(&pk, "1")).unwrap();
        assert_token_mismatch(call(&pk, build(&pk, "2")), &pk);
        assert_eq!(counter_value(&db, "Counters", &pk), 1, "{pk}");
    }
}

/// A statement that differs only in spacing or a keyword's case is the same
/// request (captured in eu-west-2 and us-west-2, 2026-11-30). A name is not a
/// keyword: `N` is another attribute from `n`, so a statement naming it is
/// another request, which is not captured.
#[test]
fn test_execute_transaction_token_ignores_spacing_and_keyword_case_but_not_a_names_case() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");
    let call = |statement: &str| {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![stmt(statement)],
            client_request_token: Some("respelt".to_string()),
            return_consumed_capacity: None,
        })
    };
    call("UPDATE \"Counters\" SET n = n + 1 WHERE pk = 'c1'").unwrap();
    call("UPDATE \"Counters\"  SET n = n + 1 WHERE pk = 'c1'").unwrap();
    call("update \"Counters\" set n = n + 1 where pk = 'c1'").unwrap();
    call("UPDATE \"Counters\"\n  SET n=n+1\n  WHERE pk='c1'").unwrap();
    assert_eq!(counter_value(&db, "Counters", "c1"), 1);
    assert_token_mismatch(
        call("UPDATE \"Counters\" SET N = N + 1 WHERE pk = 'c1'"),
        "a name in another case",
    );
    assert_token_mismatch(
        call("UPDATE \"Counters\" SET n = n + 1 WHERE pk = 'C1'"),
        "a string in another case",
    );
    assert_eq!(counter_value(&db, "Counters", "c1"), 1);
}

/// An all-SELECT transaction is a read set: the first call reports transactional
/// READ capacity, not write. A read set must not be mislabelled as a write.
#[test]
fn test_execute_transaction_read_set_reports_read_capacity() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1', 'name': 'Alice'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    let resp = db
        .execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![ParameterizedStatement {
                statement: "SELECT * FROM \"Users\" WHERE pk = 'u1'".to_string(),
                parameters: None,
                ..Default::default()
            }],
            client_request_token: None,
            return_consumed_capacity: Some("INDEXES".to_string()),
        })
        .unwrap();
    let entry = &resp.consumed_capacity.unwrap()[0];
    assert_eq!(entry.capacity_units, 2.0);
    assert_eq!(entry.read_capacity_units, Some(2.0));
    assert_eq!(entry.write_capacity_units, None);
    assert!(
        entry.table.is_some(),
        "INDEXES mode carries a Table breakdown"
    );
}

/// A transactional write reports write capacity under TOTAL too (top-level
/// WriteCapacityUnits, no ReadCapacityUnits, no Table breakdown).
#[test]
fn test_execute_transaction_write_set_total_mode() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let resp = db
        .execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1'}".to_string(),
                parameters: None,
                ..Default::default()
            }],
            client_request_token: None,
            return_consumed_capacity: Some("TOTAL".to_string()),
        })
        .unwrap();
    let entry = &resp.consumed_capacity.unwrap()[0];
    assert_eq!(entry.capacity_units, 2.0);
    assert_eq!(entry.write_capacity_units, Some(2.0));
    assert_eq!(entry.read_capacity_units, None);
    assert!(
        entry.table.is_none(),
        "TOTAL mode carries no Table breakdown"
    );
}

/// A same-token call with different statements is a parameter mismatch.
#[test]
fn test_execute_transaction_same_token_different_statements_mismatch() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![ParameterizedStatement {
            statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1'}".to_string(),
            parameters: None,
            ..Default::default()
        }],
        client_request_token: Some("mismatch-token".to_string()),
        return_consumed_capacity: None,
    })
    .unwrap();

    let err = db
        .execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![ParameterizedStatement {
                statement: "INSERT INTO \"Users\" VALUE {'pk': 'u2'}".to_string(),
                parameters: None,
                ..Default::default()
            }],
            client_request_token: Some("mismatch-token".to_string()),
            return_consumed_capacity: None,
        })
        .unwrap_err();
    match err {
        DynoxideError::IdempotentParameterMismatchException(message) => assert_eq!(
            message,
            "Specified idempotent token was used with different request parameters within the idempotency window"
        ),
        other => panic!("expected IdempotentParameterMismatchException, got: {other:?}"),
    }
}

/// A statement written out through serde and read back keeps a mode that was
/// left out as left out, and one that was sent as sent. Only the token match
/// counts a left-out mode as `NONE`.
#[test]
fn a_statement_keeps_its_mode_through_serde() {
    let left_out = stmt("UPDATE \"Counters\" SET n = n + 1 WHERE pk = 'c1'");
    let sent = ParameterizedStatement {
        return_values_on_condition_check_failure: Some("ALL_OLD".to_string()),
        ..left_out.clone()
    };
    for (statement, expected) in [(left_out, None), (sent, Some("ALL_OLD"))] {
        let read_back: ParameterizedStatement =
            serde_json::from_value(serde_json::to_value(&statement).unwrap()).unwrap();
        assert_eq!(read_back.statement, statement.statement);
        assert!(read_back.parameters.is_none());
        assert_eq!(
            read_back
                .return_values_on_condition_check_failure
                .as_deref(),
            expected
        );
    }
}

/// Under one token, a statement whose mode is left out matches the same
/// statement sending `NONE`, both ways round, and mismatches one sending
/// `ALL_OLD`.
#[test]
fn a_left_out_mode_counts_as_none_in_the_token_match() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");
    let call = |token: &str, mode: Option<&str>| {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![ParameterizedStatement {
                return_values_on_condition_check_failure: mode.map(str::to_string),
                ..stmt("UPDATE \"Counters\" SET n = n + 1 WHERE pk = 'c1'")
            }],
            client_request_token: Some(token.to_string()),
            return_consumed_capacity: None,
        })
    };

    call("left-out-first", None).unwrap();
    call("left-out-first", Some("NONE")).unwrap();
    assert_eq!(counter_value(&db, "Counters", "c1"), 1, "NONE replays");
    call("none-first", Some("NONE")).unwrap();
    call("none-first", None).unwrap();
    assert_eq!(counter_value(&db, "Counters", "c1"), 2, "left out replays");

    let err = call("left-out-first", Some("ALL_OLD")).unwrap_err();
    match err {
        DynoxideError::IdempotentParameterMismatchException(message) => assert_eq!(
            message,
            "Specified idempotent token was used with different request parameters within the idempotency window"
        ),
        other => panic!("expected IdempotentParameterMismatchException, got: {other:?}"),
    }
    assert_eq!(counter_value(&db, "Counters", "c1"), 2);
}

/// Not captured, and as it was before: a number set among a statement's
/// parameters is matched as it is written, so a member respelt under one
/// token is a mismatch here, where TransactWriteItems replays a respelt
/// member of a number set in an item.
#[test]
fn a_respelt_number_set_parameter_is_a_mismatch_in_the_token_match() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");
    let call = |members: [&str; 2]| {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![ParameterizedStatement {
                parameters: Some(vec![AttributeValue::NS(
                    members.iter().map(|m| m.to_string()).collect(),
                )]),
                ..stmt("UPDATE \"Counters\" SET s = ? WHERE pk = 'c1'")
            }],
            client_request_token: Some("respelt-set".to_string()),
            return_consumed_capacity: None,
        })
    };
    call(["1", "2"]).unwrap();
    call(["1", "2"]).unwrap();
    assert!(matches!(
        call(["1.0", "2"]),
        Err(DynoxideError::IdempotentParameterMismatchException(_))
    ));
}

/// A tokenless transaction is never cached: repeated calls re-execute.
#[test]
fn test_execute_transaction_tokenless_reexecutes() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");

    let run = || {
        db.execute_transaction(ExecuteTransactionRequest {
            transact_statements: increment_counter("c1"),
            client_request_token: None,
            return_consumed_capacity: None,
        })
        .unwrap();
    };
    run();
    run();
    assert_eq!(
        counter_value(&db, "Counters", "c1"),
        2,
        "tokenless calls re-execute each time"
    );
}

/// Concurrency: N threads racing the same token apply the statements exactly
/// once. The hold-lock-across-execute guard serialises them: one executes, the
/// rest replay, so the counter moves once and every call returns Ok.
#[test]
fn test_execute_transaction_concurrent_same_token_executes_once() {
    use std::sync::{Arc, Barrier};

    let db = Database::memory().unwrap();
    create_test_table(&db, "Counters");
    seed_counter(&db, "Counters", "c1");

    const N: usize = 16;
    let barrier = Arc::new(Barrier::new(N));
    let handles: Vec<_> = (0..N)
        .map(|_| {
            let db = db.clone();
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                db.execute_transaction(ExecuteTransactionRequest {
                    transact_statements: increment_counter("c1"),
                    client_request_token: Some("race-token".to_string()),
                    return_consumed_capacity: None,
                })
                .is_ok()
            })
        })
        .collect();

    let oks = handles
        .into_iter()
        .map(|h| h.join().unwrap())
        .filter(|&ok| ok)
        .count();
    assert_eq!(
        oks, N,
        "all {N} same-token calls should return Ok (one executes, the rest replay); got {oks}"
    );
    assert_eq!(
        counter_value(&db, "Counters", "c1"),
        1,
        "the increment must apply exactly once"
    );
}

/// A ClientRequestToken longer than 36 characters is rejected up front with a
/// ValidationException, matching DynamoDB and the TransactWriteItems path.
#[test]
fn test_execute_transaction_rejects_overlong_token() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");

    let err = db
        .execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![stmt("INSERT INTO \"Users\" VALUE {'pk': 'u1'}")],
            client_request_token: Some("x".repeat(37)),
            return_consumed_capacity: None,
        })
        .unwrap_err();
    assert!(
        matches!(err, DynoxideError::ValidationException(_)),
        "expected ValidationException, got: {err:?}"
    );
    let msg = err.to_string();
    assert!(msg.contains("clientRequestToken"), "message was: {msg}");
    assert!(msg.contains("36"), "message was: {msg}");
}

/// A first call that cancels is not cached: a same-token retry with different
/// (valid) statements re-executes rather than replaying a phantom success or
/// raising IdempotentParameterMismatchException.
#[test]
fn test_execute_transaction_failed_call_not_cached() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "Users");
    // Seed u1 so the first transaction's INSERT collides and cancels.
    db.execute_statement(ExecuteStatementRequest {
        statement: "INSERT INTO \"Users\" VALUE {'pk': 'u1'}".to_string(),
        parameters: None,
        ..Default::default()
    })
    .unwrap();

    // First call under the token fails (duplicate key) and must not be cached.
    let first = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![stmt("INSERT INTO \"Users\" VALUE {'pk': 'u1'}")],
        client_request_token: Some("retry-token".to_string()),
        return_consumed_capacity: None,
    });
    assert!(first.is_err(), "duplicate-key insert should cancel");

    // Same token, different valid statements: re-executes (not a mismatch, not
    // a replay), proving the failed first call left no cache entry.
    let second = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![stmt("INSERT INTO \"Users\" VALUE {'pk': 'u2'}")],
        client_request_token: Some("retry-token".to_string()),
        return_consumed_capacity: None,
    });
    assert!(
        second.is_ok(),
        "failed first call must not be cached, so the retry executes: {second:?}"
    );
    let pks: Vec<String> = select_all(&db, "Users")
        .iter()
        .filter_map(|i| match i.get("pk") {
            Some(AttributeValue::S(s)) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert!(
        pks.contains(&"u2".to_string()),
        "the retry must have applied"
    );
}

/// Capacity aggregates per target table: a transaction touching two tables
/// under INDEXES reports one entry per table, each transactional write 2 units
/// with a Table breakdown.
#[test]
fn test_execute_transaction_multi_table_capacity() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "TableA");
    create_test_table(&db, "TableB");

    let resp = db
        .execute_transaction(ExecuteTransactionRequest {
            transact_statements: vec![
                stmt("INSERT INTO \"TableA\" VALUE {'pk': 'a'}"),
                stmt("INSERT INTO \"TableB\" VALUE {'pk': 'b'}"),
            ],
            client_request_token: None,
            return_consumed_capacity: Some("INDEXES".to_string()),
        })
        .unwrap();
    let caps = resp.consumed_capacity.unwrap();
    assert_eq!(caps.len(), 2, "one ConsumedCapacity entry per table");
    for entry in &caps {
        assert_eq!(entry.capacity_units, 2.0);
        assert_eq!(entry.write_capacity_units, Some(2.0));
        assert_eq!(entry.read_capacity_units, None);
        assert!(entry.table.is_some(), "INDEXES carries a Table breakdown");
    }
    let mut tables: Vec<&str> = caps.iter().map(|c| c.table_name.as_str()).collect();
    tables.sort_unstable();
    assert_eq!(tables, vec!["TableA", "TableB"]);
}

#[test]
fn an_index_qualified_select_is_rejected_inside_a_transaction() {
    // R14, captured eu-west-2 2026-08-15. AWS rejects an index read inside a
    // transaction up front rather than serving it, so there is no arm for it to
    // be charged to. A plain ValidationException, not a cancellation, like the
    // RETURNING rejection beside it.
    let db = dynoxide::Database::memory().unwrap();
    db.create_table(
        serde_json::from_value(serde_json::json!({
            "TableName": "tx_idx",
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "gsiPk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi-all",
                "KeySchema": [{"AttributeName": "gsiPk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }]
        }))
        .unwrap(),
    )
    .unwrap();

    let msg = db
        .execute_transaction(
            serde_json::from_value(serde_json::json!({
                "TransactStatements": [
                    {"Statement": "SELECT * FROM \"tx_idx\".\"gsi-all\" WHERE gsiPk='x'"}
                ]
            }))
            .unwrap(),
        )
        .expect_err("an index read inside a transaction is rejected")
        .to_string();
    assert!(
        msg.contains(
            "Validation failed in TransactStatements[0]: \
             Reads on indices are not supported within transactions."
        ),
        "got {msg}"
    );
}

// -----------------------------------------------------------------------
// An UPDATE's item is the one its top-level key equalities name
// -----------------------------------------------------------------------

/// `(pk = 'b' OR x = 1) AND pk = 'a'` writes item a: the OR group is a
/// condition on it, not a second key. So the duplicate-item check has to see
/// item a too: alongside another statement on a the transaction is refused,
/// and alongside one on b it runs (and is cancelled by the unmet condition on
/// a). Captured eu-west-2 and us-east-1, 2026-10-10, with items a (x = 0) and
/// b (x = 1).
#[test]
fn test_duplicate_check_takes_the_key_an_update_writes() {
    let db = Database::memory().unwrap();
    create_test_table(&db, "OrGroup");
    let seed = |db: &Database| {
        for item in [
            "{'pk': 'a', 's': 'abc', 'x': 0}",
            "{'pk': 'b', 's': 'bcd', 'x': 1}",
        ] {
            db.execute_statement(ExecuteStatementRequest {
                statement: format!("INSERT INTO \"OrGroup\" VALUE {item}"),
                ..Default::default()
            })
            .unwrap_or_else(|e| panic!("seeding {item}: {e}"));
        }
    };
    seed(&db);
    let or_group = "UPDATE \"OrGroup\" SET w = 1 WHERE (pk = 'b' OR x = 1) AND pk = 'a'";
    let cancellation_codes = |result: Result<_, DynoxideError>| match result {
        Err(DynoxideError::TransactionCanceledException(_, reasons)) => reasons
            .iter()
            .map(|r: &dynoxide::errors::CancellationReason| r.code.clone())
            .collect::<Vec<_>>(),
        other => panic!("expected TransactionCanceledException, got {other:?}"),
    };

    let alone = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![stmt(or_group)],
        ..Default::default()
    });
    assert_eq!(cancellation_codes(alone), ["ConditionalCheckFailed"]);

    let on_a = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![
            stmt(or_group),
            stmt("UPDATE \"OrGroup\" SET v = 2 WHERE pk = 'a'"),
        ],
        ..Default::default()
    });
    match on_a {
        Err(DynoxideError::ValidationException(m)) => assert_eq!(
            m,
            "Transaction request cannot include multiple operations on one item"
        ),
        other => panic!("expected the duplicate-item refusal, got {other:?}"),
    }

    let on_b = db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: vec![
            stmt(or_group),
            stmt("UPDATE \"OrGroup\" SET v = 2 WHERE pk = 'b'"),
        ],
        ..Default::default()
    });
    assert_eq!(cancellation_codes(on_b), ["ConditionalCheckFailed", "None"]);
}

// -----------------------------------------------------------------------
// A cancelled transaction leaves indexes, streams and sizes as they were
// -----------------------------------------------------------------------

fn from_json<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> T {
    serde_json::from_value(value).unwrap()
}

/// Everything a write to `Indexed` could reach, read back: the items, each
/// index's rows, the stream's records, the table's counts and sizes, and the
/// capacity a read of each is charged.
fn indexed_state(db: &Database) -> serde_json::Value {
    use serde_json::json;
    let scan = db
        .scan(from_json(json!({
            "TableName": "Indexed",
            "ConsistentRead": true,
            "ReturnConsumedCapacity": "TOTAL"
        })))
        .unwrap();
    let mut items: Vec<serde_json::Value> = scan
        .items
        .unwrap_or_default()
        .iter()
        .map(|item| serde_json::to_value(item).unwrap())
        .collect();
    items.sort_by_key(|item| item.to_string());
    let by_g: Vec<serde_json::Value> = ["g1", "g2", "g3"]
        .into_iter()
        .map(|g| {
            let page = db
                .query(from_json(json!({
                    "TableName": "Indexed",
                    "IndexName": "byG",
                    "KeyConditionExpression": "g = :g",
                    "ExpressionAttributeValues": {":g": {"S": g}},
                    "ReturnConsumedCapacity": "INDEXES"
                })))
                .unwrap();
            json!([page.items, page.consumed_capacity])
        })
        .collect();
    let by_l: Vec<serde_json::Value> = ["p", "q"]
        .into_iter()
        .map(|pk| {
            let page = db
                .query(from_json(json!({
                    "TableName": "Indexed",
                    "IndexName": "byL",
                    "KeyConditionExpression": "pk = :pk",
                    "ExpressionAttributeValues": {":pk": {"S": pk}},
                    "ConsistentRead": true,
                    "ReturnConsumedCapacity": "INDEXES"
                })))
                .unwrap();
            json!([page.items, page.consumed_capacity])
        })
        .collect();
    let stream_arn = db
        .list_streams(from_json(json!({"TableName": "Indexed"})))
        .unwrap()
        .streams[0]
        .stream_arn
        .clone();
    let shard_id = db
        .describe_stream(from_json(json!({"StreamArn": stream_arn})))
        .unwrap()
        .stream_description
        .shards[0]
        .shard_id
        .clone();
    let iterator = db
        .get_shard_iterator(from_json(json!({
            "StreamArn": stream_arn,
            "ShardId": shard_id,
            "ShardIteratorType": "TRIM_HORIZON"
        })))
        .unwrap()
        .shard_iterator
        .unwrap();
    let records = db
        .get_records(from_json(json!({"ShardIterator": iterator})))
        .unwrap()
        .records;
    let table = serde_json::to_value(
        db.describe_table(from_json(json!({"TableName": "Indexed"})))
            .unwrap()
            .table,
    )
    .unwrap();
    json!({
        "items": items,
        "scan_capacity": scan.consumed_capacity,
        "by_g": by_g,
        "by_l": by_l,
        "records": serde_json::to_value(records).unwrap(),
        "item_count": table["ItemCount"],
        "table_size": table["TableSizeBytes"],
        "gsi": table["GlobalSecondaryIndexes"],
        "lsi": table["LocalSecondaryIndexes"],
    })
}

/// A transaction cancelled by its third statement keeps nothing the other
/// three wrote: not an item, an index row, a stream record, a count or a size.
/// A retry under the same token runs again, as a cancelled call is not kept
/// for replay, and is cancelled the same way.
#[test]
fn a_cancelled_transaction_leaves_indexes_streams_and_sizes_as_they_were() {
    use serde_json::json;
    let db = Database::memory().unwrap();
    db.create_table(from_json(json!({
        "TableName": "Indexed",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "g", "AttributeType": "S"},
            {"AttributeName": "l", "AttributeType": "S"}
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "byG",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "LocalSecondaryIndexes": [{
            "IndexName": "byL",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "l", "KeyType": "RANGE"}
            ],
            "Projection": {"ProjectionType": "ALL"}
        }],
        "StreamSpecification": {"StreamEnabled": true, "StreamViewType": "NEW_AND_OLD_IMAGES"},
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    for (sk, l, n) in [("a", "l1", "1"), ("b", "l2", "2")] {
        db.put_item(from_json(json!({
            "TableName": "Indexed",
            "Item": {
                "pk": {"S": "p"}, "sk": {"S": sk}, "g": {"S": "g1"},
                "l": {"S": l}, "n": {"N": n}
            }
        })))
        .unwrap();
    }
    let before = indexed_state(&db);
    assert_eq!(before["item_count"], 2, "{before}");
    assert_eq!(before["records"].as_array().unwrap().len(), 2, "{before}");

    let request = || ExecuteTransactionRequest {
        transact_statements: vec![
            stmt(
                "INSERT INTO \"Indexed\" VALUE \
                 {'pk': 'p', 'sk': 'c', 'g': 'g2', 'l': 'l3', 'n': 3}",
            ),
            stmt(
                "UPDATE \"Indexed\" SET g = 'g2', l = 'l9', n = 10 \
                 WHERE pk = 'p' AND sk = 'a'",
            ),
            stmt("UPDATE \"Indexed\" SET n = 20 WHERE pk = 'p' AND sk = 'b' AND n = 999"),
            stmt(
                "INSERT INTO \"Indexed\" VALUE \
                 {'pk': 'q', 'sk': 'a', 'g': 'g3', 'l': 'l1', 'n': 4}",
            ),
        ],
        client_request_token: Some("cancelled-token".to_string()),
        return_consumed_capacity: Some("INDEXES".to_string()),
    };
    let reasons = |result: Result<_, DynoxideError>| match result {
        Err(DynoxideError::TransactionCanceledException(_, reasons)) => reasons
            .iter()
            .map(|r: &dynoxide::errors::CancellationReason| r.code.clone())
            .collect::<Vec<_>>(),
        other => panic!("expected TransactionCanceledException, got {other:?}"),
    };
    let expected = ["None", "None", "ConditionalCheckFailed", "None"];

    assert_eq!(reasons(db.execute_transaction(request())), expected);
    assert_eq!(indexed_state(&db), before);

    assert_eq!(reasons(db.execute_transaction(request())), expected);
    assert_eq!(indexed_state(&db), before);
}

// -----------------------------------------------------------------------
// An EXISTS(SELECT ...) statement is a condition check
// -----------------------------------------------------------------------

/// A table keyed on a string `pk` and `sk`, holding a `sentinel` item whose
/// `flag` is `yes` and a `target` item whose `v` is 0.
fn exists_fixture() -> Database {
    use serde_json::json;
    let db = Database::memory().unwrap();
    db.create_table(from_json(json!({
        "TableName": "Gate",
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"}
        ],
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"}
        ],
        "BillingMode": "PAY_PER_REQUEST"
    })))
    .unwrap();
    for item in [
        json!({"pk": {"S": "sentinel"}, "sk": {"S": "s1"}, "flag": {"S": "yes"}}),
        json!({"pk": {"S": "target"}, "sk": {"S": "s1"}, "v": {"N": "0"}}),
    ] {
        db.put_item(from_json(json!({"TableName": "Gate", "Item": item})))
            .unwrap();
    }
    db
}

/// A statement with its parameters: a number where the text is one, a string
/// otherwise.
fn with_parameters(statement: &str, parameters: &[&str]) -> ParameterizedStatement {
    ParameterizedStatement {
        statement: statement.to_string(),
        parameters: Some(
            parameters
                .iter()
                .map(|value| match value.parse::<i64>() {
                    Ok(_) => AttributeValue::N(value.to_string()),
                    Err(_) => AttributeValue::S(value.to_string()),
                })
                .collect(),
        ),
        ..Default::default()
    }
}

fn transaction(
    db: &Database,
    statements: Vec<ParameterizedStatement>,
) -> Result<dynoxide::actions::execute_transaction::ExecuteTransactionResponse, DynoxideError> {
    db.execute_transaction(ExecuteTransactionRequest {
        transact_statements: statements,
        client_request_token: None,
        return_consumed_capacity: None,
    })
}

fn target_v(db: &Database) -> String {
    use serde_json::json;
    let resp = db
        .get_item(from_json(json!({
            "TableName": "Gate",
            "Key": {"pk": {"S": "target"}, "sk": {"S": "s1"}}
        })))
        .unwrap();
    match resp.item.unwrap().get("v") {
        Some(AttributeValue::N(n)) => n.clone(),
        other => panic!("no v: {other:?}"),
    }
}

/// A cancelled transaction's own message, and each reason's code and message.
fn cancellation(err: DynoxideError) -> (String, Vec<(String, Option<String>)>) {
    match err {
        DynoxideError::TransactionCanceledException(message, reasons) => (
            message,
            reasons.into_iter().map(|r| (r.code, r.message)).collect(),
        ),
        other => panic!("expected TransactionCanceledException, got {other:?}"),
    }
}

const EXISTS_CHECK: &str = "EXISTS(SELECT * FROM \"Gate\" WHERE pk = ? AND sk = ? AND flag = ?)";
const TARGET_UPDATE: &str = "UPDATE \"Gate\" SET v = ? WHERE pk = ? AND sk = ?";
const CHECK_FAILED: &str = "Transaction cancelled, please refer cancellation reasons for specific reasons [ConditionalCheckFailed, None]";
const NOT_ONE_ITEM: &str = "Validation failed in TransactStatements[0]: EXISTS() must contain a single item read with additional condition";

/// Run on DynamoDB in eu-west-2, 2026-11-29: an `EXISTS(SELECT ...)` naming
/// one item by its whole key and a further condition is a condition check.
/// When the condition holds the UPDATE beside it commits; when it does not the
/// transaction is cancelled, the EXISTS reported `ConditionalCheckFailed` and
/// the UPDATE `None`, and nothing is written.
#[test]
fn an_exists_statement_lets_the_transaction_commit_or_cancels_it() {
    let db = exists_fixture();

    let resp = transaction(
        &db,
        vec![
            with_parameters(EXISTS_CHECK, &["sentinel", "s1", "yes"]),
            with_parameters(TARGET_UPDATE, &["1", "target", "s1"]),
        ],
    )
    .unwrap();
    assert_eq!(resp.responses.map(|r| r.len()), Some(0));
    assert_eq!(target_v(&db), "1");

    let err = transaction(
        &db,
        vec![
            with_parameters(EXISTS_CHECK, &["sentinel", "s1", "no"]),
            with_parameters(TARGET_UPDATE, &["2", "target", "s1"]),
        ],
    )
    .unwrap_err();
    let (message, reasons) = cancellation(err);
    assert_eq!(message, CHECK_FAILED);
    assert_eq!(
        reasons,
        [
            (
                "ConditionalCheckFailed".to_string(),
                Some("The conditional request failed".to_string())
            ),
            ("None".to_string(), None)
        ]
    );
    assert_eq!(target_v(&db), "1");
}

/// A failed `EXISTS(SELECT ...)` carries no item on its reason, even when it
/// asks for `ALL_OLD` and the item it read is there (captured eu-west-2 and
/// us-east-1, 2026-10-10, on a table keyed on a partition key alone).
#[test]
fn a_failed_exists_statement_returns_no_item_with_all_old() {
    let db = exists_fixture();
    let mut check = with_parameters(EXISTS_CHECK, &["sentinel", "s1", "no"]);
    check.return_values_on_condition_check_failure = Some("ALL_OLD".to_string());
    let err = transaction(
        &db,
        vec![
            check,
            with_parameters(TARGET_UPDATE, &["2", "target", "s1"]),
        ],
    )
    .unwrap_err();
    let DynoxideError::TransactionCanceledException(message, reasons) = err else {
        panic!("expected TransactionCanceledException, got {err:?}");
    };
    assert_eq!(message, CHECK_FAILED);
    assert_eq!(reasons.len(), 2);
    assert_eq!(reasons[0].code, "ConditionalCheckFailed");
    assert_eq!(
        reasons[0].message.as_deref(),
        Some("The conditional request failed")
    );
    assert!(reasons[0].item.is_none(), "{:?}", reasons[0].item);
    assert_eq!(reasons[1].code, "None");
    assert_eq!(target_v(&db), "0");
}

/// A comment ahead of an `EXISTS(SELECT ...)` is read as whitespace, as it is
/// ahead of any other statement, so the check runs. DynamoDB reading `--` and
/// `/* ... */` as whitespace was captured on other statements (eu-west-2,
/// 2026-10-09); a comment ahead of an EXISTS in particular is not captured.
#[test]
fn an_exists_statement_runs_after_a_leading_comment() {
    for lead in ["-- c\n", "/* c */ ", "  /* a */\n-- b\n\t"] {
        let db = exists_fixture();
        let check = |flag: &str| {
            with_parameters(&format!("{lead}{EXISTS_CHECK}"), &["sentinel", "s1", flag])
        };
        transaction(
            &db,
            vec![
                check("yes"),
                with_parameters(TARGET_UPDATE, &["1", "target", "s1"]),
            ],
        )
        .unwrap_or_else(|e| panic!("{lead:?}: {e:?}"));
        assert_eq!(target_v(&db), "1", "{lead:?}");

        let (message, _) = cancellation(
            transaction(
                &db,
                vec![
                    check("no"),
                    with_parameters(TARGET_UPDATE, &["2", "target", "s1"]),
                ],
            )
            .unwrap_err(),
        );
        assert_eq!(message, CHECK_FAILED, "{lead:?}");
        assert_eq!(target_v(&db), "1", "{lead:?}");
    }
}

/// An `EXISTS(SELECT ...)` naming the key and nothing more is refused, with
/// the statement's index, and nothing beside it is written (captured
/// eu-west-2, us-east-1, eu-west-1 and us-west-2, October 2026, on a table
/// keyed on a partition key alone).
#[test]
fn an_exists_statement_naming_only_the_key_is_refused() {
    let db = exists_fixture();
    let err = transaction(
        &db,
        vec![
            stmt("EXISTS(SELECT * FROM \"Gate\" WHERE pk = 'sentinel' AND sk = 's1')"),
            stmt("UPDATE \"Gate\" SET v = 9 WHERE pk = 'target' AND sk = 's1'"),
        ],
    )
    .unwrap_err();
    match err {
        DynoxideError::ValidationException(message) => assert_eq!(message, NOT_ONE_ITEM),
        other => panic!("expected ValidationException, got {other:?}"),
    }
    assert_eq!(target_v(&db), "0");
}

/// None of this is captured. It is taken from what an EXISTS is: a check of
/// one item that writes nothing. One naming part of the key, with no WHERE
/// clause, or with its key under a top-level `OR`, is not a read of a single
/// item; one on its own is accepted; an item that is not there fails the
/// check; and it counts as a write beside a SELECT, and as an operation on its
/// item.
#[test]
fn an_exists_statement_is_a_check_of_one_item() {
    let db = exists_fixture();
    let refused = |statements: Vec<ParameterizedStatement>| match transaction(&db, statements) {
        Err(DynoxideError::ValidationException(message)) => message,
        other => panic!("expected ValidationException, got {other:?}"),
    };
    for statement in [
        "EXISTS(SELECT * FROM \"Gate\")",
        "EXISTS(SELECT * FROM \"Gate\" WHERE pk = 'sentinel' AND flag = 'yes')",
        "EXISTS(SELECT * FROM \"Gate\" WHERE flag = 'yes')",
        "EXISTS(SELECT * FROM \"Gate\" WHERE pk = 'sentinel' OR sk = 's1' AND flag = 'yes')",
    ] {
        assert_eq!(refused(vec![stmt(statement)]), NOT_ONE_ITEM, "{statement}");
    }

    // Alone, and true: nothing to answer with and nothing written.
    let resp = transaction(
        &db,
        vec![with_parameters(EXISTS_CHECK, &["sentinel", "s1", "yes"])],
    )
    .unwrap();
    assert_eq!(resp.responses.map(|r| r.len()), Some(0));

    // An item that is not there.
    let (message, reasons) = cancellation(
        transaction(
            &db,
            vec![
                with_parameters(EXISTS_CHECK, &["absent", "s1", "yes"]),
                with_parameters(TARGET_UPDATE, &["5", "target", "s1"]),
            ],
        )
        .unwrap_err(),
    );
    assert_eq!(message, CHECK_FAILED);
    assert_eq!(reasons[0].0, "ConditionalCheckFailed");
    assert_eq!(reasons[1].0, "None");
    assert_eq!(target_v(&db), "0");

    assert_eq!(
        refused(vec![
            with_parameters(EXISTS_CHECK, &["sentinel", "s1", "yes"]),
            stmt("SELECT * FROM \"Gate\" WHERE pk = 'target' AND sk = 's1'"),
        ]),
        "ExecuteTransaction API does not support both read and write operations in the same request."
    );
    assert_eq!(
        refused(vec![
            with_parameters(EXISTS_CHECK, &["target", "s1", "yes"]),
            with_parameters(TARGET_UPDATE, &["5", "target", "s1"]),
        ]),
        "Transaction request cannot include multiple operations on one item"
    );
    assert_eq!(target_v(&db), "0");
}

/// More that is not captured, each taken from what an EXISTS is or from how
/// the statement beside it is treated: a key given by `IN`, or named twice
/// with nothing else, is not a check of one item; a read of an index is
/// refused as a SELECT's is; a key of the wrong type and a table that is not
/// there cancel the transaction, as they do for an UPDATE; a projection in
/// place of `*` changes nothing; the check is charged as a TransactWriteItems
/// ConditionCheck is; and a replay under a token answers as the first call
/// did, though the item checked has changed since.
#[test]
fn an_exists_statement_in_the_cases_no_capture_covers() {
    let db = exists_fixture();
    let refused = |statements: Vec<ParameterizedStatement>| match transaction(&db, statements) {
        Err(DynoxideError::ValidationException(message)) => message,
        other => panic!("expected ValidationException, got {other:?}"),
    };
    for statement in [
        "EXISTS(SELECT * FROM \"Gate\" WHERE pk IN ['sentinel'] AND sk = 's1' AND flag = 'yes')",
        "EXISTS(SELECT * FROM \"Gate\" WHERE pk = 'sentinel' AND sk = 's1' AND pk = 'sentinel')",
    ] {
        assert_eq!(refused(vec![stmt(statement)]), NOT_ONE_ITEM, "{statement}");
    }
    assert_eq!(
        refused(vec![stmt(
            "EXISTS(SELECT * FROM \"Gate\".\"by-flag\" WHERE pk = 'sentinel' AND sk = 's1' AND flag = 'yes')"
        )]),
        "Validation failed in TransactStatements[0]: Reads on indices are not supported within transactions."
    );

    let update = || with_parameters(TARGET_UPDATE, &["5", "target", "s1"]);
    let (message, reasons) = cancellation(
        transaction(
            &db,
            vec![
                stmt("EXISTS(SELECT * FROM \"Gate\" WHERE pk = 1 AND sk = 's1' AND flag = 'yes')"),
                update(),
            ],
        )
        .unwrap_err(),
    );
    assert_eq!(
        message,
        "Transaction cancelled, please refer cancellation reasons for specific reasons [ValidationError, None]"
    );
    assert_eq!(reasons[0].0, "ValidationError");
    let (message, reasons) = cancellation(
        transaction(
            &db,
            vec![
                stmt("EXISTS(SELECT * FROM \"Nowhere\" WHERE pk = 'a' AND sk = 's1' AND flag = 'yes')"),
                update(),
            ],
        )
        .unwrap_err(),
    );
    assert_eq!(
        message,
        "Transaction cancelled, please refer cancellation reasons for specific reasons [ResourceNotFound, None]"
    );
    assert_eq!(reasons[0].0, "ResourceNotFound");
    assert_eq!(target_v(&db), "0");

    // A projection, and the charge: two write units for a check of an item
    // under 1 KB, beside the two for the UPDATE.
    let request = |flag: &str, token: Option<&str>| ExecuteTransactionRequest {
        transact_statements: vec![
            with_parameters(
                "EXISTS(SELECT flag, sk FROM \"Gate\" WHERE pk = ? AND sk = ? AND flag = ?)",
                &["sentinel", "s1", flag],
            ),
            with_parameters(TARGET_UPDATE, &["1", "target", "s1"]),
        ],
        client_request_token: token.map(str::to_string),
        return_consumed_capacity: Some("TOTAL".to_string()),
    };
    let resp = db
        .execute_transaction(request("yes", Some("gate")))
        .unwrap();
    assert_eq!(target_v(&db), "1");
    let capacity = &resp.consumed_capacity.as_ref().unwrap()[0];
    assert_eq!(capacity.write_capacity_units, Some(4.0));

    // The sentinel's flag changes, so the check would now fail; the replay
    // still answers OK and writes nothing, and without the token the same
    // statements are cancelled.
    db.put_item(from_json(serde_json::json!({
        "TableName": "Gate",
        "Item": {"pk": {"S": "sentinel"}, "sk": {"S": "s1"}, "flag": {"S": "no"}}
    })))
    .unwrap();
    let replay = db
        .execute_transaction(request("yes", Some("gate")))
        .unwrap();
    assert_eq!(replay.responses.map(|r| r.len()), Some(0));
    let (message, _) = cancellation(db.execute_transaction(request("yes", None)).unwrap_err());
    assert_eq!(message, CHECK_FAILED);
    assert_eq!(target_v(&db), "1");
}

/// Outside a transaction the statement is refused as it was (captured
/// eu-west-2 and us-east-1, 2026-10-09, on ExecuteStatement).
#[test]
fn an_exists_statement_is_still_refused_outside_a_transaction() {
    let db = exists_fixture();
    let statement =
        "EXISTS(SELECT * FROM \"Gate\" WHERE pk = 'sentinel' AND sk = 's1' AND flag = 'yes')";
    let expected = "EXISTS can only be used in ExecuteTransaction write requests.";
    match db.execute_statement(ExecuteStatementRequest {
        statement: statement.to_string(),
        parameters: None,
        ..Default::default()
    }) {
        Err(DynoxideError::ValidationException(message)) => assert_eq!(message, expected),
        other => panic!("expected ValidationException, got {other:?}"),
    }
    let resp = db
        .batch_execute_statement(from_json(serde_json::json!({
            "Statements": [{"Statement": statement}]
        })))
        .unwrap();
    assert_eq!(
        resp.responses[0].error.as_ref().map(|e| e.message.as_str()),
        Some(expected)
    );
}
