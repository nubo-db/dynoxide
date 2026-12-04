//! Integration tests for the import CLI pipeline.

#[cfg(feature = "import")]
mod tests {
    use dynoxide::import::{self, ImportCommand};
    use std::io::Write;

    /// Create a temporary DynamoDB Export directory structure with test data.
    fn setup_export_dir(dir: &std::path::Path, table_name: &str, items_json: &[&str]) {
        let data_dir = dir.join(table_name).join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        let file_path = data_dir.join("00000000.json");
        let mut f = std::fs::File::create(&file_path).unwrap();
        for item in items_json {
            writeln!(f, "{item}").unwrap();
        }
    }

    /// Create a gzipped export file.
    fn setup_gzipped_export(dir: &std::path::Path, table_name: &str, items_json: &[&str]) {
        use flate2::Compression;
        use flate2::write::GzEncoder;

        let data_dir = dir.join(table_name).join("data");
        std::fs::create_dir_all(&data_dir).unwrap();

        let file_path = data_dir.join("00000000.json.gz");
        let f = std::fs::File::create(&file_path).unwrap();
        let mut encoder = GzEncoder::new(f, Compression::default());
        for item in items_json {
            writeln!(encoder, "{item}").unwrap();
        }
        encoder.finish().unwrap();
    }

    /// Create a schema file from DescribeTable-style JSON.
    fn create_schema_file(path: &std::path::Path, schemas: &[serde_json::Value]) {
        let json = serde_json::to_string_pretty(schemas).unwrap();
        std::fs::write(path, json).unwrap();
    }

    fn simple_table_schema(table_name: &str) -> serde_json::Value {
        serde_json::json!({
            "Table": {
                "TableName": table_name,
                "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"}
                ]
            }
        })
    }

    #[test]
    fn test_basic_import() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        // Setup export data
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "name": {"S": "Alice"}}}"#,
                r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}, "name": {"S": "Bob"}}}"#,
            ],
        );

        // Setup schema
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        // Run import
        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 2);
        assert_eq!(summary.total_skipped, 0);
        assert_eq!(summary.tables.len(), 1);
        assert_eq!(summary.tables[0].table_name, "Users");
        assert_eq!(summary.tables[0].items_imported, 2);

        // Verify the output database is readable
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap();
        assert_eq!(tables.table_names.len(), 1);
        assert_eq!(tables.table_names[0], "Users");

        // Verify items
        let scan = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Users".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(scan.count, 2);
    }

    #[test]
    fn test_import_gzipped_files() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        // Setup gzipped export data
        setup_gzipped_export(
            &source,
            "Orders",
            &[
                r#"{"Item": {"pk": {"S": "ORDER#1"}, "sk": {"S": "META"}, "total": {"N": "42.50"}}}"#,
                r#"{"Item": {"pk": {"S": "ORDER#2"}, "sk": {"S": "META"}, "total": {"N": "99.99"}}}"#,
                r#"{"Item": {"pk": {"S": "ORDER#3"}, "sk": {"S": "META"}, "total": {"N": "10.00"}}}"#,
            ],
        );

        create_schema_file(&schema_file, &[simple_table_schema("Orders")]);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 3);
    }

    #[test]
    fn test_import_jsonl_files() {
        use flate2::Compression;
        use flate2::write::GzEncoder;

        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let data_dir = source.join("Users").join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        let alice =
            r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "name": {"S": "Alice"}}}"#;
        let mut plain = std::fs::File::create(data_dir.join("00000000.jsonl")).unwrap();
        writeln!(plain, "{alice}").unwrap();

        let bob =
            r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}, "name": {"S": "Bob"}}}"#;
        let gz = std::fs::File::create(data_dir.join("00000001.jsonl.gz")).unwrap();
        let mut encoder = GzEncoder::new(gz, Compression::default());
        writeln!(encoder, "{bob}").unwrap();
        encoder.finish().unwrap();

        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 2);
        assert_eq!(summary.total_skipped, 0);
        assert_eq!(summary.tables[0].table_name, "Users");
    }

    #[test]
    fn test_import_with_table_filter() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        // Setup two tables
        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}}}"#],
        );
        setup_export_dir(
            &source,
            "Orders",
            &[r#"{"Item": {"pk": {"S": "O#1"}, "sk": {"S": "M"}}}"#],
        );

        create_schema_file(
            &schema_file,
            &[simple_table_schema("Users"), simple_table_schema("Orders")],
        );

        // Import only Users
        let summary = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: None,
            tables: Some(vec!["Users".to_string()]),
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.tables.len(), 1);
        assert_eq!(summary.tables[0].table_name, "Users");
    }

    #[test]
    fn test_import_with_anonymisation() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "alice@example.com"}, "name": {"S": "Alice Smith"}}}"#,
                r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}, "email": {"S": "bob@example.com"}, "notes": {"S": "Some private notes"}}}"#,
            ],
        );

        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        // Write rules TOML
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }

[[rules]]
match = "attribute_exists(notes)"
path = "notes"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 2);

        // Verify anonymisation
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let scan = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Users".to_string(),
                ..Default::default()
            })
            .unwrap();

        for item in scan.items.as_ref().unwrap() {
            // Email should be anonymised (not the original)
            if let Some(dynoxide::AttributeValue::S(email)) = item.get("email") {
                assert_ne!(email, "alice@example.com");
                assert_ne!(email, "bob@example.com");
            }
            // Notes should be redacted
            if let Some(dynoxide::AttributeValue::S(notes)) = item.get("notes") {
                assert_eq!(notes, "[REDACTED]");
            }
        }
    }

    #[test]
    fn test_import_with_cross_table_consistency() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        // Same email appears in both tables
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "P"}, "email": {"S": "shared@example.com"}}}"#,
            ],
        );
        setup_export_dir(
            &source,
            "Orders",
            &[
                r#"{"Item": {"pk": {"S": "ORD#1"}, "sk": {"S": "M"}, "email": {"S": "shared@example.com"}}}"#,
            ],
        );

        create_schema_file(
            &schema_file,
            &[simple_table_schema("Users"), simple_table_schema("Orders")],
        );

        // SAFETY: single-threaded test, no concurrent env reads
        unsafe { std::env::set_var("TEST_HASH_SALT", "test-salt-value-0123456789") };
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "hash", salt_env = "TEST_HASH_SALT" }

[consistency]
fields = ["email"]
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 2);

        // Both tables should have the same hashed email
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();

        let users_scan = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Users".to_string(),
                ..Default::default()
            })
            .unwrap();
        let orders_scan = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Orders".to_string(),
                ..Default::default()
            })
            .unwrap();

        let user_email = users_scan.items.as_ref().unwrap()[0].get("email").unwrap();
        let order_email = orders_scan.items.as_ref().unwrap()[0].get("email").unwrap();

        assert_eq!(
            user_email, order_email,
            "same email should hash to same value across tables"
        );
        // Should not be the original
        assert_ne!(
            user_email,
            &dynoxide::AttributeValue::S("shared@example.com".to_string())
        );
    }

    #[test]
    fn test_import_malformed_lines_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}}}"#,
                "this is not valid json",
                r#"{"Item": {"pk": {"S": "U#2"}, "sk": {"S": "P"}}}"#,
                r#"{"MissingItemField": {}}"#,
            ],
        );

        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 2);
        assert_eq!(summary.total_skipped, 2);
        assert_eq!(summary.warnings.len(), 2);
    }

    #[test]
    fn test_import_with_compression() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}, "data": {"S": "hello world"}}}"#],
        );

        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: true,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert_eq!(summary.total_items, 1);

        // Output should be the compressed file
        let expected_path = tmp.path().join("output.db.zst");
        assert_eq!(summary.output_path, Some(expected_path.clone()));
        assert!(expected_path.exists());
        // Original should be removed
        assert!(!output.exists());
    }

    #[test]
    fn test_import_missing_schema_error() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");

        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}}}"#],
        );

        // Schema for a different table
        create_schema_file(&schema_file, &[simple_table_schema("Orders")]);

        let result = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        });

        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("No schema found for table 'Users'")
        );
    }

    // ---------------------------------------------------------------------------
    // scaffold_from_schema tests
    // ---------------------------------------------------------------------------

    #[test]
    fn test_scaffold_creates_table() {
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap();
        assert_eq!(tables.table_names, vec!["Users"]);
    }

    #[test]
    fn test_scaffold_multiple_tables() {
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        create_schema_file(
            &schema_file,
            &[
                simple_table_schema("Users"),
                simple_table_schema("Orders"),
                simple_table_schema("Products"),
            ],
        );

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 3);

        let mut tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap()
            .table_names;
        tables.sort();
        assert_eq!(tables, vec!["Orders", "Products", "Users"]);
    }

    #[test]
    fn test_scaffold_skips_existing_tables() {
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        let db = dynoxide::Database::memory().unwrap();

        // First call creates the table.
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        // Second call should succeed and skip the already-existing table.
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 0);

        // Still exactly one table.
        let tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap();
        assert_eq!(tables.table_names.len(), 1);
    }

    #[test]
    fn test_scaffold_creates_tables_whose_names_differ_only_in_case() {
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        create_schema_file(
            &schema_file,
            &[simple_table_schema("Users"), simple_table_schema("users")],
        );

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 2);
        let tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap();
        assert_eq!(tables.table_names, ["Users", "users"]);
    }

    #[test]
    fn test_scaffold_with_gsi() {
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": {
                "TableName": "Events",
                "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "gsi1pk", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexes": [{
                    "IndexName": "gsi1",
                    "KeySchema": [{"AttributeName": "gsi1pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"}
                }]
            }
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "Events".to_string(),
            })
            .unwrap();
        assert!(info.table.global_secondary_indexes.is_some());
        assert_eq!(info.table.global_secondary_indexes.unwrap().len(), 1);
    }

    #[test]
    fn test_scaffold_with_lsi() {
        // `created_at` is used only by the LSI's sort key, not by the table's
        // own key schema. A hand-parsed CreateTableRequest that drops
        // LocalSecondaryIndexes leaves it orphaned and table creation fails.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": {
                "TableName": "Orders",
                "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "created_at", "AttributeType": "S"}
                ],
                "LocalSecondaryIndexes": [{
                    "IndexName": "by-created-at",
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "created_at", "KeyType": "RANGE"}
                    ],
                    "Projection": {"ProjectionType": "ALL"}
                }]
            }
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "Orders".to_string(),
            })
            .unwrap();
        assert!(info.table.local_secondary_indexes.is_some());
        assert_eq!(info.table.local_secondary_indexes.unwrap().len(), 1);
    }

    #[test]
    fn test_scaffold_billing_mode_and_table_class_from_describe_table() {
        // DescribeTable wraps billing mode and table class in summary objects
        // and reports zeroed ProvisionedThroughput blocks for on-demand tables.
        // The schema path must unwrap the summaries and drop the throughput
        // blocks, or the table comes back PROVISIONED / STANDARD.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": {
                "TableName": "OnDemand",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gsi1pk", "AttributeType": "S"}
                ],
                "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                "TableClassSummary": {"TableClass": "STANDARD_INFREQUENT_ACCESS"},
                "ProvisionedThroughput": {
                    "NumberOfDecreasesToday": 0,
                    "ReadCapacityUnits": 0,
                    "WriteCapacityUnits": 0
                },
                "GlobalSecondaryIndexes": [{
                    "IndexName": "gsi1",
                    "KeySchema": [{"AttributeName": "gsi1pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {
                        "NumberOfDecreasesToday": 0,
                        "ReadCapacityUnits": 0,
                        "WriteCapacityUnits": 0
                    }
                }]
            }
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "OnDemand".to_string(),
            })
            .unwrap();
        let billing = info
            .table
            .billing_mode_summary
            .expect("BillingModeSummary should survive the schema round trip");
        assert_eq!(billing.billing_mode, "PAY_PER_REQUEST");
        let class = info
            .table
            .table_class_summary
            .expect("TableClassSummary should survive the schema round trip");
        assert_eq!(class.table_class, "STANDARD_INFREQUENT_ACCESS");
    }

    #[test]
    fn test_scaffold_keeps_provisioned_throughput_for_provisioned_tables() {
        // The strip only applies to on-demand tables. A provisioned table's
        // describe output carries real capacity values, and they must survive.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": {
                "TableName": "Provisioned",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "gsi1pk", "AttributeType": "S"}
                ],
                "BillingModeSummary": {"BillingMode": "PROVISIONED"},
                "ProvisionedThroughput": {
                    "NumberOfDecreasesToday": 0,
                    "ReadCapacityUnits": 7,
                    "WriteCapacityUnits": 3
                },
                "GlobalSecondaryIndexes": [{
                    "IndexName": "gsi1",
                    "KeySchema": [{"AttributeName": "gsi1pk", "KeyType": "HASH"}],
                    "Projection": {"ProjectionType": "ALL"},
                    "ProvisionedThroughput": {
                        "NumberOfDecreasesToday": 0,
                        "ReadCapacityUnits": 5,
                        "WriteCapacityUnits": 2
                    }
                }]
            }
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "Provisioned".to_string(),
            })
            .unwrap();
        let pt = info
            .table
            .provisioned_throughput
            .expect("provisioned throughput should survive the schema round trip");
        assert_eq!(pt.read_capacity_units, 7);
        assert_eq!(pt.write_capacity_units, 3);
    }

    #[test]
    fn test_scaffold_rejects_inconsistent_create_table_shaped_schema() {
        // A schema already in CreateTable shape passes through untouched, so
        // a top-level PAY_PER_REQUEST paired with ProvisionedThroughput still
        // fails validation, exactly as it would on the CreateTable API.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "TableName": "Inconsistent",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "ProvisionedThroughput": {
                "ReadCapacityUnits": 5,
                "WriteCapacityUnits": 5
            }
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let err = import::scaffold_from_schema(&db, &schema_file).unwrap_err();
        assert!(
            err.to_string().contains("PAY_PER_REQUEST"),
            "expected the CreateTable validation error, got: {err}"
        );
    }

    /// `simple_table_schema` with no billing mode, summary or throughput.
    fn unbilled_table_schema(table_name: &str) -> serde_json::Value {
        let mut schema = simple_table_schema(table_name);
        schema["Table"]
            .as_object_mut()
            .unwrap()
            .remove("BillingModeSummary");
        schema
    }

    fn billing_mode_of(db: &dynoxide::Database, table_name: &str) -> serde_json::Value {
        let described = db
            .describe_table(
                serde_json::from_value(serde_json::json!({"TableName": table_name})).unwrap(),
            )
            .unwrap();
        serde_json::to_value(described).unwrap()["Table"]["BillingModeSummary"]["BillingMode"]
            .clone()
    }

    #[test]
    fn test_scaffold_makes_a_table_with_no_billing_mode_or_throughput_on_demand() {
        // CreateTable refuses such a table, but a hand-written schema often
        // leaves both out, so the schema makes it on demand.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        create_schema_file(&schema_file, &[unbilled_table_schema("Unbilled")]);

        let db = dynoxide::Database::memory().unwrap();
        assert_eq!(import::scaffold_from_schema(&db, &schema_file).unwrap(), 1);
        assert_eq!(billing_mode_of(&db, "Unbilled"), "PAY_PER_REQUEST");
    }

    #[test]
    fn test_scaffold_refuses_a_table_whose_index_alone_has_a_throughput() {
        // An index with units of its own means a provisioned table was meant,
        // so the table isn't made on demand and is refused for its own missing
        // throughput, naming the table. CreateTable refuses it as each table is
        // made, so the good table ahead of it is left behind.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let mut schema = unbilled_table_schema("Indexed");
        schema["Table"]["GlobalSecondaryIndexes"] = serde_json::json!([{
            "IndexName": "bySk",
            "KeySchema": [{"AttributeName": "sk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }]);
        create_schema_file(&schema_file, &[simple_table_schema("Billed"), schema]);

        let db = dynoxide::Database::memory().unwrap();
        let message = import::scaffold_from_schema(&db, &schema_file)
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("table 'Indexed'")
                && message.contains(
                    "ReadCapacityUnits and WriteCapacityUnits must both be specified \
                     when BillingMode is PROVISIONED"
                ),
            "expected the table's missing throughput, naming it, got: {message}"
        );
        let tables = db.list_tables(Default::default()).unwrap().table_names;
        assert_eq!(tables, ["Billed"]);
    }

    #[test]
    fn test_scaffold_skips_a_table_that_exists_before_checking_its_schema() {
        // A table already in the database is skipped before its schema is
        // checked, so a file CreateTable would now refuse, here one whose
        // index alone has a throughput, still scaffolds the rest.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let mut old = unbilled_table_schema("Old");
        old["Table"]["GlobalSecondaryIndexes"] = serde_json::json!([{
            "IndexName": "bySk",
            "KeySchema": [{"AttributeName": "sk", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }]);
        create_schema_file(&schema_file, &[old, simple_table_schema("New")]);

        let db = dynoxide::Database::memory().unwrap();
        db.create_table(
            serde_json::from_value(serde_json::json!({
                "TableName": "Old",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }))
            .unwrap(),
        )
        .unwrap();

        assert_eq!(import::scaffold_from_schema(&db, &schema_file).unwrap(), 1);
        let tables = db.list_tables(Default::default()).unwrap().table_names;
        assert_eq!(tables, ["New", "Old"]);
    }

    #[test]
    fn test_scaffold_reads_an_index_s_units_written_as_decimals() {
        // `5.0` is 5, as CreateTable reads it, so the index has units and the
        // table is refused for its missing throughput rather than made on
        // demand with the index's throughput dropped. `0.0` is 0, so an index
        // at 0.0 and 0.0 has none and its table is made on demand.
        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let with_units = |name: &str, units: f64| {
            let mut schema = unbilled_table_schema(name);
            schema["Table"]["GlobalSecondaryIndexes"] = serde_json::json!([{
                "IndexName": "bySk",
                "KeySchema": [{"AttributeName": "sk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
                "ProvisionedThroughput": {"ReadCapacityUnits": units, "WriteCapacityUnits": units}
            }]);
            schema
        };

        create_schema_file(&schema_file, &[with_units("Zeroed", 0.0)]);
        let db = dynoxide::Database::memory().unwrap();
        assert_eq!(import::scaffold_from_schema(&db, &schema_file).unwrap(), 1);
        assert_eq!(billing_mode_of(&db, "Zeroed"), "PAY_PER_REQUEST");

        create_schema_file(&schema_file, &[with_units("Decimal", 5.0)]);
        let message = import::scaffold_from_schema(&db, &schema_file)
            .unwrap_err()
            .to_string();
        assert!(
            message.contains("table 'Decimal'")
                && message.contains(
                    "ReadCapacityUnits and WriteCapacityUnits must both be specified \
                     when BillingMode is PROVISIONED"
                ),
            "expected the table's missing throughput, naming it, got: {message}"
        );
    }

    #[test]
    fn test_scaffold_loads_a_saved_describe_of_a_table_made_with_neither() {
        // An earlier release made a table with neither a billing mode nor a
        // throughput, which Dynoxide describes with neither, and its GSI at 0
        // and 0. Saved as a schema, that describe makes the table on demand.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("legacy.db");
        let path = path.to_str().unwrap();
        {
            let db = dynoxide::Database::new(path).unwrap();
            db.create_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
                }))
                .unwrap(),
            )
            .unwrap();
        }
        rusqlite::Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE _tables SET provisioned_throughput = NULL WHERE table_name = 'Legacy'",
                [],
            )
            .unwrap();
        let legacy = dynoxide::Database::new(path).unwrap();
        legacy
            .update_table(
                serde_json::from_value(serde_json::json!({
                    "TableName": "Legacy",
                    "AttributeDefinitions": [{"AttributeName": "gk", "AttributeType": "S"}],
                    "GlobalSecondaryIndexUpdates": [{"Create": {
                        "IndexName": "byGk",
                        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"}
                    }}]
                }))
                .unwrap(),
            )
            .unwrap();
        let described = serde_json::to_value(
            legacy
                .describe_table(
                    serde_json::from_value(serde_json::json!({"TableName": "Legacy"})).unwrap(),
                )
                .unwrap(),
        )
        .unwrap();
        let table = &described["Table"];
        assert!(table.get("BillingModeSummary").is_none(), "{table}");
        assert!(table.get("ProvisionedThroughput").is_none(), "{table}");
        assert_eq!(
            table["GlobalSecondaryIndexes"][0]["ProvisionedThroughput"]["ReadCapacityUnits"],
            0
        );

        let schema_file = tmp.path().join("schema.json");
        create_schema_file(&schema_file, &[described]);
        let db = dynoxide::Database::memory().unwrap();
        assert_eq!(import::scaffold_from_schema(&db, &schema_file).unwrap(), 1);
        assert_eq!(billing_mode_of(&db, "Legacy"), "PAY_PER_REQUEST");
    }

    #[test]
    fn test_import_makes_a_table_with_no_billing_mode_or_throughput_on_demand() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "Unbilled",
            &[r#"{"Item": {"pk": {"S": "a"}, "sk": {"S": "b"}}}"#],
        );
        create_schema_file(&schema_file, &[unbilled_table_schema("Unbilled")]);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();
        assert_eq!(summary.total_items, 1);

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        assert_eq!(billing_mode_of(&db, "Unbilled"), "PAY_PER_REQUEST");
    }

    #[test]
    fn test_scaffold_round_trips_own_describe_output() {
        // A table's own DescribeTable output, used as a schema file, must
        // recreate the table without degrading billing mode or table class.
        let source_db = dynoxide::Database::memory().unwrap();
        source_db
            .create_table(dynoxide::actions::create_table::CreateTableRequest {
                table_name: "RoundTrip".to_string(),
                key_schema: vec![dynoxide::types::KeySchemaElement {
                    attribute_name: "pk".to_string(),
                    key_type: dynoxide::types::KeyType::HASH,
                }],
                attribute_definitions: vec![dynoxide::types::AttributeDefinition {
                    attribute_name: "pk".to_string(),
                    attribute_type: dynoxide::types::ScalarAttributeType::S,
                }],
                billing_mode: Some("PAY_PER_REQUEST".to_string()),
                table_class: Some("STANDARD_INFREQUENT_ACCESS".to_string()),
                ..Default::default()
            })
            .unwrap();
        let described = source_db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "RoundTrip".to_string(),
            })
            .unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": serde_json::to_value(&described.table).unwrap()
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "RoundTrip".to_string(),
            })
            .unwrap();
        let billing = info
            .table
            .billing_mode_summary
            .expect("billing mode should survive a describe-scaffold round trip");
        assert_eq!(billing.billing_mode, "PAY_PER_REQUEST");
        let class = info
            .table
            .table_class_summary
            .expect("table class should survive a describe-scaffold round trip");
        assert_eq!(class.table_class, "STANDARD_INFREQUENT_ACCESS");
    }

    #[test]
    fn test_scaffold_round_trips_a_vector_index_alongside_a_gsi_and_lsi() {
        // A table's own DescribeTable output, fed back in as a schema file,
        // must rebuild every index type. The round trip is the invariant: it
        // catches a dropped field without anyone maintaining a list of fields.
        let source_db = dynoxide::Database::memory().unwrap();
        let create = serde_json::json!({
            "TableName": "VecRoundTrip",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"}
            ],
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
                {"AttributeName": "gsiPk", "AttributeType": "S"},
                {"AttributeName": "lsiSk", "AttributeType": "S"},
                {"AttributeName": "tenant", "AttributeType": "S"}
            ],
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gsiPk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"}
            }],
            "LocalSecondaryIndexes": [{
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsiSk", "KeyType": "RANGE"}
                ],
                "Projection": {"ProjectionType": "KEYS_ONLY"}
            }],
            "VectorIndexes": [{
                "IndexName": "vix",
                "VectorAttribute": {"AttributeName": "embedding"},
                "SearchSchema": [
                    {"AttributeName": "tenant", "SearchSchemaElementType": "HASH"}
                ],
                "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["label"]},
                "Dimensions": 8,
                "DistanceFunction": "EUCLIDEAN"
            }]
        });
        source_db
            .create_table(serde_json::from_value(create).unwrap())
            .unwrap();
        let described = source_db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "VecRoundTrip".to_string(),
            })
            .unwrap();

        let tmp = tempfile::tempdir().unwrap();
        let schema_file = tmp.path().join("schema.json");
        let schema = serde_json::json!({
            "Table": serde_json::to_value(&described.table).unwrap()
        });
        create_schema_file(&schema_file, &[schema]);

        let db = dynoxide::Database::memory().unwrap();
        let n = import::scaffold_from_schema(&db, &schema_file).unwrap();
        assert_eq!(n, 1);

        let info = db
            .describe_table(dynoxide::actions::describe_table::DescribeTableRequest {
                table_name: "VecRoundTrip".to_string(),
            })
            .unwrap();

        // A vector index forces PAY_PER_REQUEST, and DescribeTable reports a
        // zeroed ProvisionedThroughput block beside it that CreateTable
        // rejects. The round trip only works because the billing-mode hoist
        // strips that block, so this covers the seam between the two.
        let billing = info
            .table
            .billing_mode_summary
            .expect("billing mode survives");
        assert_eq!(billing.billing_mode, "PAY_PER_REQUEST");

        let gsis = info.table.global_secondary_indexes.expect("GSI survives");
        assert_eq!(gsis.len(), 1);
        assert_eq!(gsis[0].index_name, "gsi1");
        let lsis = info.table.local_secondary_indexes.expect("LSI survives");
        assert_eq!(lsis.len(), 1);
        assert_eq!(lsis[0].index_name, "lsi1");

        let vixs = info.table.vector_indexes.expect("vector index survives");
        assert_eq!(vixs.len(), 1);
        let vix = &vixs[0];
        assert_eq!(vix.index_name, "vix");
        assert_eq!(vix.vector_attribute.attribute_name, "embedding");
        assert_eq!(vix.dimensions, 8);
        assert_eq!(vix.distance_function, "EUCLIDEAN");
        assert_eq!(
            vix.projection.projection_type,
            Some(dynoxide::types::ProjectionType::INCLUDE)
        );
        assert_eq!(
            vix.projection.non_key_attributes.as_deref(),
            Some(["label".to_string()].as_slice())
        );
        let schema_elems = vix.search_schema.as_ref().expect("SearchSchema survives");
        assert_eq!(schema_elems.len(), 1);
        assert_eq!(schema_elems[0].attribute_name, "tenant");
        assert_eq!(schema_elems[0].search_schema_element_type, "HASH");
    }

    #[test]
    fn test_scaffold_missing_file_errors() {
        let db = dynoxide::Database::memory().unwrap();
        let result = import::scaffold_from_schema(
            &db,
            std::path::Path::new("/tmp/dynoxide-nonexistent-schema-file.json"),
        );
        assert!(result.is_err());
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("Failed to read schema file")
        );
    }

    #[test]
    fn test_import_into_memory_database() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "name": {"S": "Alice"}}}"#,
                r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}, "name": {"S": "Bob"}}}"#,
            ],
        );

        create_schema_file(&schema_file, &[simple_table_schema("Users")]);

        // Import into an in-memory database using run_into
        let db = dynoxide::Database::memory().unwrap();
        let summary = import::run_into(
            &db,
            ImportCommand {
                source,
                output: None,
                schema: schema_file,
                rules: None,
                data_model: None,
                tables: None,
                compress: false,
                force: false,
                continue_on_error: false,
            },
        )
        .unwrap();

        assert_eq!(summary.total_items, 2);
        assert_eq!(summary.total_skipped, 0);
        assert!(summary.output_path.is_none());

        // Verify the in-memory database has the data
        let tables = db
            .list_tables(dynoxide::actions::list_tables::ListTablesRequest::default())
            .unwrap();
        assert_eq!(tables.table_names.len(), 1);
        assert_eq!(tables.table_names[0], "Users");

        let scan = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Users".to_string(),
                ..Default::default()
            })
            .unwrap();
        assert_eq!(scan.count, 2);
    }

    /// Single-table schema with a GSI1 on gs1pk/gs1sk, matching the OneTable
    /// fixture in tests/fixtures/onetable-test-schema.json.
    fn single_table_schema(table_name: &str) -> serde_json::Value {
        serde_json::json!({
            "Table": {
                "TableName": table_name,
                "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"}
                ],
                "AttributeDefinitions": [
                    {"AttributeName": "pk", "AttributeType": "S"},
                    {"AttributeName": "sk", "AttributeType": "S"},
                    {"AttributeName": "gs1pk", "AttributeType": "S"},
                    {"AttributeName": "gs1sk", "AttributeType": "S"},
                    {"AttributeName": "gs2pk", "AttributeType": "S"},
                    {"AttributeName": "gs2sk", "AttributeType": "S"}
                ],
                "GlobalSecondaryIndexes": [
                    {
                        "IndexName": "GSI1",
                        "KeySchema": [
                            {"AttributeName": "gs1pk", "KeyType": "HASH"},
                            {"AttributeName": "gs1sk", "KeyType": "RANGE"}
                        ],
                        "Projection": {"ProjectionType": "ALL"}
                    },
                    {
                        "IndexName": "GSI2",
                        "KeySchema": [
                            {"AttributeName": "gs2pk", "KeyType": "HASH"},
                            {"AttributeName": "gs2sk", "KeyType": "RANGE"}
                        ],
                        "Projection": {"ProjectionType": "KEYS_ONLY"}
                    }
                ]
            }
        })
    }

    fn onetable_fixture() -> std::path::PathBuf {
        std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/onetable-test-schema.json")
    }

    fn scan_all(db: &dynoxide::Database, table: &str) -> Vec<dynoxide::Item> {
        db.scan(dynoxide::actions::scan::ScanRequest {
            table_name: table.to_string(),
            ..Default::default()
        })
        .unwrap()
        .items
        .unwrap()
    }

    fn string_attr(item: &dynoxide::Item, name: &str) -> String {
        match item.get(name) {
            Some(dynoxide::AttributeValue::S(s)) => s.clone(),
            other => panic!("{name} should be a string, got {other:?}"),
        }
    }

    #[test]
    fn test_rule_values_scope_a_match_by_key_prefix() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"pk": {"S": "CUSTOMER#1"}, "sk": {"S": "PROFILE"}, "notes": {"S": "customer notes"}}}"#,
                r#"{"Item": {"pk": {"S": "ORDER#1"}, "sk": {"S": "PROFILE"}, "notes": {"S": "order notes"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("App")]);

        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "begins_with(pk, :prefix)"
values = { ":prefix" = "CUSTOMER#" }
path = "notes"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();
        assert_eq!(summary.total_items, 2);

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        for item in scan_all(&db, "App") {
            let pk = string_attr(&item, "pk");
            let notes = string_attr(&item, "notes");
            if pk.starts_with("CUSTOMER#") {
                assert_eq!(notes, "[REDACTED]", "rule should reach the customer item");
            } else {
                assert_eq!(notes, "order notes", "rule must not reach the order item");
            }
        }
    }

    #[test]
    fn test_rule_values_must_cover_every_reference() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[r#"{"Item": {"pk": {"S": "CUSTOMER#1"}, "sk": {"S": "PROFILE"}}}"#],
        );
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "begins_with(pk, :prefix)"
path = "sk"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let err = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("output.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("Rule 1"), "{msg}");
        assert!(msg.contains(":prefix"), "{msg}");
    }

    #[test]
    fn test_data_model_rederives_keys_from_anonymised_attributes() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "gs1pk": {"S": "user#alice@example.com"}, "gs1sk": {"S": "user#"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}, "role": {"S": "admin"}}}"#,
                r#"{"Item": {"_type": {"S": "Account"}, "pk": {"S": "account#acc1"}, "sk": {"S": "account#"}, "id": {"S": "acc1"}, "name": {"S": "Acme"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();
        assert_eq!(summary.total_items, 2);
        assert!(
            summary.warnings.is_empty(),
            "keys that reproduce from their templates warn about nothing: {:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let items = scan_all(&db, "App");
        let user = items
            .iter()
            .find(|i| string_attr(i, "_type") == "User")
            .unwrap();
        let account = items
            .iter()
            .find(|i| string_attr(i, "_type") == "Account")
            .unwrap();

        let email = string_attr(user, "email");
        assert_ne!(email, "alice@example.com");
        assert_eq!(string_attr(user, "pk"), "account#acc1");
        assert_eq!(string_attr(user, "sk"), format!("user#{email}"));
        assert_eq!(string_attr(user, "gs1pk"), format!("user#{email}"));
        assert_eq!(string_attr(user, "gs1sk"), "user#");

        assert_eq!(string_attr(account, "pk"), "account#acc1");
        assert_eq!(string_attr(account, "sk"), "account#");
        assert_eq!(string_attr(account, "name"), "Acme");
    }

    #[test]
    fn test_data_model_leaves_a_key_its_template_does_not_reproduce() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        // sk does not follow the User template, so it must be left alone and
        // reported rather than silently rewritten.
        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "legacy-profile"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();

        let mismatch = summary
            .warnings
            .iter()
            .find(|w| w.contains("entity 'User'") && w.contains("does not reproduce sk"))
            .unwrap_or_else(|| panic!("expected a mismatch warning: {:?}", summary.warnings));
        assert!(
            !mismatch.contains("legacy-profile"),
            "a warning must not quote the key value: {mismatch}"
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let user = &scan_all(&db, "App")[0];
        assert_eq!(string_attr(user, "sk"), "legacy-profile");
        assert_ne!(string_attr(user, "email"), "alice@example.com");
    }

    #[test]
    fn test_rules_without_data_model_warn_that_keys_are_not_rewritten() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"pk": {"S": "CUSTOMER#alice@example.com"}, "sk": {"S": "PROFILE"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert!(
            summary.warnings.iter().any(|w| w.contains("--data-model")),
            "expected the keys-not-rewritten notice: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn a_rule_scoped_to_one_table_does_not_count_as_touching_anothers_key() {
        // 'email' is the partition key of Customers and an index key on
        // Orders. A rule for one table alone rewrites only that table's keys,
        // and the run must not say otherwise because the other table happens
        // to key on the same attribute.
        fn run(tmp: &std::path::Path, scoped_to: &str) -> import::ImportSummary {
            let source = tmp.join(format!("export-{scoped_to}"));
            let schema_file = tmp.join(format!("schema-{scoped_to}.json"));
            let rules_file = tmp.join(format!("rules-{scoped_to}.toml"));
            setup_export_dir(
                &source,
                "Orders",
                &[
                    r#"{"Item": {"pk": {"S": "ORDER#1"}, "sk": {"S": "ORDER"}, "email": {"S": "a@x.co"}}}"#,
                ],
            );
            setup_export_dir(
                &source,
                "Customers",
                &[r#"{"Item": {"email": {"S": "a@x.co"}, "name": {"S": "A"}}}"#],
            );
            create_schema_file(
                &schema_file,
                &[
                    serde_json::json!({
                        "Table": {
                            "TableName": "Orders",
                            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                            "KeySchema": [
                                {"AttributeName": "pk", "KeyType": "HASH"},
                                {"AttributeName": "sk", "KeyType": "RANGE"}
                            ],
                            "AttributeDefinitions": [
                                {"AttributeName": "pk", "AttributeType": "S"},
                                {"AttributeName": "sk", "AttributeType": "S"},
                                {"AttributeName": "email", "AttributeType": "S"}
                            ],
                            "GlobalSecondaryIndexes": [{
                                "IndexName": "ByEmail",
                                "KeySchema": [{"AttributeName": "email", "KeyType": "HASH"}],
                                "Projection": {"ProjectionType": "ALL"}
                            }]
                        }
                    }),
                    serde_json::json!({
                        "Table": {
                            "TableName": "Customers",
                            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                            "KeySchema": [{"AttributeName": "email", "KeyType": "HASH"}],
                            "AttributeDefinitions": [
                                {"AttributeName": "email", "AttributeType": "S"}
                            ]
                        }
                    }),
                ],
            );
            std::fs::write(
                &rules_file,
                format!(
                    r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = {{ type = "redact" }}
tables = ["{scoped_to}"]
"#
                ),
            )
            .unwrap();
            import::run(ImportCommand {
                source,
                output: Some(tmp.join(format!("out-{scoped_to}.db"))),
                schema: schema_file,
                rules: Some(rules_file),
                tables: None,
                compress: false,
                force: false,
                continue_on_error: false,
                data_model: None,
            })
            .unwrap()
        }

        let tmp = tempfile::tempdir().unwrap();

        // Scoped to Orders: an index key is rewritten there, and no primary
        // key anywhere. Customers keys on email, but the rule never sees it.
        let orders = run(tmp.path(), "Orders");
        assert!(
            orders
                .warnings
                .iter()
                .any(|w| w.contains("rewrites an index key attribute")),
            "{:?}",
            orders.warnings
        );
        assert!(
            !orders
                .warnings
                .iter()
                .any(|w| w.contains("rewrites a key attribute directly")),
            "Customers' key is not this rule's to rewrite: {:?}",
            orders.warnings
        );

        // Scoped to Customers: the reverse.
        let customers = run(tmp.path(), "Customers");
        assert!(
            customers
                .warnings
                .iter()
                .any(|w| w.contains("rewrites a key attribute directly")),
            "{:?}",
            customers.warnings
        );
        assert!(
            !customers
                .warnings
                .iter()
                .any(|w| w.contains("rewrites an index key attribute")),
            "Orders' index is not this rule's to rewrite: {:?}",
            customers.warnings
        );
    }

    #[test]
    fn test_data_model_reports_rows_collapsing_under_a_constant_action() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#bob@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "bob@example.com"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();

        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("overwrites the last")),
            "expected the up-front constant-action warning: {:?}",
            summary.warnings
        );
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("1 items rendered the same primary key")),
            "expected the collision count: {:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let items = scan_all(&db, "App");
        assert_eq!(items.len(), 1);
        assert_eq!(string_attr(&items[0], "sk"), "user#[REDACTED]");
    }

    #[test]
    fn test_data_model_lets_a_rule_on_a_key_win() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(sk)"
path = "sk"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("targets key attribute 'sk' directly")),
            "{:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let user = &scan_all(&db, "App")[0];
        assert_eq!(string_attr(user, "sk"), "[REDACTED]");
    }

    /// A OneTable model where Customer and Order both key on `email`, which
    /// is what a single-table design does to keep them in one partition.
    fn shared_key_model(path: &std::path::Path) {
        std::fs::write(
            path,
            r#"{
                "format": "onetable:1.1.0",
                "indexes": { "primary": { "hash": "pk", "sort": "sk" } },
                "params": { "typeField": "_type" },
                "models": {
                    "Customer": {
                        "pk": { "type": "string", "value": "CUSTOMER#${email}" },
                        "sk": { "type": "string", "value": "PROFILE" },
                        "email": { "type": "string" }
                    },
                    "Order": {
                        "pk": { "type": "string", "value": "CUSTOMER#${email}" },
                        "sk": { "type": "string", "value": "ORDER#${orderId}" },
                        "email": { "type": "string" },
                        "orderId": { "type": "string" }
                    }
                }
            }"#,
        )
        .unwrap();
    }

    const CUSTOMER_ITEM: &str = r#"{"Item": {"_type": {"S": "Customer"}, "pk": {"S": "CUSTOMER#a@x.co"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@x.co"}}}"#;
    const ORDER_ITEM: &str = r#"{"Item": {"_type": {"S": "Order"}, "pk": {"S": "CUSTOMER#a@x.co"}, "sk": {"S": "ORDER#1"}, "email": {"S": "a@x.co"}, "orderId": {"S": "1"}}}"#;

    const FAKE_EMAIL_RULE: &str = r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#;

    fn shared_key_import(
        tmp: &std::path::Path,
        items: &[&str],
        rules_toml: &str,
    ) -> Result<import::ImportSummary, import::ImportError> {
        let source = tmp.join("export");
        let schema_file = tmp.join("schema.json");
        let rules_file = tmp.join("rules.toml");
        let model_file = tmp.join("model.json");

        setup_export_dir(&source, "App", items);
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(&rules_file, rules_toml).unwrap();
        shared_key_model(&model_file);

        import::run(ImportCommand {
            source,
            output: Some(tmp.join("output.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(model_file),
        })
    }

    #[test]
    fn test_shared_key_attribute_without_consistency_fails_once_both_entities_appear() {
        let tmp = tempfile::tempdir().unwrap();
        let err = shared_key_import(tmp.path(), &[CUSTOMER_ITEM, ORDER_ITEM], FAKE_EMAIL_RULE)
            .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("entity 'Customer' and entity 'Order'"),
            "{msg}"
        );
        assert!(msg.contains("Add 'email' to [consistency] fields"), "{msg}");

        // Nothing is persisted on the error path.
        assert!(
            !tmp.path().join("output.db").exists(),
            "a failed import must not leave a half-anonymised database"
        );
    }

    #[test]
    fn a_broken_join_still_prints_what_else_the_table_had_to_say() {
        // The same failure, from the binary, with an item no entity claims in
        // the same table. The verdict is the join break; the evidence printed
        // with it has to include the table's own notices, or the operator
        // fixes the join and finds the unmatched rows on the next run.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        let model_file = tmp.path().join("model.json");
        const STRAY_ITEM: &str = r#"{"Item": {"pk": {"S": "LEGACY#9"}, "sk": {"S": "ROW"}}}"#;
        setup_export_dir(&source, "App", &[CUSTOMER_ITEM, STRAY_ITEM, ORDER_ITEM]);
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(&rules_file, FAKE_EMAIL_RULE).unwrap();
        shared_key_model(&model_file);

        let out = std::process::Command::new(env!("CARGO_BIN_EXE_dynoxide"))
            .arg("import")
            .arg("--source")
            .arg(&source)
            .arg("--schema")
            .arg(&schema_file)
            .arg("--rules")
            .arg(&rules_file)
            .arg("--data-model")
            .arg(&model_file)
            .arg("--output")
            .arg(tmp.path().join("output.db"))
            .output()
            .expect("the binary runs");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
        assert!(
            stderr.contains("entity 'Customer' and entity 'Order'"),
            "the join break is the verdict: {stderr}"
        );
        assert!(
            stderr.contains("1 items matched no entity"),
            "and the table's notices are the evidence: {stderr}"
        );
    }

    #[test]
    fn test_one_entity_alone_imports_without_a_consistency_block() {
        let tmp = tempfile::tempdir().unwrap();
        let summary = shared_key_import(tmp.path(), &[CUSTOMER_ITEM], FAKE_EMAIL_RULE)
            .expect("a slice holding one entity has no join to lose");
        assert_eq!(summary.total_items, 1);
        assert!(
            summary.warnings.iter().any(|w| w.contains("will not join")),
            "the risk is still worth stating up front: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn test_listing_the_shared_attribute_in_consistency_imports_both_entities() {
        let tmp = tempfile::tempdir().unwrap();
        let rules = format!(
            "{FAKE_EMAIL_RULE}\n[consistency]\nfields = [{}]\n",
            "\"email\""
        );
        let summary = shared_key_import(tmp.path(), &[CUSTOMER_ITEM, ORDER_ITEM], &rules).unwrap();
        assert_eq!(summary.total_items, 2);
        assert!(
            !summary.warnings.iter().any(|w| w.contains("will not join")),
            "{:?}",
            summary.warnings
        );

        // The order is still in its customer's partition.
        let db = dynoxide::Database::new(tmp.path().join("output.db").to_str().unwrap()).unwrap();
        let items = scan_all(&db, "App");
        let pks: std::collections::HashSet<String> =
            items.iter().map(|i| string_attr(i, "pk")).collect();
        assert_eq!(pks.len(), 1, "customer and order should share a partition");
        assert!(!pks.iter().next().unwrap().contains("a@x.co"));
    }

    #[test]
    fn test_a_key_rule_that_does_not_match_an_entity_does_not_block_its_rebuild() {
        // The sk rule matches only Account items. A User's sk must still be
        // rebuilt from its template, or the real address survives in the key
        // while the attribute beside it is anonymised.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@real.co.uk"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@real.co.uk"}}}"#,
                r#"{"Item": {"_type": {"S": "Account"}, "pk": {"S": "account#acc1"}, "sk": {"S": "account#"}, "id": {"S": "acc1"}, "accountName": {"S": "Acme"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(accountName)"
path = "sk"
action = { type = "redact" }

[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#,
        )
        .unwrap();

        import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let items = scan_all(&db, "App");
        let user = items
            .iter()
            .find(|i| string_attr(i, "_type") == "User")
            .unwrap();

        let email = string_attr(user, "email");
        assert_ne!(email, "alice@real.co.uk");
        assert_eq!(
            string_attr(user, "sk"),
            format!("user#{email}"),
            "sk must be rebuilt: the sk rule never matched this item"
        );

        // Belt and braces: the real address is nowhere in the output.
        for item in &items {
            for value in item.values() {
                if let dynoxide::AttributeValue::S(s) = value {
                    assert!(!s.contains("alice@real.co.uk"), "leaked in {s}");
                }
            }
        }
    }

    #[test]
    fn test_two_entities_with_no_shared_value_import_without_a_consistency_block() {
        // Both entities present and keyed on the same template, but no
        // address in common, so there was never a join to lose.
        let tmp = tempfile::tempdir().unwrap();
        let unrelated_order = r#"{"Item": {"_type": {"S": "Order"}, "pk": {"S": "CUSTOMER#b@y.co"}, "sk": {"S": "ORDER#1"}, "email": {"S": "b@y.co"}, "orderId": {"S": "1"}}}"#;
        let summary = shared_key_import(
            tmp.path(),
            &[CUSTOMER_ITEM, unrelated_order],
            FAKE_EMAIL_RULE,
        )
        .expect("no shared value means no broken join");
        assert_eq!(summary.total_items, 2);
        assert!(
            summary.warnings.iter().any(|w| w.contains("will not join")),
            "the risk is still worth stating up front: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn test_an_item_without_a_type_attribute_resolves_to_its_own_entity() {
        // Customer and Order share a partition template and differ only by a
        // constant sk. With no discriminator, resolving the Order as a
        // Customer would leave its sort key holding the original value.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        let model_file = tmp.path().join("model.json");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"pk": {"S": "CUSTOMER#a@real.co.uk"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@real.co.uk"}}}"#,
                r#"{"Item": {"pk": {"S": "CUSTOMER#a@real.co.uk"}, "sk": {"S": "ORDER#ref-a@real.co.uk"}, "email": {"S": "a@real.co.uk"}, "orderId": {"S": "ref-a@real.co.uk"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        shared_key_model(&model_file);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }

[[rules]]
match = "attribute_exists(orderId)"
path = "orderId"
action = { type = "fake", generator = "word" }

[consistency]
fields = ["email"]
"#,
        )
        .unwrap();

        import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(model_file),
        })
        .unwrap();

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        for item in scan_all(&db, "App") {
            for value in item.values() {
                if let dynoxide::AttributeValue::S(s) = value {
                    assert!(
                        !s.contains("a@real.co.uk"),
                        "the original address survived in {s}"
                    );
                }
            }
        }
    }

    #[test]
    fn test_a_rebuilt_key_collision_across_batches_leaves_no_stale_index_row() {
        // Two items in separate export files collapse onto one primary key
        // once their redacted email is rebuilt into it, but keep distinct GSI
        // keys. The overwritten item's index row must go with it, or a GSI
        // query answers from a base row that no longer exists.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        let model_file = tmp.path().join("model.json");

        let data_dir = source.join("App").join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        for (file, email, order) in [
            ("00000000.json", "a@x.co", "1"),
            ("00000001.json", "b@y.co", "2"),
        ] {
            std::fs::write(
                data_dir.join(file),
                format!(
                    r#"{{"Item": {{"_type": {{"S": "Order"}}, "pk": {{"S": "CUSTOMER#{email}"}}, "sk": {{"S": "ORDER"}}, "gs1pk": {{"S": "ORDER#{order}"}}, "gs1sk": {{"S": "ORDER"}}, "email": {{"S": "{email}"}}, "orderId": {{"S": "{order}"}}}}}}"#
                ) + "\n",
            )
            .unwrap();
        }

        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &model_file,
            r#"{
                "format": "onetable:1.1.0",
                "indexes": {
                    "primary": { "hash": "pk", "sort": "sk" },
                    "gs1": { "hash": "gs1pk", "sort": "gs1sk", "name": "GSI1" }
                },
                "params": { "typeField": "_type" },
                "models": {
                    "Order": {
                        "pk": { "type": "string", "value": "CUSTOMER#${email}" },
                        "sk": { "type": "string", "value": "ORDER" },
                        "gs1pk": { "type": "string", "value": "ORDER#${orderId}" },
                        "gs1sk": { "type": "string", "value": "ORDER" },
                        "email": { "type": "string" },
                        "orderId": { "type": "string" }
                    }
                }
            }"#,
        )
        .unwrap();
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(model_file),
        })
        .unwrap();
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("rendered the same primary key")),
            "the collapse should still be reported: {:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let base = scan_all(&db, "App");
        assert_eq!(base.len(), 1, "the two collapsed onto one row");

        let indexed = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "App".to_string(),
                index_name: Some("GSI1".to_string()),
                ..Default::default()
            })
            .unwrap()
            .items
            .unwrap();
        assert_eq!(
            indexed.len(),
            1,
            "the overwritten item's index row must go with it, got {indexed:?}"
        );
        assert_eq!(
            string_attr(&indexed[0], "gs1pk"),
            string_attr(&base[0], "gs1pk")
        );
    }

    #[test]
    fn test_a_key_rule_collision_across_batches_leaves_no_stale_index_row() {
        // The other way a key can move: no data model, and a rule that
        // rewrites the partition key itself. Two items in separate export
        // files land on one primary key once both are redacted to the same
        // constant, but keep distinct GSI keys. The overwritten item's index
        // row must go with it, exactly as when a model rebuilt the key.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        let data_dir = source.join("App").join("data");
        std::fs::create_dir_all(&data_dir).unwrap();
        for (file, email, order) in [
            ("00000000.json", "a@x.co", "1"),
            ("00000001.json", "b@y.co", "2"),
        ] {
            std::fs::write(
                data_dir.join(file),
                format!(
                    r#"{{"Item": {{"pk": {{"S": "CUSTOMER#{email}"}}, "sk": {{"S": "ORDER"}}, "gs1pk": {{"S": "ORDER#{order}"}}, "gs1sk": {{"S": "ORDER"}}, "orderId": {{"S": "{order}"}}}}}}"#
                ) + "\n",
            )
            .unwrap();
        }

        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "begins_with(pk, :customer)"
values = { ":customer" = "CUSTOMER#" }
path = "pk"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("rewrites a key attribute directly")),
            "the rule on a key is the trigger under test: {:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let base = scan_all(&db, "App");
        assert_eq!(base.len(), 1, "the two collapsed onto one row");
        assert_eq!(string_attr(&base[0], "pk"), "[REDACTED]");

        let indexed = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "App".to_string(),
                index_name: Some("GSI1".to_string()),
                ..Default::default()
            })
            .unwrap()
            .items
            .unwrap();
        assert_eq!(
            indexed.len(),
            1,
            "the overwritten item's index row must go with it, got {indexed:?}"
        );
        assert_eq!(
            string_attr(&indexed[0], "gs1pk"),
            string_attr(&base[0], "gs1pk")
        );
    }

    #[test]
    fn test_mixed_rules_on_a_consistency_field_are_reported() {
        // A seeded fake derives its value and skips the consistency map, so
        // pairing it with an unseeded rule on the same field means one input
        // can leave with two values. Nothing in the output shows that.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}, "email": {"S": "a@x.co"}, "vip": {"BOOL": true}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        // SAFETY: single-threaded test, no concurrent env reads
        unsafe { std::env::set_var("TEST_MIXED_SEED", "mixed-seed-0123456789") };
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(vip)"
path = "email"
action = { type = "fake", generator = "safe_email", seed_env = "TEST_MIXED_SEED" }

[[rules]]
match = "attribute_not_exists(vip)"
path = "email"
action = { type = "fake", generator = "safe_email" }

[consistency]
fields = ["email"]
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("'email'") && w.contains("do not agree")),
            "expected the mixed-rule warning: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn test_consistent_rules_on_a_consistency_field_are_quiet() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}, "email": {"S": "a@x.co"}}}"#],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }

[consistency]
fields = ["email"]
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert!(
            !summary.warnings.iter().any(|w| w.contains("do not agree")),
            "one rule shape should not warn: {:?}",
            summary.warnings
        );
    }

    /// A OneTable model where the order keys on the customer's address under
    /// a different attribute name, which is the ordinary single-table join.
    fn differently_named_source_model(path: &std::path::Path) {
        std::fs::write(
            path,
            r#"{
                "format": "onetable:1.1.0",
                "indexes": { "primary": { "hash": "pk", "sort": "sk" } },
                "params": { "typeField": "_type" },
                "models": {
                    "Customer": {
                        "pk": { "type": "string", "value": "CUSTOMER#${email}" },
                        "sk": { "type": "string", "value": "PROFILE" },
                        "email": { "type": "string" }
                    },
                    "Order": {
                        "pk": { "type": "string", "value": "CUSTOMER#${customerEmail}" },
                        "sk": { "type": "string", "value": "ORDER#${orderId}" },
                        "customerEmail": { "type": "string" },
                        "orderId": { "type": "string" }
                    }
                }
            }"#,
        )
        .unwrap();
    }

    #[test]
    fn test_a_sibling_keyed_on_an_untouched_attribute_still_breaks_the_join() {
        // Only the customer's address has a rule. The order keeps
        // `customerEmail` as it arrived, so its partition still holds the
        // real address while the customer has moved to a fake one: the join
        // is broken and personal data is left in a key.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        let model_file = tmp.path().join("model.json");
        let order = r#"{"Item": {"_type": {"S": "Order"}, "pk": {"S": "CUSTOMER#a@x.co"}, "sk": {"S": "ORDER#1"}, "customerEmail": {"S": "a@x.co"}, "orderId": {"S": "1"}}}"#;

        setup_export_dir(&source, "App", &[CUSTOMER_ITEM, order]);
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(&rules_file, FAKE_EMAIL_RULE).unwrap();
        differently_named_source_model(&model_file);

        let err = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("output.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(model_file),
        })
        .unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("entity 'Customer' and entity 'Order'"),
            "{msg}"
        );
        assert!(msg.contains("same attribute name"), "{msg}");
        assert!(
            !tmp.path().join("output.db").exists(),
            "a failed import must not leave a half-anonymised database"
        );
    }

    #[test]
    fn test_a_rebuilt_key_landing_on_an_unmatched_row_is_counted() {
        // The stranger matches no entity and keeps its keys. The user's sort
        // key is rebuilt onto exactly those keys, so the stranger's row is
        // overwritten, and that has to be counted like any other collision.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"pk": {"S": "account#acc1"}, "sk": {"S": "user#[REDACTED]"}, "note": {"S": "no type, no address"}}}"#,
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[single_table_schema("App")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .unwrap();

        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("1 items rendered the same primary key")),
            "the overwritten stranger must be counted: {:?}",
            summary.warnings
        );
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        assert_eq!(scan_all(&db, "App").len(), 1, "one row survived");
    }

    #[test]
    fn continue_on_error_with_nothing_refused_reports_and_stores_what_a_strict_import_does() {
        // Under the flag, an import with rules keeps what each item's rules
        // saw apart, so a refused item's can be dropped. With nothing refused,
        // the notices and rows have to come out as they do without the flag.
        let run = |continue_on_error: bool| {
            let tmp = tempfile::tempdir().unwrap();
            let source = tmp.path().join("export");
            let output = tmp.path().join("output.db");
            let schema_file = tmp.path().join("schema.json");
            let rules_file = tmp.path().join("rules.toml");
            setup_export_dir(
                &source,
                "App",
                &[
                    r#"{"Item": {"pk": {"S": "account#acc1"}, "sk": {"S": "user#[REDACTED]"}, "note": {"S": "no type, no address"}}}"#,
                    r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
                    r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#bob@example.com"}, "accountId": {"S": "acc1"}, "email": {"S": "bob@example.com"}}}"#,
                ],
            );
            create_schema_file(&schema_file, &[single_table_schema("App")]);
            std::fs::write(
                &rules_file,
                r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }
"#,
            )
            .unwrap();
            let summary = import::run(ImportCommand {
                source,
                output: Some(output.clone()),
                schema: schema_file,
                rules: Some(rules_file),
                tables: None,
                compress: false,
                force: false,
                continue_on_error,
                data_model: Some(onetable_fixture()),
            })
            .unwrap();
            let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
            let mut rows: Vec<String> = scan_all(&db, "App")
                .iter()
                .map(|row| {
                    let mut fields: Vec<String> =
                        row.iter().map(|(k, v)| format!("{k}={v:?}")).collect();
                    fields.sort();
                    fields.join(",")
                })
                .collect();
            rows.sort();
            (
                summary.warnings,
                summary.total_items,
                summary.total_refused,
                rows,
            )
        };
        let strict = run(false);
        let lenient = run(true);
        assert!(!strict.0.is_empty(), "the fixture raises notices");
        assert_eq!(strict.3.len(), 1, "all three land on one redacted key");
        assert_eq!(lenient.2, 0, "nothing refused");
        assert_eq!(strict, lenient);
    }

    fn mixed_rule_import(tmp: &std::path::Path, rules_toml: &str) -> import::ImportSummary {
        let source = tmp.join("export");
        let schema_file = tmp.join("schema.json");
        let rules_file = tmp.join("rules.toml");
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "U#1"}, "sk": {"S": "P"}, "email": {"S": "a@x.co"}, "vip": {"BOOL": true}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(&rules_file, rules_toml).unwrap();
        import::run(ImportCommand {
            source,
            output: Some(tmp.join("out.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap()
    }

    #[test]
    fn test_two_seeds_on_a_consistency_field_are_reported() {
        // Two seeded rules look alike, but the seed is part of the
        // derivation, so the same address leaves with a different value under
        // each. The message counts the seeds rather than printing them.
        // SAFETY: these names are used by this test alone
        unsafe {
            std::env::set_var("TEST_TWO_SEEDS_A", "seed-alpha-0123456789");
            std::env::set_var("TEST_TWO_SEEDS_B", "seed-bravo-0123456789");
        }
        let rules = |second: &str| {
            format!(
                r#"
[[rules]]
match = "attribute_exists(vip)"
path = "email"
action = {{ type = "fake", generator = "safe_email", seed_env = "TEST_TWO_SEEDS_A" }}

[[rules]]
match = "attribute_not_exists(vip)"
path = "email"
action = {{ type = "fake", generator = "safe_email", seed_env = "{second}" }}

[consistency]
fields = ["email"]
"#
            )
        };

        let tmp = tempfile::tempdir().unwrap();
        let summary = mixed_rule_import(tmp.path(), &rules("TEST_TWO_SEEDS_B"));
        let warning = summary
            .warnings
            .iter()
            .find(|w| w.contains("'email'") && w.contains("do not agree"))
            .unwrap_or_else(|| panic!("expected the mixed-rule warning: {:?}", summary.warnings));
        assert!(
            warning.contains("(seed 1)") && warning.contains("(seed 2)"),
            "{warning}"
        );
        assert!(
            !warning.contains("seed-alpha") && !warning.contains("seed-bravo"),
            "neither seed must be printed: {warning}"
        );

        // The same seed twice is one shape, and stays quiet.
        let tmp = tempfile::tempdir().unwrap();
        let summary = mixed_rule_import(tmp.path(), &rules("TEST_TWO_SEEDS_A"));
        assert!(
            !summary.warnings.iter().any(|w| w.contains("do not agree")),
            "one seed under two names is one derivation: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn test_two_salts_on_a_consistency_field_are_reported() {
        // SAFETY: these names are used by this test alone
        unsafe {
            std::env::set_var("TEST_TWO_SALTS_A", "salt-alpha-0123456789");
            std::env::set_var("TEST_TWO_SALTS_B", "salt-bravo-0123456789");
        }
        let tmp = tempfile::tempdir().unwrap();
        let summary = mixed_rule_import(
            tmp.path(),
            r#"
[[rules]]
match = "attribute_exists(vip)"
path = "email"
action = { type = "hash", salt_env = "TEST_TWO_SALTS_A" }

[[rules]]
match = "attribute_not_exists(vip)"
path = "email"
action = { type = "hash", salt_env = "TEST_TWO_SALTS_B" }

[consistency]
fields = ["email"]
"#,
        );
        let warning = summary
            .warnings
            .iter()
            .find(|w| w.contains("'email'") && w.contains("do not agree"))
            .unwrap_or_else(|| panic!("expected the mixed-rule warning: {:?}", summary.warnings));
        assert!(
            warning.contains("(salt 1)") && warning.contains("(salt 2)"),
            "{warning}"
        );
        assert!(
            !warning.contains("salt-alpha") && !warning.contains("salt-bravo"),
            "neither salt must be printed: {warning}"
        );
    }

    /// Two users, a rules file, and an output nobody should trust.
    fn run_with_rule(rule_toml: &str) -> dynoxide::import::ImportSummary {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "alice@real.co.uk"}}}"#,
                r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}, "email": {"S": "bob@real.co.uk"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(&rules_file, rule_toml).unwrap();

        import::run(ImportCommand {
            source,
            output: Some(output),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap()
    }

    #[test]
    fn a_misspelt_path_is_reported_rather_than_passing_for_a_clean_run() {
        // The whole failure this warning exists for: the run reports a full
        // item count and exits 0, while every address it was pointed at is
        // still in the output.
        let summary = run_with_rule(
            r#"
    [[rules]]
    match = "attribute_exists(pk)"
    path = "emial"
    action = { type = "redact" }
    "#,
        );

        assert_eq!(summary.total_items, 2, "the import still succeeded");
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("rule 1") && w.contains("rewrote none of them")),
            "a rule that rewrote nothing must say so: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn a_match_expression_that_fits_nothing_is_reported() {
        let summary = run_with_rule(
            r#"
    [[rules]]
    match = "attribute_exists(no_such_attribute)"
    path = "email"
    action = { type = "redact" }
    "#,
        );

        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("rule 1") && w.contains("matched no item")),
            "a rule that matched nothing must say so: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn a_rule_that_anonymised_nothing_is_recorded_as_an_exposure() {
        // The exit code reads this list, not the prose, so it has to carry
        // the shape a misspelt path takes.
        let summary = run_with_rule(
            r#"
[[rules]]
match = "attribute_exists(pk)"
path = "emial"
action = { type = "redact" }
"#,
        );
        assert!(
            !summary.exposures.is_empty(),
            "a run that anonymised nothing left originals in the output: {:?}",
            summary.warnings
        );
        for exposure in &summary.exposures {
            assert!(
                summary.warnings.contains(exposure),
                "an exposure is a warning too, so the printed summary still shows it"
            );
        }
    }

    #[test]
    fn a_clean_run_records_no_exposure() {
        // The other direction. If an ordinary import reported one, every
        // pipeline would fail and the flag would become the default.
        let summary = run_with_rule(
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }
"#,
        );
        assert!(
            summary.exposures.is_empty(),
            "nothing survived, so nothing to report: {:?}",
            summary.exposures
        );
    }

    #[test]
    fn the_cli_exits_three_when_an_original_value_reached_the_output() {
        // Nothing else in this file runs the binary, so the exit code has
        // never been asserted. A run that says real data got through and then
        // exits 0 is a failure that looks exactly like a success.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@real.co.uk"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(
            &rules_file,
            "[[rules]]\nmatch = \"attribute_exists(pk)\"\npath = \"emial\"\naction = { type = \"redact\" }\n",
        )
        .unwrap();

        let run = |extra: &[&str]| {
            let out = tmp.path().join(format!("out{}.db", extra.len()));
            std::process::Command::new(env!("CARGO_BIN_EXE_dynoxide"))
                .arg("import")
                .arg("--source")
                .arg(&source)
                .arg("--schema")
                .arg(&schema_file)
                .arg("--rules")
                .arg(&rules_file)
                .arg("--output")
                .arg(&out)
                .args(extra)
                .output()
                .expect("the binary runs")
        };

        let refused = run(&[]);
        assert_eq!(
            refused.status.code(),
            Some(3),
            "stderr: {}",
            String::from_utf8_lossy(&refused.stderr)
        );

        let accepted = run(&["--accept-exposure"]);
        assert_eq!(
            accepted.status.code(),
            Some(0),
            "the flag is the way past: {}",
            String::from_utf8_lossy(&accepted.stderr)
        );
    }

    #[test]
    fn continue_on_error_covers_the_last_batch_of_a_table() {
        // A batch is 10,000 items, so a small file is flushed once, after
        // the loop. That flush used to fail the run whatever the flag said,
        // while a failure inside the loop was tolerated.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}}}"#,
                // No key attributes at all: the insert rejects it.
                r#"{"Item": {"name": {"S": "no keys"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        let run = |continue_on_error: bool, name: &str| {
            import::run(ImportCommand {
                source: source.clone(),
                output: Some(tmp.path().join(name)),
                schema: schema_file.clone(),
                rules: None,
                tables: None,
                compress: false,
                force: false,
                continue_on_error,
                data_model: None,
            })
        };

        let strict = run(false, "strict.db");
        assert!(
            strict.is_err(),
            "without the flag the bad batch fails the run"
        );

        let lenient = run(true, "lenient.db").expect("with the flag the run completes");
        assert!(
            lenient
                .warnings
                .iter()
                .any(|w| w.starts_with("table 'Users': skipped an item with no key")),
            "and the item left out is reported rather than lost: {:?}",
            lenient.warnings
        );
        assert_eq!(lenient.total_items, 1, "the sound item lands");
        assert_eq!(lenient.total_refused, 1);
    }

    #[test]
    fn an_item_left_out_has_no_join_for_a_later_batch_to_break() {
        // The customer has no sort key, so the import refuses it and, under
        // --continue-on-error, leaves it out: it never reaches the output.
        // The order in the next file shares the customer's original
        // partition. What the deriver saw of the customer's rebuilt key used
        // to outlive the rollback of its batch, so the order was compared
        // against a row that was never written and the run failed as a
        // broken join.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        let model_file = tmp.path().join("model.json");
        let customer_without_sk = r#"{"Item": {"_type": {"S": "Customer"}, "pk": {"S": "CUSTOMER#a@x.co"}, "email": {"S": "a@x.co"}}}"#;
        let order = r#"{"Item": {"_type": {"S": "Order"}, "pk": {"S": "CUSTOMER#a@x.co"}, "sk": {"S": "ORDER#1"}, "customerEmail": {"S": "a@x.co"}, "orderId": {"S": "1"}}}"#;

        setup_export_dir(&source, "App", &[customer_without_sk]);
        std::fs::write(
            source.join("App").join("data").join("00000001.json"),
            format!("{order}\n"),
        )
        .unwrap();
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(&rules_file, FAKE_EMAIL_RULE).unwrap();
        differently_named_source_model(&model_file);

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: true,
            data_model: Some(model_file),
        })
        .expect("a row that never reached the output has no join to break");
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.starts_with("table 'App': skipped the item with key {\"pk\":")),
            "the item left out is still reported: {:?}",
            summary.warnings
        );

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let items = scan_all(&db, "App");
        assert_eq!(items.len(), 1, "only the order landed: {items:?}");
        assert_eq!(string_attr(&items[0], "sk"), "ORDER#1");
    }

    #[test]
    fn an_item_left_out_has_no_masked_value_to_expose() {
        // The short nickname is no longer than the characters the mask
        // keeps, so the mask hands it back whole. It sits in a row with no
        // keys, which the import refuses and, under --continue-on-error,
        // leaves out, so it never reaches the output. The row beside it
        // lands, its longer nickname masked. Before the import left out
        // only the refused row, the whole batch rolled back, and the run
        // used to end as an exposure all the same, over a value in a row it
        // never wrote.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "nick": {"S": "Roberta"}}}"#,
                r#"{"Item": {"nick": {"S": "Bob"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(nick)"
path = "nick"
action = { type = "mask", keep_last = 4 }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: true,
            data_model: None,
        })
        .expect("the flag carries the run past the refused item");
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.starts_with("table 'Users': skipped an item with no key")),
            "{:?}",
            summary.warnings
        );
        assert_eq!(summary.total_items, 1, "only the refused row is left out");
        assert!(
            summary.exposures.is_empty(),
            "the short nickname was not written, so no original reached the output: {:?}",
            summary.exposures
        );
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        let items = scan_all(&db, "Users");
        assert_eq!(items.len(), 1);
        assert_ne!(string_attr(&items[0], "nick"), "Roberta");
    }

    #[test]
    fn an_item_left_out_has_no_work_for_a_rule_to_count() {
        // Each file is flushed as its own batch. The first holds a row the
        // rule does not match. The second holds the only row it does match,
        // which has no keys, beside a sound row the rule does not match. The
        // import refuses the row with no keys and, under
        // --continue-on-error, leaves it out, so the rule rewrote nothing
        // that reached the output. Counting the row it rewrote there would
        // let a rule that anonymised nothing in the output pass for one that
        // had done its job.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");

        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}}}"#],
        );
        std::fs::write(
            source.join("Users").join("data").join("00000001.json"),
            concat!(
                r#"{"Item": {"pk": {"S": "USER#2"}, "sk": {"S": "PROFILE"}}}"#,
                "\n",
                r#"{"Item": {"nick": {"S": "no keys at all"}}}"#,
                "\n",
            ),
        )
        .unwrap();
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(nick)"
path = "nick"
action = { type = "redact" }
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: true,
            data_model: None,
        })
        .expect("the flag carries the run past the refused item");
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.starts_with("table 'Users': skipped an item with no key")),
            "{:?}",
            summary.warnings
        );
        assert_eq!(
            summary.total_items, 2,
            "every row but the refused one landed"
        );
        assert!(
            summary
                .exposures
                .iter()
                .any(|e| e.contains("matched no item")),
            "the rule rewrote nothing that reached the output, and the run has to say so: {:?}",
            summary.exposures
        );
        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        assert_eq!(scan_all(&db, "Users").len(), 2);
    }

    #[test]
    fn a_compressed_import_leaves_nothing_but_the_archive_at_the_output() {
        // Compression now happens before the rename, so the uncompressed
        // database never sits at the output path. This pins the shape the
        // reordering produces; a compression failure part-way is not
        // injectable from here, so the ordering itself is what the code
        // comment carries.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let output = tmp.path().join("output.db");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}}}"#],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: true,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        let archive = output.with_extension("db.zst");
        assert_eq!(summary.output_path.as_deref(), Some(archive.as_path()));
        assert!(archive.exists(), "the archive is the output");
        assert!(
            !output.exists(),
            "and nothing uncompressed was ever put there"
        );
        let leftovers: Vec<_> = std::fs::read_dir(tmp.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".tmp"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "no temp files left behind: {leftovers:?}"
        );
    }

    #[test]
    fn a_rule_scoped_to_a_table_left_out_is_not_an_exposure() {
        // A shared rules file run with --tables: the rule for the table left
        // out matched nothing here, which is not a value left behind.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@real.co.uk"}}}"#,
            ],
        );
        // Orders is a table the schema file knows; --tables is what leaves
        // it out of this run.
        create_schema_file(
            &schema_file,
            &[simple_table_schema("Users"), simple_table_schema("Orders")],
        );
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }

[[rules]]
match = "attribute_exists(amount)"
path = "amount"
action = { type = "redact" }
tables = ["Orders"]
"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: Some(vec!["Users".to_string()]),
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        })
        .unwrap();

        assert!(
            summary.exposures.is_empty(),
            "the Orders rule had nothing to do here: {:?}",
            summary.exposures
        );
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("rule 2") && w.contains("scoped to 'Orders'")),
            "but it is said: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn a_rule_scoped_to_a_table_the_schema_does_not_have_is_refused() {
        // A misspelt table name scopes the rule to nothing. Filed as "not
        // applied" it would read like a table left out on purpose, and the
        // run would exit 0 with the attribute untouched. So it is refused
        // before any data is read, the way a blank name already is.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@real.co.uk"}}}"#,
            ],
        );
        setup_export_dir(
            &source,
            "Orders",
            &[r#"{"Item": {"pk": {"S": "ORDER#1"}, "sk": {"S": "ORDER"}, "amount": {"N": "9"}}}"#],
        );
        create_schema_file(
            &schema_file,
            &[simple_table_schema("Orders"), simple_table_schema("Users")],
        );
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "redact" }

[[rules]]
match = "attribute_exists(amount)"
path = "amount"
action = { type = "redact" }
tables = ["Orderz"]
"#,
        )
        .unwrap();

        let result = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: Some(rules_file),
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: None,
        });

        let err = match result {
            Err(err) => err.to_string(),
            Ok(summary) => panic!(
                "a table the schema file does not have must be refused, but the run finished \
                 with {:?}",
                summary.warnings
            ),
        };
        assert!(
            err.contains("rule 2") && err.contains("amount") && err.contains("'Orderz'"),
            "the message names the rule, its path and the misspelt table: {err}"
        );
        assert!(
            err.contains("'Orders'") && err.contains("'Users'"),
            "and the tables the schema file does have: {err}"
        );
        assert!(
            !tmp.path().join("out.db").exists(),
            "nothing is written by a refused run"
        );
    }

    #[test]
    fn a_data_model_describes_one_table_so_a_multi_table_run_needs_tables() {
        // A OneTable model describes one table. Matched against a second
        // one, every row of it matches no entity and the run exits 3 for
        // data the model was never about. Refuse the pair up front, and let
        // --tables narrow the run to the table the model describes.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "gs1pk": {"S": "user#alice@example.com"}, "gs1sk": {"S": "user#"}, "accountId": {"S": "acc1"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        setup_export_dir(
            &source,
            "Sessions",
            &[
                r#"{"Item": {"pk": {"S": "SESSION#1"}, "sk": {"S": "SESSION"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(
            &schema_file,
            &[single_table_schema("App"), simple_table_schema("Sessions")],
        );
        std::fs::write(
            &rules_file,
            r#"
[[rules]]
match = "attribute_exists(email)"
path = "email"
action = { type = "fake", generator = "safe_email" }
"#,
        )
        .unwrap();
        let run = |name: &str, tables: Option<Vec<String>>| {
            import::run(ImportCommand {
                source: source.clone(),
                output: Some(tmp.path().join(name)),
                schema: schema_file.clone(),
                rules: Some(rules_file.clone()),
                tables,
                compress: false,
                force: false,
                continue_on_error: false,
                data_model: Some(onetable_fixture()),
            })
        };

        let err = match run("both.db", None) {
            Err(err) => err.to_string(),
            Ok(summary) => panic!(
                "a model against two tables must be refused, but the run finished with {:?}",
                summary.warnings
            ),
        };
        assert!(
            err.contains("'App'") && err.contains("'Sessions'") && err.contains("--tables"),
            "the message names the tables and the way through: {err}"
        );
        assert!(
            !tmp.path().join("both.db").exists(),
            "nothing is written by a refused run"
        );

        let summary = run("app.db", Some(vec!["App".to_string()]))
            .expect("narrowed to the table the model describes, the run goes ahead");
        assert_eq!(summary.total_items, 1);
        assert!(
            summary.exposures.is_empty(),
            "the model fits the one table it was given: {:?}",
            summary.exposures
        );
    }

    #[test]
    fn a_data_model_with_no_rules_is_not_read_for_its_templates() {
        // Without rules no key is rebuilt, so the model is never asked to
        // render one, and a template it could not have rendered is no reason
        // to fail work that never ran. The run says once that the model did
        // nothing, and that is all it says about it.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let model_file = tmp.path().join("model.json");
        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "Order"}, "pk": {"S": "CUSTOMER#a@x.co"}, "sk": {"S": "ORDER"}, "email": {"S": "a@x.co"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("App")]);
        std::fs::write(
            &model_file,
            r#"{
                "format": "onetable:1.1.0",
                "indexes": { "primary": { "hash": "pk", "sort": "sk" } },
                "params": { "typeField": "_type" },
                "models": {
                    "Order": {
                        "pk": { "type": "string", "value": "CUSTOMER#${email" },
                        "sk": { "type": "string", "value": "ORDER" },
                        "email": { "type": "string" }
                    }
                }
            }"#,
        )
        .unwrap();

        let summary = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(model_file),
        })
        .expect("a template nothing will render is no reason to fail");
        assert_eq!(summary.total_items, 1);
        assert!(
            summary
                .warnings
                .iter()
                .any(|w| w.contains("a data model was given but no rules")),
            "{:?}",
            summary.warnings
        );
        assert!(
            !summary.warnings.iter().any(|w| w.contains("template")),
            "nothing is said about templates the run never used: {:?}",
            summary.warnings
        );
    }

    #[test]
    fn a_data_model_with_no_rules_does_not_refuse_a_second_table() {
        // The refusal of a model over several tables exists because the
        // model would be matched against rows it was never about, and that
        // only happens when rules make it rebuild keys. A model given with
        // no rules, as a run that only serves the output does, rebuilds
        // nothing, so there is nothing to refuse.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "App",
            &[
                r#"{"Item": {"_type": {"S": "User"}, "pk": {"S": "account#acc1"}, "sk": {"S": "user#alice@example.com"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        setup_export_dir(
            &source,
            "Sessions",
            &[
                r#"{"Item": {"pk": {"S": "SESSION#1"}, "sk": {"S": "SESSION"}, "email": {"S": "alice@example.com"}}}"#,
            ],
        );
        create_schema_file(
            &schema_file,
            &[single_table_schema("App"), simple_table_schema("Sessions")],
        );

        let summary = import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("out.db")),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: false,
            data_model: Some(onetable_fixture()),
        })
        .expect("with no rules the model rebuilds nothing, so a second table is no problem");
        assert_eq!(summary.tables.len(), 2, "{:?}", summary.tables);
        assert_eq!(summary.total_items, 2);
    }

    #[test]
    fn force_is_judged_against_the_path_a_compressed_run_writes() {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "Users",
            &[r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}}}"#],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        let run = |name: &str, force: bool| {
            import::run(ImportCommand {
                source: source.clone(),
                output: Some(tmp.path().join(name)),
                schema: schema_file.clone(),
                rules: None,
                tables: None,
                compress: true,
                force,
                continue_on_error: false,
                data_model: None,
            })
        };

        // An existing archive is what --force protects.
        std::fs::write(tmp.path().join("taken.db.zst"), b"old").unwrap();
        let err = run("taken.db", false).unwrap_err().to_string();
        assert!(
            err.contains("taken.db.zst") && err.contains("--force"),
            "{err}"
        );
        run("taken.db", true).expect("with --force the archive is replaced");

        // A stray database at the uncompressed name is not in the way.
        std::fs::write(tmp.path().join("stray.db"), b"unrelated").unwrap();
        run("stray.db", false).expect("the run never writes stray.db");
        assert_eq!(
            std::fs::read(tmp.path().join("stray.db")).unwrap(),
            b"unrelated"
        );
    }

    #[cfg(feature = "mcp-server")]
    #[test]
    fn serving_is_refused_when_an_original_value_reached_the_output() {
        // The serve path used to print the warning and then serve the real
        // values. The gate has to run before any server exists, so this
        // process must exit 3 rather than sit listening.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let rules_file = tmp.path().join("rules.toml");
        setup_export_dir(
            &source,
            "Users",
            &[
                r#"{"Item": {"pk": {"S": "USER#1"}, "sk": {"S": "PROFILE"}, "email": {"S": "a@real.co.uk"}}}"#,
            ],
        );
        create_schema_file(&schema_file, &[simple_table_schema("Users")]);
        std::fs::write(
            &rules_file,
            "[[rules]]\nmatch = \"attribute_exists(pk)\"\npath = \"emial\"\naction = { type = \"redact\" }\n",
        )
        .unwrap();

        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_dynoxide"))
            .args(["import", "--mcp", "--source"])
            .arg(&source)
            .arg("--schema")
            .arg(&schema_file)
            .arg("--rules")
            .arg(&rules_file)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("the binary runs");

        // Poll rather than wait: if the gate failed to fire the process would
        // be serving, and the test must report that rather than hang.
        let started = std::time::Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break Some(status);
            }
            if started.elapsed() > std::time::Duration::from_secs(20) {
                let _ = child.kill();
                break None;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        };
        let status = status.expect("the process exited instead of serving");
        assert_eq!(status.code(), Some(3), "exit 3 before any server starts");
    }

    #[test]
    fn a_rule_that_did_its_job_says_nothing() {
        // The other direction. A warning that fires on every ordinary run is
        // a warning nobody reads.
        let summary = run_with_rule(
            r#"
    [[rules]]
    match = "attribute_exists(email)"
    path = "email"
    action = { type = "redact" }
    "#,
        );

        assert!(
            !summary.warnings.iter().any(|w| w.contains("rule 1")),
            "a rule that worked must stay quiet: {:?}",
            summary.warnings
        );
    }

    /// Two tables, each its own source file: `Small` holds one sound item, and
    /// `Big` holds a sound item and one over 400KB.
    fn import_with_an_oversized_item(
        continue_on_error: bool,
    ) -> Result<import::ImportSummary, import::ImportError> {
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        setup_export_dir(
            &source,
            "Small",
            &[r#"{"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}}}"#],
        );
        let oversized = format!(
            r#"{{"Item": {{"pk": {{"S": "big"}}, "sk": {{"S": "1"}}, "data": {{"S": "{}"}}}}}}"#,
            "x".repeat(409_600)
        );
        setup_export_dir(
            &source,
            "Big",
            &[
                r#"{"Item": {"pk": {"S": "sound"}, "sk": {"S": "1"}}}"#,
                &oversized,
            ],
        );
        create_schema_file(
            &schema_file,
            &[simple_table_schema("Small"), simple_table_schema("Big")],
        );
        import::run(ImportCommand {
            source,
            output: Some(tmp.path().join("output.db")),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error,
            data_model: None,
        })
    }

    #[test]
    fn an_item_over_400kb_fails_the_import() {
        let err =
            import_with_an_oversized_item(false).expect_err("an item over 400KB fails the run");
        assert_eq!(
            err.to_string(),
            "Batch import error for 'Big': Item size has exceeded the maximum allowed size \
             (the item with key {\"pk\":{\"S\":\"big\"},\"sk\":{\"S\":\"1\"}})"
        );
    }

    #[test]
    fn continue_on_error_leaves_out_only_an_item_over_400kb() {
        // The item over the limit is left out and named, the sound item
        // beside it is imported, and the import goes on.
        let summary = import_with_an_oversized_item(true).unwrap();
        let table = |name: &str| {
            summary
                .tables
                .iter()
                .find(|t| t.table_name == name)
                .map(|t| (t.items_imported, t.items_refused))
        };
        assert_eq!(table("Small"), Some((1, 0)));
        assert_eq!(table("Big"), Some((1, 1)));
        assert_eq!(summary.total_refused, 1);
        assert!(
            summary.warnings.iter().any(|w| w
                == "table 'Big': skipped the item with key {\"pk\":{\"S\":\"big\"},\"sk\":{\"S\":\"1\"}}, \
                    which the import refused: Item size has exceeded the maximum allowed size"),
            "{:?}",
            summary.warnings
        );
    }

    /// The ways the import refuses one item that the tests below put in the
    /// middle of 31: `(what, the refused item's extra attribute, the words
    /// of the refusal)`. The table has a global index on the string `gk`.
    const ONE_REFUSED_ITEM: &[(&str, &str, &str)] = &[
        (
            "an item over 400KB",
            "\"data\": {\"S\": \"<pad>\"}",
            "Item size has exceeded the maximum allowed size",
        ),
        (
            "an index key of the wrong type",
            "\"gk\": {\"N\": \"1\"}",
            "Type mismatch for Index Key gk",
        ),
    ];

    /// Import 31 items into a table with a global index, the 16th refused
    /// for `extra`, into `output`.
    fn import_31_with_one_refused(
        tmp: &std::path::Path,
        extra: &str,
        continue_on_error: bool,
    ) -> Result<import::ImportSummary, import::ImportError> {
        let source = tmp.join("export");
        let schema_file = tmp.join("schema.json");
        let lines: Vec<String> = (0..31)
            .map(|n| {
                if n == 15 {
                    let extra = extra.replace("<pad>", &"x".repeat(409_600));
                    format!(r#"{{"Item": {{"pk": {{"S": "item-{n:02}"}}, "sk": {{"S": "1"}}, {extra}}}}}"#)
                } else {
                    format!(
                        r#"{{"Item": {{"pk": {{"S": "item-{n:02}"}}, "sk": {{"S": "1"}}, "gk": {{"S": "g"}}}}}}"#
                    )
                }
            })
            .collect();
        let lines: Vec<&str> = lines.iter().map(String::as_str).collect();
        setup_export_dir(&source, "Indexed", &lines);
        create_schema_file(
            &schema_file,
            &[serde_json::json!({
                "Table": {
                    "TableName": "Indexed",
                    "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"}
                    ],
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "sk", "AttributeType": "S"},
                        {"AttributeName": "gk", "AttributeType": "S"}
                    ],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "byG",
                        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }
            })],
        );
        import::run(ImportCommand {
            source,
            output: Some(tmp.join("output.db")),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error,
            data_model: None,
        })
    }

    const REFUSED_KEY: &str = r#"the item with key {"pk":{"S":"item-15"},"sk":{"S":"1"}}"#;

    #[test]
    fn continue_on_error_imports_every_item_but_the_one_refused_and_names_it() {
        for (what, extra, words) in ONE_REFUSED_ITEM {
            let tmp = tempfile::tempdir().unwrap();
            let summary = import_31_with_one_refused(tmp.path(), extra, true)
                .unwrap_or_else(|e| panic!("{what}: the run goes on: {e}"));
            assert_eq!(summary.total_items, 30, "{what}");
            assert_eq!(summary.total_refused, 1, "{what}");
            assert_eq!(summary.tables[0].items_refused, 1, "{what}");
            let named: Vec<&String> = summary
                .warnings
                .iter()
                .filter(|w| w.starts_with("table 'Indexed': skipped "))
                .collect();
            assert_eq!(named.len(), 1, "{what}: {:?}", summary.warnings);
            assert!(
                named[0].contains(REFUSED_KEY) && named[0].contains(words),
                "{what}: {}",
                named[0]
            );

            let db =
                dynoxide::Database::new(tmp.path().join("output.db").to_str().unwrap()).unwrap();
            let items = scan_all(&db, "Indexed");
            assert_eq!(items.len(), 30, "{what}");
            assert!(
                !items.iter().any(|i| string_attr(i, "pk") == "item-15"),
                "{what}"
            );
            let indexed = db
                .scan(dynoxide::actions::scan::ScanRequest {
                    table_name: "Indexed".to_string(),
                    index_name: Some("byG".to_string()),
                    ..Default::default()
                })
                .unwrap()
                .items
                .unwrap();
            assert_eq!(
                indexed.len(),
                30,
                "{what}: every item imported is in the index"
            );
        }
    }

    #[test]
    fn without_continue_on_error_one_refused_item_fails_the_import_and_is_named() {
        for (what, extra, words) in ONE_REFUSED_ITEM {
            let tmp = tempfile::tempdir().unwrap();
            let err = import_31_with_one_refused(tmp.path(), extra, false)
                .expect_err("the import fails whole");
            let err = err.to_string();
            assert!(
                err.starts_with("Batch import error for 'Indexed': ")
                    && err.contains(words)
                    && err.ends_with(&format!("({REFUSED_KEY})")),
                "{what}: {err}"
            );
            assert!(
                !tmp.path().join("output.db").exists(),
                "{what}: nothing is written"
            );
        }
    }

    #[test]
    fn an_item_whose_key_a_refused_item_repeats_keeps_its_index_entry() {
        // A plain import writes only the last item under a key to the
        // indexes. When that last item is refused and left out, the earlier
        // one is the item stored, and it has to be in the index too.
        let tmp = tempfile::tempdir().unwrap();
        let source = tmp.path().join("export");
        let schema_file = tmp.path().join("schema.json");
        let output = tmp.path().join("output.db");
        setup_export_dir(
            &source,
            "Indexed",
            &[
                r#"{"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "gk": {"S": "g"}}}"#,
                r#"{"Item": {"pk": {"S": "a"}, "sk": {"S": "1"}, "gk": {"N": "1"}}}"#,
            ],
        );
        create_schema_file(
            &schema_file,
            &[serde_json::json!({
                "Table": {
                    "TableName": "Indexed",
                    "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
                    "KeySchema": [
                        {"AttributeName": "pk", "KeyType": "HASH"},
                        {"AttributeName": "sk", "KeyType": "RANGE"}
                    ],
                    "AttributeDefinitions": [
                        {"AttributeName": "pk", "AttributeType": "S"},
                        {"AttributeName": "sk", "AttributeType": "S"},
                        {"AttributeName": "gk", "AttributeType": "S"}
                    ],
                    "GlobalSecondaryIndexes": [{
                        "IndexName": "byG",
                        "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                        "Projection": {"ProjectionType": "ALL"}
                    }]
                }
            })],
        );
        let summary = import::run(ImportCommand {
            source,
            output: Some(output.clone()),
            schema: schema_file,
            rules: None,
            tables: None,
            compress: false,
            force: false,
            continue_on_error: true,
            data_model: None,
        })
        .unwrap();
        assert_eq!(summary.total_refused, 1);

        let db = dynoxide::Database::new(output.to_str().unwrap()).unwrap();
        assert_eq!(scan_all(&db, "Indexed").len(), 1);
        let indexed = db
            .scan(dynoxide::actions::scan::ScanRequest {
                table_name: "Indexed".to_string(),
                index_name: Some("byG".to_string()),
                ..Default::default()
            })
            .unwrap()
            .items
            .unwrap();
        assert_eq!(indexed.len(), 1, "the item stored is in the index");
    }
}
