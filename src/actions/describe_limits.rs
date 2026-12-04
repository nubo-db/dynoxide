//! DescribeLimits: the account's capacity quotas in the region.
//!
//! Dynoxide has no account, and nothing it does is held to these figures:
//! CreateTable and UpdateTable accept throughput above them. The figures are
//! DynamoDB's initial default quotas, from the "Quotas in Amazon DynamoDB"
//! page of the developer guide (read on 2 December 2026): 40,000 read and
//! 40,000 write capacity units per table, and 80,000 of each per account.

use crate::errors::Result;
use serde::{Deserialize, Serialize};

/// The most read capacity units a table and its indexes may provision.
pub const TABLE_MAX_READ_CAPACITY_UNITS: u64 = 40_000;
/// The most write capacity units a table and its indexes may provision.
pub const TABLE_MAX_WRITE_CAPACITY_UNITS: u64 = 40_000;
/// The most read capacity units every provisioned table together may hold.
pub const ACCOUNT_MAX_READ_CAPACITY_UNITS: u64 = 80_000;
/// The most write capacity units every provisioned table together may hold.
pub const ACCOUNT_MAX_WRITE_CAPACITY_UNITS: u64 = 80_000;

/// DescribeLimits takes no members. Any sent are ignored, as DynamoDB
/// ignores members an operation doesn't have.
#[derive(Debug, Default, Deserialize)]
pub struct DescribeLimitsRequest {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeLimitsResponse {
    #[serde(rename = "AccountMaxReadCapacityUnits")]
    pub account_max_read_capacity_units: u64,
    #[serde(rename = "AccountMaxWriteCapacityUnits")]
    pub account_max_write_capacity_units: u64,
    #[serde(rename = "TableMaxReadCapacityUnits")]
    pub table_max_read_capacity_units: u64,
    #[serde(rename = "TableMaxWriteCapacityUnits")]
    pub table_max_write_capacity_units: u64,
}

pub fn execute(_request: DescribeLimitsRequest) -> Result<DescribeLimitsResponse> {
    Ok(DescribeLimitsResponse {
        account_max_read_capacity_units: ACCOUNT_MAX_READ_CAPACITY_UNITS,
        account_max_write_capacity_units: ACCOUNT_MAX_WRITE_CAPACITY_UNITS,
        table_max_read_capacity_units: TABLE_MAX_READ_CAPACITY_UNITS,
        table_max_write_capacity_units: TABLE_MAX_WRITE_CAPACITY_UNITS,
    })
}
