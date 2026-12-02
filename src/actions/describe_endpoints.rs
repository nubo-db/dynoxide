//! DescribeEndpoints: the address a client should send its requests to.
//!
//! DynamoDB answers with its regional endpoint. Dynoxide answers with the
//! host and port the request was sent to, so a client that follows the
//! answer stays on Dynoxide (see `request_address`). Called without a
//! request address, from the typed Rust API or an MCP tool, it answers
//! `localhost`.

use crate::errors::Result;
use serde::{Deserialize, Serialize};

/// How long a client may keep the answer, in minutes: a day.
pub const CACHE_PERIOD_IN_MINUTES: u64 = 1_440;

/// DescribeEndpoints takes no members. Any sent are ignored.
#[derive(Debug, Default, Deserialize)]
pub struct DescribeEndpointsRequest {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Endpoint {
    #[serde(rename = "Address")]
    pub address: String,
    #[serde(rename = "CachePeriodInMinutes")]
    pub cache_period_in_minutes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DescribeEndpointsResponse {
    #[serde(rename = "Endpoints")]
    pub endpoints: Vec<Endpoint>,
}

pub fn execute(_request: DescribeEndpointsRequest) -> Result<DescribeEndpointsResponse> {
    Ok(DescribeEndpointsResponse {
        endpoints: vec![Endpoint {
            address: crate::request_address::current(),
            cache_period_in_minutes: CACHE_PERIOD_IN_MINUTES,
        }],
    })
}
