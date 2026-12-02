//! The partitions DynamoDB keeps a table or index in, as far as a read's
//! charge depends on them.
//!
//! A read that walks every partition of a table or index, a Scan or a
//! PartiQL SELECT DynamoDB answers with one, costs each partition what it
//! read from it rounded up to 4 KB by itself, and one unit for a partition it
//! read nothing from. That gives the whole-table charges captured in
//! eu-west-2 and us-east-1: 4 for on-demand tables of 3 to 100 small rows, 1
//! for a provisioned 5/5 table of 6, 27 for 100 rows of 1 KB under ten
//! partition keys, where one rounding of the whole table gives 25, and 251
//! for 1,000 rows of 1 KB, where it gives 249 (5, 6 and 13 November 2026).
//!
//! The partitions, and which one a key falls in, are as the 6 November
//! capture of parallel scans found them: an on-demand table has four and a
//! provisioned one `ceil(RCU / 3000 + WCU / 1000)`, a provisioned global index
//! as many as its own capacity gives, and partition `j` of `P` starts at
//! `j * floor(H / P)` of the key hash a parallel scan's segments use. A local
//! index lives in its table's partitions. A table that has grown past the
//! partitions it was created with is not modelled.

use std::collections::HashMap;

use crate::types::AttributeValue;

/// How many partitions DynamoDB keeps a table, or the global index named, in
/// when it is created.
pub(crate) fn partition_count(meta: &crate::storage::TableMetadata, gsi: Option<&str>) -> u32 {
    if meta.billing_mode.as_deref() == Some("PAY_PER_REQUEST") {
        return 4;
    }
    let units = |throughput: &serde_json::Value, name: &str| {
        throughput.get(name).and_then(|v| v.as_u64()).unwrap_or(0)
    };
    let throughput: Option<serde_json::Value> = match gsi {
        Some(name) => meta
            .gsi_definitions
            .as_deref()
            .and_then(|json| serde_json::from_str::<Vec<serde_json::Value>>(json).ok())
            .and_then(|indexes| {
                indexes
                    .into_iter()
                    .find(|gsi| gsi["IndexName"].as_str() == Some(name))
            })
            .map(|gsi| gsi["ProvisionedThroughput"].clone()),
        None => meta
            .provisioned_throughput
            .as_deref()
            .and_then(|json| serde_json::from_str(json).ok()),
    };
    let Some(throughput) = throughput else {
        return 1;
    };
    // ceil(RCU / 3000 + WCU / 1000), in whole numbers.
    let thousandths = units(&throughput, "ReadCapacityUnits")
        .saturating_add(units(&throughput, "WriteCapacityUnits").saturating_mul(3));
    u32::try_from(thousandths.div_ceil(3000).max(1)).unwrap_or(u32::MAX)
}

/// What a read took from each partition of a table or index, in bytes.
pub(crate) struct PartitionTally {
    partitions: u32,
    held: HashMap<u32, usize>,
}

impl PartitionTally {
    pub(crate) fn new(partitions: u32) -> Self {
        Self {
            partitions: partitions.max(1),
            held: HashMap::new(),
        }
    }

    /// Count `bytes` read from the partition `partition_key` falls in, placed
    /// by the full 128-bit digest of the key.
    pub(crate) fn add(&mut self, partition_key: Option<&AttributeValue>, bytes: usize) {
        let digest = partition_key
            .map(|key| crate::storage::partition_key_digest(&[key]))
            .and_then(|digest| crate::storage::digest_value(&digest))
            .unwrap_or(0);
        let partition = crate::storage::partition_of(digest, self.partitions);
        *self.held.entry(partition).or_default() += bytes;
    }

    /// Count `bytes` read from a row whose stored digest is `stored`, placed
    /// by that digest without hashing the key again. A row whose stored
    /// digest isn't one, which only a key that could not be read back leaves,
    /// is placed by `partition_key` as [`add`](Self::add) places it.
    pub(crate) fn add_stored(
        &mut self,
        stored: &str,
        partition_key: Option<&AttributeValue>,
        bytes: usize,
    ) {
        match crate::storage::digest_value(stored) {
            Some(digest) => {
                let partition = crate::storage::partition_of(digest, self.partitions);
                *self.held.entry(partition).or_default() += bytes;
            }
            None => self.add(partition_key, bytes),
        }
    }

    /// How many partitions the read took nothing from.
    pub(crate) fn untouched(&self) -> u32 {
        self.partitions
            .saturating_sub(u32::try_from(self.held.len()).unwrap_or(u32::MAX))
    }

    /// Strongly consistent read units for a read of every partition: each
    /// one's bytes rounded up to 4 KB by itself, and one unit for each it took
    /// nothing from.
    pub(crate) fn units(&self) -> f64 {
        f64::from(self.untouched())
            + self
                .held
                .values()
                .map(|&bytes| crate::types::read_capacity_units(bytes))
                .sum::<f64>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_fall_in_the_partitions_a_parallel_scan_of_four_found_them_in() {
        // The 46 rows of an on-demand table by partition key, and how many of
        // them each of four segments returned, which on an on-demand table are
        // its four partitions. Captured eu-west-2 and us-east-1, 2026-11-06.
        let mut tally = PartitionTally::new(4);
        let keys = ["k"; 4]
            .into_iter()
            .map(String::from)
            .chain((0..39).map(|i| format!("p{i:02}")))
            .chain(["big"; 3].into_iter().map(String::from));
        for key in keys {
            tally.add(Some(&AttributeValue::S(key)), 1);
        }
        let held: Vec<usize> = (0..4)
            .map(|p| tally.held.get(&p).copied().unwrap_or(0))
            .collect();
        assert_eq!(held, [9, 11, 14, 12]);
    }
}
