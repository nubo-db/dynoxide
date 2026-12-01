//! A table's ARN given where a request names its table.
//!
//! DynamoDB takes `arn:aws:dynamodb:<region>:<account>:table/<name>` wherever
//! a request has a `TableName`, a `RequestItems` key included, and addresses
//! the table the bare name does. A value is read as an ARN when it starts
//! `arn:`, in lower case; anything else is held to the table-name rules, so
//! `ARN:...`, `urn:...` and `name/x` get the answers a malformed name always
//! got.
//!
//! [`read`] is the one reader. It checks the ARN a segment at a time and names
//! the first fault as DynamoDB words it. The wording, and which faults are
//! validation errors, were captured on DynamoDB in eu-west-2 and us-west-2 on
//! 2026-11-29, one fault to an ARN. Every fault but one was sent to GetItem,
//! PutItem and DescribeTable: a table name of more than 255 characters was
//! sent to nothing, and is worded after the too-short one. Five of the
//! faults (another region, an unknown resource type, an index's ARN, a
//! stream's ARN and an empty vendor) were also sent to UpdateItem,
//! DeleteItem, Query, Scan, the batch operations, the transactions,
//! UpdateTable and DescribeTimeToLive, and the rest are worded on each of
//! those the way it worded the five. CreateTable, UpdateTimeToLive and
//! DeleteTable were captured taking a sound ARN
//! (DeleteTable also refusing another region's, in us-west-2) and word a
//! faulty one as DescribeTable does. SearchVectors was not captured with an
//! ARN at all and words a faulty one as GetItem does. The order the segments
//! are checked in when an ARN breaks two of them is not captured: they are
//! taken left to right, after the shape of the whole.
//!
//! [`resolve`] is the boundary each handler applies once: it swaps a usable
//! ARN for the bare name, so everything after it works from the name, and
//! hands back how the request spelled the table for the answers that echo it.

use crate::errors::{DynoxideError, Result};
use crate::streams::LOCAL_ACCOUNT;

/// The constraint an ARN of the wrong shape is refused with.
const ARN_FORMAT: &str = "Valid ARN format is \
     'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
     where Resource name must have length less than or equal to 255, \
     Resource name must have length greater than or equal to 3, \
     Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+";

/// The constraint a batch request's `RequestItems` map puts on a key that
/// starts `arn:`, whatever is wrong with the ARN. A key that is a malformed
/// plain name keeps `validation::REQUEST_ITEMS_KEY_CONSTRAINT`.
const REQUEST_ITEMS_ARN_KEY_CONSTRAINT: &str = "Map keys must satisfy constraint: \
     [Valid resource name or resource arn must be given. Valid resource arn format is \
     'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
     where Resource name must have length less than or equal to 255, \
     Resource name must have length greater than or equal to 3, \
     Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";

/// Which operations are reading the ARN. They word some faults differently
/// and disagree about two of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Plane {
    /// The item operations, the batch operations and the transactions.
    Data,
    /// CreateTable, DescribeTable, UpdateTable, DeleteTable and the two
    /// time-to-live operations.
    Control,
}

/// What is wrong with a value that starts `arn:`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    /// Not the shape of a table ARN: too few segments, an empty partition or
    /// vendor, an empty region on the data plane, or a resource that is not
    /// one type, one slash and one name. An index ARN and a stream ARN fail
    /// here, since they carry more after the table name.
    Format,
    /// A partition other than `aws`.
    Partition,
    /// A service other than `dynamodb`.
    Vendor,
    /// A region other than the request's own, whether or not such a region
    /// exists. On the control plane an empty region too.
    Region,
    /// An account that is not twelve digits, on the data plane.
    Subscriber,
    /// A resource type other than `table`, in that case.
    ResourceType,
    /// A table name of fewer than 3 characters, the empty name included.
    NameTooShort,
    /// A table name of more than 255 characters. DynamoDB's wording for it is
    /// not captured; this follows the too-short one.
    NameTooLong,
    /// A table name outside `[a-zA-Z0-9_.-]+`.
    NamePattern,
}

impl Fault {
    fn constraint(self) -> &'static str {
        match self {
            Fault::Format => ARN_FORMAT,
            Fault::Partition => "Invalid AWS partition",
            Fault::Vendor => "Invalid vendor code",
            Fault::Region => "Invalid AWS region",
            Fault::Subscriber => "Invalid subscriber ID",
            Fault::ResourceType => "Invalid resource type",
            Fault::NameTooShort => "Table name of ARN must have length greater than or equal to 3",
            Fault::NameTooLong => "Table name of ARN must have length less than or equal to 255",
            Fault::NamePattern => {
                "Table name of ARN must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
            }
        }
    }

    /// The fault as one entry of a request's validation errors, for the ARN
    /// `value` given at `path`.
    ///
    /// The data plane words every fault as a constraint on the member. The
    /// control plane does the same for a fault in the ARN's shape or in the
    /// table name, and names a faulty partition, vendor, region or resource
    /// type first with the ARN quoted after it.
    fn error(self, value: &str, path: &str, plane: Plane) -> String {
        let named_first = matches!(
            self,
            Fault::Partition | Fault::Vendor | Fault::Region | Fault::ResourceType
        );
        if plane == Plane::Control && named_first {
            format!("{} in '{value}'", self.constraint())
        } else {
            format!(
                "Value '{value}' at '{path}' failed to satisfy constraint: {}",
                self.constraint()
            )
        }
    }
}

/// A table ARN that passed every check [`read`] makes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TableArn<'a> {
    /// The table the ARN names.
    pub(crate) table_name: &'a str,
    /// The ARN's account: twelve digits on the data plane, anything on the
    /// control plane.
    pub(crate) account: &'a str,
    /// Whether the ARN's account is this server's. DynamoDB refuses another
    /// account's ARN as an authorisation failure, not a validation one, so it
    /// is not a [`Fault`].
    pub(crate) own_account: bool,
}

/// Whether `value` is read as an ARN, not as a table name.
pub(crate) fn is_arn(value: &str) -> bool {
    value.starts_with("arn:")
}

/// Read `value`, which must start `arn:`, as the ARN of a table in the
/// region the request in hand is answered for.
pub(crate) fn read(value: &str, plane: Plane) -> std::result::Result<TableArn<'_>, Fault> {
    // The resource is everything after the fifth colon, so a colon inside it
    // is part of the table name, which the name's pattern then refuses.
    let mut segments = value.splitn(6, ':');
    let (Some(_arn), Some(partition), Some(vendor), Some(region), Some(account), Some(resource)) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return Err(Fault::Format);
    };
    if partition.is_empty() || vendor.is_empty() {
        return Err(Fault::Format);
    }
    // The control plane reads an empty region as a wrong one.
    if region.is_empty() && plane == Plane::Data {
        return Err(Fault::Format);
    }
    let Some((resource_type, table_name)) = resource.split_once('/') else {
        return Err(Fault::Format);
    };
    if resource_type.is_empty() || table_name.contains('/') {
        return Err(Fault::Format);
    }

    if partition != "aws" {
        return Err(Fault::Partition);
    }
    if vendor != "dynamodb" {
        return Err(Fault::Vendor);
    }
    if !crate::region::with_current(|own| own == region) {
        return Err(Fault::Region);
    }
    let twelve_digits = account.len() == 12 && account.bytes().all(|b| b.is_ascii_digit());
    // The control plane answers a malformed account as it answers another
    // account's: access is denied.
    if !twelve_digits && plane == Plane::Data {
        return Err(Fault::Subscriber);
    }
    if resource_type != "table" {
        return Err(Fault::ResourceType);
    }
    let length = crate::validation::length_in_characters(table_name);
    if length < 3 {
        return Err(Fault::NameTooShort);
    }
    if length > 255 {
        return Err(Fault::NameTooLong);
    }
    if !table_name
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-' || c == '.')
    {
        return Err(Fault::NamePattern);
    }

    Ok(TableArn {
        table_name,
        account,
        own_account: account == LOCAL_ACCOUNT,
    })
}

/// The validation error for `value` at `path`, when `value` is an ARN with a
/// fault in it. `None` for an ARN with none; the caller has checked
/// [`is_arn`], and holds anything else to the table-name rules.
pub(crate) fn validation_error(value: &str, path: &str, plane: Plane) -> Option<String> {
    read(value, plane)
        .err()
        .map(|fault| fault.error(value, path, plane))
}

/// The refusal for a sound ARN naming an account other than this server's.
///
/// Captured on GetItem and PutItem, in the data plane's words, and on
/// DescribeTable, in the control plane's, which is also where a malformed
/// account was captured getting it; the other operations follow those.
///
/// Where it falls among a request's other faults depends on the operation
/// (captured eu-west-2 and us-west-2, 2026-11-30):
///
/// - The item operations, BatchGetItem and the transactions report every
///   fault the request shows by itself first, such as an expression that
///   does not parse, a missing key condition, a key given twice in a batch,
///   or a `ReturnConsumedCapacity` outside its enum, and are refused for the
///   account where the table would be looked up, so a fault that needs the
///   table's key schema is never reached. [`resolve`] and [`resolve_keys`]
///   leave such an ARN as it was sent, and [`refuse_another_account`] refuses
///   it in the table lookup.
/// - BatchWriteItem refuses it ahead of every other fault in the request,
///   and so does the control plane. SearchVectors was not captured with an
///   ARN at all and refuses it ahead of its own checks too.
///
/// Not captured: where it falls on an operation other than those, and
/// against a second ARN with a fault in it. A batch with a key that is not
/// usable is refused for that key.
fn other_account(plane: Plane) -> DynoxideError {
    DynoxideError::AccessDeniedException(
        match plane {
            Plane::Data => "The caller is not authorized to access the specified resource.",
            Plane::Control => "Access is denied",
        }
        .to_string(),
    )
}

/// Refuse `table_name` when it is a sound data-plane ARN for another account.
/// Called where an item operation, a batch or a transaction looks up its
/// table, and up front by BatchWriteItem and SearchVectors.
pub(crate) fn refuse_another_account(table_name: &str) -> Result<()> {
    if !is_arn(table_name) {
        return Ok(());
    }
    match read(table_name, Plane::Data) {
        Ok(arn) if !arn.own_account => Err(other_account(Plane::Data)),
        _ => Ok(()),
    }
}

/// The refusal for a batch or a transaction naming tables of more than one
/// account (captured on BatchGetItem, BatchWriteItem, TransactGetItems and
/// TransactWriteItems, eu-west-2 and us-west-2, 2026-11-30, for the caller's
/// own table beside another account's and for two other accounts).
fn more_than_one_account() -> DynoxideError {
    DynoxideError::ValidationException(
        "Invalid request! All tables in the request must be from a single account.".to_string(),
    )
}

/// Refuse a request whose tables belong to more than one account: a plain
/// name is the caller's, and an ARN with a fault in it counts for none.
///
/// Where this falls among a request's other faults is not captured. It is
/// made where another account's ARN used to be refused, ahead of the
/// operation's own checks.
fn refuse_more_than_one_account<'a>(table_names: impl Iterator<Item = &'a str>) -> Result<()> {
    let mut accounts = table_names.filter_map(|name| {
        if !is_arn(name) {
            return Some(LOCAL_ACCOUNT);
        }
        read(name, Plane::Data).ok().map(|arn| arn.account)
    });
    let Some(first) = accounts.next() else {
        return Ok(());
    };
    if accounts.any(|account| account != first) {
        return Err(more_than_one_account());
    }
    Ok(())
}

/// The bare name of the table `value` addresses, when `value` is a usable
/// table ARN: `Ok(None)` for a plain name and for an ARN with a fault in it,
/// which the operation's own validation goes on to refuse in its usual order.
/// Another account's ARN is refused here on the control plane, and left as it
/// is on the data plane, for [`refuse_another_account`] (see
/// [`other_account`]).
fn bare_name(value: &str, plane: Plane) -> Result<Option<&str>> {
    if !is_arn(value) {
        return Ok(None);
    }
    match read(value, plane) {
        Ok(arn) if arn.own_account => Ok(Some(arn.table_name)),
        Ok(_) if plane == Plane::Control => Err(other_account(plane)),
        Ok(_) | Err(_) => Ok(None),
    }
}

/// How a request spelled its table: by ARN, kept as sent, or by name.
///
/// DynamoDB echoes the request's spelling in `ConsumedCapacity.TableName`,
/// and answers with the bare name everywhere a table is described.
#[derive(Debug, Default)]
pub(crate) struct Spelling(Option<String>);

impl Spelling {
    /// Name the table in `capacity` the way the request did.
    pub(crate) fn echo(self, capacity: &mut Option<crate::types::ConsumedCapacity>) {
        if let (Some(arn), Some(capacity)) = (self.0, capacity.as_mut()) {
            capacity.table_name = arn;
        }
    }
}

/// Swap a usable table ARN in `table_name` for the bare name it addresses,
/// and hand back how the request spelled it.
///
/// Applied once, where a handler takes its request. A plain name, and an ARN
/// the operation's validation will refuse, are left as they are. An ARN for
/// another account is refused here on the control plane, and left as it is on
/// the data plane.
pub(crate) fn resolve(table_name: &mut String, plane: Plane) -> Result<Spelling> {
    let Some(bare) = bare_name(table_name, plane)?.map(str::to_string) else {
        return Ok(Spelling(None));
    };
    Ok(Spelling(Some(std::mem::replace(table_name, bare))))
}

/// The spellings of the tables a request naming several of them used, for
/// the batch operations and the transactions: the ARN each table given by one
/// was first given by, under its bare name. Empty for a request that named
/// every table plainly.
#[derive(Debug, Default)]
pub(crate) struct Spellings(std::collections::HashMap<String, Option<String>>);

impl Spellings {
    /// [`resolve`] for the table name each of a transaction's `actions`
    /// carries, which `table_name` picks out.
    ///
    /// A table named both ways across the actions is one table, and the
    /// answer names it by the spelling the request used first: a
    /// TransactGetItems naming a table by ARN, by name and by ARN again got
    /// one ConsumedCapacity entry under the ARN (eu-west-2 and us-west-2,
    /// 2026-11-29). The name coming first is not captured.
    ///
    /// A transaction naming tables of more than one account is refused here.
    pub(crate) fn resolve_each<T>(
        actions: &mut [T],
        table_name: impl Fn(&mut T) -> Option<&mut String>,
    ) -> Result<Spellings> {
        let mut spellings = Spellings::default();
        // Nothing to do, and nothing to allocate, for a request with no ARN.
        let any_arn = actions
            .iter_mut()
            .any(|action| table_name(action).is_some_and(|name| is_arn(name)));
        if !any_arn {
            return Ok(spellings);
        }
        let names: Vec<String> = actions
            .iter_mut()
            .filter_map(|action| table_name(action).map(|name| name.clone()))
            .collect();
        refuse_more_than_one_account(names.iter().map(String::as_str))?;
        for action in actions {
            let Some(name) = table_name(action) else {
                continue;
            };
            let Spelling(arn) = resolve(name, Plane::Data)?;
            if !is_arn(name) {
                spellings.0.entry(name.clone()).or_insert(arn);
            }
        }
        Ok(spellings)
    }

    /// The ARN the request spelled the table with this bare name by.
    fn arn(&self, bare: &str) -> Option<&String> {
        self.0.get(bare).and_then(Option::as_ref)
    }

    /// The request's spelling of the table with this bare name.
    pub(crate) fn of<'a>(&'a self, bare: &'a str) -> &'a str {
        self.arn(bare).map_or(bare, String::as_str)
    }

    /// Name the table in `bare` the way the request did.
    pub(crate) fn respell(&self, bare: &mut String) {
        if let Some(arn) = self.arn(bare) {
            bare.clone_from(arn);
        }
    }

    /// Name each table in `capacity` the way the request did.
    pub(crate) fn echo(&self, capacity: &mut Option<Vec<crate::types::ConsumedCapacity>>) {
        if self.0.is_empty() {
            return;
        }
        for entry in capacity.iter_mut().flatten() {
            self.respell(&mut entry.table_name);
        }
    }

    /// Key `by_table` the way the request did.
    ///
    /// Captured for a batch's `Responses`, and for BatchWriteItem's
    /// `ItemCollectionMetrics` (eu-west-2 and us-west-2, 2026-11-30).
    /// `UnprocessedKeys` and `UnprocessedItems` were only ever captured
    /// empty, and TransactWriteItems' `ItemCollectionMetrics` for a table
    /// given by name only; they are keyed the same way so one answer spells
    /// its table one way.
    pub(crate) fn rekey<V>(
        &self,
        by_table: std::collections::HashMap<String, V>,
    ) -> std::collections::HashMap<String, V> {
        if self.0.is_empty() {
            return by_table;
        }
        by_table
            .into_iter()
            .map(|(mut table, value)| {
                self.respell(&mut table);
                (table, value)
            })
            .collect()
    }
}

/// The constraint a batch request is refused with when one of its
/// `RequestItems` keys is not usable: the ARN wording when a key that starts
/// `arn:` is at fault, which does not say what the fault is, and the table
/// name wording otherwise. A request with a faulty ARN beside a malformed
/// name is not captured; it gets the ARN wording.
pub(crate) fn request_items_key_constraint<'a>(
    mut keys: impl Iterator<Item = &'a String>,
) -> &'static str {
    if keys.any(|key| is_arn(key) && read(key, Plane::Data).is_err()) {
        REQUEST_ITEMS_ARN_KEY_CONSTRAINT
    } else {
        crate::validation::REQUEST_ITEMS_KEY_CONSTRAINT
    }
}

/// When a batch refuses another account's ARN among its keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum AnotherAccount {
    /// Ahead of every other fault in the request: BatchWriteItem.
    RefusedUpFront,
    /// Where the table is looked up: BatchGetItem.
    RefusedAtLookup,
}

/// [`resolve`] for the keys of a batch request's `RequestItems`.
///
/// Nothing is resolved unless every key is usable, so a request refused for
/// one key echoes the map as it was sent. A table named by both spellings is
/// one table, and one entry: DynamoDB keeps one and drops the other without a
/// word (BatchGetItem and BatchWriteItem, eu-west-2 and us-west-2,
/// 2026-11-29). Which one it keeps varied between calls with no pattern in
/// the captures; here the entry given by ARN is the one kept.
///
/// A request whose usable keys name tables of more than one account is
/// refused here. Another account's ARN is refused here too when `another`
/// says so, as BatchWriteItem refuses it; otherwise it is left as it was sent
/// (see [`other_account`]).
pub(crate) fn resolve_keys<V>(
    by_table: &mut std::collections::HashMap<String, V>,
    another: AnotherAccount,
) -> Result<Spellings> {
    let mut spellings = Spellings::default();
    if !by_table.keys().any(|key| is_arn(key)) {
        return Ok(spellings);
    }
    let all_usable = by_table.keys().all(|key| {
        if is_arn(key) {
            read(key, Plane::Data).is_ok()
        } else {
            crate::validation::member_table_name_is_valid(key)
        }
    });
    if !all_usable {
        return Ok(spellings);
    }
    refuse_more_than_one_account(by_table.keys().map(String::as_str))?;
    if another == AnotherAccount::RefusedUpFront {
        for key in by_table.keys() {
            refuse_another_account(key)?;
        }
    }
    let arns: Vec<String> = by_table.keys().filter(|key| is_arn(key)).cloned().collect();
    for arn in arns {
        let Some(bare) = bare_name(&arn, Plane::Data)?.map(str::to_string) else {
            continue;
        };
        if let Some(entry) = by_table.remove(&arn) {
            by_table.insert(bare.clone(), entry);
            spellings.0.insert(bare, Some(arn));
        }
    }
    Ok(spellings)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGION: &str = "eu-west-2";

    fn in_region<T>(run: impl FnOnce() -> T) -> T {
        crate::region::with_region(Some(REGION.to_string()), run)
    }

    /// The fault `resource`-style edits of a good ARN are read with, on each
    /// plane. Rows follow the DynamoDB captures of 2026-11-29 (eu-west-2 and
    /// us-west-2), with the table `Orders` and this server's account in place
    /// of the captured ones. `None` is an ARN with no validation fault.
    const READ: [(&str, &str, Option<Fault>, Option<Fault>); 30] = [
        // (case, value, data plane, control plane)
        (
            "the table's ARN",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders",
            None,
            None,
        ),
        (
            "another region",
            "arn:aws:dynamodb:us-east-1:000000000000:table/Orders",
            Some(Fault::Region),
            Some(Fault::Region),
        ),
        (
            "a region that does not exist",
            "arn:aws:dynamodb:xx-nowhere-9:000000000000:table/Orders",
            Some(Fault::Region),
            Some(Fault::Region),
        ),
        (
            "an empty region",
            "arn:aws:dynamodb::000000000000:table/Orders",
            Some(Fault::Format),
            Some(Fault::Region),
        ),
        (
            "an empty account",
            "arn:aws:dynamodb:eu-west-2::table/Orders",
            Some(Fault::Subscriber),
            None,
        ),
        (
            "a short account",
            "arn:aws:dynamodb:eu-west-2:12345:table/Orders",
            Some(Fault::Subscriber),
            None,
        ),
        (
            "an account of twelve letters",
            "arn:aws:dynamodb:eu-west-2:abcdefghijkl:table/Orders",
            Some(Fault::Subscriber),
            None,
        ),
        (
            "another account",
            "arn:aws:dynamodb:eu-west-2:123456789012:table/Orders",
            None,
            None,
        ),
        (
            "another partition",
            "arn:aws-cn:dynamodb:eu-west-2:000000000000:table/Orders",
            Some(Fault::Partition),
            Some(Fault::Partition),
        ),
        (
            "a partition that does not exist",
            "arn:nope:dynamodb:eu-west-2:000000000000:table/Orders",
            Some(Fault::Partition),
            Some(Fault::Partition),
        ),
        (
            "an empty partition",
            "arn::dynamodb:eu-west-2:000000000000:table/Orders",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "an empty service",
            "arn:aws::eu-west-2:000000000000:table/Orders",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "another service",
            "arn:aws:s3:eu-west-2:000000000000:table/Orders",
            Some(Fault::Vendor),
            Some(Fault::Vendor),
        ),
        (
            "a resource type that is not a table",
            "arn:aws:dynamodb:eu-west-2:000000000000:dummy/Orders",
            Some(Fault::ResourceType),
            Some(Fault::ResourceType),
        ),
        (
            "a stream as the resource type",
            "arn:aws:dynamodb:eu-west-2:000000000000:stream/Orders",
            Some(Fault::ResourceType),
            Some(Fault::ResourceType),
        ),
        (
            "the resource type in upper case",
            "arn:aws:dynamodb:eu-west-2:000000000000:Table/Orders",
            Some(Fault::ResourceType),
            Some(Fault::ResourceType),
        ),
        (
            "no table name",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/",
            Some(Fault::NameTooShort),
            Some(Fault::NameTooShort),
        ),
        (
            "no slash before the name",
            "arn:aws:dynamodb:eu-west-2:000000000000:tableOrders",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "a colon before the name",
            "arn:aws:dynamodb:eu-west-2:000000000000:table:Orders",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "a short table name",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/ab",
            Some(Fault::NameTooShort),
            Some(Fault::NameTooShort),
        ),
        (
            "a table name outside the pattern",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/a*b",
            Some(Fault::NamePattern),
            Some(Fault::NamePattern),
        ),
        (
            "a trailing slash",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "a segment after the name",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders:x",
            Some(Fault::NamePattern),
            Some(Fault::NamePattern),
        ),
        (
            "five segments",
            "arn:aws:dynamodb:eu-west-2:000000000000",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "an index ARN",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/index/gsi1",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "a stream ARN",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/stream/2026-01-01T00:00:00.000",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "a backup ARN",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/backup/01234567890123-abcdefgh",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        // Not captured: these follow the neighbouring rows.
        (
            "nothing after the prefix",
            "arn:",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "no resource type",
            "arn:aws:dynamodb:eu-west-2:000000000000:/Orders",
            Some(Fault::Format),
            Some(Fault::Format),
        ),
        (
            "the smallest table name",
            "arn:aws:dynamodb:eu-west-2:000000000000:table/a.b",
            None,
            None,
        ),
    ];

    #[test]
    fn each_fault_in_an_arn_is_read_as_dynamodb_reads_it() {
        in_region(|| {
            for (case, value, data, control) in READ {
                assert!(is_arn(value), "{case}");
                assert_eq!(read(value, Plane::Data).err(), data, "{case}, data plane");
                assert_eq!(
                    read(value, Plane::Control).err(),
                    control,
                    "{case}, control plane"
                );
            }
        });
    }

    #[test]
    fn a_table_name_over_255_characters_inside_an_arn_is_a_fault() {
        in_region(|| {
            let arn = |length: usize| {
                format!(
                    "arn:aws:dynamodb:{REGION}:000000000000:table/{}",
                    "a".repeat(length)
                )
            };
            assert_eq!(read(&arn(255), Plane::Data).err(), None);
            assert_eq!(read(&arn(256), Plane::Data).err(), Some(Fault::NameTooLong));
        });
    }

    #[test]
    fn only_a_lower_case_arn_prefix_makes_a_value_an_arn() {
        for name in [
            "Orders",
            "ARN:aws:dynamodb:eu-west-2:000000000000:table/Orders",
            "urn:aws:dynamodb:eu-west-2:000000000000:table/Orders",
            "a:Orders",
            "Orders/x",
            "not/a/name",
            "",
        ] {
            assert!(!is_arn(name), "{name}");
        }
    }

    #[test]
    fn the_planes_word_a_fault_as_dynamodb_does() {
        in_region(|| {
            let other_region = "arn:aws:dynamodb:us-east-1:000000000000:table/Orders";
            assert_eq!(
                validation_error(other_region, "tableName", Plane::Data).as_deref(),
                Some(
                    "Value 'arn:aws:dynamodb:us-east-1:000000000000:table/Orders' at 'tableName' \
                     failed to satisfy constraint: Invalid AWS region"
                )
            );
            assert_eq!(
                validation_error(other_region, "tableName", Plane::Control).as_deref(),
                Some(
                    "Invalid AWS region in 'arn:aws:dynamodb:us-east-1:000000000000:table/Orders'"
                )
            );
            // A transaction names the member the ARN sits at.
            assert_eq!(
                validation_error(
                    other_region,
                    "transactItems.1.member.get.tableName",
                    Plane::Data
                )
                .as_deref(),
                Some(
                    "Value 'arn:aws:dynamodb:us-east-1:000000000000:table/Orders' at \
                     'transactItems.1.member.get.tableName' failed to satisfy constraint: \
                     Invalid AWS region"
                )
            );

            // A fault in the shape or the name is worded alike on both planes.
            let index = "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/index/gsi1";
            let expected = format!(
                "Value '{index}' at 'tableName' failed to satisfy constraint: Valid ARN format is \
                 'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', \
                 where Resource name must have length less than or equal to 255, Resource name \
                 must have length greater than or equal to 3, Resource name must satisfy regular \
                 expression pattern: [a-zA-Z0-9_.-]+"
            );
            for plane in [Plane::Data, Plane::Control] {
                assert_eq!(
                    validation_error(index, "tableName", plane),
                    Some(expected.clone())
                );
            }
            let short = "arn:aws:dynamodb:eu-west-2:000000000000:table/ab";
            for plane in [Plane::Data, Plane::Control] {
                assert_eq!(
                    validation_error(short, "tableName", plane).as_deref(),
                    Some(
                        "Value 'arn:aws:dynamodb:eu-west-2:000000000000:table/ab' at 'tableName' \
                         failed to satisfy constraint: Table name of ARN must have length greater \
                         than or equal to 3"
                    )
                );
            }
        });
    }

    #[test]
    fn a_usable_arn_resolves_to_its_bare_name_and_keeps_its_spelling() {
        in_region(|| {
            let arn = "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders";
            let mut table_name = arn.to_string();
            let spelling = resolve(&mut table_name, Plane::Data).unwrap();
            assert_eq!(table_name, "Orders");

            let mut capacity =
                crate::types::consumed_capacity("Orders", 1.0, &Some("TOTAL".into()));
            spelling.echo(&mut capacity);
            assert_eq!(capacity.unwrap().table_name, arn);
        });
    }

    #[test]
    fn a_plain_name_and_a_faulty_arn_are_left_for_validation() {
        in_region(|| {
            for value in [
                "Orders",
                "ab",
                "Orders/x",
                "arn:aws:dynamodb:us-east-1:000000000000:table/Orders",
                "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders/index/gsi1",
            ] {
                let mut table_name = value.to_string();
                let spelling = resolve(&mut table_name, Plane::Data).unwrap();
                assert_eq!(table_name, value);
                let mut capacity =
                    crate::types::consumed_capacity("Orders", 1.0, &Some("TOTAL".into()));
                spelling.echo(&mut capacity);
                assert_eq!(capacity.unwrap().table_name, "Orders", "{value}");
            }
        });
    }

    #[test]
    fn an_arn_for_another_account_is_denied_once_it_is_otherwise_sound() {
        in_region(|| {
            let denied = |value: &str, plane| {
                let mut table_name = value.to_string();
                let refused = match plane {
                    // The data plane leaves the ARN for the table lookup.
                    Plane::Data => resolve(&mut table_name, plane)
                        .and_then(|_| refuse_another_account(&table_name)),
                    Plane::Control => resolve(&mut table_name, plane).map(|_| ()),
                };
                match refused {
                    Err(DynoxideError::AccessDeniedException(message)) => Some(message),
                    Ok(()) => None,
                    Err(other) => panic!("{value}: {other:?}"),
                }
            };
            let other = "arn:aws:dynamodb:eu-west-2:123456789012:table/Orders";
            assert_eq!(
                denied(other, Plane::Data).as_deref(),
                Some("The caller is not authorized to access the specified resource.")
            );
            assert_eq!(
                denied(other, Plane::Control).as_deref(),
                Some("Access is denied")
            );
            let mut left = other.to_string();
            resolve(&mut left, Plane::Data).unwrap();
            assert_eq!(left, other);
            // The control plane denies a malformed account too, where the data
            // plane's validation refuses it.
            let short = "arn:aws:dynamodb:eu-west-2:12345:table/Orders";
            assert_eq!(
                denied(short, Plane::Control).as_deref(),
                Some("Access is denied")
            );
            assert_eq!(denied(short, Plane::Data), None);
            // A fault validation reports comes before the account.
            let both = "arn:aws:dynamodb:us-east-1:123456789012:table/Orders";
            assert_eq!(denied(both, Plane::Data), None);
            assert_eq!(denied(both, Plane::Control), None);
        });
    }

    #[test]
    fn tables_of_two_accounts_are_refused_together() {
        in_region(|| {
            let own = "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders";
            let other = "arn:aws:dynamodb:eu-west-2:123456789012:table/Orders";
            let another = "arn:aws:dynamodb:eu-west-2:210987654321:table/Orders";
            let faulty = "arn:aws:dynamodb:us-east-1:123456789012:table/Orders";
            let refused = |names: &[&str]| refuse_more_than_one_account(names.iter().copied());
            for mixed in [&["Orders", other][..], &[other, another], &[own, other]] {
                assert!(
                    matches!(refused(mixed), Err(DynoxideError::ValidationException(m))
                        if m == "Invalid request! All tables in the request must be from a single account."),
                    "{mixed:?}"
                );
            }
            for single in [&["Orders", own][..], &[other, other], &[other, faulty], &[]] {
                assert!(refused(single).is_ok(), "{single:?}");
            }
        });
    }

    #[test]
    fn a_request_with_no_signature_takes_an_arn_in_the_local_region() {
        // The typed API, an MCP tool call and the wasm engine.
        let mut table_name = "arn:aws:dynamodb:dynoxide:000000000000:table/Orders".to_string();
        resolve(&mut table_name, Plane::Data).unwrap();
        assert_eq!(table_name, "Orders");
        assert_eq!(
            read(
                "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders",
                Plane::Data
            )
            .err(),
            Some(Fault::Region)
        );
    }

    #[test]
    fn batch_keys_resolve_together_or_not_at_all() {
        in_region(|| {
            let arn = "arn:aws:dynamodb:eu-west-2:000000000000:table/Orders";
            let other_region = "arn:aws:dynamodb:us-east-1:000000000000:table/Orders";
            let map = |keys: &[&str]| -> std::collections::HashMap<String, usize> {
                keys.iter()
                    .enumerate()
                    .map(|(n, key)| (key.to_string(), n))
                    .collect()
            };
            let sorted = |mut by_table: std::collections::HashMap<String, usize>| {
                let spellings =
                    resolve_keys(&mut by_table, AnotherAccount::RefusedAtLookup).unwrap();
                let mut keys: Vec<String> = by_table.keys().cloned().collect();
                keys.sort();
                (keys, spellings)
            };

            let (keys, spellings) = sorted(map(&[arn, "Carts"]));
            assert_eq!(keys, ["Carts", "Orders"]);
            assert_eq!(spellings.of("Orders"), arn);
            assert_eq!(spellings.of("Carts"), "Carts");

            // One unusable key leaves the whole map as it was sent.
            for bad in [other_region, "bad!name", "ab"] {
                let (keys, spellings) = sorted(map(&[arn, bad]));
                let mut sent = vec![arn.to_string(), bad.to_string()];
                sent.sort();
                assert_eq!(keys, sent);
                assert_eq!(spellings.of("Orders"), "Orders");
            }

            // Both spellings of one table are one entry, the ARN's.
            let mut by_table = map(&["Orders", arn]);
            let spellings = resolve_keys(&mut by_table, AnotherAccount::RefusedAtLookup).unwrap();
            assert_eq!(
                by_table,
                std::collections::HashMap::from([("Orders".to_string(), 1)])
            );
            assert_eq!(spellings.of("Orders"), arn);
        });
    }
}
