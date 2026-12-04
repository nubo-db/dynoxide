//! Ion records for bulk put, behind `bulk-put-ion`.
//!
//! Each line holds one Ion struct with the same four members a DynamoDB JSON
//! record may hold. `Item` is mapped by the Format page's table: `string` to
//! S, `bool` to BOOL, `decimal` to N, `blob` to B, a `list` annotated
//! `$dynamodb_SS`, `$dynamodb_NS` or `$dynamodb_BS` to that set, any other
//! `list` to L, `struct` to M, and an untyped `null` to NULL. The record is
//! then written out as DynamoDB JSON and goes through PutItem's decoder like a
//! DynamoDB JSON record, so everything past the mapping is refused in
//! PutItem's words. The faults that stop an object, and their messages, were
//! captured in eu-west-2 and us-west-2 on 2 December 2026, except where a
//! constant says otherwise.
//!
//! Only a record with a `ConditionExpression` was captured. How Ion gives
//! `ExpressionAttributeNames` (a struct of strings) and
//! `ExpressionAttributeValues` (a struct of values mapped as `Item` is) is an
//! inference, and so is handing PutItem's decoder the JSON a top-level member
//! of another shape reads as, so it refuses that record as it would refuse
//! the same mistake in DynamoDB JSON.

use super::input::{Fields, NO_ITEM, Parsed, UNKNOWN_FIELD};
use base64::Engine as _;
use ion_rs::{Element, IonType, Struct, Value};
use std::collections::HashSet;

/// A value of a type outside the mapping: `int`, `float`, symbol,
/// timestamp, s-expression or clob. There is deliberately no mapping for
/// `int` or `float`.
const UNSUPPORTED_TYPE: &str =
    "Unsupported Ion type. Supported types - [string, decimal, bool, blob, null, list, struct].";
/// A typed null outside the types the message lists. Captured for
/// `null.string`; the rest follow the message's list, an inference.
const NULL_NOT_ALLOWED: &str =
    "Null values are only allowed for DynamoDB types [NULL, L, M, NS, BS, SS].";
/// Any annotation but a set annotation on a list, on a value, on `Item` or on
/// the record itself.
const UNEXPECTED_ANNOTATION: &str = "Unexpected Ion annotation.";
/// Two `Item` members (captured). Two of another top-level member, and a
/// record or an `Item` that isn't a struct, get the same: inferences.
const NOT_A_STRUCT: &str = "Expected Ion struct start character {.";
/// A line that isn't valid Ion text or holds more than one value, a
/// `$ion_1_1` marker, or nesting past [`MAX_DEPTH`]. Dynoxide's own wording,
/// not captured.
const INVALID_ION: &str = "Invalid Ion text.";

/// The deepest nesting of lists, structs and s-expressions a line may hold
/// before it is refused unread, so a hostile line can't exhaust the stack.
/// It matches the depth the JSON parser follows for a DynamoDB JSON line;
/// DynamoDB's own item nesting limit is far below it and is PutItem's to
/// apply.
const MAX_DEPTH: usize = 128;

/// The most digits one number in a line may have before the line is refused
/// unread, as text that isn't Ion is. The Ion reader misreads a decimal of
/// about 65,536 digits or more (65,537 sevens read as 7), so a longer one
/// could be stored as another number. A number DynamoDB stores has at most 38
/// significant digits and an exponent of three, so written out in full it
/// takes under 200; 1,000 leaves room for zeros written before or after it.
/// Dynoxide's own limit: a DynamoDB JSON record can pad a number with more
/// zeros than this and have it stored.
const MAX_NUMBER_DIGITS: usize = 1_000;

/// Read one non-blank line of an Ion object.
pub(super) fn parse_line(line: &[u8]) -> Parsed {
    let Ok(text) = std::str::from_utf8(line) else {
        return Parsed::Stop(INVALID_ION);
    };
    if nesting_depth(text.as_bytes()) > MAX_DEPTH
        || longest_number(text.as_bytes()) > MAX_NUMBER_DIGITS
    {
        return Parsed::Stop(INVALID_ION);
    }
    let values = match Element::read_all(text.as_bytes()) {
        Ok(values) => values,
        Err(_) => return Parsed::Stop(INVALID_ION),
    };
    let mut values = values.iter();
    match (values.next(), values.next()) {
        // Only a version marker, a comment or nothing a reader keeps: no
        // record, and no item index (an inference for the marker).
        (None, _) => Parsed::Skip,
        (Some(record), None) => parse_record(record),
        (Some(_), Some(_)) => Parsed::Stop(INVALID_ION),
    }
}

fn parse_record(record: &Element) -> Parsed {
    if !record.annotations().is_empty() {
        return Parsed::Stop(UNEXPECTED_ANNOTATION);
    }
    let Some(members) = record.as_struct() else {
        return Parsed::Stop(NOT_A_STRUCT);
    };
    let mut writer = Writer::default();
    let mut item = None;
    let mut fields = Fields::default();
    for (name, value) in members.fields() {
        let slot = match name.text() {
            Some("Item") => &mut item,
            Some("ConditionExpression") => &mut fields.condition_expression,
            Some("ExpressionAttributeNames") => &mut fields.names,
            Some("ExpressionAttributeValues") => &mut fields.values,
            _ => return Parsed::Stop(UNKNOWN_FIELD),
        };
        if slot.is_some() {
            return Parsed::Stop(NOT_A_STRUCT);
        }
        let mut out = String::new();
        let written = match name.text() {
            Some("Item") => writer.item(value, &mut out),
            Some("ExpressionAttributeValues") => writer.values(value, &mut out),
            _ => writer.plain(value, &mut out),
        };
        if let Err(reason) = written {
            return Parsed::Stop(reason);
        }
        *slot = Some(out);
    }
    let Some(item) = item else {
        return Parsed::Stop(NO_ITEM);
    };
    if let Some(path) = writer.ambiguous {
        return Parsed::RecordFault(format!(
            "One or more parameter values were invalid: Value for {path} is ambiguous"
        ));
    }
    fields.item = item;
    Parsed::Record(fields)
}

/// Writes Ion values out as DynamoDB JSON text, noting the first attribute
/// name given twice in one struct.
///
/// Text, not a `serde_json::Value`: a decimal's digits must reach PutItem's
/// number check as written, and a `Value` map would drop a duplicate name
/// in `ExpressionAttributeNames` or `ExpressionAttributeValues` that the same
/// record in DynamoDB JSON would hand on.
#[derive(Default)]
struct Writer {
    /// The path of the first attribute name given twice in one struct, such
    /// as `Item.a`. A duplicate name in the item is a fault confined to the
    /// record (captured), so the rest of the record is still checked for
    /// faults that stop the object.
    ambiguous: Option<String>,
}

type Written = Result<(), &'static str>;

impl Writer {
    /// `Item`: a struct, mapped attribute by attribute.
    fn item(&mut self, value: &Element, out: &mut String) -> Written {
        if !value.annotations().is_empty() {
            return Err(UNEXPECTED_ANNOTATION);
        }
        let Some(item) = value.as_struct() else {
            return Err(NOT_A_STRUCT);
        };
        self.attribute_map(item, "Item", out)
    }

    /// `ExpressionAttributeValues`: a struct whose members are mapped as
    /// attributes are. Names are written as given, duplicates included.
    fn values(&mut self, value: &Element, out: &mut String) -> Written {
        check_annotations(value, false)?;
        let Some(members) = value.as_struct() else {
            return self.plain(value, out);
        };
        out.push('{');
        for (i, (name, member)) in members.fields().enumerate() {
            let name = name.text().ok_or(INVALID_ION)?;
            if i > 0 {
                out.push(',');
            }
            push_string(out, name);
            out.push(':');
            self.attribute(member, &format!("ExpressionAttributeValues.{name}"), out)?;
        }
        out.push('}');
        Ok(())
    }

    /// Any other top-level member, written as the JSON it reads as: a string
    /// as a string, a struct as an object, a list as an array, a decimal as a
    /// number, a blob as base64 text and a null as `null`. PutItem's decoder
    /// then takes a well-formed member and refuses any other.
    fn plain(&mut self, value: &Element, out: &mut String) -> Written {
        check_annotations(value, false)?;
        match value.value() {
            Value::Null(ion_type) => {
                check_null(*ion_type)?;
                out.push_str("null");
            }
            Value::String(s) => push_string(out, s.text()),
            Value::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Value::Decimal(d) => out.push_str(&number_text(d)),
            Value::Blob(bytes) => push_string(out, &base64(bytes.as_ref())),
            Value::List(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    self.plain(item, out)?;
                }
                out.push(']');
            }
            Value::Struct(members) => {
                out.push('{');
                for (i, (name, member)) in members.fields().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    push_string(out, name.text().ok_or(INVALID_ION)?);
                    out.push(':');
                    self.plain(member, out)?;
                }
                out.push('}');
            }
            _ => return Err(UNSUPPORTED_TYPE),
        }
        Ok(())
    }

    /// One attribute value, as `{"<type>": ...}`.
    fn attribute(&mut self, value: &Element, path: &str, out: &mut String) -> Written {
        let set = check_annotations(value, true)?;
        match value.value() {
            Value::Null(ion_type) => {
                check_null(*ion_type)?;
                out.push_str("{\"NULL\":true}");
            }
            Value::String(s) => {
                out.push_str("{\"S\":");
                push_string(out, s.text());
                out.push('}');
            }
            Value::Bool(b) => out.push_str(if *b {
                "{\"BOOL\":true}"
            } else {
                "{\"BOOL\":false}"
            }),
            Value::Decimal(d) => {
                out.push_str("{\"N\":");
                push_string(out, &number_text(d));
                out.push('}');
            }
            Value::Blob(bytes) => {
                out.push_str("{\"B\":");
                push_string(out, &base64(bytes.as_ref()));
                out.push('}');
            }
            Value::List(items) => {
                match set {
                    Some(kind) => {
                        out.push_str("{\"");
                        out.push_str(kind);
                        out.push_str("\":[");
                    }
                    None => out.push_str("{\"L\":["),
                }
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    match set {
                        Some(kind) => self.set_member(item, kind, &format!("{path}[{i}]"), out)?,
                        None => self.attribute(item, &format!("{path}[{i}]"), out)?,
                    }
                }
                out.push_str("]}");
            }
            Value::Struct(members) => {
                out.push_str("{\"M\":");
                self.attribute_map(members, path, out)?;
                out.push('}');
            }
            _ => return Err(UNSUPPORTED_TYPE),
        }
        Ok(())
    }

    /// A struct of attributes, as a JSON object. A name given twice is noted
    /// and only its first value written.
    fn attribute_map(&mut self, members: &Struct, path: &str, out: &mut String) -> Written {
        let mut seen = HashSet::new();
        let mut first = true;
        out.push('{');
        for (name, member) in members.fields() {
            let name = name.text().ok_or(INVALID_ION)?;
            let child = format!("{path}.{name}");
            if !seen.insert(name) {
                // Still walked: a fault that stops the object outranks it.
                self.attribute(member, &child, &mut String::new())?;
                if self.ambiguous.is_none() {
                    self.ambiguous = Some(child);
                }
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            push_string(out, name);
            out.push(':');
            self.attribute(member, &child, out)?;
        }
        out.push('}');
        Ok(())
    }

    /// One member of an annotated set: a string in SS, a decimal in NS, a
    /// blob in BS. A member of another mapped type is written as its
    /// attribute value, which PutItem's decoder refuses inside a set, rather
    /// than turned into the set's type (an inference). A null member is
    /// written as `null`, for PutItem's own refusal.
    fn set_member(&mut self, value: &Element, kind: &str, path: &str, out: &mut String) -> Written {
        check_annotations(value, false)?;
        match (kind, value.value()) {
            ("SS", Value::String(s)) => push_string(out, s.text()),
            ("NS", Value::Decimal(d)) => push_string(out, &number_text(d)),
            ("BS", Value::Blob(bytes)) => push_string(out, &base64(bytes.as_ref())),
            (_, Value::Null(ion_type)) => {
                check_null(*ion_type)?;
                out.push_str("null");
            }
            _ => self.attribute(value, path, out)?,
        }
        Ok(())
    }
}

/// Check a value's annotations: none, or, where `sets` allows, exactly one
/// set annotation on a list (a null list included). Returns the set's type.
fn check_annotations(value: &Element, sets: bool) -> Result<Option<&'static str>, &'static str> {
    let annotations = value.annotations();
    if annotations.is_empty() {
        return Ok(None);
    }
    if sets && annotations.len() == 1 && value.ion_type() == IonType::List {
        let kind = match annotations.first() {
            Some("$dynamodb_SS") => Some("SS"),
            Some("$dynamodb_NS") => Some("NS"),
            Some("$dynamodb_BS") => Some("BS"),
            _ => None,
        };
        if kind.is_some() {
            return Ok(kind);
        }
    }
    Err(UNEXPECTED_ANNOTATION)
}

/// An untyped null, a null list and a null struct are NULL; any other typed
/// null stops the object.
fn check_null(ion_type: IonType) -> Written {
    match ion_type {
        IonType::Null | IonType::List | IonType::Struct => Ok(()),
        _ => Err(NULL_NOT_ALLOWED),
    }
}

/// A decimal as DynamoDB number text, `<coefficient>E<exponent>`.
///
/// A decimal's `Display` is Ion text, which isn't a DynamoDB number (`1.5d3`
/// prints as `15d2`). PutItem's number check then normalises it like any
/// other number: `100d-2` is stored as `1` (captured eu-west-2 and us-west-2,
/// 2 December 2026).
fn number_text(decimal: &ion_rs::Decimal) -> String {
    format!("{}E{}", decimal.coefficient(), decimal.exponent())
}

fn base64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn push_string(out: &mut String, text: &str) {
    out.push_str(&serde_json::Value::from(text).to_string());
}

/// The deepest nesting of `[`, `{` and `(` in Ion text, outside strings,
/// quoted symbols and comments. A blob's `{{` counts twice, which only makes
/// the figure higher.
fn nesting_depth(text: &[u8]) -> usize {
    let mut depth = 0usize;
    let mut deepest = 0usize;
    let mut i = 0;
    while i < text.len() {
        match text[i] {
            b'"' => i = after_quoted(text, i + 1, b'"'),
            b'\'' if text[i..].starts_with(b"'''") => i = after_long_string(text, i + 3),
            b'\'' => i = after_quoted(text, i + 1, b'\''),
            b'/' if text.get(i + 1) == Some(&b'/') => i = text.len(),
            b'/' if text.get(i + 1) == Some(&b'*') => {
                i = text[i + 2..]
                    .windows(2)
                    .position(|w| w == b"*/")
                    .map_or(text.len(), |at| i + 2 + at + 2);
            }
            b'[' | b'{' | b'(' => {
                depth += 1;
                deepest = deepest.max(depth);
                i += 1;
            }
            b']' | b'}' | b')' => {
                depth = depth.saturating_sub(1);
                i += 1;
            }
            _ => i += 1,
        }
    }
    deepest
}

/// The most digits any number in Ion text has, coefficient and exponent
/// together, outside strings, quoted symbols, comments and blobs. A number is
/// a run of letters, digits, `_`, `$`, `.`, `+` and `-` starting with a
/// digit, or with a minus sign before one; a symbol, and so a name, can't
/// start with a digit, so the digits in one are not counted.
fn longest_number(text: &[u8]) -> usize {
    let in_token =
        |b: u8| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'.' | b'+' | b'-');
    let mut longest = 0usize;
    let mut i = 0;
    while i < text.len() {
        match text[i] {
            b'"' => i = after_quoted(text, i + 1, b'"'),
            b'\'' if text[i..].starts_with(b"'''") => i = after_long_string(text, i + 3),
            b'\'' => i = after_quoted(text, i + 1, b'\''),
            b'/' if text.get(i + 1) == Some(&b'/') => i = text.len(),
            b'/' if text.get(i + 1) == Some(&b'*') => {
                i = text[i + 2..]
                    .windows(2)
                    .position(|w| w == b"*/")
                    .map_or(text.len(), |at| i + 2 + at + 2);
            }
            // A blob's base64, or a clob, up to its closing braces.
            b'{' if text.get(i + 1) == Some(&b'{') => {
                i = text[i + 2..]
                    .windows(2)
                    .position(|w| w == b"}}")
                    .map_or(text.len(), |at| i + 2 + at + 2);
            }
            b if in_token(b) => {
                let start = i;
                while i < text.len() && in_token(text[i]) {
                    i += 1;
                }
                let token = &text[start..i];
                let unsigned = token.strip_prefix(b"-").unwrap_or(token);
                if unsigned.first().is_some_and(u8::is_ascii_digit) {
                    longest = longest.max(token.iter().filter(|b| b.is_ascii_digit()).count());
                }
            }
            _ => i += 1,
        }
    }
    longest
}

/// The index after the closing `quote` of a quoted run starting at `i`,
/// honouring backslash escapes.
fn after_quoted(text: &[u8], mut i: usize, quote: u8) -> usize {
    while i < text.len() {
        match text[i] {
            b'\\' => i += 2,
            c if c == quote => return i + 1,
            _ => i += 1,
        }
    }
    text.len()
}

/// The index after the `'''` closing a long string starting at `i`.
fn after_long_string(text: &[u8], mut i: usize) -> usize {
    while i < text.len() {
        if text[i] == b'\\' {
            i += 2;
        } else if text[i..].starts_with(b"'''") {
            return i + 3;
        } else {
            i += 1;
        }
    }
    text.len()
}
