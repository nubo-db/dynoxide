//! Reading one bulk put object: decompression, one record per line, and the
//! faults DynamoDB's Format page names.
//!
//! A fault either stops the object, with one message ending
//! `Remainder of the file will not be processed.` and no item index, or is
//! confined to its record, which keeps its item index and lets the object
//! carry on. Records before a stop stay written. Messages are DynamoDB's where
//! a capture pins them (eu-west-2 and us-west-2, 2 December 2026) and
//! Dynoxide's own where none does, as each constant says.

use crate::actions::put_item::PutItemRequest;
use crate::errors::DynoxideError;
use crate::line_reader::{
    BUF_READER_CAPACITY, Capped, LineRead, LineScan, MAX_FILE_BYTES, MAX_LINE_LENGTH,
    scan_bounded_line,
};
use serde_json::value::RawValue;
use std::cell::RefCell;
use std::io::{BufReader, ErrorKind, Read};
use std::rc::Rc;

/// The format of every object in one operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Format {
    /// DynamoDB JSON, one record per line.
    DynamoDbJson,
    /// Amazon Ion text, one record per line.
    #[cfg(feature = "bulk-put-ion")]
    Ion,
}

/// The compression of every object in one operation, applied to the whole
/// object.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Compression {
    None,
    Gzip,
    Zstd,
}

/// What a line of an object gave.
#[derive(Debug)]
pub(crate) enum Line {
    /// A record to write, with its item index.
    Record(Record),
    /// A record refused before it reached PutItem, confined to itself.
    RecordFault { index: u64, message: String },
    /// The object stops here: this line and everything after it are not
    /// read. The message ends `Remainder of the file will not be processed.`
    Stop { message: String },
}

/// One record, held as the DynamoDB JSON text of each top-level member it
/// gave, so it reaches PutItem's decoder as written.
#[derive(Debug, Clone)]
pub(crate) struct Record {
    pub(crate) index: u64,
    pub(super) fields: Fields,
}

/// The four top-level members a record may hold, as DynamoDB JSON text.
#[derive(Debug, Clone, Default)]
pub(super) struct Fields {
    pub(super) item: String,
    pub(super) condition_expression: Option<String>,
    pub(super) names: Option<String>,
    pub(super) values: Option<String>,
}

/// What one line parsed to, before it is given an item index.
pub(super) enum Parsed {
    /// Nothing to read: a line holding only an Ion version marker.
    #[cfg(feature = "bulk-put-ion")]
    Skip,
    Record(Fields),
    RecordFault(String),
    Stop(&'static str),
}

/// Appended to every message that stops an object (captured eu-west-2 and
/// us-west-2, 2 December 2026).
const REMAINDER: &str = " Remainder of the file will not be processed.";

/// A line that isn't valid JSON (captured for an unterminated line). Also
/// used, as an inference, for invalid UTF-8 and for valid JSON that isn't an
/// object.
pub(super) const UNEXPECTED_TOKEN: &str = "Unexpected token.";
/// A top-level member other than the four (captured).
pub(super) const UNKNOWN_FIELD: &str = "Unexpected top-level field. Expected one of [Item, \
     ConditionExpression, ExpressionAttributeNames, ExpressionAttributeValues].";
/// No `Item` member (captured for DynamoDB JSON; the same for Ion is an
/// inference).
pub(super) const NO_ITEM: &str = "Expected 'Item' top level container.";
/// Two `Item` members in DynamoDB JSON (captured). Two of any other top-level
/// member get the same, an inference.
const JSON_DUPLICATE_MEMBER: &str = "Expected character }.";
/// The object couldn't be decompressed, or inflates past the 50 GB cap.
/// Dynoxide's own wording, not captured.
const CANT_DECOMPRESS: &str = "Unable to decompress the object.";
/// A line longer than 4 MiB, confined to its record. Dynoxide's own choice,
/// not captured: only an item over the 400 KB limit makes a valid record that
/// long, so it takes PutItem's message for one.
const LINE_TOO_LONG: &str = "Item size has exceeded the maximum allowed size";

/// The bytes of an object as stored, before any decompression, hashed for
/// its ETag and counted as they are read.
struct Stored<R> {
    inner: R,
    md5: md5::Context,
    bytes: u64,
    /// Whether reading the stored bytes themselves failed, which is the file,
    /// not its compression.
    failed: bool,
    /// Stored bytes the decompressor may take before the step pauses.
    allowance: u64,
    /// Stored bytes the decompressor has taken since the last pause.
    since_pause: u64,
    /// Whether the allowance ran out, as opposed to the file itself saying
    /// it would block.
    held: bool,
}

/// A reader over [`Stored`] that the decompressor owns while the object
/// reader keeps a second handle, to drain and hash the rest at the end.
///
/// Once the decompressor has taken a step's allowance of stored bytes it
/// gets `WouldBlock`, which both decompressors pass straight back without
/// losing their place, so the step can pause. Input that decompresses to
/// nothing, such as empty gzip members or a zstd skippable frame, would
/// otherwise keep a decompressor reading inside one call to the end of the
/// object, with no decompressed bytes for the line budget to count.
struct StoredReader<R>(Rc<RefCell<Stored<R>>>);

impl<R: Read> Read for StoredReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        let mut stored = self.0.borrow_mut();
        let left = stored.allowance.saturating_sub(stored.since_pause);
        if left == 0 && !buf.is_empty() {
            stored.held = true;
            return Err(ErrorKind::WouldBlock.into());
        }
        let want = usize::try_from(left).map_or(buf.len(), |left| left.min(buf.len()));
        match stored.inner.read(&mut buf[..want]) {
            Ok(n) => {
                stored.md5.consume(&buf[..n]);
                stored.bytes += n as u64;
                stored.since_pause += n as u64;
                Ok(n)
            }
            Err(e) => {
                if e.kind() != ErrorKind::Interrupted {
                    stored.failed = true;
                }
                Err(e)
            }
        }
    }
}

/// A reader that fails on its first read, for a decompressor that couldn't
/// be set up.
struct Failed(Option<std::io::Error>);

impl Read for Failed {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        Err(self
            .0
            .take()
            .unwrap_or_else(|| std::io::Error::other("unreadable")))
    }
}

/// What reading one object to its end gave.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct ObjectEnd {
    /// The MD5 of the object's stored bytes, in hex: S3's ETag for an object
    /// uploaded in one part.
    pub(crate) etag: String,
    /// How many stored bytes were read.
    pub(crate) bytes: u64,
}

/// What one bounded step of reading an object gave.
pub(crate) enum Step {
    /// A record, record fault or stop.
    Line(Line),
    /// The object has ended or stopped.
    End,
    /// The step's budget ran out before a line was finished. The next step
    /// carries on from where this one left off.
    Pause,
}

/// Reads one object a line at a time.
///
/// Lines are read through the shared bounded reader, so no line is held past
/// 4 MiB, and the decompressed object is capped at 50 GB, as the import's
/// export reader caps a file. Blank and whitespace-only lines are skipped and
/// take no item index (captured eu-west-2 and us-west-2, 2 December 2026).
/// Item indexes count records from 0 within the object.
pub(crate) struct ObjectReader<R> {
    stored: Rc<RefCell<Stored<R>>>,
    lines: BufReader<Box<dyn Read>>,
    format: Format,
    buf: Vec<u8>,
    /// How far the bounded reader got in a line a step left unfinished.
    scan: LineScan,
    /// Whether `buf` holds the start of a line a step left unfinished.
    partial: bool,
    next_index: u64,
    done: bool,
}

impl<R: Read + 'static> ObjectReader<R> {
    /// A reader over `inner`, the object's stored bytes.
    ///
    /// GZIP is read as a multi-member stream, as `gzip -d` reads one, so an
    /// object made by joining gzip files is read whole. Whether DynamoDB does
    /// the same is not captured.
    pub(crate) fn new(inner: R, format: Format, compression: Compression) -> Self {
        Self::with_cap(inner, format, compression, MAX_FILE_BYTES)
    }

    /// [`new`](Self::new) with `cap` in place of the 50 GB cap on what the
    /// object may yield, which tests lower.
    pub(super) fn with_cap(inner: R, format: Format, compression: Compression, cap: u64) -> Self {
        let stored = Rc::new(RefCell::new(Stored {
            inner,
            md5: md5::Context::new(),
            bytes: 0,
            failed: false,
            allowance: u64::MAX,
            since_pause: 0,
            held: false,
        }));
        let source = StoredReader(Rc::clone(&stored));
        let decoded: Box<dyn Read> = match compression {
            Compression::None => Box::new(Capped::new(source, cap)),
            Compression::Gzip => {
                Box::new(Capped::new(flate2::read::MultiGzDecoder::new(source), cap))
            }
            Compression::Zstd => match zstd::stream::read::Decoder::new(source) {
                Ok(decoder) => Box::new(Capped::new(decoder, cap)),
                Err(e) => Box::new(Failed(Some(e))),
            },
        };
        Self {
            stored,
            lines: BufReader::with_capacity(BUF_READER_CAPACITY, decoded),
            format,
            buf: Vec::with_capacity(4096),
            scan: LineScan::default(),
            partial: false,
            next_index: 0,
            done: false,
        }
    }

    /// The next record, record fault or stop, or `None` once the object has
    /// ended or stopped, however much has to be read to find it.
    #[cfg(test)]
    pub(crate) fn next_line(&mut self) -> std::io::Result<Option<Line>> {
        loop {
            match self.step(u64::MAX)? {
                Step::Line(line) => return Ok(Some(line)),
                Step::End => return Ok(None),
                Step::Pause => continue,
            }
        }
    }

    /// The next record, record fault or stop, or the end of the object, or a
    /// pause once `budget` bytes of the decompressed object, or `budget` of
    /// its stored bytes, have been read since the last pause. The counts run
    /// across steps and lines, and blank lines, lines skipped, the rest of a
    /// line over the limit and stored bytes that decompress to nothing all
    /// count, so the caller gets a pause after each `budget` bytes, give or
    /// take one buffer, however the object is made.
    ///
    /// An error is the stored bytes themselves failing to read, which is a
    /// file Dynoxide can't read and fails the operation, not the object. A
    /// decompressor's own failure stops the object instead.
    pub(crate) fn step(&mut self, budget: u64) -> std::io::Result<Step> {
        self.stored.borrow_mut().allowance = budget;
        while !self.done {
            if !self.partial {
                self.buf.clear();
            }
            let read = match scan_bounded_line(
                &mut self.lines,
                &mut self.buf,
                MAX_LINE_LENGTH,
                &mut self.scan,
                budget,
            ) {
                Ok(Some(read)) => {
                    self.partial = false;
                    read
                }
                Ok(None) => return Ok(self.pause()),
                Err(e) if e.kind() == ErrorKind::WouldBlock && self.stored.borrow().held => {
                    return Ok(self.pause());
                }
                Err(e) => {
                    self.done = true;
                    if self.stored.borrow().failed {
                        return Err(e);
                    }
                    return Ok(Step::Line(stop(CANT_DECOMPRESS)));
                }
            };
            let parsed = match read {
                LineRead::Eof => {
                    self.done = true;
                    return Ok(Step::End);
                }
                LineRead::TooLong(_) => Parsed::RecordFault(LINE_TOO_LONG.to_string()),
                LineRead::Line if self.buf.iter().all(u8::is_ascii_whitespace) => continue,
                LineRead::Line => parse(self.format, &self.buf),
            };
            match parsed {
                #[cfg(feature = "bulk-put-ion")]
                Parsed::Skip => continue,
                Parsed::Record(fields) => {
                    let index = self.take_index();
                    return Ok(Step::Line(Line::Record(Record { index, fields })));
                }
                Parsed::RecordFault(message) => {
                    let index = self.take_index();
                    return Ok(Step::Line(Line::RecordFault { index, message }));
                }
                Parsed::Stop(reason) => {
                    self.done = true;
                    return Ok(Step::Line(stop(reason)));
                }
            }
        }
        Ok(Step::End)
    }

    /// End a step part-way, keeping the unfinished line, and start both
    /// counts again for the next.
    fn pause(&mut self) -> Step {
        self.partial = true;
        self.scan.scanned = 0;
        let mut stored = self.stored.borrow_mut();
        stored.since_pause = 0;
        stored.held = false;
        Step::Pause
    }

    /// How many records have been given an item index so far.
    #[cfg(test)]
    pub(crate) fn records_read(&self) -> u64 {
        self.next_index
    }

    /// The manifest's `processedRanges` for the records read so far: one
    /// range from 0 to the last item index, or none before the first record.
    pub(crate) fn processed_ranges(&self) -> Vec<[u64; 2]> {
        match self.next_index {
            0 => Vec::new(),
            n => vec![[0, n - 1]],
        }
    }

    /// Read up to about `budget` more of the stored bytes the lines haven't
    /// taken, for the ETag, and say whether they have all been read. Once
    /// this has been called, no more lines are read.
    pub(crate) fn drain(&mut self, budget: u64) -> std::io::Result<bool> {
        // The decompressor holds the other handle on the stored bytes, and
        // is done with.
        self.lines = BufReader::with_capacity(0, Box::new(std::io::empty()));
        self.done = true;
        let mut stored = self.stored.borrow_mut();
        let mut buf = vec![0u8; 64 * 1024];
        let mut read = 0u64;
        while read < budget {
            match stored.inner.read(&mut buf) {
                Ok(0) => return Ok(true),
                Ok(n) => {
                    stored.md5.consume(&buf[..n]);
                    stored.bytes += n as u64;
                    read += n as u64;
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    /// Read the rest of the stored bytes, so the ETag covers the whole object
    /// however far its lines were read, and return it with the byte count.
    /// The rest is read `budget` bytes at a time, with `between` called after
    /// each, so a stop or a lost lease ends it as it ends the lines; a read
    /// that fails is given to `unreadable`.
    pub(crate) fn finish<E>(
        mut self,
        budget: u64,
        unreadable: impl Fn(std::io::Error) -> E,
        mut between: impl FnMut() -> Result<(), E>,
    ) -> Result<ObjectEnd, E> {
        while !self.drain(budget).map_err(&unreadable)? {
            between()?;
        }
        let mut stored = self.stored.borrow_mut();
        let md5 = std::mem::replace(&mut stored.md5, md5::Context::new());
        Ok(ObjectEnd {
            etag: format!("{:x}", md5.compute()),
            bytes: stored.bytes,
        })
    }

    /// [`finish`](Self::finish) in one read with nothing to stop it, for a
    /// test that wants only the ETag.
    #[cfg(test)]
    pub(crate) fn finish_all(self) -> std::io::Result<ObjectEnd> {
        self.finish(u64::MAX, |e| e, || Ok(()))
    }

    fn take_index(&mut self) -> u64 {
        let index = self.next_index;
        self.next_index += 1;
        index
    }
}

fn stop(reason: &str) -> Line {
    Line::Stop {
        message: format!("{reason}{REMAINDER}"),
    }
}

fn parse(format: Format, line: &[u8]) -> Parsed {
    match format {
        Format::DynamoDbJson => match std::str::from_utf8(line) {
            Ok(text) => parse_json(text),
            Err(_) => Parsed::Stop(UNEXPECTED_TOKEN),
        },
        #[cfg(feature = "bulk-put-ion")]
        Format::Ion => super::ion::parse_line(line),
    }
}

/// The top-level members of a DynamoDB JSON record, in written order, with
/// duplicates kept: a `serde_json::Value` would drop them.
struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de> serde::Deserialize<'de> for Members<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visit;
        impl<'de> serde::de::Visitor<'de> for Visit {
            type Value = Members<'de>;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a record object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Members<'de>, A::Error> {
                let mut members = Vec::new();
                while let Some(key) = map.next_key::<String>()? {
                    members.push((key, map.next_value::<&'de RawValue>()?));
                }
                Ok(Members(members))
            }
        }
        deserializer.deserialize_map(Visit)
    }
}

/// Read one DynamoDB JSON record. Each member's value is kept as written and
/// left to PutItem's decoder, so a mistyped value is a fault confined to the
/// record, as it would be for PutItem.
fn parse_json(text: &str) -> Parsed {
    let Ok(Members(members)) = serde_json::from_str::<Members>(text) else {
        return Parsed::Stop(UNEXPECTED_TOKEN);
    };
    let mut item = None;
    let mut fields = Fields::default();
    for (key, value) in members {
        let slot = match key.as_str() {
            "Item" => &mut item,
            "ConditionExpression" => &mut fields.condition_expression,
            "ExpressionAttributeNames" => &mut fields.names,
            "ExpressionAttributeValues" => &mut fields.values,
            _ => return Parsed::Stop(UNKNOWN_FIELD),
        };
        if slot.is_some() {
            return Parsed::Stop(JSON_DUPLICATE_MEMBER);
        }
        *slot = Some(value.get().to_string());
    }
    match item {
        Some(item) => {
            fields.item = item;
            Parsed::Record(fields)
        }
        None => Parsed::Stop(NO_ITEM),
    }
}

impl Record {
    /// The PutItem request body this record stands for, on `table_name`.
    ///
    /// It asks for the existing item on a condition failure, for the
    /// condition report's old image, and for the capacity by index, for the
    /// bytes the operation wrote to each vector index.
    pub(crate) fn put_item_body(&self, table_name: &str) -> String {
        let fields = &self.fields;
        let mut body = String::with_capacity(fields.item.len() + 128);
        body.push_str("{\"TableName\":");
        body.push_str(&serde_json::Value::from(table_name).to_string());
        body.push_str(",\"Item\":");
        body.push_str(&fields.item);
        for (name, value) in [
            ("ConditionExpression", &fields.condition_expression),
            ("ExpressionAttributeNames", &fields.names),
            ("ExpressionAttributeValues", &fields.values),
        ] {
            if let Some(value) = value {
                body.push_str(",\"");
                body.push_str(name);
                body.push_str("\":");
                body.push_str(value);
            }
        }
        body.push_str(
            ",\"ReturnValuesOnConditionCheckFailure\":\"ALL_OLD\",\"ReturnConsumedCapacity\":\"INDEXES\"}",
        );
        body
    }

    /// The record's `Item` as written, in DynamoDB JSON.
    pub(crate) fn item_json(&self) -> &str {
        &self.fields.item
    }

    /// The bytes of the record's four members as held: its item, condition,
    /// names and values. A page is limited by this, so a record's values
    /// count towards it as its item does.
    pub(crate) fn held_bytes(&self) -> usize {
        let Fields {
            item,
            condition_expression,
            names,
            values,
        } = &self.fields;
        item.len()
            + [condition_expression, names, values]
                .into_iter()
                .flatten()
                .map(String::len)
                .sum::<usize>()
    }
}

/// Read a PutItem request body through the decoder the MCP tools share with
/// the HTTP server, so a record is refused in the words PutItem would use.
pub(crate) fn decode_put_item(body: &str) -> crate::Result<PutItemRequest> {
    crate::serialization_checks::pre_check_serialization_types("PutItem", body)
        .and_then(|body| crate::serde_errors::deserialize(&body))
        .map_err(|err| {
            crate::validation::resolve_request_validation_on(
                "PutItem",
                crate::types::current_value_layer(),
                err,
            )
        })
}

/// A record's `errorMessages` entry for the error PutItem gave it.
///
/// PutItem's own message without the two prefixes PutItem puts on some of
/// them: the `1 validation error detected: ` envelope, and then a condition
/// expression fault's `Invalid ConditionExpression: `. Captured eu-west-2 and
/// us-west-2, 2 December 2026: a condition syntax error, an undefined value
/// and an empty string set, each of which PutItem sends in the envelope, came
/// without either prefix. That every other enveloped or condition expression
/// message loses them too is an inference from those three.
pub(crate) fn error_message(err: &DynoxideError) -> String {
    let message = err.to_string();
    let envelope = crate::validation::envelope_message("");
    let message = message.strip_prefix(&envelope).unwrap_or(&message);
    let message = message
        .strip_prefix("Invalid ConditionExpression: ")
        .unwrap_or(message);
    message.to_string()
}
