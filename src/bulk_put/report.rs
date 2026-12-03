//! What a bulk operation writes to its output location: the manifest, the
//! error report and the condition check failure report.
//!
//! The paths follow what DynamoDB wrote (eu-west-2 and us-west-2,
//! 2 December 2026), with Dynoxide's account id, `000000000000`, where
//! DynamoDB writes the caller's:
//!
//! - `<prefix>/AWSDynamoDB/BulkOperation/000000000000:<id>/manifest-files.json`,
//!   uncompressed JSON Lines, one line per input object;
//! - `<prefix>/AWSDynamoDB/BulkOperation/000000000000:<id>-0/output/errors/output-00000.json.gz`,
//!   and `condition-check-failures/` beside `errors/`, gzip JSON Lines.
//!
//! A `/` goes after a prefix that doesn't end in one, and with no prefix the
//! paths start at the bucket's top. Windows file names can't hold a colon,
//! so there the colon is written `%3A`, as S3 tools write it in a local copy.
//!
//! A report file is made when its first line arrives, so a run with nothing
//! to report leaves the manifest alone. Each page appends one gzip member and
//! syncs it, so a report never misses a line the operation's counts include.
//! A file is closed and the next one begun once 200 MiB of lines, measured
//! before compression, have gone into it. Whether DynamoDB ever moves on to a
//! second file, and at what size, was not captured.

use flate2::Compression;
use flate2::write::GzEncoder;
use serde::Serialize;
use std::fs::File;
use std::io::Write;

use super::folder::{Bucket, FolderFault, OutputFolder};
use crate::streams::LOCAL_ACCOUNT;

/// The uncompressed bytes a report file takes before the next is begun.
pub(crate) const ROTATE_BYTES: u64 = 200 * 1024 * 1024;

/// The name the manifest is written under before it is renamed into place.
const TEMPORARY_MANIFEST: &str = ".manifest-files.json";

/// The two report types `OutputType` can ask for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Error,
    ConditionCheckFailure,
}

impl Kind {
    fn folder(self) -> &'static str {
        match self {
            Kind::Error => "errors",
            Kind::ConditionCheckFailure => "condition-check-failures",
        }
    }
}

/// `000000000000:<id><suffix>`, with the colon written as Windows allows.
pub(super) fn job_part(id: &str, suffix: &str) -> String {
    let colon = if cfg!(windows) { "%3A" } else { ":" };
    format!("{LOCAL_ACCOUNT}{colon}{id}{suffix}")
}

/// The S3 key of `parts` below `prefix`, for messages.
fn key_of(prefix: Option<&str>, parts: &[&str]) -> String {
    let mut key = prefix.unwrap_or("").to_string();
    if !key.is_empty() && !key.ends_with('/') {
        key.push('/');
    }
    key.push_str(&parts.join("/"));
    key
}

/// One line of a report.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ReportLine {
    #[serde(rename = "itemLocation")]
    pub(crate) item_location: ItemLocation,
    #[serde(rename = "errorMessages")]
    pub(crate) error_messages: Vec<String>,
    #[serde(rename = "newImage", skip_serializing_if = "Option::is_none")]
    pub(crate) new_image: Option<Image>,
    #[serde(rename = "oldImage", skip_serializing_if = "Option::is_none")]
    pub(crate) old_image: Option<Image>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ItemLocation {
    #[serde(rename = "inputSourceArn")]
    pub(crate) input_source_arn: String,
    #[serde(rename = "itemIndex", skip_serializing_if = "Option::is_none")]
    pub(crate) item_index: Option<u64>,
}

/// An item, in DynamoDB JSON, under `Item`.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Image {
    #[serde(rename = "Item")]
    pub(crate) item: Box<serde_json::value::RawValue>,
}

/// The manifest's line for one input object.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ManifestLine {
    #[serde(rename = "inputSourceArn")]
    pub(crate) input_source_arn: String,
    #[serde(rename = "fileProcessingStatus")]
    pub(crate) file_processing_status: &'static str,
    #[serde(rename = "processedRanges")]
    pub(crate) processed_ranges: Vec<[u64; 2]>,
    #[serde(rename = "etag", skip_serializing_if = "Option::is_none")]
    pub(crate) etag: Option<String>,
}

pub(crate) const FULLY_PROCESSED: &str = "FULLY_PROCESSED";
pub(crate) const PARTIALLY_PROCESSED: &str = "PARTIALLY_PROCESSED";
pub(crate) const NOT_PROCESSED: &str = "NOT_PROCESSED";

/// The S3 ARN of an object, as the reports name it.
pub(crate) fn object_arn(bucket: &str, key: &str) -> String {
    format!("arn:aws:s3:::{bucket}/{key}")
}

/// One report type's files.
struct ReportFiles {
    kind: Kind,
    file_no: u32,
    open: Option<(File, u64)>,
}

/// Where one operation writes, and the report files it has begun.
pub(crate) struct Output {
    bucket: Bucket,
    prefix: Option<String>,
    id: String,
    rotate_bytes: u64,
    wanted: Vec<Kind>,
    files: Vec<ReportFiles>,
}

impl Output {
    /// Check the output location and make the operation's folder there, as
    /// the worker does before the first page.
    pub(crate) fn begin(
        bucket: Bucket,
        prefix: Option<String>,
        id: &str,
        wanted: Vec<Kind>,
        rotate_bytes: u64,
    ) -> Result<Self, FolderFault> {
        let output = Self {
            bucket,
            prefix,
            id: id.to_string(),
            rotate_bytes,
            files: wanted
                .iter()
                .map(|&kind| ReportFiles {
                    kind,
                    file_no: 0,
                    open: None,
                })
                .collect(),
            wanted,
        };
        output.manifest_folder()?;
        Ok(output)
    }

    fn manifest_folder(&self) -> Result<OutputFolder, FolderFault> {
        let job = job_part(&self.id, "");
        self.bucket.make_output_folder(
            self.prefix.as_deref(),
            &["AWSDynamoDB", "BulkOperation", &job],
        )
    }

    /// Whether `OutputType` asks for reports of `kind`.
    pub(crate) fn wants(&self, kind: Kind) -> bool {
        self.wanted.contains(&kind)
    }

    /// Append `lines` of `kind` as one gzip member, flushed and synced. A
    /// kind `OutputType` didn't ask for, and an empty page, write nothing.
    pub(crate) fn append(&mut self, kind: Kind, lines: &[ReportLine]) -> Result<(), FolderFault> {
        if lines.is_empty() || !self.wants(kind) {
            return Ok(());
        }
        let mut text = Vec::new();
        for line in lines {
            serde_json::to_writer(&mut text, line).map_err(|e| {
                self.bucket
                    .cannot_write(&self.report_key(kind, 0), std::io::Error::other(e))
            })?;
            text.push(b'\n');
        }
        let index = self
            .files
            .iter()
            .position(|f| f.kind == kind)
            .unwrap_or_default();
        let rotate = self.rotate_bytes;
        let full = self.files[index]
            .open
            .as_ref()
            .is_some_and(|(_, written)| *written >= rotate);
        if full {
            self.files[index].open = None;
            self.files[index].file_no += 1;
        }
        if self.files[index].open.is_none() {
            let file_no = self.files[index].file_no;
            let file = self.create_report(kind, file_no)?;
            self.files[index].open = Some((file, 0));
        }
        let file_no = self.files[index].file_no;
        let key = self.report_key(kind, file_no);
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        encoder
            .write_all(&text)
            .map_err(|e| self.bucket.cannot_write(&key, e))?;
        let member = encoder
            .finish()
            .map_err(|e| self.bucket.cannot_write(&key, e))?;
        let Some((file, written)) = self.files[index].open.as_mut() else {
            return Ok(());
        };
        file.write_all(&member)
            .and_then(|()| file.sync_data())
            .map_err(|e| self.bucket.cannot_write(&key, e))?;
        *written += text.len() as u64;
        Ok(())
    }

    fn report_parts(&self, kind: Kind) -> [String; 5] {
        [
            "AWSDynamoDB".to_string(),
            "BulkOperation".to_string(),
            job_part(&self.id, "-0"),
            "output".to_string(),
            kind.folder().to_string(),
        ]
    }

    fn report_key(&self, kind: Kind, file_no: u32) -> String {
        let parts = self.report_parts(kind);
        let name = report_name(file_no);
        let mut all: Vec<&str> = parts.iter().map(String::as_str).collect();
        all.push(&name);
        key_of(self.prefix.as_deref(), &all)
    }

    fn create_report(&self, kind: Kind, file_no: u32) -> Result<File, FolderFault> {
        let parts = self.report_parts(kind);
        let parts: Vec<&str> = parts.iter().map(String::as_str).collect();
        let folder = self
            .bucket
            .make_output_folder(self.prefix.as_deref(), &parts)?;
        let key = self.report_key(kind, file_no);
        folder.create_file(&report_name(file_no), &key)
    }

    /// Write the manifest: to a name starting with `.`, synced, then renamed
    /// into place, so a reader never finds half of one.
    pub(crate) fn write_manifest(&self, lines: &[ManifestLine]) -> Result<(), FolderFault> {
        let job = job_part(&self.id, "");
        let key = key_of(
            self.prefix.as_deref(),
            &["AWSDynamoDB", "BulkOperation", &job, "manifest-files.json"],
        );
        let fault = |e: std::io::Error| self.bucket.cannot_write(&key, e);
        let folder = self.manifest_folder()?;
        let mut text = Vec::new();
        for line in lines {
            serde_json::to_writer(&mut text, line).map_err(|e| fault(std::io::Error::other(e)))?;
            text.push(b'\n');
        }
        // A new file, never one already at the name, which may be a link.
        let mut file = folder.create_file(TEMPORARY_MANIFEST, &key)?;
        let temporary = folder.path().join(TEMPORARY_MANIFEST);
        let synced = file.write_all(&text).and_then(|()| file.sync_all());
        drop(file);
        let written = synced
            .and_then(|()| std::fs::rename(&temporary, folder.path().join("manifest-files.json")));
        written.map_err(|e| {
            let _ = std::fs::remove_file(&temporary);
            fault(e)
        })
    }
}

fn report_name(file_no: u32) -> String {
    format!("output-{file_no:05}.json.gz")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_prefix_gets_a_slash_after_it_and_no_prefix_starts_at_the_top() {
        assert_eq!(
            key_of(Some("out/runs/first"), &["a", "b"]),
            "out/runs/first/a/b"
        );
        assert_eq!(key_of(Some("reports/"), &["a"]), "reports/a");
        assert_eq!(key_of(None, &["a"]), "a");
    }

    #[cfg(not(windows))]
    #[test]
    fn the_job_folder_names_the_account_and_the_id_with_a_colon() {
        assert_eq!(job_part("x", "-0"), "000000000000:x-0");
    }

    #[cfg(windows)]
    #[test]
    fn the_job_folder_writes_the_colon_as_windows_allows() {
        assert_eq!(job_part("x", "-0"), "000000000000%3Ax-0");
    }
}
