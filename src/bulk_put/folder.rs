//! The local folder that stands in for S3.
//!
//! Bucket `b` is the folder `<root>/b`, and an object's key is its path below
//! that folder with `/` between the parts. Nothing here builds a path from a
//! request's key: input is found by walking the bucket folder and filtering
//! keys as strings, and output folders are made one checked part at a time, so
//! no request can reach a file outside the root.

// The worker that calls the listing, the opening and the output folders
// arrives with the operations themselves. Until then only `S3Root::open` has a
// caller outside the tests, and this expectation goes when the rest do.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "the bulk put worker is the caller, added with the operations"
    )
)]

use std::fs::{File, Metadata};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// The folder given by `--s3-root` or `Database::with_s3_root`, canonical.
#[derive(Debug)]
pub(crate) struct S3Root {
    path: PathBuf,
}

impl S3Root {
    /// Take `path` as the root, refusing one that isn't an existing folder.
    /// The message names the path as given.
    pub(crate) fn open(path: &Path) -> Result<Self, String> {
        let canonical = std::fs::canonicalize(path)
            .map_err(|e| format!("The S3 root folder {} can't be used: {e}", path.display()))?;
        if !canonical.is_dir() {
            return Err(format!("The S3 root {} is not a folder", path.display()));
        }
        Ok(Self { path: canonical })
    }

    /// The root folder, canonical.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// The folder that stands in for bucket `name`.
    ///
    /// It must be a folder directly inside the root, checked without
    /// following a symbolic link: a link, or anything but a folder, is a
    /// bucket Dynoxide can't reach.
    pub(crate) fn bucket(&self, name: &str) -> Result<Bucket, FolderFault> {
        if name.is_empty() || name.starts_with('.') || part_fault(name).is_some() {
            return Err(FolderFault::BadBucketName {
                bucket: name.to_string(),
            });
        }
        let path = self.path.join(name);
        match std::fs::symlink_metadata(&path) {
            Ok(meta) if meta.file_type().is_dir() => Ok(Bucket {
                name: name.to_string(),
                path,
            }),
            Ok(_) => Err(FolderFault::BucketNotFolder {
                bucket: name.to_string(),
            }),
            Err(e) if e.kind() == ErrorKind::NotFound => Err(FolderFault::NoBucket {
                bucket: name.to_string(),
            }),
            Err(e) => Err(FolderFault::Unreadable {
                bucket: name.to_string(),
                key: String::new(),
                detail: e.to_string(),
            }),
        }
    }
}

/// One bucket's folder, checked by [`S3Root::bucket`].
#[derive(Debug)]
pub(crate) struct Bucket {
    name: String,
    path: PathBuf,
}

/// One object found by [`Bucket::list`]: its key, and what the walk saw of the
/// file, to check against what is opened later.
#[derive(Debug, Clone)]
pub(crate) struct ListedObject {
    pub(crate) key: String,
    pub(crate) size: u64,
    path: PathBuf,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

/// Why Dynoxide couldn't reach the folder standing in for S3, or an object in
/// it. Each fault names the bucket and key and never the folder's absolute
/// path, since the message is shown to whoever started the operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FolderFault {
    /// Dynoxide was started without an S3 root.
    NoRoot { bucket: String },
    /// A bucket name that can't be a folder name.
    BadBucketName { bucket: String },
    /// No folder for the bucket.
    NoBucket { bucket: String },
    /// The bucket's entry is a symbolic link or not a folder.
    BucketNotFolder { bucket: String },
    /// An output key prefix that can't be a path.
    BadOutputPrefix {
        bucket: String,
        prefix: String,
        reason: &'static str,
    },
    /// A folder in the bucket couldn't be listed, or an object couldn't be
    /// opened or read.
    Unreadable {
        bucket: String,
        key: String,
        detail: String,
    },
    /// An output folder couldn't be made, or a report couldn't be written.
    CannotWrite {
        bucket: String,
        key: String,
        detail: String,
    },
    /// An output path part is a symbolic link or not a folder.
    OutputNotFolder { bucket: String, key: String },
    /// An object is not the file the listing found, or changed size or
    /// modification time while it was read.
    ObjectChanged { bucket: String, key: String },
}

impl FolderFault {
    /// The operation's `FailureCode` for this fault.
    pub(crate) fn failure_code(&self) -> &'static str {
        match self {
            FolderFault::ObjectChanged { .. } => "ObjectModifiedInS3DuringImport",
            _ => "S3AccessDenied",
        }
    }

    /// The operation's `FailureMessage` for this fault. Dynoxide's own
    /// wording: DynamoDB's for these faults has not been captured.
    pub(crate) fn message(&self) -> String {
        match self {
            FolderFault::NoRoot { bucket } => format!(
                "Dynoxide has no folder standing in for S3, so it can't reach S3 bucket \
                 {bucket}. Start Dynoxide with --s3-root <folder> or DYNOXIDE_S3_ROOT, or \
                 open the database with Database::with_s3_root."
            ),
            FolderFault::BadBucketName { bucket } => format!(
                "S3 bucket {bucket} can't be reached: its name can't be a folder name here."
            ),
            FolderFault::NoBucket { bucket } => format!(
                "S3 bucket {bucket} does not exist: Dynoxide's S3 root folder has no folder \
                 named {bucket}."
            ),
            FolderFault::BucketNotFolder { bucket } => format!(
                "S3 bucket {bucket} can't be reached: its entry in Dynoxide's S3 root folder is \
                 a symbolic link or not a folder."
            ),
            FolderFault::BadOutputPrefix {
                bucket,
                prefix,
                reason,
            } => format!(
                "Dynoxide can't write to S3 key prefix {prefix} in bucket {bucket}: {reason}."
            ),
            FolderFault::Unreadable {
                bucket,
                key,
                detail,
            } => format!("Dynoxide can't read s3://{bucket}/{key}: {detail}"),
            FolderFault::CannotWrite {
                bucket,
                key,
                detail,
            } => format!("Dynoxide can't write s3://{bucket}/{key}: {detail}"),
            FolderFault::OutputNotFolder { bucket, key } => format!(
                "Dynoxide can't write below s3://{bucket}/{key}: it is a symbolic link or not \
                 a folder."
            ),
            FolderFault::ObjectChanged { bucket, key } => {
                format!("S3 object s3://{bucket}/{key} was modified during the bulk operation.")
            }
        }
    }
}

impl Bucket {
    /// The bucket's name.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// Every object whose key starts with `prefix`, in byte order of the
    /// keys, as S3 lists them.
    ///
    /// The prefix is a string prefix, not a folder: `daily/2026` matches
    /// `daily/2026-12-01.json`, and an exact key matches itself and any longer
    /// key (captured eu-west-2 and us-west-2, 2 December 2026). Only regular
    /// files are objects. Symbolic links are not followed, any path part
    /// starting with `.` is skipped, file or folder, and so is a name that
    /// isn't valid UTF-8, which can't be an S3 key.
    pub(crate) fn list(&self, prefix: &str) -> Result<Vec<ListedObject>, FolderFault> {
        let mut found = Vec::new();
        let mut folders = vec![(self.path.clone(), String::new())];
        while let Some((folder, folder_key)) = folders.pop() {
            let entries =
                std::fs::read_dir(&folder).map_err(|e| self.unreadable(&folder_key, e))?;
            for entry in entries {
                let entry = entry.map_err(|e| self.unreadable(&folder_key, e))?;
                let name = entry.file_name();
                let Some(name) = name.to_str() else {
                    continue;
                };
                if name.starts_with('.') {
                    continue;
                }
                // Neither follows a symbolic link: a link reads as a link.
                let file_type = entry
                    .file_type()
                    .map_err(|e| self.unreadable(&folder_key, e))?;
                if file_type.is_dir() {
                    let key = format!("{folder_key}{name}/");
                    if key.starts_with(prefix) || prefix.starts_with(&key) {
                        folders.push((entry.path(), key));
                    }
                } else if file_type.is_file() {
                    let key = format!("{folder_key}{name}");
                    if !key.starts_with(prefix) {
                        continue;
                    }
                    let meta = entry.metadata().map_err(|e| self.unreadable(&key, e))?;
                    found.push(ListedObject::new(key, entry.path(), &meta));
                }
            }
        }
        // The whole key, compared as bytes: a walk sorted folder by folder
        // would put `a/b.json` before `a.json`, since `.` sorts before `/`.
        found.sort_by(|a, b| a.key.as_bytes().cmp(b.key.as_bytes()));
        Ok(found)
    }

    /// Open an object the listing found, checking that the file opened is the
    /// one the listing saw.
    ///
    /// On Unix the open file's device and inode must match the walk's, which
    /// closes the gap between the walk and the open: a file swapped for
    /// another, or for a link to one outside the root, is refused. Windows has
    /// no stable file id in std, so there the path is checked again without
    /// following links, which is weaker. Either way the size and modification
    /// time must still be the walk's.
    pub(crate) fn open(&self, object: &ListedObject) -> Result<File, FolderFault> {
        let file = File::open(&object.path).map_err(|e| match e.kind() {
            ErrorKind::NotFound => self.changed(object),
            _ => self.unreadable(&object.key, e),
        })?;
        let meta = file
            .metadata()
            .map_err(|e| self.unreadable(&object.key, e))?;
        if !meta.is_file() || !object.same_file(&meta) {
            return Err(self.changed(object));
        }
        #[cfg(not(unix))]
        match std::fs::symlink_metadata(&object.path) {
            Ok(path_meta) if path_meta.file_type().is_file() => {}
            _ => return Err(self.changed(object)),
        }
        self.check_unchanged(object, &file)?;
        Ok(file)
    }

    /// Check that an open object still has the size and modification time
    /// the listing saw, after its last byte has been read.
    pub(crate) fn check_unchanged(
        &self,
        object: &ListedObject,
        file: &File,
    ) -> Result<(), FolderFault> {
        let meta = file
            .metadata()
            .map_err(|e| self.unreadable(&object.key, e))?;
        if meta.len() != object.size || meta.modified().ok() != object.modified {
            return Err(self.changed(object));
        }
        Ok(())
    }

    /// Make the output folder for `prefix` followed by `more` parts, one
    /// part at a time below the bucket folder, and return it.
    ///
    /// Each part is checked without following links before it is entered,
    /// so a symbolic link anywhere on the way fails the operation before any
    /// folder is made outside the root. `prefix` is split on `/` and its
    /// empty parts skipped, as [`output_prefix_parts`] says.
    pub(crate) fn make_output_folder(
        &self,
        prefix: Option<&str>,
        more: &[&str],
    ) -> Result<PathBuf, FolderFault> {
        let prefix_text = prefix.unwrap_or("");
        let mut parts =
            output_prefix_parts(prefix_text).map_err(|reason| FolderFault::BadOutputPrefix {
                bucket: self.name.clone(),
                prefix: prefix_text.to_string(),
                reason,
            })?;
        for part in more {
            if let Some(reason) = part_fault(part) {
                return Err(FolderFault::BadOutputPrefix {
                    bucket: self.name.clone(),
                    prefix: (*part).to_string(),
                    reason,
                });
            }
            parts.push(part);
        }
        // The bucket folder itself, checked again: it may have changed since
        // the bucket was looked up.
        match std::fs::symlink_metadata(&self.path) {
            Ok(meta) if meta.file_type().is_dir() => {}
            Ok(_) => {
                return Err(FolderFault::BucketNotFolder {
                    bucket: self.name.clone(),
                });
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                return Err(FolderFault::NoBucket {
                    bucket: self.name.clone(),
                });
            }
            Err(e) => return Err(self.cannot_write("", e)),
        }
        let mut folder = self.path.clone();
        let mut key = String::new();
        for part in parts {
            key.push_str(part);
            key.push('/');
            let next = folder.join(part);
            self.enter_or_make(&next, &key)?;
            folder = next;
        }
        Ok(folder)
    }

    /// Check that `path` is a folder and not a link, making it if it is
    /// missing.
    fn enter_or_make(&self, path: &Path, key: &str) -> Result<(), FolderFault> {
        for _ in 0..2 {
            match std::fs::symlink_metadata(path) {
                Ok(meta) if meta.file_type().is_dir() => return Ok(()),
                Ok(_) => {
                    return Err(FolderFault::OutputNotFolder {
                        bucket: self.name.clone(),
                        key: key.to_string(),
                    });
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    // `create_dir` makes no folder through a link at the last
                    // part: a link there already exists, so it fails.
                    match std::fs::create_dir(path) {
                        Ok(()) => return Ok(()),
                        // Made by someone else since the check: look again.
                        Err(e) if e.kind() == ErrorKind::AlreadyExists => continue,
                        Err(e) => return Err(self.cannot_write(key, e)),
                    }
                }
                Err(e) => return Err(self.cannot_write(key, e)),
            }
        }
        Err(FolderFault::OutputNotFolder {
            bucket: self.name.clone(),
            key: key.to_string(),
        })
    }

    fn unreadable(&self, key: &str, e: std::io::Error) -> FolderFault {
        FolderFault::Unreadable {
            bucket: self.name.clone(),
            key: key.to_string(),
            detail: e.to_string(),
        }
    }

    fn cannot_write(&self, key: &str, e: std::io::Error) -> FolderFault {
        FolderFault::CannotWrite {
            bucket: self.name.clone(),
            key: key.to_string(),
            detail: e.to_string(),
        }
    }

    fn changed(&self, object: &ListedObject) -> FolderFault {
        FolderFault::ObjectChanged {
            bucket: self.name.clone(),
            key: object.key.clone(),
        }
    }
}

impl ListedObject {
    fn new(key: String, path: PathBuf, meta: &Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            key,
            size: meta.len(),
            path,
            modified: meta.modified().ok(),
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
        }
    }

    /// Whether `meta`, from an open file, is the file the listing saw.
    #[cfg(unix)]
    fn same_file(&self, meta: &Metadata) -> bool {
        use std::os::unix::fs::MetadataExt;
        meta.dev() == self.dev && meta.ino() == self.ino
    }

    /// Without a stable file id, the size and modification time stand in.
    #[cfg(not(unix))]
    fn same_file(&self, meta: &Metadata) -> bool {
        meta.len() == self.size && meta.modified().ok() == self.modified
    }
}

/// The folder parts of an output key prefix, or why it can't be a path.
///
/// Empty parts are skipped, so `reports/`, `/reports` and `reports//daily`
/// all work, and `a//b` is the same folder as `a/b`, where S3 would keep two
/// prefixes. A part that is `.` or `..`, or holds a backslash or a NUL, can't
/// be a folder name, and on Windows nor can a reserved device name, a name
/// ending in a dot or a space, or one holding a character Windows file names
/// can't.
pub(crate) fn output_prefix_parts(prefix: &str) -> Result<Vec<&str>, &'static str> {
    let mut parts = Vec::new();
    for part in prefix.split('/') {
        if part.is_empty() {
            continue;
        }
        if let Some(reason) = part_fault(part) {
            return Err(reason);
        }
        parts.push(part);
    }
    Ok(parts)
}

/// Why `part` can't be one folder or file name below the root, if it can't.
fn part_fault(part: &str) -> Option<&'static str> {
    if part == "." || part == ".." {
        return Some("a path part can't be . or ..");
    }
    if part.contains('\\') || part.contains('\0') {
        return Some("a path part can't hold a backslash or a NUL");
    }
    windows_part_fault(part)
}

#[cfg(windows)]
fn windows_part_fault(part: &str) -> Option<&'static str> {
    const RESERVED: &[&str] = &[
        "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
        "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
    ];
    let stem = part.split('.').next().unwrap_or(part).trim_end();
    if RESERVED.iter().any(|r| stem.eq_ignore_ascii_case(r)) {
        return Some("a path part can't be a name Windows reserves for a device");
    }
    if part.ends_with('.') || part.ends_with(' ') {
        return Some("a path part can't end in a dot or a space on Windows");
    }
    if part
        .chars()
        .any(|c| matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*') || (c as u32) < 32)
    {
        return Some("a path part holds a character Windows file names can't");
    }
    None
}

#[cfg(not(windows))]
fn windows_part_fault(_part: &str) -> Option<&'static str> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root_with(files: &[(&str, &str)]) -> (tempfile::TempDir, S3Root) {
        let dir = tempfile::tempdir().unwrap();
        for (path, body) in files {
            let full = dir.path().join(path);
            std::fs::create_dir_all(full.parent().unwrap()).unwrap();
            std::fs::write(full, body).unwrap();
        }
        let root = S3Root::open(dir.path()).unwrap();
        (dir, root)
    }

    fn keys(bucket: &Bucket, prefix: &str) -> Vec<String> {
        bucket
            .list(prefix)
            .unwrap()
            .into_iter()
            .map(|o| o.key)
            .collect()
    }

    #[test]
    fn a_key_prefix_matches_as_a_string_not_a_folder() {
        // Captured eu-west-2 and us-west-2, 2 December 2026: an exact key is a
        // prefix too, so it reads the longer key beside it.
        let (_dir, root) = root_with(&[
            ("b/logs/x.json", "1"),
            ("b/logs/x.json.more", "2"),
            ("b/logs/xy.json", "3"),
            ("b/daily/2026-12-01.json", "4"),
            ("b/daily/2025-12-01.json", "5"),
        ]);
        let bucket = root.bucket("b").unwrap();
        assert_eq!(
            keys(&bucket, "logs/x.json"),
            ["logs/x.json", "logs/x.json.more"]
        );
        assert_eq!(keys(&bucket, "daily/2026"), ["daily/2026-12-01.json"]);
        assert_eq!(
            keys(&bucket, "l"),
            ["logs/x.json", "logs/x.json.more", "logs/xy.json"]
        );
    }

    #[test]
    fn objects_come_in_byte_order_of_their_whole_keys() {
        // `.` (0x2E) sorts before `/` (0x2F), so `a.json` comes before
        // `a/b.json`, which a folder-by-folder walk would get the wrong way
        // round. Upper case sorts before lower case.
        let (_dir, root) = root_with(&[
            ("b/a/b.json", "1"),
            ("b/a.json", "2"),
            ("b/B.json", "3"),
            ("b/a/a/z.json", "4"),
            ("b/a0", "5"),
        ]);
        let bucket = root.bucket("b").unwrap();
        assert_eq!(
            keys(&bucket, ""),
            ["B.json", "a.json", "a/a/z.json", "a/b.json", "a0"]
        );
    }

    #[test]
    fn nested_folders_give_keys_with_slashes_and_an_empty_bucket_lists_nothing() {
        let (dir, root) = root_with(&[("b/one/two/three.json", "x")]);
        std::fs::create_dir(dir.path().join("empty")).unwrap();
        assert_eq!(
            keys(&root.bucket("b").unwrap(), "one/"),
            ["one/two/three.json"]
        );
        assert!(keys(&root.bucket("empty").unwrap(), "").is_empty());
        assert!(keys(&root.bucket("b").unwrap(), "nothing").is_empty());
    }

    #[test]
    fn a_missing_bucket_or_a_bad_bucket_name_cant_be_reached() {
        let (_dir, root) = root_with(&[("b/x.json", "1"), ("file", "1")]);
        assert_eq!(
            root.bucket("missing").unwrap_err(),
            FolderFault::NoBucket {
                bucket: "missing".into()
            }
        );
        assert_eq!(
            root.bucket("file").unwrap_err(),
            FolderFault::BucketNotFolder {
                bucket: "file".into()
            }
        );
        for bad in ["", "..", ".", ".hidden", "a\\b", "a\0b"] {
            assert!(
                matches!(root.bucket(bad), Err(FolderFault::BadBucketName { .. })),
                "{bad:?}"
            );
        }
        let message = root.bucket("missing").unwrap_err().message();
        assert!(message.contains("missing"), "{message}");
        assert!(
            !message.contains(&*root.path().to_string_lossy()),
            "the message must not show the folder: {message}"
        );
        assert_eq!(
            root.bucket("missing").unwrap_err().failure_code(),
            "S3AccessDenied"
        );
        assert_eq!(root.bucket("b").unwrap().name(), "b");
    }

    #[test]
    fn without_a_root_the_message_says_how_to_set_one() {
        let fault = FolderFault::NoRoot {
            bucket: "data".into(),
        };
        let message = fault.message();
        for part in [
            "data",
            "--s3-root",
            "DYNOXIDE_S3_ROOT",
            "Database::with_s3_root",
        ] {
            assert!(message.contains(part), "{part}: {message}");
        }
        assert_eq!(fault.failure_code(), "S3AccessDenied");
    }

    #[test]
    fn dot_files_and_everything_under_a_dot_folder_are_skipped() {
        let (_dir, root) = root_with(&[
            ("b/.DS_Store", "1"),
            ("b/.git/config", "2"),
            ("b/data/.part.tmp", "3"),
            ("b/data/.hidden/x.json", "4"),
            ("b/data/x.json", "5"),
        ]);
        assert_eq!(keys(&root.bucket("b").unwrap(), ""), ["data/x.json"]);
    }

    #[cfg(unix)]
    #[test]
    fn symbolic_links_inside_a_bucket_are_skipped() {
        let (dir, root) = root_with(&[("b/real.json", "1"), ("outside/secret.json", "2")]);
        std::os::unix::fs::symlink(
            dir.path().join("outside/secret.json"),
            dir.path().join("b/link.json"),
        )
        .unwrap();
        std::os::unix::fs::symlink(dir.path().join("outside"), dir.path().join("b/linked"))
            .unwrap();
        assert_eq!(keys(&root.bucket("b").unwrap(), ""), ["real.json"]);
    }

    #[cfg(unix)]
    #[test]
    fn a_name_that_isnt_utf8_is_skipped() {
        use std::os::unix::ffi::OsStrExt;
        let (dir, root) = root_with(&[("b/good.json", "1")]);
        let bad = std::ffi::OsStr::from_bytes(b"bad-\xff.json");
        // Some file systems (APFS among them) refuse a name that isn't valid
        // UTF-8, and then there is nothing to skip.
        if std::fs::write(dir.path().join("b").join(bad), "2").is_err() {
            return;
        }
        assert_eq!(keys(&root.bucket("b").unwrap(), ""), ["good.json"]);
    }

    #[cfg(unix)]
    #[test]
    fn a_bucket_folder_that_is_a_symbolic_link_cant_be_reached_for_input_or_output() {
        let (dir, root) = root_with(&[("real/x.json", "1")]);
        std::os::unix::fs::symlink(dir.path().join("real"), dir.path().join("linked")).unwrap();
        assert_eq!(
            root.bucket("linked").unwrap_err(),
            FolderFault::BucketNotFolder {
                bucket: "linked".into()
            }
        );
        // Looked up while a folder, swapped for a link before the output is
        // made: refused on output too.
        std::fs::create_dir(dir.path().join("swap")).unwrap();
        let bucket = root.bucket("swap").unwrap();
        std::fs::remove_dir(dir.path().join("swap")).unwrap();
        std::os::unix::fs::symlink(dir.path().join("real"), dir.path().join("swap")).unwrap();
        assert_eq!(
            bucket.make_output_folder(Some("out"), &[]).unwrap_err(),
            FolderFault::BucketNotFolder {
                bucket: "swap".into()
            }
        );
        assert!(!dir.path().join("real/out").exists());
    }

    #[test]
    fn output_prefixes_skip_empty_parts_and_refuse_dot_parts_backslashes_and_nul() {
        assert_eq!(output_prefix_parts("reports/").unwrap(), ["reports"]);
        assert_eq!(output_prefix_parts("/reports").unwrap(), ["reports"]);
        assert_eq!(
            output_prefix_parts("reports//daily").unwrap(),
            ["reports", "daily"]
        );
        assert_eq!(
            output_prefix_parts("a//b").unwrap(),
            output_prefix_parts("a/b").unwrap()
        );
        assert_eq!(output_prefix_parts("").unwrap(), Vec::<&str>::new());
        assert_eq!(
            output_prefix_parts("out/run/one").unwrap(),
            ["out", "run", "one"]
        );
        for bad in ["..", "a/../b", ".", "a/./b", "a\\b", "a\0b"] {
            assert!(output_prefix_parts(bad).is_err(), "{bad:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn output_prefixes_refuse_windows_reserved_names_and_trailing_dots() {
        for bad in [
            "nul.txt", "CON", "a/com1", "lpt9.log", "x.", "x ", "a:b", "q?",
        ] {
            assert!(output_prefix_parts(bad).is_err(), "{bad:?}");
        }
        assert!(output_prefix_parts("console/nully").is_ok());
    }

    #[test]
    fn the_output_folder_is_made_part_by_part_below_the_bucket() {
        let (dir, root) = root_with(&[("b/in.json", "1")]);
        let bucket = root.bucket("b").unwrap();
        let made = bucket
            .make_output_folder(Some("reports//daily/"), &["AWSDynamoDB", "BulkOperation"])
            .unwrap();
        let expected = std::fs::canonicalize(dir.path())
            .unwrap()
            .join("b/reports/daily/AWSDynamoDB/BulkOperation");
        assert_eq!(made, expected);
        assert!(made.is_dir());
        // A second time finds the folders already there.
        assert_eq!(
            bucket
                .make_output_folder(Some("reports/daily"), &["AWSDynamoDB", "BulkOperation"])
                .unwrap(),
            expected
        );
        // No prefix: the parts sit at the bucket's top.
        assert_eq!(
            bucket.make_output_folder(None, &["AWSDynamoDB"]).unwrap(),
            std::fs::canonicalize(dir.path())
                .unwrap()
                .join("b/AWSDynamoDB")
        );
        assert!(matches!(
            bucket.make_output_folder(Some("a/../b"), &[]),
            Err(FolderFault::BadOutputPrefix { .. })
        ));
        // A file where a folder should be.
        assert_eq!(
            bucket
                .make_output_folder(Some("in.json/x"), &[])
                .unwrap_err(),
            FolderFault::OutputNotFolder {
                bucket: "b".into(),
                key: "in.json/".into()
            }
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_symbolic_link_on_the_output_path_fails_before_anything_is_made_outside() {
        let (dir, root) = root_with(&[("b/in.json", "1")]);
        let outside = dir.path().join("outside");
        std::fs::create_dir(&outside).unwrap();
        let bucket = root.bucket("b").unwrap();
        // A link at the first part, and a link two parts down.
        std::os::unix::fs::symlink(&outside, dir.path().join("b/first")).unwrap();
        std::fs::create_dir_all(dir.path().join("b/one/two")).unwrap();
        std::os::unix::fs::symlink(&outside, dir.path().join("b/one/two/three")).unwrap();
        for (prefix, at) in [
            ("first/x/y", "first/"),
            ("one/two/three/x", "one/two/three/"),
        ] {
            assert_eq!(
                bucket
                    .make_output_folder(Some(prefix), &["AWSDynamoDB"])
                    .unwrap_err(),
                FolderFault::OutputNotFolder {
                    bucket: "b".into(),
                    key: at.into()
                }
            );
        }
        assert_eq!(
            std::fs::read_dir(&outside).unwrap().count(),
            0,
            "nothing may be made outside the root"
        );
    }

    #[test]
    fn an_object_opens_when_it_is_the_file_the_listing_saw() {
        let (_dir, root) = root_with(&[("b/x.json", "hello")]);
        let bucket = root.bucket("b").unwrap();
        let listed = bucket.list("").unwrap();
        let file = bucket.open(&listed[0]).unwrap();
        bucket.check_unchanged(&listed[0], &file).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_file_swapped_between_the_walk_and_the_open_is_refused() {
        let (dir, root) = root_with(&[("b/x.json", "hello"), ("outside/y.json", "hello")]);
        let bucket = root.bucket("b").unwrap();
        let listed = bucket.list("").unwrap();
        // The same size and content, a different file: the inode tells them
        // apart.
        std::fs::remove_file(dir.path().join("b/x.json")).unwrap();
        std::fs::copy(
            dir.path().join("outside/y.json"),
            dir.path().join("b/x.json"),
        )
        .unwrap();
        let fault = bucket.open(&listed[0]).unwrap_err();
        assert_eq!(
            fault,
            FolderFault::ObjectChanged {
                bucket: "b".into(),
                key: "x.json".into()
            }
        );
        assert_eq!(fault.failure_code(), "ObjectModifiedInS3DuringImport");
        // A link to a file outside the root, in the file's place.
        std::fs::remove_file(dir.path().join("b/x.json")).unwrap();
        std::os::unix::fs::symlink(
            dir.path().join("outside/y.json"),
            dir.path().join("b/x.json"),
        )
        .unwrap();
        assert!(matches!(
            bucket.open(&listed[0]),
            Err(FolderFault::ObjectChanged { .. })
        ));
        // Gone altogether.
        std::fs::remove_file(dir.path().join("b/x.json")).unwrap();
        assert!(matches!(
            bucket.open(&listed[0]),
            Err(FolderFault::ObjectChanged { .. })
        ));
    }

    #[test]
    fn an_object_that_grows_after_it_is_opened_is_seen_as_changed() {
        let (dir, root) = root_with(&[("b/x.json", "hello")]);
        let bucket = root.bucket("b").unwrap();
        let listed = bucket.list("").unwrap();
        let file = bucket.open(&listed[0]).unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(dir.path().join("b/x.json"))
            .and_then(|mut f| std::io::Write::write_all(&mut f, b" more"))
            .unwrap();
        assert!(matches!(
            bucket.check_unchanged(&listed[0], &file),
            Err(FolderFault::ObjectChanged { .. })
        ));
    }

    #[test]
    fn the_root_must_be_an_existing_folder() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("file");
        std::fs::write(&file, "x").unwrap();
        let err = S3Root::open(&file).unwrap_err();
        assert!(err.contains(&*file.to_string_lossy()), "{err}");
        let missing = dir.path().join("missing");
        let err = S3Root::open(&missing).unwrap_err();
        assert!(err.contains(&*missing.to_string_lossy()), "{err}");
        assert!(S3Root::open(dir.path()).is_ok());
    }
}
