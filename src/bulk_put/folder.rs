//! The local folder that stands in for S3.
//!
//! Bucket `b` is the folder `<root>/b`, and an object's key is its path below
//! that folder with `/` between the parts. Nothing here builds a path from a
//! request's key: input is found by walking the bucket folder and filtering
//! keys as strings, and output folders are made one checked part at a time, so
//! no request can reach a file outside the root.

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
    #[cfg(test)]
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
                ident: Ident::of(&meta),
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

/// How many folder entries [`Bucket::list_within`] reads between calls to
/// its checkpoint.
pub(crate) const LIST_CHECK_EVERY: usize = 1_000;

/// One bucket's folder, checked by [`S3Root::bucket`].
#[derive(Debug, Clone)]
pub(crate) struct Bucket {
    name: String,
    path: PathBuf,
    /// The folder the lookup found, for the checks that it is still that
    /// folder.
    ident: Ident,
}

/// What tells one folder or file from another: on Unix its device and inode.
/// Windows has no stable file id in std, so there the checks that use it
/// fall back on the entry being a folder, or a file, and not a link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Ident {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
}

impl Ident {
    fn of(meta: &Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        #[cfg(not(unix))]
        let _ = meta;
        Self {
            #[cfg(unix)]
            dev: meta.dev(),
            #[cfg(unix)]
            ino: meta.ino(),
        }
    }
}

/// Whether `path` is still the folder `ident` names, looked at without
/// following a link.
fn still_folder(path: &Path, ident: Ident) -> bool {
    std::fs::symlink_metadata(path)
        .is_ok_and(|meta| meta.file_type().is_dir() && Ident::of(&meta) == ident)
}

/// An output folder made by [`Bucket::make_output_folder`], with each folder
/// on the way to it as it was checked, from the bucket folder down.
#[derive(Debug)]
pub(crate) struct OutputFolder {
    path: PathBuf,
    bucket: String,
    chain: Vec<(PathBuf, String, Ident)>,
}

impl OutputFolder {
    /// The folder's path.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Create file `name` in the folder, refusing one that already exists,
    /// and check that it was made where the folder was checked to be.
    ///
    /// `create_new` refuses any entry already at the name, a symbolic link
    /// included, so nothing is written through a link planted there. A
    /// folder on the way replaced by a link after it was checked would still
    /// be followed, so afterwards each folder must still be the one checked
    /// and the file at the name must be the file opened. If not, the file is
    /// refused before anything is written to it.
    pub(crate) fn create_file(&self, name: &str, key: &str) -> Result<File, FolderFault> {
        let path = self.path.join(name);
        #[cfg(test)]
        seam::reached(&path);
        let fault = |detail: String| FolderFault::CannotWrite {
            bucket: self.bucket.clone(),
            key: key.to_string(),
            detail,
        };
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .map_err(|e| fault(e.to_string()))?;
        if let Some((_, part, _)) = self
            .chain
            .iter()
            .find(|(folder, _, ident)| !still_folder(folder, *ident))
        {
            return Err(FolderFault::OutputNotFolder {
                bucket: self.bucket.clone(),
                key: part.clone(),
            });
        }
        let opened = file.metadata().map_err(|e| fault(e.to_string()))?;
        let at_name = std::fs::symlink_metadata(&path).map_err(|e| fault(e.to_string()))?;
        if !at_name.file_type().is_file() || Ident::of(&opened) != Ident::of(&at_name) {
            return Err(fault("the file was replaced as it was made".to_string()));
        }
        Ok(file)
    }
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
    /// A folder was replaced while the input was listed.
    FolderChanged { bucket: String, key: String },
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
            FolderFault::FolderChanged { bucket, key } => format!(
                "Dynoxide can't read below s3://{bucket}/{key}: the folder was replaced while \
                 it was listed."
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
    ///
    /// The walk stops once it has found more than `max` objects, returning
    /// the `max + 1` it has, unsorted: that many is already too many, so the
    /// rest of a large folder isn't read. `checkpoint` is called after every
    /// [`LIST_CHECK_EVERY`] entries read, so a long walk can be stopped, and
    /// an error from it ends the walk.
    pub(crate) fn list_within<E: From<FolderFault>>(
        &self,
        prefix: &str,
        max: usize,
        mut checkpoint: impl FnMut() -> Result<(), E>,
    ) -> Result<Vec<ListedObject>, E> {
        let mut found = Vec::new();
        let mut read = 0usize;
        let mut folders = vec![(self.path.clone(), String::new(), self.ident)];
        while let Some((folder, folder_key, ident)) = folders.pop() {
            if found.len() > max {
                return Ok(found);
            }
            #[cfg(test)]
            seam::reached(&folder);
            let entries =
                std::fs::read_dir(&folder).map_err(|e| self.unreadable(&folder_key, e))?;
            for entry in entries {
                if found.len() > max {
                    return Ok(found);
                }
                read += 1;
                if read.is_multiple_of(LIST_CHECK_EVERY) {
                    checkpoint()?;
                }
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
                        let meta = entry.metadata().map_err(|e| self.unreadable(&key, e))?;
                        folders.push((entry.path(), key, Ident::of(&meta)));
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
            // `read_dir` opens the folder by its path, which follows a link,
            // so a folder replaced by one after it was found could have been
            // listed in its place. The files found there would pass the
            // check made as each is opened, which compares with what the
            // listing saw, so the listing itself fails.
            if !still_folder(&folder, ident) {
                return Err(FolderFault::FolderChanged {
                    bucket: self.name.clone(),
                    key: folder_key,
                }
                .into());
            }
        }
        // The whole key, compared as bytes: a walk sorted folder by folder
        // would put `a/b.json` before `a.json`, since `.` sorts before `/`.
        found.sort_by(|a, b| a.key.as_bytes().cmp(b.key.as_bytes()));
        Ok(found)
    }

    /// Every object whose key starts with `prefix`, as [`list_within`]
    /// lists them with no limit.
    ///
    /// [`list_within`]: Self::list_within
    #[cfg(test)]
    pub(crate) fn list(&self, prefix: &str) -> Result<Vec<ListedObject>, FolderFault> {
        self.list_within(prefix, usize::MAX, || Ok::<(), FolderFault>(()))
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
        let mut options = std::fs::OpenOptions::new();
        options.read(true);
        // Without blocking, so a named pipe put in the file's place opens at
        // once, to be refused below, rather than waiting for a writer.
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::custom_flags(&mut options, libc::O_NONBLOCK);
        let file = options.open(&object.path).map_err(|e| match e.kind() {
            ErrorKind::NotFound => self.changed(object),
            _ => self.unreadable(&object.key, e),
        })?;
        let meta = file
            .metadata()
            .map_err(|e| self.unreadable(&object.key, e))?;
        if !meta.is_file() || !object.same_file(&meta) {
            return Err(self.changed(object));
        }
        #[cfg(unix)]
        clear_non_blocking(&file).map_err(|e| self.unreadable(&object.key, e))?;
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
    ) -> Result<OutputFolder, FolderFault> {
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
            Ok(meta) if meta.file_type().is_dir() && Ident::of(&meta) == self.ident => {}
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
        let mut chain = vec![(folder.clone(), String::new(), self.ident)];
        for part in parts {
            key.push_str(part);
            key.push('/');
            let next = folder.join(part);
            let ident = self.enter_or_make(&next, &key)?;
            chain.push((next.clone(), key.clone(), ident));
            folder = next;
        }
        Ok(OutputFolder {
            path: folder,
            bucket: self.name.clone(),
            chain,
        })
    }

    /// Check that `path` is a folder and not a link, making it if it is
    /// missing, and return what it is.
    fn enter_or_make(&self, path: &Path, key: &str) -> Result<Ident, FolderFault> {
        for _ in 0..3 {
            match std::fs::symlink_metadata(path) {
                Ok(meta) if meta.file_type().is_dir() => return Ok(Ident::of(&meta)),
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
                        // Made, or made by someone else since the check:
                        // look again, for what is there.
                        Ok(()) => continue,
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

    pub(crate) fn unreadable(&self, key: &str, e: std::io::Error) -> FolderFault {
        FolderFault::Unreadable {
            bucket: self.name.clone(),
            key: key.to_string(),
            detail: e.to_string(),
        }
    }

    pub(crate) fn cannot_write(&self, key: &str, e: std::io::Error) -> FolderFault {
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

/// Clear `O_NONBLOCK` on a file [`Bucket::open`] opened with it, once the
/// file is known to be a regular one, so it reads as a file opened plainly.
#[cfg(unix)]
fn clear_non_blocking(file: &File) -> std::io::Result<()> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is the open descriptor `file` owns for this whole call,
    // and `F_GETFL` and `F_SETFL` only read and set its status flags.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: as above.
    if unsafe { libc::fcntl(fd, libc::F_SETFL, flags & !libc::O_NONBLOCK) } == -1 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

/// A way for a test to act between a check on the folder and the open it
/// guards: before a folder is listed, and before an output file is made.
#[cfg(test)]
pub(crate) mod seam {
    use std::path::{Path, PathBuf};
    use std::sync::Mutex;

    type Act = Box<dyn FnOnce() + Send>;

    static ACTS: Mutex<Vec<(PathBuf, Act)>> = Mutex::new(Vec::new());

    /// Run `act` the first time the folder code reaches `path`, which must
    /// be canonical, as the root is. Only the Unix tests swap folders.
    #[cfg(unix)]
    pub(crate) fn at(path: PathBuf, act: impl FnOnce() + Send + 'static) {
        ACTS.lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((path, Box::new(act)));
    }

    pub(super) fn reached(path: &Path) {
        let act = {
            let mut acts = ACTS.lock().unwrap_or_else(|e| e.into_inner());
            acts.iter()
                .position(|(at, _)| at == path)
                .map(|i| acts.remove(i).1)
        };
        if let Some(act) = act {
            act();
        }
    }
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
        assert_eq!(made.path(), expected);
        assert!(made.path().is_dir());
        // A second time finds the folders already there.
        assert_eq!(
            bucket
                .make_output_folder(Some("reports/daily"), &["AWSDynamoDB", "BulkOperation"])
                .unwrap()
                .path(),
            expected
        );
        // No prefix: the parts sit at the bucket's top.
        assert_eq!(
            bucket
                .make_output_folder(None, &["AWSDynamoDB"])
                .unwrap()
                .path(),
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

    /// A long listing calls its checkpoint every `LIST_CHECK_EVERY` entries,
    /// and an error from the checkpoint ends it there.
    #[test]
    fn a_long_listing_calls_its_checkpoint_and_stops_on_its_error() {
        let (dir, root) = root_with(&[]);
        let folder = dir.path().join("b");
        std::fs::create_dir_all(&folder).unwrap();
        for i in 0..LIST_CHECK_EVERY * 2 + 1 {
            std::fs::write(folder.join(format!("{i}.json")), "").unwrap();
        }
        let bucket = root.bucket("b").unwrap();
        let mut calls = 0;
        let listed = bucket.list_within("", usize::MAX, || {
            calls += 1;
            Ok::<(), FolderFault>(())
        });
        assert_eq!(listed.unwrap().len(), LIST_CHECK_EVERY * 2 + 1);
        assert_eq!(calls, 2);

        let mut calls = 0;
        let stopped = bucket.list_within("", usize::MAX, || {
            calls += 1;
            Err(FolderFault::NoRoot {
                bucket: "stop".into(),
            })
        });
        assert!(matches!(stopped, Err(FolderFault::NoRoot { .. })));
        assert_eq!(calls, 1);
    }

    /// A named pipe put in a listed file's place is refused without waiting
    /// for a writer: an open that blocked there would hold the worker.
    #[cfg(unix)]
    #[test]
    fn a_pipe_swapped_in_after_the_walk_is_refused_without_blocking() {
        let (dir, root) = root_with(&[("b/x.json", "hello")]);
        let bucket = root.bucket("b").unwrap();
        let listed = bucket.list("").unwrap();
        let path = dir.path().join("b/x.json");
        std::fs::remove_file(&path).unwrap();
        let made = std::process::Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap();
        assert!(made.success());
        let (send, opened) = std::sync::mpsc::channel();
        let object = listed[0].clone();
        std::thread::spawn(move || {
            let _ = send.send(bucket.open(&object).map(|_| ()));
        });
        let answer = opened.recv_timeout(std::time::Duration::from_secs(5));
        if answer.is_err() {
            // Let the blocked open through before failing.
            let _ = std::fs::OpenOptions::new().write(true).open(&path);
        }
        assert!(
            matches!(answer, Ok(Err(FolderFault::ObjectChanged { .. }))),
            "{answer:?}"
        );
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

    /// Replace folder `path` with a link to `to`, keeping the folder aside.
    #[cfg(unix)]
    fn swap_for_link(path: &Path, to: &Path) {
        std::fs::rename(path, path.with_extension("aside")).unwrap();
        std::os::unix::fs::symlink(to, path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_folder_replaced_by_a_link_while_it_is_listed_fails_the_listing() {
        let (dir, root) = root_with(&[
            ("b/sub/x.json", "1"),
            ("c/x.json", "1"),
            ("outside/evil.json", "2"),
        ]);
        let base = std::fs::canonicalize(dir.path()).unwrap();
        let outside = base.join("outside");
        // A folder in the bucket, and the bucket folder itself, each
        // replaced after the walk found it and before it is read.
        for (bucket, folder, key) in [("b", "b/sub", "sub/"), ("c", "c", "")] {
            let found = root.bucket(bucket).unwrap();
            let (path, to) = (base.join(folder), outside.clone());
            seam::at(path.clone(), move || swap_for_link(&path, &to));
            assert_eq!(
                found.list("").unwrap_err(),
                FolderFault::FolderChanged {
                    bucket: bucket.into(),
                    key: key.into()
                }
            );
        }
    }

    #[cfg(unix)]
    #[test]
    fn an_output_folder_replaced_by_a_link_before_a_file_is_made_refuses_the_file() {
        let (dir, root) = root_with(&[("b/in.json", "1"), ("outside/.keep", "")]);
        let base = std::fs::canonicalize(dir.path()).unwrap();
        let bucket = root.bucket("b").unwrap();
        let made = bucket.make_output_folder(Some("r"), &["x"]).unwrap();
        let (folder, to) = (base.join("b/r/x"), base.join("outside"));
        seam::at(made.path().join("f"), move || swap_for_link(&folder, &to));
        assert_eq!(
            made.create_file("f", "r/x/f").unwrap_err(),
            FolderFault::OutputNotFolder {
                bucket: "b".into(),
                key: "r/x/".into()
            }
        );
        // The file was opened through the link, but nothing is written to
        // it.
        assert_eq!(std::fs::metadata(base.join("outside/f")).unwrap().len(), 0);
    }

    #[cfg(unix)]
    #[test]
    fn an_output_file_is_never_opened_through_a_link_at_its_name() {
        let (dir, root) = root_with(&[("b/in.json", "1"), ("outside/kept", "kept")]);
        let base = std::fs::canonicalize(dir.path()).unwrap();
        let bucket = root.bucket("b").unwrap();
        let made = bucket.make_output_folder(Some("r"), &[]).unwrap();
        std::os::unix::fs::symlink(base.join("outside/kept"), base.join("b/r/f")).unwrap();
        assert!(matches!(
            made.create_file("f", "r/f"),
            Err(FolderFault::CannotWrite { .. })
        ));
        assert_eq!(
            std::fs::read_to_string(base.join("outside/kept")).unwrap(),
            "kept"
        );
    }
}
