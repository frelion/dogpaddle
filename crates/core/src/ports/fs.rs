//! Durable filesystem port consumed by the pure-Rust Change Journal.
//!
//! The journal never touches `std::fs` directly: the PG extension injects an
//! OS-backed adapter, while deterministic simulation tests inject an in-memory
//! filesystem that models volatile vs durable state, torn writes, injected I/O
//! errors, and crashes at any syscall boundary.

use std::io::{self, Read, Seek, Write};
use std::path::Path;

/// How a journal file handle is opened.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpenMode {
    /// Existing file, read-only.
    Read,
    /// Existing file, read + write, cursor at offset 0.
    ReadWrite,
    /// Create (or truncate) a file for read + write.
    CreateTruncate,
}

/// Minimal POSIX-like durability contract required by the journal.
///
/// Durability rules the journal relies on (and simulation enforces):
/// - file contents survive a crash only up to the last successful [`DurableFs::sync_file`];
/// - directory entries (create / rename / unlink) survive a crash only after a
///   successful [`DurableFs::sync_dir`] of the parent directory.
pub trait DurableFs: Clone + Send + 'static {
    type File: Read + Write + Seek + Send;
    /// Exclusive advisory lock guard; released on drop.
    type Lock: Send;

    fn create_dir_all(&self, dir: &Path) -> io::Result<()>;
    fn lock_exclusive(&self, path: &Path) -> io::Result<Self::Lock>;
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File>;
    fn file_len(&self, file: &mut Self::File) -> io::Result<u64>;
    fn set_len(&self, file: &mut Self::File, len: u64) -> io::Result<()>;
    fn sync_file(&self, file: &mut Self::File) -> io::Result<()>;
    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>>;
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    fn remove_file(&self, path: &Path) -> io::Result<()>;
    fn remove_dir_all(&self, dir: &Path) -> io::Result<()>;
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// `(file_name, len)` of regular files directly inside `dir`.
    fn list_dir(&self, dir: &Path) -> io::Result<Vec<(String, u64)>>;
    fn exists(&self, path: &Path) -> bool;
}
