//! Deterministic in-memory [`DurableFs`] with crash and fault injection.
//!
//! Models the POSIX durability contract the journal relies on:
//! - file bytes become durable only at `sync_file`;
//! - directory entries (create / rename / unlink) become durable only at
//!   `sync_dir` of the parent directory;
//! - a crash reverts the namespace to its durable state, and each surviving
//!   file keeps its synced bytes plus an arbitrary prefix of unsynced appends
//!   (or, for overwrites / truncations, either the old or the new content).
//!
//! Faults are driven by a seeded [`Rng`]: injected `EIO`, torn (partial)
//! writes, and crashes at any syscall boundary (raised as a [`SimCrash`] panic
//! that the simulation harness catches to "reboot" the process).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard};

use super::Rng;
use crate::ports::{DurableFs, OpenMode};

/// Panic payload raised when the simulation decides the process crashes.
#[derive(Debug)]
pub struct SimCrash;

/// Fault rates in events per 10 000 syscalls.
#[derive(Debug, Clone, Copy, Default)]
pub struct Faults {
    pub io_error: u32,
    pub crash: u32,
}

#[derive(Default)]
struct Inode {
    durable: Vec<u8>,
    data: Vec<u8>,
}

struct State {
    inodes: Vec<Inode>,
    live: BTreeMap<PathBuf, usize>,
    durable: BTreeMap<PathBuf, usize>,
    dirs: BTreeSet<PathBuf>,
    locked: BTreeSet<PathBuf>,
    generation: u64,
    rng: Rng,
    faults: Faults,
}

enum Inject {
    Proceed,
    Fail,
    Crash,
}

impl State {
    fn roll(&mut self) -> Inject {
        if self.rng.chance(self.faults.crash) {
            return Inject::Crash;
        }
        if self.rng.chance(self.faults.io_error) {
            return Inject::Fail;
        }
        Inject::Proceed
    }

    fn ino(&self, path: &Path) -> io::Result<usize> {
        self.live
            .get(path)
            .copied()
            .ok_or_else(|| io::Error::new(ErrorKind::NotFound, path.display().to_string()))
    }

    fn check_gen(&self, generation: u64) -> io::Result<()> {
        if generation == self.generation {
            Ok(())
        } else {
            Err(io::Error::other("stale handle from before simulated crash"))
        }
    }
}

fn injected() -> io::Error {
    io::Error::other("injected I/O error")
}

/// Shared handle to one simulated disk.
#[derive(Clone)]
pub struct SimFs(Arc<Mutex<State>>);

impl SimFs {
    pub fn new(seed: u64) -> Self {
        Self(Arc::new(Mutex::new(State {
            inodes: Vec::new(),
            live: BTreeMap::new(),
            durable: BTreeMap::new(),
            dirs: BTreeSet::new(),
            locked: BTreeSet::new(),
            generation: 0,
            rng: Rng::new(seed),
            faults: Faults::default(),
        })))
    }

    fn st(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn set_faults(&self, faults: Faults) {
        self.st().faults = faults;
    }

    /// Run one syscall under the fault plan. The crash panic is raised only
    /// after the state guard is released so lock guards can drop cleanly.
    fn op<R>(&self, f: impl FnOnce(&mut State) -> io::Result<R>) -> io::Result<R> {
        let inject = self.st().roll();
        match inject {
            Inject::Crash => std::panic::panic_any(SimCrash),
            Inject::Fail => Err(injected()),
            Inject::Proceed => f(&mut self.st()),
        }
    }

    /// Simulate power loss: keep only durable state, invalidate every handle and lock.
    pub fn crash(&self) {
        let mut st = self.st();
        let st = &mut *st;
        st.generation += 1;
        st.locked.clear();
        st.faults = Faults::default();
        let inos: BTreeSet<usize> = st.durable.values().copied().collect();
        for ino in inos {
            let extra = {
                let i = &st.inodes[ino];
                (i.data.len() > i.durable.len() && i.data.starts_with(&i.durable))
                    .then(|| i.data.len() - i.durable.len())
            };
            let keep_new = st.rng.chance(5_000);
            let i = &mut st.inodes[ino];
            match extra {
                Some(extra) => {
                    let keep = (st.rng.next_u64() % (extra as u64 + 1)) as usize;
                    i.data.truncate(i.durable.len() + keep);
                }
                None if !keep_new => i.data.clone_from(&i.durable),
                None => {}
            }
            i.durable.clone_from(&i.data);
        }
        st.live = st.durable.clone();
    }

    fn with_inode<R>(&self, path: &Path, f: impl FnOnce(&mut Inode) -> R) -> R {
        let mut st = self.st();
        let ino = st.ino(path).expect("sim path exists");
        let r = f(&mut st.inodes[ino]);
        let i = &mut st.inodes[ino];
        i.durable.clone_from(&i.data);
        r
    }

    /// Test-only tampering: overwrite (`Some(offset)`, negative = from end) or append bytes durably.
    pub fn tamper_write(&self, path: &Path, offset: Option<i64>, bytes: &[u8]) {
        self.with_inode(path, |i| {
            let start = match offset {
                None => i.data.len(),
                Some(o) if o < 0 => i.data.len() - o.unsigned_abs() as usize,
                Some(o) => o as usize,
            };
            let end = start + bytes.len();
            if i.data.len() < end {
                i.data.resize(end, 0);
            }
            i.data[start..end].copy_from_slice(bytes);
        });
    }

    pub fn tamper_create(&self, path: &Path, bytes: &[u8]) {
        let mut st = self.st();
        st.inodes.push(Inode {
            durable: bytes.to_vec(),
            data: bytes.to_vec(),
        });
        let ino = st.inodes.len() - 1;
        st.live.insert(path.to_path_buf(), ino);
        st.durable.insert(path.to_path_buf(), ino);
    }

    pub fn tamper_truncate(&self, path: &Path, len: usize) {
        self.with_inode(path, |i| i.data.truncate(len));
    }

    pub fn tamper_remove(&self, path: &Path) {
        let mut st = self.st();
        st.live.remove(path);
        st.durable.remove(path);
    }

    pub fn raw_read(&self, path: &Path) -> Vec<u8> {
        self.with_inode(path, |i| i.data.clone())
    }

    pub fn file_names(&self, dir: &Path) -> Vec<String> {
        self.list_dir_now(dir).into_iter().map(|(n, _)| n).collect()
    }

    fn list_dir_now(&self, dir: &Path) -> Vec<(String, u64)> {
        let st = self.st();
        st.live
            .iter()
            .filter(|(p, _)| p.parent() == Some(dir))
            .map(|(p, ino)| {
                let name = p.file_name().unwrap().to_string_lossy().into_owned();
                (name, st.inodes[*ino].data.len() as u64)
            })
            .collect()
    }
}

/// Open file handle bound to one inode and one process generation.
pub struct SimFile {
    fs: SimFs,
    ino: usize,
    pos: u64,
    writable: bool,
    generation: u64,
}

impl Read for SimFile {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let (ino, pos, generation) = (self.ino, self.pos as usize, self.generation);
        let n = self.fs.op(|st| {
            st.check_gen(generation)?;
            let data = &st.inodes[ino].data;
            let n = data.len().saturating_sub(pos).min(buf.len());
            buf[..n].copy_from_slice(&data[pos..pos + n]);
            Ok(n)
        })?;
        self.pos += n as u64;
        Ok(n)
    }
}

impl Write for SimFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if !self.writable {
            return Err(io::Error::new(ErrorKind::PermissionDenied, "read-only sim handle"));
        }
        let (ino, pos, generation) = (self.ino, self.pos as usize, self.generation);
        let torn = {
            let mut st = self.fs.st();
            match st.roll() {
                Inject::Crash => None,
                Inject::Fail => Some((st.rng.next_u64() % (buf.len() as u64 + 1)) as usize),
                Inject::Proceed => Some(buf.len()),
            }
        };
        let Some(n) = torn else {
            std::panic::panic_any(SimCrash);
        };
        let mut st = self.fs.st();
        st.check_gen(generation)?;
        let data = &mut st.inodes[ino].data;
        if data.len() < pos + n {
            data.resize(pos + n, 0);
        }
        data[pos..pos + n].copy_from_slice(&buf[..n]);
        self.pos += n as u64;
        if n < buf.len() {
            return Err(injected());
        }
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for SimFile {
    fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
        let len = self.fs.st().inodes[self.ino].data.len() as i64;
        let target = match to {
            SeekFrom::Start(p) => p as i64,
            SeekFrom::End(d) => len + d,
            SeekFrom::Current(d) => self.pos as i64 + d,
        };
        if target < 0 {
            return Err(io::Error::new(ErrorKind::InvalidInput, "seek before start"));
        }
        self.pos = target as u64;
        Ok(self.pos)
    }
}

/// Exclusive lock guard; released on drop (or implicitly by a crash).
pub struct SimLock {
    fs: SimFs,
    path: PathBuf,
    generation: u64,
}

impl Drop for SimLock {
    fn drop(&mut self) {
        let mut st = self.fs.st();
        if st.generation == self.generation {
            st.locked.remove(&self.path);
        }
    }
}

impl DurableFs for SimFs {
    type File = SimFile;
    type Lock = SimLock;

    fn create_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.op(|st| {
            st.dirs.extend(dir.ancestors().map(Path::to_path_buf));
            Ok(())
        })
    }

    fn lock_exclusive(&self, path: &Path) -> io::Result<SimLock> {
        let generation = self.op(|st| {
            if !st.locked.insert(path.to_path_buf()) {
                return Err(io::Error::new(
                    ErrorKind::WouldBlock,
                    "journal lock already held (would deadlock)",
                ));
            }
            Ok(st.generation)
        })?;
        Ok(SimLock {
            fs: self.clone(),
            path: path.to_path_buf(),
            generation,
        })
    }

    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<SimFile> {
        let (ino, generation) = self.op(|st| {
            let ino = match (mode, st.live.get(path).copied()) {
                (OpenMode::CreateTruncate, Some(ino)) => {
                    st.inodes[ino].data.clear();
                    ino
                }
                (OpenMode::CreateTruncate, None) => {
                    if !path.parent().is_some_and(|p| st.dirs.contains(p)) {
                        return Err(io::Error::new(ErrorKind::NotFound, "parent dir missing"));
                    }
                    st.inodes.push(Inode::default());
                    let ino = st.inodes.len() - 1;
                    st.live.insert(path.to_path_buf(), ino);
                    ino
                }
                (_, _) => st.ino(path)?,
            };
            Ok((ino, st.generation))
        })?;
        Ok(SimFile {
            fs: self.clone(),
            ino,
            pos: 0,
            writable: mode != OpenMode::Read,
            generation,
        })
    }

    fn file_len(&self, file: &mut SimFile) -> io::Result<u64> {
        let (ino, generation) = (file.ino, file.generation);
        self.op(|st| {
            st.check_gen(generation)?;
            Ok(st.inodes[ino].data.len() as u64)
        })
    }

    fn set_len(&self, file: &mut SimFile, len: u64) -> io::Result<()> {
        let (ino, generation) = (file.ino, file.generation);
        self.op(|st| {
            st.check_gen(generation)?;
            st.inodes[ino].data.resize(len as usize, 0);
            Ok(())
        })
    }

    fn sync_file(&self, file: &mut SimFile) -> io::Result<()> {
        let (ino, generation) = (file.ino, file.generation);
        self.op(|st| {
            st.check_gen(generation)?;
            let i = &mut st.inodes[ino];
            i.durable.clone_from(&i.data);
            Ok(())
        })
    }

    fn read_all(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.op(|st| Ok(st.inodes[st.ino(path)?].data.clone()))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.op(|st| {
            let ino = st.ino(from)?;
            st.live.remove(from);
            st.live.insert(to.to_path_buf(), ino);
            Ok(())
        })
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.op(|st| {
            st.ino(path)?;
            st.live.remove(path);
            Ok(())
        })
    }

    fn remove_dir_all(&self, dir: &Path) -> io::Result<()> {
        self.op(|st| {
            if !st.dirs.contains(dir) {
                return Err(io::Error::new(ErrorKind::NotFound, dir.display().to_string()));
            }
            st.live.retain(|p, _| !p.starts_with(dir));
            st.durable.retain(|p, _| !p.starts_with(dir));
            st.dirs.retain(|p| !p.starts_with(dir));
            Ok(())
        })
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.op(|st| {
            st.durable.retain(|p, _| p.parent() != Some(dir));
            let live: Vec<_> = st
                .live
                .iter()
                .filter(|(p, _)| p.parent() == Some(dir))
                .map(|(p, i)| (p.clone(), *i))
                .collect();
            st.durable.extend(live);
            Ok(())
        })
    }

    fn list_dir(&self, dir: &Path) -> io::Result<Vec<(String, u64)>> {
        self.op(|st| {
            if st.dirs.contains(dir) {
                Ok(())
            } else {
                Err(io::Error::new(ErrorKind::NotFound, dir.display().to_string()))
            }
        })?;
        Ok(self.list_dir_now(dir))
    }

    fn exists(&self, path: &Path) -> bool {
        let st = self.st();
        st.live.contains_key(path) || st.dirs.contains(path)
    }
}
