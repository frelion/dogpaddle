//! Safe wrapper over `libpq` for PostgreSQL 18 logical replication streaming
//! (`COPY_BOTH`) and read-only exported snapshot scanning.
//!
//! All functions in this module MUST execute on a PostgreSQL backend/BGW main
//! thread. Raw `PGconn` / `PGresult` pointers never cross threads and are
//! protected by RAII `Drop` guards.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr::NonNull;
use std::time::{SystemTime, UNIX_EPOCH};

#[repr(C)]
struct PGconn {
    _private: [u8; 0],
}

#[repr(C)]
struct PGresult {
    _private: [u8; 0],
}

// Stable libpq ConnStatusType / ExecStatusType constants.
const CONNECTION_OK: c_int = 0;
const PGRES_COMMAND_OK: c_int = 1;
const PGRES_TUPLES_OK: c_int = 2;
const PGRES_COPY_BOTH: c_int = 8;

/// Microseconds between Unix epoch (1970-01-01) and PostgreSQL epoch (2000-01-01).
const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;

unsafe extern "C" {
    fn PQconnectdb(conninfo: *const c_char) -> *mut PGconn;
    fn PQstatus(conn: *const PGconn) -> c_int;
    fn PQerrorMessage(conn: *const PGconn) -> *const c_char;
    fn PQfinish(conn: *mut PGconn);
    fn PQsocket(conn: *const PGconn) -> c_int;
    fn PQexec(conn: *mut PGconn, command: *const c_char) -> *mut PGresult;
    fn PQresultStatus(res: *const PGresult) -> c_int;
    fn PQresultErrorMessage(res: *const PGresult) -> *const c_char;
    fn PQntuples(res: *const PGresult) -> c_int;
    fn PQnfields(res: *const PGresult) -> c_int;
    fn PQgetvalue(res: *const PGresult, row_number: c_int, column_number: c_int) -> *const c_char;
    fn PQgetisnull(res: *const PGresult, row_number: c_int, column_number: c_int) -> c_int;
    fn PQclear(res: *mut PGresult);
    fn PQconsumeInput(conn: *mut PGconn) -> c_int;
    fn PQgetCopyData(conn: *mut PGconn, buffer: *mut *mut c_char, async_: c_int) -> c_int;
    fn PQputCopyData(conn: *mut PGconn, buffer: *const c_char, nbytes: c_int) -> c_int;
    fn PQflush(conn: *mut PGconn) -> c_int;
    fn PQfreemem(ptr: *mut c_void);
}

/// Owned `libpq` connection handle.
pub struct PgConn {
    raw: NonNull<PGconn>,
}

impl Drop for PgConn {
    fn drop(&mut self) {
        // SAFETY: `raw` is a live `PGconn` owned exclusively by `self`.
        unsafe { PQfinish(self.raw.as_ptr()) };
    }
}

/// Owned `libpq` query result handle.
pub struct PgRes {
    raw: NonNull<PGresult>,
}

impl Drop for PgRes {
    fn drop(&mut self) {
        // SAFETY: `raw` is a live `PGresult` owned exclusively by `self`.
        unsafe { PQclear(self.raw.as_ptr()) };
    }
}

struct PqMemGuard(*mut c_void);

impl Drop for PqMemGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: pointer returned by `PQgetCopyData`.
            unsafe { PQfreemem(self.0) };
        }
    }
}

/// Result of `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput (SNAPSHOT 'export')`.
#[derive(Debug, Clone)]
pub struct SlotSnapshot {
    pub slot_name: String,
    pub consistent_point: u64,
    pub snapshot_name: String,
}

/// Decoded outer COPY_BOTH replication protocol message.
#[derive(Debug, Clone)]
#[allow(dead_code)]
pub enum CopyMessage {
    XLogData {
        wal_start: u64,
        wal_end: u64,
        send_time_pg_us: i64,
        payload: Vec<u8>,
    },
    Keepalive {
        wal_end: u64,
        send_time_pg_us: i64,
        reply_requested: bool,
    },
    CopyEnded,
}

impl PgConn {
    pub fn connect(conninfo: &str) -> Result<Self, String> {
        let c_info =
            CString::new(conninfo).map_err(|_| "conninfo contains interior NUL byte".to_string())?;
        // SAFETY: `c_info` is a valid NUL-terminated string.
        let ptr = unsafe { PQconnectdb(c_info.as_ptr()) };
        let raw = NonNull::new(ptr).ok_or_else(|| "PQconnectdb returned NULL (OOM)".to_string())?;
        let conn = Self { raw };
        // SAFETY: `conn.raw` is valid.
        let status = unsafe { PQstatus(conn.raw.as_ptr()) };
        if status != CONNECTION_OK {
            return Err(format!("libpq connect failed: {}", conn.error_message()));
        }
        Ok(conn)
    }

    pub fn socket_fd(&self) -> c_int {
        // SAFETY: `self.raw` is valid.
        unsafe { PQsocket(self.raw.as_ptr()) }
    }

    pub fn error_message(&self) -> String {
        // SAFETY: `self.raw` is valid.
        let ptr = unsafe { PQerrorMessage(self.raw.as_ptr()) };
        if ptr.is_null() {
            return String::new();
        }
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .trim()
            .to_string()
    }

    fn exec_raw(&self, sql: &str) -> Result<(c_int, PgRes), String> {
        let c_sql =
            CString::new(sql).map_err(|_| "SQL command contains interior NUL byte".to_string())?;
        // SAFETY: `self.raw` and `c_sql` are valid.
        let ptr = unsafe { PQexec(self.raw.as_ptr(), c_sql.as_ptr()) };
        let raw = NonNull::new(ptr)
            .ok_or_else(|| format!("PQexec returned NULL: {}", self.error_message()))?;
        let res = PgRes { raw };
        // SAFETY: `res.raw` is valid.
        let status = unsafe { PQresultStatus(res.raw.as_ptr()) };
        Ok((status, res))
    }

    fn result_error(&self, res: &PgRes) -> String {
        // SAFETY: `res.raw` is valid.
        let ptr = unsafe { PQresultErrorMessage(res.raw.as_ptr()) };
        if ptr.is_null() {
            self.error_message()
        } else {
            unsafe { CStr::from_ptr(ptr) }
                .to_string_lossy()
                .trim()
                .to_string()
        }
    }

    pub fn exec_ok(&self, sql: &str) -> Result<PgRes, String> {
        let (status, res) = self.exec_raw(sql)?;
        if status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK {
            return Err(format!(
                "PQexec failed (status={status}): {}",
                self.result_error(&res)
            ));
        }
        Ok(res)
    }

    /// Drop a logical replication slot if it exists (ignores "does not exist").
    pub fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String> {
        validate_ident_simple(slot_name, "slot_name")?;
        let cmd = format!("DROP_REPLICATION_SLOT {slot_name} WAIT");
        let (status, res) = self.exec_raw(&cmd)?;
        if status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK {
            return Ok(());
        }
        let err = self.result_error(&res);
        if err.contains("does not exist") {
            return Ok(());
        }
        Err(format!("DROP_REPLICATION_SLOT {slot_name} failed: {err}"))
    }

    /// Create a persistent logical replication slot using `pgoutput` with
    /// `SNAPSHOT 'export'` so another read-only connection can scan source
    /// tables at the exact `consistent_point` LSN.
    pub fn create_slot_export_snapshot(&self, slot_name: &str) -> Result<SlotSnapshot, String> {
        validate_ident_simple(slot_name, "slot_name")?;
        let cmd = format!(
            "CREATE_REPLICATION_SLOT {slot_name} LOGICAL pgoutput (SNAPSHOT 'export')"
        );
        let res = self.exec_ok(&cmd)?;
        let returned_slot = res.get_str(0, 0).unwrap_or_default();
        let consistent_point_str = res.get_str(0, 1).unwrap_or_default();
        let snapshot_name = res.get_str(0, 2).unwrap_or_default();
        if consistent_point_str.is_empty() || snapshot_name.is_empty() {
            return Err(format!(
                "CREATE_REPLICATION_SLOT returned empty consistent_point='{consistent_point_str}' or snapshot='{snapshot_name}'"
            ));
        }
        let consistent_point = parse_lsn(&consistent_point_str)?;
        Ok(SlotSnapshot {
            slot_name: returned_slot,
            consistent_point,
            snapshot_name,
        })
    }

    /// Enter `COPY_BOTH` logical streaming mode starting at `start_lsn`.
    pub fn start_replication(
        &self,
        slot_name: &str,
        start_lsn: u64,
        publication_name: &str,
    ) -> Result<(), String> {
        validate_ident_simple(slot_name, "slot_name")?;
        validate_ident_simple(publication_name, "publication_name")?;
        let lsn_str = format_lsn(start_lsn);
        let cmd = format!(
            "START_REPLICATION SLOT {slot_name} LOGICAL {lsn_str} (proto_version '1', publication_names '{publication_name}', messages 'true')"
        );
        let (status, res) = self.exec_raw(&cmd)?;
        if status != PGRES_COPY_BOTH {
            return Err(format!(
                "START_REPLICATION failed (status={status}): {}",
                self.result_error(&res)
            ));
        }
        Ok(())
    }

    /// Consume available bytes from the socket and poll one non-blocking
    /// `COPY_BOTH` replication message. Returns `Ok(None)` when no complete
    /// message is currently buffered.
    pub fn poll_copy_message(&self) -> Result<Option<CopyMessage>, String> {
        // SAFETY: `self.raw` is valid.
        if unsafe { PQconsumeInput(self.raw.as_ptr()) } == 0 {
            return Err(format!("PQconsumeInput failed: {}", self.error_message()));
        }

        let mut buf: *mut c_char = std::ptr::null_mut();
        // SAFETY: `self.raw` is valid and in COPY_BOTH mode.
        let n = unsafe { PQgetCopyData(self.raw.as_ptr(), &mut buf, 1) };
        let _guard = PqMemGuard(buf.cast::<c_void>());

        if n == 0 {
            return Ok(None);
        }
        if n == -1 {
            return Ok(Some(CopyMessage::CopyEnded));
        }
        if n < -1 {
            return Err(format!("PQgetCopyData failed: {}", self.error_message()));
        }

        // SAFETY: `n > 0` guarantees `buf` points to `n` readable bytes.
        let bytes = unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), n as usize) };
        if bytes.is_empty() {
            return Err("received empty COPY_BOTH message".to_string());
        }

        match bytes[0] {
            b'w' => {
                if bytes.len() < 25 {
                    return Err(format!(
                        "truncated XLogData message (len={})",
                        bytes.len()
                    ));
                }
                let wal_start = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
                let wal_end = u64::from_be_bytes(bytes[9..17].try_into().unwrap());
                let send_time_pg_us = i64::from_be_bytes(bytes[17..25].try_into().unwrap());
                let payload = bytes[25..].to_vec();
                Ok(Some(CopyMessage::XLogData {
                    wal_start,
                    wal_end,
                    send_time_pg_us,
                    payload,
                }))
            }
            b'k' => {
                if bytes.len() < 18 {
                    return Err(format!(
                        "truncated Keepalive message (len={})",
                        bytes.len()
                    ));
                }
                let wal_end = u64::from_be_bytes(bytes[1..9].try_into().unwrap());
                let send_time_pg_us = i64::from_be_bytes(bytes[9..17].try_into().unwrap());
                let reply_requested = bytes[17] != 0;
                Ok(Some(CopyMessage::Keepalive {
                    wal_end,
                    send_time_pg_us,
                    reply_requested,
                }))
            }
            other => Err(format!("unexpected COPY_BOTH message tag 0x{other:02x}")),
        }
    }

    /// Send a Standby Status Update (`'r'`) confirming `applied_lsn`.
    /// MUST ONLY be called *after* `applied_lsn` is durably committed in PG.
    pub fn send_standby_status(&self, applied_lsn: u64, request_reply: bool) -> Result<(), String> {
        let mut msg = [0u8; 34];
        msg[0] = b'r';
        let lsn_be = applied_lsn.to_be_bytes();
        msg[1..9].copy_from_slice(&lsn_be); // write_lsn
        msg[9..17].copy_from_slice(&lsn_be); // flush_lsn
        msg[17..25].copy_from_slice(&lsn_be); // apply_lsn
        msg[25..33].copy_from_slice(&current_pg_timestamp_us().to_be_bytes());
        msg[33] = u8::from(request_reply);

        // SAFETY: `self.raw` is valid and `msg` is 34 readable bytes.
        let rc = unsafe {
            PQputCopyData(
                self.raw.as_ptr(),
                msg.as_ptr().cast::<c_char>(),
                msg.len() as c_int,
            )
        };
        if rc != 1 {
            return Err(format!("PQputCopyData failed: {}", self.error_message()));
        }

        loop {
            // SAFETY: `self.raw` is valid.
            let flush = unsafe { PQflush(self.raw.as_ptr()) };
            match flush {
                0 => return Ok(()),
                1 => std::thread::yield_now(),
                _ => return Err(format!("PQflush failed: {}", self.error_message())),
            }
        }
    }
}

impl PgRes {
    pub fn ntuples(&self) -> i32 {
        // SAFETY: `self.raw` is valid.
        unsafe { PQntuples(self.raw.as_ptr()) }
    }

    pub fn nfields(&self) -> i32 {
        // SAFETY: `self.raw` is valid.
        unsafe { PQnfields(self.raw.as_ptr()) }
    }

    pub fn get_str(&self, row: i32, col: i32) -> Option<String> {
        if row < 0 || row >= self.ntuples() || col < 0 || col >= self.nfields() {
            return None;
        }
        // SAFETY: bounds checked above.
        unsafe {
            if PQgetisnull(self.raw.as_ptr(), row, col) != 0 {
                return None;
            }
            let ptr = PQgetvalue(self.raw.as_ptr(), row, col);
            if ptr.is_null() {
                return None;
            }
            Some(CStr::from_ptr(ptr).to_string_lossy().into_owned())
        }
    }
}

/// Parse PostgreSQL `X/Y` LSN text into a 64-bit integer.
pub fn parse_lsn(s: &str) -> Result<u64, String> {
    let (hi_str, lo_str) = s
        .trim()
        .split_once('/')
        .ok_or_else(|| format!("invalid LSN '{s}': missing '/'"))?;
    let hi = u32::from_str_radix(hi_str, 16)
        .map_err(|e| format!("invalid LSN high part '{hi_str}': {e}"))?;
    let lo = u32::from_str_radix(lo_str, 16)
        .map_err(|e| format!("invalid LSN low part '{lo_str}': {e}"))?;
    Ok(((hi as u64) << 32) | (lo as u64))
}

/// Format a 64-bit LSN into PostgreSQL `X/Y` hex format.
pub fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", (lsn >> 32) as u32, lsn as u32)
}

fn current_pg_timestamp_us() -> i64 {
    let unix_us = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_micros() as i64)
        .unwrap_or(0);
    unix_us.saturating_sub(PG_EPOCH_OFFSET_US)
}

fn validate_ident_simple(s: &str, label: &str) -> Result<(), String> {
    if s.is_empty()
        || !s
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(format!(
            "{label} must be non-empty lowercase ASCII alphanumeric / underscore, got '{s}'"
        ));
    }
    Ok(())
}

/// Phase 0 diagnostic: connect via `libpq` (`replication=database`), execute
/// `IDENTIFY_SYSTEM`, and create a temporary `pgoutput` logical slot with
/// `SNAPSHOT 'export'`.
pub fn probe_logical_slot(conninfo: &str, slot_name: &str) -> Result<String, String> {
    validate_ident_simple(slot_name, "slot_name")?;

    let conn = PgConn::connect(conninfo)?;

    let ident = conn.exec_ok("IDENTIFY_SYSTEM")?;
    let sysid = ident.get_str(0, 0).unwrap_or_default();
    let timeline = ident.get_str(0, 1).unwrap_or_default();
    let xlogpos = ident.get_str(0, 2).unwrap_or_default();

    let create_cmd = format!(
        "CREATE_REPLICATION_SLOT {slot_name} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')"
    );
    let slot = conn.exec_ok(&create_cmd)?;
    let returned_slot = slot.get_str(0, 0).unwrap_or_default();
    let consistent_point = slot.get_str(0, 1).unwrap_or_default();
    let snapshot_name = slot.get_str(0, 2).unwrap_or_default();
    let plugin = slot.get_str(0, 3).unwrap_or_default();

    if consistent_point.is_empty() || snapshot_name.is_empty() {
        return Err(format!(
            "expected consistent_point and snapshot_name, got lsn='{consistent_point}', snapshot='{snapshot_name}'"
        ));
    }

    Ok(format!(
        "systemid={sysid} timeline={timeline} xlogpos={xlogpos} slot={returned_slot} consistent_point={consistent_point} snapshot={snapshot_name} plugin={plugin}"
    ))
}
