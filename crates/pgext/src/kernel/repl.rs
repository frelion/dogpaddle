//! Safe `libpq` adapter implementing `WalClient`, `WalClientFactory`,
//! `SlotAdmin`, and `SnapshotScanner` ports from `dogpaddle-core`.

use std::ffi::{CStr, CString, c_char, c_int, c_void};
use std::ptr::NonNull;
use std::time::{SystemTime, UNIX_EPOCH};

use dogpaddle_core::plan::{LogicalPlan, SourceMutation};
use dogpaddle_core::ports::{
    SlotAdmin, SlotSnapshot, SnapshotScanner, WalClient, WalClientFactory, WalEvent,
};
use dogpaddle_core::protocol::Lsn;
use dogpaddle_core::types::{Row, Value};

use super::latch::wait_latch_or_socket;
use crate::kernel::{quote_ident, quote_qualified};

#[repr(C)]
struct PGconn {
    _private: [u8; 0],
}

#[repr(C)]
struct PGresult {
    _private: [u8; 0],
}

const CONNECTION_OK: c_int = 0;
const PGRES_COMMAND_OK: c_int = 1;
const PGRES_TUPLES_OK: c_int = 2;
const PGRES_COPY_BOTH: c_int = 8;
const PG_EPOCH_OFFSET_US: i64 = 946_684_800_000_000;

unsafe extern "C" {
    fn PQconnectdb(conninfo: *const c_char) -> *mut PGconn;
    fn PQstatus(conn: *const PGconn) -> c_int;
    fn PQerrorMessage(conn: *const PGconn) -> *const c_char;
    fn PQfinish(conn: *mut PGconn);
    fn PQsocket(conn: *const PGconn) -> c_int;
    fn PQsendQuery(conn: *mut PGconn, command: *const c_char) -> c_int;
    fn PQisBusy(conn: *mut PGconn) -> c_int;
    fn PQgetResult(conn: *mut PGconn) -> *mut PGresult;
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

/// Owned `libpq` connection handle (BGW main thread only).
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

impl PgConn {
    pub(super) fn connect(conninfo: &str) -> Result<Self, String> {
        let c_info =
            CString::new(conninfo).map_err(|_| "conninfo contains interior NUL byte".to_string())?;
        // SAFETY: `c_info` is a valid NUL-terminated string.
        let ptr = unsafe { PQconnectdb(c_info.as_ptr()) };
        let raw = NonNull::new(ptr).ok_or_else(|| "PQconnectdb returned NULL (OOM)".to_string())?;
        let conn = Self { raw };
        // SAFETY: `conn.raw` is valid.
        if unsafe { PQstatus(conn.raw.as_ptr()) } != CONNECTION_OK {
            return Err(format!("libpq connect failed: {}", conn.error_message()));
        }
        Ok(conn)
    }

    pub fn socket_fd(&self) -> c_int {
        // SAFETY: `self.raw` is valid.
        unsafe { PQsocket(self.raw.as_ptr()) }
    }

    fn error_message(&self) -> String {
        // SAFETY: `self.raw` is valid.
        let ptr = unsafe { PQerrorMessage(self.raw.as_ptr()) };
        if ptr.is_null() {
            return String::new();
        }
        // SAFETY: `libpq` guarantees `PQerrorMessage` returns a NUL-terminated string.
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .trim()
            .to_string()
    }

    fn exec_raw(&self, sql: &str) -> Result<(c_int, PgRes), String> {
        let c_sql =
            CString::new(sql).map_err(|_| "SQL command contains interior NUL byte".to_string())?;
        let sock = self.socket_fd();
        // SAFETY: `self.raw` and `c_sql` are valid. Using async send + latch wait
        // keeps the BGW responsive to `ProcSignalBarrier` (`DROP DATABASE`) and `SIGTERM`.
        if unsafe { PQsendQuery(self.raw.as_ptr(), c_sql.as_ptr()) } == 0 {
            return Err(format!("PQsendQuery failed: {}", self.error_message()));
        }
        // SAFETY: `self.raw` is valid.
        while unsafe { PQflush(self.raw.as_ptr()) } == 1 {
            if !wait_latch_or_socket(sock, 50) {
                return Err("libpq query interrupted by shutdown signal".to_string());
            }
        }
        // SAFETY: `self.raw` is valid.
        while unsafe { PQisBusy(self.raw.as_ptr()) } != 0 {
            if !wait_latch_or_socket(sock, 100) {
                return Err("libpq query interrupted by shutdown signal".to_string());
            }
            // SAFETY: `self.raw` is valid.
            if unsafe { PQconsumeInput(self.raw.as_ptr()) } == 0 {
                return Err(format!("PQconsumeInput failed: {}", self.error_message()));
            }
        }
        // SAFETY: `self.raw` is valid.
        let ptr = unsafe { PQgetResult(self.raw.as_ptr()) };
        let raw = NonNull::new(ptr)
            .ok_or_else(|| format!("PQgetResult returned NULL: {}", self.error_message()))?;
        let res = PgRes { raw };
        // SAFETY: `res.raw` is valid.
        let status = unsafe { PQresultStatus(res.raw.as_ptr()) };
        if status != PGRES_COPY_BOTH {
            // SAFETY: drain trailing NULL result marker so connection is ready for next command.
            while let Some(extra) = NonNull::new(unsafe { PQgetResult(self.raw.as_ptr()) }) {
                unsafe { PQclear(extra.as_ptr()) };
            }
        }
        Ok((status, res))
    }

    fn result_error(&self, res: &PgRes) -> String {
        // SAFETY: `res.raw` is valid.
        let ptr = unsafe { PQresultErrorMessage(res.raw.as_ptr()) };
        if ptr.is_null() {
            self.error_message()
        } else {
            // SAFETY: `libpq` returns a NUL-terminated string for `res`.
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

    pub fn drop_slot_if_exists_impl(&self, slot_name: &str) -> Result<(), String> {
        validate_ident_simple(slot_name, "slot_name")?;
        let (status, res) = self.exec_raw(&format!("DROP_REPLICATION_SLOT {slot_name} WAIT"))?;
        if status == PGRES_COMMAND_OK || status == PGRES_TUPLES_OK {
            return Ok(());
        }
        let err = self.result_error(&res);
        if err.contains("does not exist") {
            return Ok(());
        }
        Err(format!("DROP_REPLICATION_SLOT {slot_name} failed: {err}"))
    }
}

impl WalClient for PgConn {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String> {
        self.drop_slot_if_exists_impl(slot_name)
    }

    fn create_slot_export_snapshot(&self, slot_name: &str) -> Result<SlotSnapshot, String> {
        validate_ident_simple(slot_name, "slot_name")?;
        let cmd =
            format!("CREATE_REPLICATION_SLOT {slot_name} LOGICAL pgoutput (SNAPSHOT 'export')");
        let res = self.exec_ok(&cmd)?;
        let returned_slot = res.get_str(0, 0).unwrap_or_default();
        let consistent_point_str = res.get_str(0, 1).unwrap_or_default();
        let snapshot_name = res.get_str(0, 2).unwrap_or_default();
        if consistent_point_str.is_empty() || snapshot_name.is_empty() {
            return Err(format!(
                "CREATE_REPLICATION_SLOT returned empty consistent_point='{consistent_point_str}' or snapshot='{snapshot_name}'"
            ));
        }
        Ok(SlotSnapshot {
            slot_name: returned_slot,
            consistent_point: Lsn::parse(&consistent_point_str)?,
            snapshot_name,
        })
    }

    fn start_replication(
        &self,
        slot_name: &str,
        start_lsn: Lsn,
        publication_name: &str,
    ) -> Result<(), String> {
        validate_ident_simple(slot_name, "slot_name")?;
        validate_ident_simple(publication_name, "publication_name")?;
        let cmd = format!(
            "START_REPLICATION SLOT {slot_name} LOGICAL {start_lsn} (proto_version '1', publication_names '{publication_name}', messages 'true')"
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

    fn poll_event(&self) -> Result<Option<WalEvent>, String> {
        let mut buf: *mut c_char = std::ptr::null_mut();
        // Drain already-buffered COPY messages first to avoid O(N^2) memmove inside
        // libpq's `pqReadData()` on huge transactions (e.g. 500k rows).
        // SAFETY: `self.raw` is valid and in COPY_BOTH mode.
        let mut n = unsafe { PQgetCopyData(self.raw.as_ptr(), &mut buf, 1) };
        if n == 0 {
            // SAFETY: `self.raw` is valid.
            if unsafe { PQconsumeInput(self.raw.as_ptr()) } == 0 {
                return Err(format!("PQconsumeInput failed: {}", self.error_message()));
            }
            // SAFETY: `self.raw` is valid and in COPY_BOTH mode.
            n = unsafe { PQgetCopyData(self.raw.as_ptr(), &mut buf, 1) };
        }
        let _guard = PqMemGuard(buf.cast::<c_void>());
        if n == 0 {
            return Ok(None);
        }
        if n == -1 {
            return Ok(Some(WalEvent::CopyEnded));
        }
        if n < -1 {
            return Err(format!("PQgetCopyData failed: {}", self.error_message()));
        }
        // SAFETY: `n > 0` guarantees `buf` points to `n` readable bytes.
        let bytes = unsafe { std::slice::from_raw_parts(buf.cast::<u8>(), n as usize) };
        match bytes.first().copied() {
            Some(b'w') if bytes.len() >= 25 => Ok(Some(WalEvent::XLogData(bytes[25..].to_vec()))),
            Some(b'k') if bytes.len() >= 18 => Ok(Some(WalEvent::Keepalive {
                wal_end: Lsn(u64::from_be_bytes(bytes[1..9].try_into().unwrap())),
                reply_requested: bytes[17] != 0,
            })),
            Some(other) => Err(format!(
                "unexpected or truncated COPY_BOTH message (tag=0x{other:02x}, len={})",
                bytes.len()
            )),
            None => Err("received empty COPY_BOTH message".to_string()),
        }
    }

    fn send_standby_status(&self, flushed_lsn: Lsn, request_reply: bool) -> Result<(), String> {
        let mut msg = [0u8; 34];
        msg[0] = b'r';
        let lsn_be = flushed_lsn.as_u64().to_be_bytes();
        msg[1..9].copy_from_slice(&lsn_be);
        msg[9..17].copy_from_slice(&lsn_be);
        msg[17..25].copy_from_slice(&lsn_be);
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
            match unsafe { PQflush(self.raw.as_ptr()) } {
                0 => return Ok(()),
                1 => std::thread::yield_now(),
                _ => return Err(format!("PQflush failed: {}", self.error_message())),
            }
        }
    }

    fn wait_readable_or_shutdown(&self, timeout_ms: i64) -> bool {
        wait_latch_or_socket(self.socket_fd(), timeout_ms)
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
                None
            } else {
                Some(CStr::from_ptr(ptr).to_string_lossy().into_owned())
            }
        }
    }
}

/// Factory opening `libpq` logical replication connections.
pub struct LibpqWalFactory {
    pub repl_conninfo: String,
}

impl WalClientFactory for LibpqWalFactory {
    type Client = PgConn;

    fn connect(&self) -> Result<Self::Client, String> {
        super::session::SessionContract::connect_repl(&self.repl_conninfo)
    }
}

impl SlotAdmin for LibpqWalFactory {
    fn drop_slot_if_exists(&self, slot_name: &str) -> Result<(), String> {
        let conn = super::session::SessionContract::connect_repl(&self.repl_conninfo)?;
        conn.drop_slot_if_exists_impl(slot_name)
    }
}

/// Read-only `libpq` snapshot scanner aligned to a replication slot's exported snapshot.
pub struct LibpqSnapshotScanner {
    pub sql_conninfo: String,
}

fn decode_snapshot_row(
    src: &dogpaddle_core::plan::SourceTableSpec,
    res: &PgRes,
    row_idx: i32,
) -> Result<SourceMutation, String> {
    let mut vals = Vec::with_capacity(src.columns.len());
    for (col_idx, col) in src.columns.iter().enumerate() {
        let val = match res.get_str(row_idx, col_idx as i32) {
            Some(s) => col.pg_type.parse_text(&s).map_err(|e| e.to_string())?,
            None => Value::Null,
        };
        vals.push(val);
    }
    let row = Row::new(vals);
    let Some(pk_indices) = &src.pk_col_indices else {
        return Ok(SourceMutation::BagDelta { row, weight: 1 });
    };
    let mut pk_vals = Vec::with_capacity(pk_indices.len());
    for &pi in pk_indices {
        let v = row.get(pi).clone();
        if v.is_null() {
            return Err(format!(
                "PK column '{}' on {}.{} unexpectedly NULL",
                src.columns[pi].name, src.schema, src.table
            ));
        }
        pk_vals.push(v);
    }
    Ok(SourceMutation::MapInsert {
        pk: Row::new(pk_vals),
        row,
    })
}

impl SnapshotScanner for LibpqSnapshotScanner {
    fn scan_snapshot_chunks(
        &self,
        snapshot_name: &str,
        plan: &LogicalPlan,
        chunk_size: usize,
        on_chunk: &mut dyn FnMut(Vec<(usize, SourceMutation)>) -> Result<(), String>,
    ) -> Result<(), String> {
        if snapshot_name.is_empty()
            || !snapshot_name
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b'-')
        {
            return Err(format!("invalid exported snapshot name '{snapshot_name}'"));
        }
        let fetch_rows = chunk_size.max(1);

        let conn = super::session::SessionContract::connect_sql(&self.sql_conninfo)?;
        conn.exec_ok("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
        conn.exec_ok(&format!("SET TRANSACTION SNAPSHOT '{snapshot_name}'"))?;

        for src in &plan.sources {
            let tbl_q = quote_qualified(&src.schema, &src.table);
            let select_cols: Vec<String> = src
                .columns
                .iter()
                .map(|c| format!("{}::text", quote_ident(&c.name)))
                .collect();
            let declare_sql = format!(
                "DECLARE dp_snap CURSOR FOR SELECT {} FROM {tbl_q}",
                select_cols.join(", ")
            );
            conn.exec_ok(&declare_sql)?;

            let fetch_sql = format!("FETCH {fetch_rows} FROM dp_snap");
            loop {
                let res = conn.exec_ok(&fetch_sql)?;
                let n = res.ntuples();
                if n == 0 {
                    break;
                }
                let mut mutations = Vec::with_capacity(n as usize);
                for row_idx in 0..n {
                    mutations.push((src.source_id, decode_snapshot_row(src, &res, row_idx)?));
                }
                on_chunk(mutations)?;
            }

            conn.exec_ok("CLOSE dp_snap")?;
        }

        conn.exec_ok("COMMIT")?;
        Ok(())
    }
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
