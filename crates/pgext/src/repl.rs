//! Minimal safe wrapper over `libpq` for PostgreSQL logical replication.
//!
//! All calls in this module MUST execute on the PostgreSQL BGW main thread
//! (or a regular backend during Phase 0 probing). No pointers cross threads.

use std::ffi::{CStr, CString, c_char, c_int};
use std::ptr::NonNull;

#[repr(C)]
struct PGconn {
    _private: [u8; 0],
}

#[repr(C)]
struct PGresult {
    _private: [u8; 0],
}

// libpq ConnStatusType / ExecStatusType constants (stable ABI since PG 7.x).
const CONNECTION_OK: c_int = 0;
const PGRES_COMMAND_OK: c_int = 1;
const PGRES_TUPLES_OK: c_int = 2;

unsafe extern "C" {
    fn PQconnectdb(conninfo: *const c_char) -> *mut PGconn;
    fn PQstatus(conn: *const PGconn) -> c_int;
    fn PQerrorMessage(conn: *const PGconn) -> *const c_char;
    fn PQfinish(conn: *mut PGconn);
    fn PQexec(conn: *mut PGconn, command: *const c_char) -> *mut PGresult;
    fn PQresultStatus(res: *const PGresult) -> c_int;
    fn PQresultErrorMessage(res: *const PGresult) -> *const c_char;
    fn PQntuples(res: *const PGresult) -> c_int;
    fn PQnfields(res: *const PGresult) -> c_int;
    fn PQgetvalue(res: *const PGresult, row_number: c_int, column_number: c_int) -> *const c_char;
    fn PQgetisnull(res: *const PGresult, row_number: c_int, column_number: c_int) -> c_int;
    fn PQclear(res: *mut PGresult);
}

struct PgConn {
    raw: NonNull<PGconn>,
}

impl Drop for PgConn {
    fn drop(&mut self) {
        // SAFETY: `raw` is a live `PGconn` owned exclusively by `self`.
        unsafe { PQfinish(self.raw.as_ptr()) };
    }
}

struct PgRes {
    raw: NonNull<PGresult>,
}

impl Drop for PgRes {
    fn drop(&mut self) {
        // SAFETY: `raw` is a live `PGresult` owned exclusively by `self`.
        unsafe { PQclear(self.raw.as_ptr()) };
    }
}

impl PgConn {
    fn connect(conninfo: &str) -> Result<Self, String> {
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

    fn error_message(&self) -> String {
        // SAFETY: `self.raw` is valid; libpq always returns a valid C string.
        let ptr = unsafe { PQerrorMessage(self.raw.as_ptr()) };
        if ptr.is_null() {
            return String::new();
        }
        unsafe { CStr::from_ptr(ptr) }
            .to_string_lossy()
            .trim()
            .to_string()
    }

    fn exec_tuples(&self, sql: &str) -> Result<PgRes, String> {
        let c_sql =
            CString::new(sql).map_err(|_| "SQL command contains interior NUL byte".to_string())?;
        // SAFETY: `self.raw` and `c_sql` are valid.
        let ptr = unsafe { PQexec(self.raw.as_ptr(), c_sql.as_ptr()) };
        let raw = NonNull::new(ptr)
            .ok_or_else(|| format!("PQexec returned NULL: {}", self.error_message()))?;
        let res = PgRes { raw };
        // SAFETY: `res.raw` is valid.
        let status = unsafe { PQresultStatus(res.raw.as_ptr()) };
        if status != PGRES_TUPLES_OK && status != PGRES_COMMAND_OK {
            let err = unsafe {
                let p = PQresultErrorMessage(res.raw.as_ptr());
                if p.is_null() {
                    self.error_message()
                } else {
                    CStr::from_ptr(p).to_string_lossy().trim().to_string()
                }
            };
            return Err(format!("PQexec failed (status={status}): {err}"));
        }
        Ok(res)
    }
}

impl PgRes {
    fn ntuples(&self) -> i32 {
        // SAFETY: `self.raw` is valid.
        unsafe { PQntuples(self.raw.as_ptr()) }
    }

    fn nfields(&self) -> i32 {
        // SAFETY: `self.raw` is valid.
        unsafe { PQnfields(self.raw.as_ptr()) }
    }

    fn get_str(&self, row: i32, col: i32) -> Option<String> {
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

/// Phase 0 verification: opens a `replication=database` connection, runs
/// `IDENTIFY_SYSTEM`, and creates a temporary `pgoutput` logical slot with
/// `SNAPSHOT 'export'` to verify consistent-point LSN + exported snapshot
/// acquisition on PostgreSQL 18.
pub fn probe_logical_slot(conninfo: &str, slot_name: &str) -> Result<String, String> {
    if slot_name.is_empty()
        || !slot_name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(
            "slot_name must be non-empty lowercase ASCII alphanumeric / underscore".to_string(),
        );
    }

    let conn = PgConn::connect(conninfo)?;

    let ident = conn.exec_tuples("IDENTIFY_SYSTEM")?;
    let sysid = ident.get_str(0, 0).unwrap_or_default();
    let timeline = ident.get_str(0, 1).unwrap_or_default();
    let xlogpos = ident.get_str(0, 2).unwrap_or_default();

    let create_cmd = format!(
        "CREATE_REPLICATION_SLOT {slot_name} TEMPORARY LOGICAL pgoutput (SNAPSHOT 'export')"
    );
    let slot = conn.exec_tuples(&create_cmd)?;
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
