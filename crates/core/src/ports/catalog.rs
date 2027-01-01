//! Catalog models and repository ports (eliminating stringly-typed statuses).

use uuid::Uuid;

use crate::plan::LogicalPlan;
use crate::types::Lsn;

/// Explicit lifecycle state of a DogPaddle streaming table.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ViewStatus {
    Initializing,
    Active,
    Resyncing,
    RefreshRequested,
    Paused,
    Invalid,
    Error,
    Dropping,
}

impl ViewStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Initializing => "initializing",
            Self::Active => "active",
            Self::Resyncing => "resyncing",
            Self::RefreshRequested => "refresh_requested",
            Self::Paused => "paused",
            Self::Invalid => "invalid",
            Self::Error => "error",
            Self::Dropping => "dropping",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw {
            "initializing" => Ok(Self::Initializing),
            "active" => Ok(Self::Active),
            "resyncing" => Ok(Self::Resyncing),
            "refresh_requested" => Ok(Self::RefreshRequested),
            "paused" => Ok(Self::Paused),
            "invalid" => Ok(Self::Invalid),
            "error" => Ok(Self::Error),
            "dropping" => Ok(Self::Dropping),
            other => Err(format!("unknown streaming table status '{other}'")),
        }
    }

    pub const fn is_runnable(self) -> bool {
        matches!(self, Self::Initializing | Self::Active | Self::Resyncing)
    }
}

/// Full streaming table catalog record loaded by a View Worker.
#[derive(Debug, Clone)]
pub struct ViewRecord {
    pub view_id: i64,
    pub view_name: String,
    pub target_schema: String,
    pub target_table: String,
    pub plan: LogicalPlan,
    pub status: ViewStatus,
    pub applied_lsn: Option<Lsn>,
    pub checkpoint_lsn: Option<Lsn>,
    pub checkpoint_uuid: Option<Uuid>,
}

/// Lightweight scheduling entry scanned by the Supervisor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewScheduleEntry {
    pub view_id: i64,
    pub view_name: String,
    pub status: ViewStatus,
    pub target_schema: String,
    pub target_table: String,
    pub checkpoint_lsn: Option<Lsn>,
    pub source_tables: Vec<(String, String)>,
}

/// Catalog operations required by Pool Workers and Bootstrap Workers.
pub trait ViewCatalog {
    fn list_active_views_for_shard(
        &self,
        shard_id: usize,
        pool_size: usize,
    ) -> Result<Vec<ViewRecord>, String>;
    fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String>;
    fn update_checkpoint(
        &self,
        view_id: i64,
        checkpoint_lsn: Lsn,
        checkpoint_uuid: Uuid,
    ) -> Result<(), String>;
    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        last_error: Option<&str>,
    ) -> Result<(), String>;
}

/// Catalog operations required by the Supervisor reconciliation loop.
pub trait SupervisorCatalog {
    fn list_schedule_entries(&self) -> Result<Vec<ViewScheduleEntry>, String>;
    fn clear_checkpoint_for_resync(&self, view_id: i64) -> Result<(), String>;
    fn invalidate_paused_checkpoint(&self, view_id: i64) -> Result<(), String>;
    fn set_view_status(
        &self,
        view_id: i64,
        status: ViewStatus,
        last_error: Option<&str>,
    ) -> Result<(), String>;
    fn query_slot_confirmed_flush(&self, slot_name: &str) -> Result<Option<Lsn>, String>;
    fn query_slot_lag_bytes(&self, slot_name: &str) -> Result<Option<i64>, String>;
    fn finalize_drop_view_sql(&self, entry: &ViewScheduleEntry) -> Result<(), String>;
}
