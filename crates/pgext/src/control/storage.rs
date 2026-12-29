//! Local filesystem adapter implementing [`dogpaddle_core::ports::StateStore`].

use std::path::PathBuf;

use dogpaddle_core::ports::StateStore;

use crate::kernel::config::configured_storage_dir;

/// Stores each view's DBSP spill files and checkpoints under `<base>/view_<id>`.
#[derive(Debug, Clone)]
pub struct FsStateStore {
    base_dir: PathBuf,
}

impl FsStateStore {
    pub fn from_config(data_directory: &str) -> Self {
        let base_dir = configured_storage_dir()
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(data_directory).join("dogpaddle_state"));
        Self { base_dir }
    }

    pub fn journal_dir(&self) -> PathBuf {
        self.base_dir.join("journal")
    }
}

pub fn journal_dir_for(data_directory: &str) -> PathBuf {
    FsStateStore::from_config(data_directory).journal_dir()
}

impl StateStore for FsStateStore {
    fn view_dir(&self, view_id: i64) -> PathBuf {
        self.base_dir.join(format!("view_{view_id}"))
    }

    fn dir_exists(&self, view_id: i64) -> bool {
        self.view_dir(view_id).is_dir()
    }

    fn prepare_clean_dir(&self, view_id: i64) -> Result<PathBuf, String> {
        let dir = self.view_dir(view_id);
        self.remove_dir(view_id);
        std::fs::create_dir_all(&dir).map_err(|e| {
            format!(
                "failed to create DBSP storage directory '{}': {e}",
                dir.display()
            )
        })?;
        Ok(dir)
    }

    fn remove_dir(&self, view_id: i64) {
        let dir = self.view_dir(view_id);
        match std::fs::remove_dir_all(&dir) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => pgrx::warning!(
                "dogpaddle: failed to remove storage directory '{}': {e}",
                dir.display()
            ),
        }
    }
}
