use super::error::AppError;

/// Durable changes are committed with the operation they describe. Cursors
/// belong to one daemon database and remain valid across process restarts.
pub trait ActivityFeed: Send + Sync {
    fn poll_changes(
        &self,
        cursor: Option<&str>,
        max_age_ms: Option<u64>,
        limit: usize,
    ) -> Result<ChangePage, AppError>;
}
pub struct ChangePage {
    pub changes: Vec<Change>,
    pub cursor: String,
    pub truncated: bool,
    pub has_more: bool,
}
pub struct Change {
    pub id: String,
    pub timestamp: String,
    pub kind: String,
    pub status: String,
    pub work_item_id: Option<String>,
    pub task_id: Option<String>,
    pub agent_id: Option<String>,
    pub interrupt_id: Option<String>,
}
