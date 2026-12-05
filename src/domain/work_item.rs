use crate::error::DomainError;
use crate::ids::{AgentId, WorkItemId};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkItemState {
    Open,
    Done,
    Cancelled,
}

impl WorkItemState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Done => "done",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::str::FromStr for WorkItemState {
    type Err = DomainError;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw {
            "open" => Ok(Self::Open),
            "done" => Ok(Self::Done),
            "cancelled" => Ok(Self::Cancelled),
            _ => Err(DomainError::InvalidInput(format!(
                "unknown work item state {raw}"
            ))),
        }
    }
}

#[derive(Debug, Default)]
pub struct WorkItemChanges {
    pub title: Option<String>,
    pub description: Option<String>,
    pub depends_on: Option<Vec<WorkItemId>>,
    pub state: Option<WorkItemState>,
    pub resolution: Option<String>,
}

#[derive(Debug)]
pub struct WorkItemSummary {
    pub work_item_id: WorkItemId,
    pub title: String,
    pub state: WorkItemState,
    pub depends_on: Vec<WorkItemId>,
    pub unmet_dependencies: Vec<WorkItemId>,
    pub active_agent_ids: Vec<AgentId>,
    pub merge_in_progress: bool,
}

impl WorkItemSummary {
    fn start_blocker(&self) -> Option<&'static str> {
        if self.state != WorkItemState::Open {
            Some("is closed")
        } else if !self.unmet_dependencies.is_empty() {
            Some("has unfinished dependencies")
        } else if self.merge_in_progress {
            Some("already has a merge in progress")
        } else {
            None
        }
    }

    pub fn check_start(&self) -> Result<(), DomainError> {
        match self.start_blocker() {
            Some(reason) => Err(DomainError::InvalidInput(format!(
                "{} {reason}",
                self.work_item_id
            ))),
            None => Ok(()),
        }
    }

    pub fn ready(&self) -> bool {
        self.active_agent_ids.is_empty() && self.start_blocker().is_none()
    }

    pub fn check_update(&self, changes: &WorkItemChanges) -> Result<(), DomainError> {
        if self.state != WorkItemState::Open {
            return Err(DomainError::InvalidInput(format!(
                "{} is already closed",
                self.work_item_id
            )));
        }
        if (changes.state.is_some_and(|s| s != WorkItemState::Open) || changes.depends_on.is_some())
            && (self.merge_in_progress || !self.active_agent_ids.is_empty())
        {
            return Err(DomainError::InvalidInput(
                "wait for linked work to settle before closing the item or changing dependencies"
                    .into(),
            ));
        }
        Ok(())
    }
}

pub fn validate_title(title: &str) -> Result<(), DomainError> {
    if title.trim().is_empty() {
        return Err(DomainError::InvalidInput(
            "work item title cannot be empty".into(),
        ));
    }
    Ok(())
}
