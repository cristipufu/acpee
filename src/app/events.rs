use crate::domain::ids::AgentId;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

const ACTIVITY_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Default, Clone, Copy)]
struct AgentSequence {
    transition: u64,
    activity: u64,
}

struct EventHistory {
    seq: u64,
    agents: HashMap<AgentId, AgentSequence>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EventCursor {
    Expired,
    Changed,
    Current,
}

pub struct EventClock {
    started: u64,
    state: Mutex<EventHistory>,
    transitions: watch::Sender<u64>,
    activity: watch::Sender<u64>,
    dirty: Mutex<HashSet<AgentId>>,
}

impl EventClock {
    pub fn new() -> Arc<Self> {
        let start = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as u64;
        Arc::new(Self {
            started: start,
            state: Mutex::new(EventHistory {
                seq: start,
                agents: HashMap::new(),
            }),
            transitions: watch::channel(start).0,
            activity: watch::channel(start).0,
            dirty: Mutex::default(),
        })
    }

    pub(super) fn cursor_for<'a>(
        &self,
        ids: impl Iterator<Item = &'a AgentId>,
        snapshot_seq: u64,
        baseline: u64,
        activity: bool,
    ) -> EventCursor {
        if baseline > snapshot_seq || baseline < self.started {
            return EventCursor::Expired;
        }
        let last = self.last_for(ids, activity);
        if last > baseline && last <= snapshot_seq {
            EventCursor::Changed
        } else {
            EventCursor::Current
        }
    }

    pub fn transition(&self, id: &AgentId) {
        self.publish(std::iter::once(id.clone()), true);
    }

    pub fn activity(self: &Arc<Self>, id: &AgentId) {
        let mut dirty = self.dirty.lock().unwrap_or_else(|e| e.into_inner());
        let schedule = dirty.is_empty();
        dirty.insert(id.clone());
        if schedule {
            let clock = Arc::clone(self);
            tokio::spawn(async move {
                tokio::time::sleep(ACTIVITY_INTERVAL).await;
                let batch =
                    std::mem::take(&mut *clock.dirty.lock().unwrap_or_else(|e| e.into_inner()));
                clock.publish(batch, false);
            });
        }
    }

    fn publish(&self, ids: impl IntoIterator<Item = AgentId>, transition: bool) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.seq += 1;
        let seq = state.seq;
        for id in ids {
            let last = state.agents.entry(id).or_default();
            last.activity = seq;
            if transition {
                last.transition = seq;
            }
        }
        self.activity.send_replace(seq);
        if transition {
            self.transitions.send_replace(seq);
        }
    }

    pub fn subscribe(&self, activity: bool) -> watch::Receiver<u64> {
        if activity {
            self.activity.subscribe()
        } else {
            self.transitions.subscribe()
        }
    }

    fn last_for<'a>(&self, ids: impl Iterator<Item = &'a AgentId>, activity: bool) -> u64 {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        ids.filter_map(|id| state.agents.get(id))
            .map(|s| if activity { s.activity } else { s.transition })
            .max()
            .unwrap_or(0)
    }
}
