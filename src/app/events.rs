use super::commands::WakeCondition;
use crate::domain::ids::AgentId;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::watch;

const ACTIVITY_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Default, Clone, Copy)]
struct AgentSequence {
    transition: u64,
    settled: u64,
    interrupt: u64,
    activity: u64,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EventKind {
    Activity,
    Transition,
    Settled,
    Interrupt,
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
        ids: impl Iterator<Item = (&'a AgentId, bool)>,
        snapshot_seq: u64,
        baseline: u64,
        wake: WakeCondition,
    ) -> EventCursor {
        if baseline > snapshot_seq || baseline < self.started {
            return EventCursor::Expired;
        }
        let last = self.last_for(ids, wake);
        if last > baseline && last <= snapshot_seq {
            EventCursor::Changed
        } else {
            EventCursor::Current
        }
    }

    pub fn transition(&self, id: &AgentId) {
        self.publish(std::iter::once(id.clone()), EventKind::Transition);
    }

    pub fn settled(&self, id: &AgentId) {
        self.publish(std::iter::once(id.clone()), EventKind::Settled);
    }
    pub fn interrupt(&self, id: &AgentId) {
        self.publish(std::iter::once(id.clone()), EventKind::Interrupt);
    }
    // Snapshot readers and writers hold the registry lifecycle lock. A coalesced
    // activity event may advance the clock before publication, but no snapshot
    // can observe an intervening sequence until the durable write is complete.
    pub fn next_sequence(&self) -> u64 {
        *self.activity.borrow() + 1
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
                clock.publish(batch, EventKind::Activity);
            });
        }
    }

    fn publish(&self, ids: impl IntoIterator<Item = AgentId>, kind: EventKind) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.seq += 1;
        let seq = state.seq;
        for id in ids {
            let last = state.agents.entry(id).or_default();
            last.activity = seq;
            if kind != EventKind::Activity {
                last.transition = seq;
            }
            match kind {
                EventKind::Interrupt => last.interrupt = seq,
                EventKind::Settled => last.settled = seq,
                _ => {}
            }
        }
        self.activity.send_replace(seq);
        if kind != EventKind::Activity {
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

    fn last_for<'a>(
        &self,
        ids: impl Iterator<Item = (&'a AgentId, bool)>,
        wake: WakeCondition,
    ) -> u64 {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        ids.filter_map(|(id, pending)| state.agents.get(id).map(|s| (s, pending)))
            .map(|(s, pending)| match wake {
                WakeCondition::InterruptOrAnyDone if pending => s.interrupt.max(s.settled),
                WakeCondition::InterruptOrAnyDone => s.settled,
                WakeCondition::AnyActivity => s.activity,
                _ => s.transition,
            })
            .max()
            .unwrap_or(0)
    }
}
