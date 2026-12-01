use crate::domain::error::DomainError;
use crate::domain::ids::{AgentId, InterruptId};
use crate::domain::interrupt::InterruptResolution;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::oneshot;

struct PendingEntry {
    agent_id: AgentId,
    sender: oneshot::Sender<InterruptResolution>,
}

pub struct InterruptReactor {
    pending: Arc<Mutex<HashMap<InterruptId, PendingEntry>>>,
}

impl Default for InterruptReactor {
    fn default() -> Self {
        Self::new()
    }
}

impl InterruptReactor {
    #[must_use]
    pub fn new() -> Self {
        Self {
            pending: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Registers a pending interrupt waiter and returns an RAII ticket that automatically
    /// removes the map entry if the awaiting future is cancelled or dropped.
    pub fn register_waiter(
        &self,
        interrupt_id: InterruptId,
        agent_id: AgentId,
    ) -> PendingInterruptTicket {
        let (tx, rx) = oneshot::channel();
        lock_unpoisoned(&self.pending).insert(
            interrupt_id.clone(),
            PendingEntry {
                agent_id,
                sender: tx,
            },
        );
        PendingInterruptTicket {
            interrupt_id,
            pending: Arc::clone(&self.pending),
            receiver: Some(rx),
        }
    }

    pub fn resolve(
        &self,
        interrupt_id: &InterruptId,
        resolution: InterruptResolution,
    ) -> Result<(), DomainError> {
        let entry = lock_unpoisoned(&self.pending)
            .remove(interrupt_id)
            .ok_or_else(|| DomainError::InterruptAlreadySettled(interrupt_id.clone()))?;
        let _ = entry.sender.send(resolution);
        Ok(())
    }

    /// Cancels and removes all pending interrupts belonging to `agent_id`.
    pub fn cancel_all_for_agent(&self, agent_id: &AgentId) -> Vec<InterruptId> {
        let mut cancelled_ids = Vec::new();
        {
            let mut guard = lock_unpoisoned(&self.pending);
            let matching: Vec<InterruptId> = guard
                .iter()
                .filter(|(_, entry)| &entry.agent_id == agent_id)
                .map(|(id, _)| id.clone())
                .collect();
            for id in matching {
                if guard.remove(&id).is_some() {
                    cancelled_ids.push(id);
                }
            }
        }
        cancelled_ids
    }

    #[must_use]
    pub fn pending_count(&self) -> usize {
        lock_unpoisoned(&self.pending).len()
    }
}

pub struct PendingInterruptTicket {
    interrupt_id: InterruptId,
    pending: Arc<Mutex<HashMap<InterruptId, PendingEntry>>>,
    receiver: Option<oneshot::Receiver<InterruptResolution>>,
}

impl PendingInterruptTicket {
    pub async fn wait(mut self) -> Option<InterruptResolution> {
        self.receive().await
    }

    pub(super) async fn receive(&mut self) -> Option<InterruptResolution> {
        self.receiver.take()?.await.ok()
    }
}

impl Drop for PendingInterruptTicket {
    fn drop(&mut self) {
        lock_unpoisoned(&self.pending).remove(&self.interrupt_id);
    }
}

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    match m.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropping_waiter_ticket_leaves_zero_leaked_entries() {
        let reactor = InterruptReactor::new();
        let int_id = InterruptId::generate();
        let agent_id = AgentId::generate();

        {
            let _ticket = reactor.register_waiter(int_id.clone(), agent_id);
            assert_eq!(reactor.pending_count(), 1);
        }
        // Ticket dropped without resolution -> map entry cleaned up automatically!
        assert_eq!(reactor.pending_count(), 0);
    }
}
