use std::fmt;
use uuid::Uuid;

macro_rules! define_id {
    ($(#[$meta:meta])* $name:ident, $prefix:literal) => {
        $(#[$meta])*
        #[derive(
            Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash,
        )]
        pub struct $name(String);

        impl $name {
            #[must_use]
            pub fn generate() -> Self {
                Self(format!("{}_{}", $prefix, Uuid::new_v4().simple()))
            }

            #[must_use]
            pub fn from_raw(raw: impl Into<String>) -> Self {
                Self(raw.into())
            }

            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }
    };
}

define_id!(
    /// Unique identifier of a spawned ACP worker agent returned by `spawn_agents` (e.g. `"agt_..."`).
    AgentId,
    "agt"
);
define_id!(
    /// Unique identifier of a dispatched prompt turn returned by `dispatch_prompts` (e.g. `"tsk_..."`).
    TaskId,
    "tsk"
);
define_id!(
    /// Unique identifier of a pending permission request or worker question surfaced in `pending_interrupts` (e.g. `"int_..."`).
    InterruptId,
    "int"
);
define_id!(WorkItemId, "wi");
define_id!(
    /// Logical batch/cohort label used to group parallel fan-out agents so `await_events` can watch them together (e.g. `"sprint-auth"`).
    GroupId,
    "grp"
);

/// Capability for coordinator HTTP requests, stored in the account's private discovery file.
#[derive(Debug, Clone)]
pub struct CoordinatorToken(WorkerToken);

impl CoordinatorToken {
    pub fn from_raw(value: String) -> Self {
        Self(WorkerToken::from_raw(value))
    }
    pub fn generate() -> Self {
        Self(WorkerToken::with_prefix("acpee_coord_"))
    }

    pub fn verify(&self, candidate: &str) -> bool {
        self.0.verify(candidate)
    }

    pub fn expose_secret(&self) -> &str {
        self.0.expose_secret()
    }
}

/// Per-worker capability bearer token used to authenticate `/mcp/worker` loopback calls.
///
/// Redacts its value in `Debug` to prevent accidental credential leakage in logs,
/// and uses constant-time comparison when verifying incoming bearer tokens.
#[derive(Clone)]
pub struct WorkerToken(String);

impl WorkerToken {
    #[must_use]
    pub fn generate() -> Self {
        Self::with_prefix("acpee_wk_")
    }

    fn with_prefix(prefix: &str) -> Self {
        Self(format!(
            "{prefix}{}{}",
            Uuid::new_v4().simple(),
            Uuid::new_v4().simple()
        ))
    }

    #[must_use]
    pub fn from_raw(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    #[must_use]
    pub fn expose_secret(&self) -> &str {
        &self.0
    }

    /// Constant-time byte comparison to prevent timing side-channels on bearer verification.
    #[must_use]
    pub fn verify(&self, candidate: &str) -> bool {
        let expected = self.0.as_bytes();
        let actual = candidate.as_bytes();
        if expected.len() != actual.len() {
            return false;
        }
        let diff = expected
            .iter()
            .zip(actual.iter())
            .fold(0u8, |acc, (lhs, rhs)| acc | (lhs ^ rhs));
        diff == 0
    }
}

impl fmt::Debug for WorkerToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WorkerToken([REDACTED])")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn worker_token_redacts_debug_and_verifies_constant_time() {
        let token = WorkerToken::generate();
        assert_eq!(format!("{token:?}"), "WorkerToken([REDACTED])");
        assert!(token.verify(token.expose_secret()));
        assert!(!token.verify("wrong_token"));
        assert!(!token.verify(&token.expose_secret()[..10]));
    }
}
