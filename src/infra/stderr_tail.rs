use crate::domain::agent::{TranscriptEntry, TranscriptKind};
use crate::domain::ids::AgentId;
use crate::ports::error::AppError;
use crate::ports::runtime::RuntimeEventSink;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use tokio::process::ChildStderr;
use tokio::task::JoinHandle;

const TAIL_BYTES: usize = 8192;

pub struct StderrTail {
    bytes: Arc<Mutex<VecDeque<u8>>>,
    reader: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl StderrTail {
    pub fn capture(mut stderr: ChildStderr, id: AgentId, sink: Arc<dyn RuntimeEventSink>) -> Self {
        let bytes = Arc::new(Mutex::new(VecDeque::with_capacity(TAIL_BYTES)));
        let destination = Arc::clone(&bytes);
        let reader = tokio::spawn(async move {
            let mut chunk = [0; 2048];
            while let Ok(size) = stderr.read(&mut chunk).await {
                if size == 0 {
                    break;
                }
                {
                    let mut tail = destination.lock().unwrap_or_else(|e| e.into_inner());
                    let discard = (tail.len() + size).saturating_sub(TAIL_BYTES);
                    tail.drain(..discard);
                    tail.extend(&chunk[..size]);
                }
                sink.on_transcript_entry(
                    &id,
                    TranscriptEntry {
                        kind: TranscriptKind::Stderr,
                        text: String::from_utf8_lossy(&chunk[..size]).into_owned(),
                        timestamp_epoch_ms: super::acp_runtime::now_epoch_ms(),
                    },
                );
            }
        });
        Self {
            bytes,
            reader: tokio::sync::Mutex::new(Some(reader)),
        }
    }

    pub fn text(&self) -> String {
        let mut bytes = self.bytes.lock().unwrap_or_else(|e| e.into_inner());
        String::from_utf8_lossy(bytes.make_contiguous()).into_owned()
    }

    pub fn attach(&self, error: AppError) -> AppError {
        let tail = self.text();
        if tail.is_empty() {
            error
        } else {
            AppError::Runtime(format!("{error}\nworker stderr:\n{tail}"))
        }
    }

    pub async fn finish(&self) {
        let mut reader = self.reader.lock().await;
        if let Some(task) = reader.as_mut() {
            if tokio::time::timeout(std::time::Duration::from_secs(1), &mut *task)
                .await
                .is_err()
            {
                task.abort();
            }
            reader.take();
        }
    }
}

impl Drop for StderrTail {
    fn drop(&mut self) {
        if let Some(reader) = self.reader.get_mut().take() {
            reader.abort();
        }
    }
}
