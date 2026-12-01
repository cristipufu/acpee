use super::views::{ActivityPreview, PREVIEW_CHARS};
use crate::domain::agent::{TranscriptEntry, TranscriptKind};
pub(super) const MAX_TRANSCRIPT_ITEMS: usize = 512;
pub(super) const MAX_TRANSCRIPT_BYTES: usize = 256 * 1024;

#[derive(Default)]
pub(super) struct WorkerActivity {
    preview: ActivityPreview,
    thought_ended: bool,
    message_ended: bool,
    active_tools: Vec<(String, String)>,
}
impl WorkerActivity {
    pub(super) fn preview(&self) -> &ActivityPreview {
        &self.preview
    }

    pub(super) fn finish_turn(&mut self) {
        self.active_tools.clear();
        self.preview.current_tool_title = None;
    }
    pub(super) fn update_tool(&mut self, tool_id: &str, title: Option<&str>, finished: bool) {
        if finished || title.is_some() {
            self.active_tools.retain(|(id, _)| id != tool_id);
        }
        if !finished && let Some(title) = title {
            if self.active_tools.len() >= MAX_TRANSCRIPT_ITEMS {
                self.active_tools.remove(0);
            }
            self.active_tools.push((
                tool_id.to_owned(),
                title.chars().take(PREVIEW_CHARS).collect(),
            ));
        }
        self.preview.current_tool_title = self.active_tools.last().map(|(_, title)| title.clone());
    }
    pub(super) fn update_plan(&mut self, plan: &str) {
        self.preview.plan_summary = plan
            .lines()
            .next()
            .map(|line| line.chars().take(PREVIEW_CHARS).collect());
    }
    fn append_line(line: &mut Option<String>, ended: &mut bool, chunk: &str) {
        if chunk.is_empty() {
            return;
        }
        let previous = if *ended {
            ""
        } else {
            line.as_deref().unwrap_or_default()
        };
        *ended = chunk.ends_with(['\n', '\r']);
        let joined = format!("{previous}{chunk}");
        let Some(latest) = joined.lines().rev().find(|line| !line.trim().is_empty()) else {
            return;
        };
        let start = latest
            .char_indices()
            .rev()
            .nth(PREVIEW_CHARS - 1)
            .map_or(0, |(i, _)| i);
        *line = Some(latest[start..].to_string());
    }

    pub(super) fn update(&mut self, entry: &TranscriptEntry) {
        match entry.kind {
            TranscriptKind::Thought => Self::append_line(
                &mut self.preview.last_thought,
                &mut self.thought_ended,
                &entry.text,
            ),
            TranscriptKind::AssistantMessage => Self::append_line(
                &mut self.preview.last_assistant_line,
                &mut self.message_ended,
                &entry.text,
            ),
            _ => {}
        }
    }
}
