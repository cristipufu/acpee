use serde_json::{Value, json};

/// Apply the same public view to the daemon's selected rows and a legacy
/// daemon's full response. Preserve unknown card and top-level fields.
pub(super) fn project(report: &mut Value, all: bool, counts: Option<(usize, usize)>) {
    let Some(agents) = report.get_mut("agents").and_then(Value::as_array_mut) else {
        return;
    };
    let agent_count = counts.map_or(agents.len(), |c| c.0);
    let visible = |a: &Value| a["status"] != "terminated";
    let live = if all {
        agents.iter().filter(|a| visible(a)).count()
    } else {
        agents.retain(visible);
        agents.len()
    };

    let Some(tasks) = report.get_mut("tasks").and_then(Value::as_array_mut) else {
        return;
    };
    let task_count = counts.map_or(tasks.len(), |c| c.1);
    let in_progress =
        |t: &Value| matches!(t["status"].as_str(), Some("working" | "input_required"));
    let active = if all {
        tasks.iter().filter(|t| in_progress(t)).count()
    } else {
        tasks.retain(in_progress);
        for task in tasks.iter_mut().filter_map(Value::as_object_mut) {
            task.remove("outcome");
        }
        tasks.len()
    };

    if report.get("totals").is_none() {
        report["totals"] = json!({
            "agents": {"live": live, "terminated": agent_count - live},
            "tasks": {"active": active, "settled": task_count - active}
        });
    }
}
