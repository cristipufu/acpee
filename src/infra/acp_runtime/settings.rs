use crate::ports::error::AppError;
use crate::ports::profiles::{ProfileChoice, ProfileOptions, ProfileSelector};
use agent_client_protocol_schema::v1::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionCategory, SessionConfigSelect,
    SessionConfigSelectOption, SessionConfigSelectOptions,
};

#[derive(Clone, Copy)]
pub(super) enum Setting {
    Model,
    Effort,
}

impl Setting {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Model => "model",
            Self::Effort => "effort",
        }
    }

    pub(super) fn find(self, settings: &[SessionConfigOption]) -> Option<Selector<'_>> {
        let category = match self {
            Self::Model => SessionConfigOptionCategory::Model,
            Self::Effort => SessionConfigOptionCategory::ThoughtLevel,
        };
        let known_ids: &[&str] = match self {
            Self::Model => &["model"],
            Self::Effort => &[
                "effort",
                "thought_level",
                "reasoning_effort",
                "reasoningEffort",
                "reasoning-effort",
            ],
        };
        let mut selectors = settings.iter().filter_map(|option| match &option.kind {
            SessionConfigKind::Select(select) => Some((option, select)),
            _ => None,
        });
        let (option, select) = selectors
            .clone()
            .find(|(option, _)| option.category.as_ref() == Some(&category))
            .or_else(|| selectors.find(|(option, _)| known_ids.contains(&option.id.0.as_ref())))?;
        Some(Selector {
            id: &option.id.0,
            select,
        })
    }
}

pub(super) struct Selector<'a> {
    pub id: &'a str,
    pub select: &'a SessionConfigSelect,
}

pub(super) fn choices(select: &SessionConfigSelect) -> Vec<&SessionConfigSelectOption> {
    match &select.options {
        SessionConfigSelectOptions::Ungrouped(options) => options.iter().collect(),
        SessionConfigSelectOptions::Grouped(groups) => {
            groups.iter().flat_map(|group| &group.options).collect()
        }
        _ => vec![],
    }
}

impl Selector<'_> {
    pub(super) fn resolve(&self, requested: &str) -> Result<String, AppError> {
        let available = choices(self.select);
        if requested == self.select.current_value.0.as_ref()
            || available.iter().any(|o| o.value.0.as_ref() == requested)
        {
            return Ok(requested.to_owned());
        }
        let mut labels = available
            .iter()
            .filter(|o| o.name.eq_ignore_ascii_case(requested));
        if let Some(choice) = labels.next()
            && labels.next().is_none()
        {
            return Ok(choice.value.0.to_string());
        }
        let values = available
            .iter()
            .map(|o| o.value.0.as_ref())
            .collect::<Vec<_>>()
            .join(", ");
        Err(AppError::Runtime(format!(
            "unsupported {} value {requested:?}; available values: {values}",
            self.id
        )))
    }

    fn describe(self) -> ProfileSelector {
        ProfileSelector {
            current: self.select.current_value.0.to_string(),
            choices: choices(self.select)
                .into_iter()
                .map(|o| ProfileChoice {
                    value: o.value.0.to_string(),
                    name: o.name.clone(),
                })
                .collect(),
        }
    }
}

pub(super) fn describe(settings: &[SessionConfigOption]) -> ProfileOptions {
    ProfileOptions {
        model: Setting::Model.find(settings).map(Selector::describe),
        effort: Setting::Effort.find(settings).map(Selector::describe),
    }
}
