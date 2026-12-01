use crate::domain::error::DomainError;
use crate::ports::error::AppError;
use crate::ports::profiles::{ProfileCatalog, ProfileHealth};
use std::path::Path;

pub(crate) async fn list_profiles(
    catalog: &dyn ProfileCatalog,
    profile: Option<&str>,
    model: Option<&str>,
    repo_root: Option<&Path>,
) -> Result<Vec<ProfileHealth>, AppError> {
    let profiles = catalog.list_with_health();
    let Some(id) = profile else {
        if model.is_some() || repo_root.is_some() {
            return Err(DomainError::InvalidInput(
                "specify a profile when looking up model or project options".into(),
            )
            .into());
        }
        return Ok(profiles);
    };
    if repo_root.is_some_and(|p| !p.is_absolute()) {
        return Err(DomainError::InvalidInput("repo_root must be an absolute path".into()).into());
    }
    let mut health = profiles
        .into_iter()
        .find(|p| p.profile.id == id)
        .ok_or_else(|| DomainError::ProfileNotFound(id.into()))?;
    if health.available {
        health.options = Some(
            catalog
                .discover_options(&health.profile, model, repo_root)
                .await?,
        );
    }
    Ok(vec![health])
}
