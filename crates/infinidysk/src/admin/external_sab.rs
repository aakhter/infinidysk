//! External SABnzbd coordination status and connection tests.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use uuid::Uuid;

use super::{Admin, ApiError, Fail};
use crate::config;
use crate::external_sab;

/// Current coordination state and per-SAB status.
#[utoipa::path(get, path = "/api/v1/external-sab/status", tag = "external-sab",
    responses((status = 200, body = external_sab::Status)))]
pub(super) async fn get_external_sab_status(
    State(admin): State<Arc<Admin>>,
) -> Json<external_sab::Status> {
    Json(admin.external_sab.status())
}

/// Checks that an external SABnzbd instance answers with its API key and returns its
/// version and configured NNTP servers. A masked key reuses the saved key for that `id`.
#[utoipa::path(post, path = "/api/v1/external-sab/test", tag = "external-sab",
    request_body = config::ExternalSabServer,
    responses((status = 200, body = external_sab::TestResult), (status = 400, body = ApiError)))]
pub(super) async fn post_external_sab_test(
    State(admin): State<Arc<Admin>>,
    Json(mut server): Json<config::ExternalSabServer>,
) -> Result<Json<external_sab::TestResult>, Fail> {
    if server.api_key.0 == config::MASK {
        let saved = admin
            .config
            .read()
            .await
            .settings()
            .external_sab
            .servers
            .iter()
            .find(|s| s.id == server.id)
            .map(|s| s.api_key.clone())
            .ok_or_else(|| Fail::Bad("no saved API key for this server".to_owned()))?;
        server.api_key.restore(&saved);
    }
    if server.id.is_nil() {
        server.id = Uuid::now_v7();
    }
    if server.name.trim().is_empty() {
        "SABnzbd".clone_into(&mut server.name);
    }
    server
        .validate("External SABnzbd server")
        .map_err(|error| Fail::Bad(error.to_string()))?;
    Ok(Json(admin.external_sab.test_server(&server).await))
}
