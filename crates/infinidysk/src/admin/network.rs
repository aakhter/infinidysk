//! Network VPN tunnel status and on-demand public egress IP lookup.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;

use super::Admin;
use crate::vpn::NetworkVpnStatus;

/// Current VPN tunnel routing status and the most recent on-demand egress IP lookup.
#[utoipa::path(get, path = "/api/v1/network/vpn", tag = "status",
    responses((status = 200, body = NetworkVpnStatus)))]
pub(super) async fn get_network_vpn(State(admin): State<Arc<Admin>>) -> Json<NetworkVpnStatus> {
    let proxy_enabled = admin
        .config
        .read()
        .await
        .settings()
        .network
        .provider_proxy
        .enabled;
    Json(admin.vpn.status(proxy_enabled).await)
}

/// Performs an on-demand public egress IP lookup and returns fresh VPN status.
#[utoipa::path(post, path = "/api/v1/network/egress-check", tag = "status",
    responses((status = 200, body = NetworkVpnStatus)))]
pub(super) async fn post_network_egress_check(
    State(admin): State<Arc<Admin>>,
) -> Json<NetworkVpnStatus> {
    let proxy_enabled = admin
        .config
        .read()
        .await
        .settings()
        .network
        .provider_proxy
        .enabled;
    Json(admin.vpn.check_egress(proxy_enabled).await)
}
