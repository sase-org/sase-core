use axum::extract::State;
use axum::http::HeaderMap;
use axum::Json;

use crate::capacity::read_machine_capacity;

use crate::fleet_auth::current_unix_time;

use crate::wire::MachineCapacityResponseWire;

use super::errors::*;

use super::state::*;

use super::support::*;

const CAPACITY_ENDPOINT: &str = "/api/v1/capacity";
const TAILSCALE_USER_LOGIN_HEADER: &str = "tailscale-user-login";
const TAILSCALE_FUNNEL_REQUEST_HEADER: &str = "tailscale-funnel-request";

pub(crate) async fn machine_capacity(
    State(state): State<GatewayState>,
    headers: HeaderMap,
) -> Result<Json<MachineCapacityResponseWire>, ApiError> {
    // A read the login allows is not audited: it repeats every minute, and
    // each audit line is forced to disk.
    if !capacity_login_allowed(&state, &headers) {
        authenticate(&state, &headers, CAPACITY_ENDPOINT).await?;
    }
    // Read inline: the file is at most 64 KiB, and the blocking pool can be
    // full of slow fleet snapshot builds.
    read_machine_capacity(&state.sase_home, current_unix_time())
        .map(Json)
        .map_err(|error| {
            tracing::debug!(%error, "machine capacity is unavailable");
            ApiError::capacity_unavailable()
        })
}

/// Whether Tailscale Serve vouches for an allowed login on this request.
///
/// Serve replaces any `Tailscale-User-Login` the caller sent, so the header is
/// trustworthy only when nothing but this machine can reach the listener. The
/// login opens this one read-only route; every other route needs a token.
fn capacity_login_allowed(state: &GatewayState, headers: &HeaderMap) -> bool {
    if !state.bind.is_loopback
        || headers.contains_key(TAILSCALE_FUNNEL_REQUEST_HEADER)
    {
        return false;
    }
    let mut logins = headers.get_all(TAILSCALE_USER_LOGIN_HEADER).iter();
    let (Some(login), None) = (logins.next(), logins.next()) else {
        return false;
    };
    state
        .capacity_logins
        .iter()
        .any(|allowed| allowed.as_bytes() == login.as_bytes())
}
