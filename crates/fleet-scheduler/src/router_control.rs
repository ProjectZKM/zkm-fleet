//! Durable control stream for independently deployed data routers. Fleet never
//! proxies application bytes. An enrolled router can only read and acknowledge
//! its own stream. Admins own policies; namespace delegates may revoke subjects.
use crate::{fleet::now_ms, http::HttpState, store::Token};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, post},
    Extension, Json, Router,
};
use fleet_proto::{
    model::v1::{
        RouterAccessBinding, RouterAccessPolicy, RouterAuthorization, RouterAuthorizeRequest,
        RouterControl, RouterEnrollment, RouterMember, RouterSubjectRevocation, RouterSyncRequest,
        RouterSyncResponse,
    },
    models::{
        valid_route_id, valid_router_id, MAX_ROUTER_REVOCATIONS, ROUTER_CAPABILITIES_HEADER,
        ROUTER_WORKLOAD_DEFAULTS, ROUTER_SCOPED_REVOCATIONS,
        ROUTER_REVOCATION_COMPACTION, ROUTER_REVOCATION_EXPIRY, DELEGATE_REVOCATION_RETENTION_SECS,
        ROUTER_POLICY_RETIREMENT, ROUTER_MEMBER_HEADER, MAX_ROUTER_MEMBERS,
    },
};
use std::time::{Duration, Instant};

pub fn router(state: HttpState) -> Router {
    Router::new()
        .route("/routers/:id", get(status).put(enroll))
        .route("/routers/:id/sync", post(sync))
        .route("/routers/:id/routes/:route", delete(revoke))
        .route("/routers/:id/access-policy", axum::routing::put(set_policy))
        .route("/routers/:id/authorize", post(authorize_access))
        .route("/routers/:id/revoke-subject", post(revoke_subject))
        .with_state(state)
}

type Result<T> = std::result::Result<T, StatusCode>;
fn unavailable(error: anyhow::Error) -> StatusCode {
    if error.is::<crate::store::RouterTokenInUse>() { StatusCode::CONFLICT }
    else { StatusCode::SERVICE_UNAVAILABLE }
}

/// An administrator sees the whole record. A namespace sees the router's sync state and
/// only its own policies and revocations: enough to tell whether a workload's access is
/// configured, nothing about other tenants or the relay's credential.
async fn status(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Extension(caller): Extension<Option<Token>>,
) -> Result<Json<RouterControl>> {
    let mut router = load_router(&s, &id).await?;
    if let Some(caller) = caller {
        let namespace = caller.namespace.ok_or(StatusCode::FORBIDDEN)?;
        router.token_id.clear();
        router.revoked_routes.clear();
        if let Some(auth) = router.authorization.as_mut() {
            auth.policies.retain(|p| p.namespace == namespace);
            auth.revoked_subjects.retain(|r| r.namespace == namespace);
        }
    }
    Ok(Json(router))
}

async fn load_router(s: &HttpState, id: &str) -> Result<RouterControl> {
    s.fleet
        .store
        .router_control(id)
        .await
        .map_err(unavailable)?
        .ok_or(StatusCode::NOT_FOUND)
}

/// Retry edits against the latest durable record without losing concurrent
/// revocations or acknowledgments. The edit must have no external side effects.
/// Idempotent edits return without a write; sync renewals use an explicit CAS.
async fn update_router(
    s: &HttpState,
    id: &str,
    edit: impl Fn(&mut RouterControl) -> Result<()>,
) -> Result<RouterControl> {
    for _ in 0..16 {
        let previous = load_router(s, id).await?;
        let mut next = previous.clone();
        edit(&mut next)?;
        if next == previous
            || s.fleet
                .store
                .save_router_control(Some(&previous), &next)
                .await
                .map_err(unavailable)?
        {
            return Ok(next);
        }
    }
    Err(StatusCode::SERVICE_UNAVAILABLE)
}

async fn enroll(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Json(request): Json<RouterEnrollment>,
) -> Result<Response> {
    if !valid_router_id(&id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let token = s
        .fleet
        .tokens()
        .into_iter()
        .find(|t| {
            t.id == request.token_id
                && t.revoked_ms.is_none()
                && t.permissions == ["router_sync"]
                && t.token_hash.is_some()
        })
        .ok_or(StatusCode::BAD_REQUEST)?;
    let namespace = token.namespace.ok_or(StatusCode::BAD_REQUEST)?;
    for _ in 0..16 {
        let previous = s
            .fleet
            .store
            .router_control(&id)
            .await
            .map_err(unavailable)?;
        let mut next = previous.clone().unwrap_or_else(|| RouterControl {
            router_id: id.clone(),
            issuer: request.issuer.clone(),
            token_id: request.token_id.clone(),
            namespace: namespace.clone(),
            epoch: uuid::Uuid::new_v4().simple().to_string(),
            ..Default::default()
        });
        // Credential rotation preserves the epoch and all tombstones. Authority
        // changes require a distinct router identity, never a silent reset.
        if next.issuer != request.issuer || next.namespace != namespace {
            return Err(StatusCode::CONFLICT);
        }
        if next.token_id != request.token_id {
            next.capabilities.clear();
            next.members.iter_mut().for_each(|m| m.capabilities.clear());
        }
        next.token_id = request.token_id.clone();
        next.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
        if s.fleet
            .store
            .save_router_control(previous.as_ref(), &next)
            .await
            .map_err(unavailable)?
        {
            return Ok((
                if previous.is_some() {
                    StatusCode::OK
                } else {
                    StatusCode::CREATED
                },
                Json(next),
            )
                .into_response());
        }
    }
    Err(StatusCode::SERVICE_UNAVAILABLE)
}

async fn revoke(
    State(s): State<HttpState>,
    Path((id, route)): Path<(String, String)>,
) -> Result<Json<RouterControl>> {
    if !valid_route_id(&route) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let next = update_router(&s, &id, |next| {
        if next.revoked_routes.contains(&route) {
            return Ok(());
        }
        if next.revoked_routes.len() >= MAX_ROUTER_REVOCATIONS {
            return Err(StatusCode::INSUFFICIENT_STORAGE);
        }
        next.revoked_routes.push(route.clone());
        Ok(())
    })
    .await?;
    Ok(Json(next))
}

const LEASE_SECONDS: u32 = 30;
/// A member that hasn't synced for this long isn't expected back.
const MEMBER_KEPT_MS: u64 = 24 * 3600 * 1000;

/// Whether a member's lease can still run. It began before the sync at `seen_ms`.
fn serving(member: &RouterMember, now: u64) -> bool {
    member.seen_ms.saturating_add(u64::from(LEASE_SECONDS) * 1000) > now
}

/// What the asking relay was given and has applied, as far as Fleet knows. One that takes
/// over from others, or beside them, has said nothing yet: its database may be older.
fn acknowledged(router: &RouterControl, member: Option<&str>, fresh: bool) -> RouterMember {
    let mut relay = match member {
        Some(name) => router.members.iter().find(|m| m.name == name).cloned(),
        None if router.members.is_empty() => Some(RouterMember {
            applied_revision: router.applied_revision,
            applied_authorization_revision: router.applied_authorization_revision,
            ..Default::default()
        }),
        None => None,
    }
    .unwrap_or_default();
    relay.name = member.unwrap_or_default().into();
    if member.is_none() || relay.seen_ms == 0 {
        relay.delivered_revision = router.delivered_revision;
        relay.delivered_authorization_revision = router.delivered_authorization_revision;
    }
    if member.is_some() && fresh {
        relay.applied_revision = None;
        relay.applied_authorization_revision = None;
    }
    relay
}

/// Records a member's sync. The router's own fields then say what every member applied that
/// may still serve, and the most that one was given. One that is away holds nothing back: it dropped its streams when its lease
/// ended, and gets everything before it serves again.
fn record_member(router: &mut RouterControl, relay: RouterMember) {
    let now = relay.seen_ms;
    router.delivered_revision = router.delivered_revision.max(relay.delivered_revision);
    router.delivered_authorization_revision = router.delivered_authorization_revision.max(relay.delivered_authorization_revision);
    router.members.retain(|m| m.name != relay.name && m.seen_ms.saturating_add(MEMBER_KEPT_MS) > now);
    router.members.push(relay);
    router.members.sort_by(|a, b| a.name.cmp(&b.name));
    let members = &router.members;
    router.capabilities = members[0].capabilities.iter()
        .filter(|c| members.iter().all(|m| m.capabilities.contains(c))).cloned().collect();
    // None is the least: a member that acknowledged nothing yet holds it back.
    let least = |of: fn(&RouterMember) -> Option<u64>| members.iter().filter(|m| serving(m, now)).map(of).min().flatten();
    router.applied_authorization_revision = router.applied_authorization_revision.max(least(|m| m.applied_authorization_revision));
    let applied = least(|m| m.applied_revision);
    if applied.is_some() {
        router.applied_revision = router.applied_revision.max(applied);
        router.applied_ms = Some(now);
    }
}

async fn sync(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Extension(caller): Extension<Option<Token>>,
    headers: HeaderMap,
    Json(request): Json<RouterSyncRequest>,
) -> Result<Json<RouterSyncResponse>> {
    // Admin credentials are deliberately not accepted as a router identity.
    let caller = caller.ok_or(StatusCode::FORBIDDEN)?;
    // A header keeps the JSON request compatible with older schedulers, which
    // reject unknown fields. Missing capability advertisements mean no support.
    let mut capabilities = Vec::new();
    for value in headers.get_all(ROUTER_CAPABILITIES_HEADER) {
        let value = value.to_str().map_err(|_| StatusCode::BAD_REQUEST)?;
        capabilities.extend(value.split(',').map(str::trim).map(str::to_owned));
    }
    capabilities.sort();
    capabilities.dedup();
    let member = headers.get(ROUTER_MEMBER_HEADER).map(|v| v.to_str()).transpose().map_err(|_| StatusCode::BAD_REQUEST)?;
    if member.is_some_and(|m| !valid_router_id(m)) {
        return Err(StatusCode::BAD_REQUEST);
    }
    for _ in 0..16 {
        let mut _creation = None;
        let previous = load_router(&s, &id).await?;
        if caller.id != previous.token_id
            || caller.namespace.as_deref() != Some(&previous.namespace)
            || caller.permissions != ["router_sync"]
            || !s
                .fleet
                .namespace(&previous.namespace)
                .is_some_and(|n| n.suspended_ms.is_none())
        {
            return Err(StatusCode::FORBIDDEN);
        }
        // A relay without a name is the router's only one.
        if member.is_none() && previous.members.iter().any(|m| serving(m, now_ms())) {
            return Err(StatusCode::CONFLICT);
        }
        let mut relay = acknowledged(&previous, member, request.epoch.is_none());
        let revision = previous.revoked_routes.len() as u64;
        if request.epoch.as_ref().is_some_and(|e| e != &previous.epoch)
            || request.epoch.is_none()
                && (request.after_revision != 0
                    || request.applied_revision.is_some()
                    || request.applied_authorization_revision.is_some())
            || request.after_revision > revision
            || request
                .applied_revision
                .is_some_and(|a| a > request.after_revision || a > relay.delivered_revision)
        {
            return Err(StatusCode::CONFLICT);
        }
        let mut next = previous.clone();
        next.capabilities = capabilities.clone();
        if next.authorization.as_ref().is_some_and(|a| a.revoked_subjects.iter().any(|r|r.application_only == Some(true)))
            && !next.capabilities.iter().any(|c|c == ROUTER_SCOPED_REVOCATIONS) {
            return Err(StatusCode::CONFLICT);
        }
        // A relay must never be downgraded below the denials it already holds.
        let expiring_relay = next.capabilities.iter().any(|c| c == ROUTER_REVOCATION_EXPIRY);
        if next.authorization.as_ref().is_some_and(|a| a.revoked_subjects.iter().any(|r| r.expires_at.is_some()))
            && !expiring_relay {
            return Err(StatusCode::CONFLICT);
        }
        // Nor below a retirement floor: it could not parse the snapshot.
        let retiring_relay = next.capabilities.iter().any(|c| c == ROUTER_POLICY_RETIREMENT);
        if next.authorization.as_ref().is_some_and(|a| a.retired_policy_version.is_some())
            && !retiring_relay {
            return Err(StatusCode::CONFLICT);
        }
        next.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
        if next
            .authorization
            .as_ref()
            .is_some_and(|a| a.policies.iter().any(|p| p.workload == "*"))
            && !next
                .capabilities
                .iter()
                .any(|c| c == ROUTER_WORKLOAD_DEFAULTS)
        {
            return Err(StatusCode::CONFLICT);
        }
        // Persist disabled policies with increasing versions, so an active
        // relay withdraws existing streams and a later resume cannot revive old
        // grants. An administrator must explicitly publish a new enabled policy.
        if let Some(auth) = &mut next.authorization {
            // Withdraw legacy wildcard control grants even from an older relay.
            // Monotonic versions make that withdrawal durable across reconnects.
            for p in auth.policies.iter_mut().filter(|p| p.enabled && p.workload == "*" && p.service == "control") {
                p.version = p.version.checked_add(1).ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
                p.enabled = false;
                auth.revision = auth.revision.checked_add(1).ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
            }
            let suspended: std::collections::HashSet<_> = auth
                .policies
                .iter()
                .filter(|p| p.enabled && !namespace_active(&s, &p.namespace))
                .map(|p| p.namespace.clone())
                .collect();
            for namespace in suspended {
                auth.suspend_namespace(&namespace)
                    .map_err(|_| StatusCode::INSUFFICIENT_STORAGE)?;
            }
            if expiring_relay && auth.drop_expired(now_ms() / 1000) {
                auth.revision = auth.revision.checked_add(1).ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
            }
            // A relay receives only the latest snapshot and accepts the removal of a policy
            // it last saw enabled. One that applied this very revision saw each as it is. So
            // must every member have, one that is away included: it still gets the removal.
            let others = previous.members.iter().filter(|m| Some(m.name.as_str()) != member).all(|m| {
                m.applied_authorization_revision == Some(auth.revision)
                    && m.capabilities.iter().any(|c| c == ROUTER_POLICY_RETIREMENT)
            });
            if retiring_relay && others && request.applied_authorization_revision == Some(auth.revision) {
                let gone = orphaned(&s, &id, auth);
                if !gone.is_empty() {
                    // Until the removal is stored, no app or batch can take one of the names.
                    _creation = Some(s.workloads.hold_creation().await);
                    let unused = |p: &RouterAccessPolicy| {
                        gone.iter().any(|(n, w)| *n == p.namespace && *w == p.workload)
                            && !s.workloads.has_workload(&p.namespace, &p.workload)
                    };
                    if auth.retire(unused) {
                        auth.revision = auth.revision.checked_add(1).ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
                    }
                }
            }
        }
        relay.delivered_revision = revision;
        if let Some(applied) = request.applied_authorization_revision {
            if relay.delivered_authorization_revision.is_none_or(|d| applied > d)
                || relay.applied_authorization_revision.is_some_and(|r| applied < r)
            {
                return Err(StatusCode::CONFLICT);
            }
            relay.applied_authorization_revision = Some(applied);
        }
        relay.delivered_authorization_revision = next.authorization.as_ref().map(|a| a.revision);
        if let Some(applied) = request.applied_revision {
            if relay.applied_revision.is_some_and(|r| applied < r) {
                return Err(StatusCode::CONFLICT);
            }
            relay.applied_revision = Some(applied);
        }
        relay.seen_ms = now_ms();
        if member.is_some() {
            relay.capabilities = capabilities.clone();
            record_member(&mut next, relay);
            if next.members.len() > MAX_ROUTER_MEMBERS {
                return Err(StatusCode::CONFLICT);
            }
        } else {
            next.members.clear();
            next.delivered_revision = relay.delivered_revision;
            next.delivered_authorization_revision = relay.delivered_authorization_revision;
            next.applied_authorization_revision = relay.applied_authorization_revision;
            next.applied_revision = relay.applied_revision;
            next.applied_ms = if request.applied_revision.is_some() { Some(relay.seen_ms) }
                else { previous.applied_ms.filter(|_| relay.applied_revision.is_some()) };
        }
        if s.fleet
            .store
            .save_router_control(Some(&previous), &next)
            .await
            .map_err(unavailable)?
        {
            return Ok(Json(RouterSyncResponse {
                router_id: id,
                issuer: next.issuer,
                epoch: next.epoch,
                from_revision: request.after_revision,
                revision,
                revoked_routes: next.revoked_routes[request.after_revision as usize..].to_vec(),
                lease_seconds: LEASE_SECONDS,
                authorization: next.authorization,
                member: member.map(str::to_owned),
            }));
        }
    }
    Err(StatusCode::SERVICE_UNAVAILABLE)
}

/// The workloads, each with its namespace, whose enabled policies on `router` have had no
/// app or batch for the grace period: an app that is deleted leaves its policies behind.
fn orphaned(s: &HttpState, router: &str, auth: &RouterAuthorization) -> Vec<(String, String)> {
    let orphans: std::collections::HashSet<(&str, &str)> = auth
        .policies
        .iter()
        .filter(|p| p.enabled && p.workload != "*" && !s.workloads.has_workload(&p.namespace, &p.workload))
        .map(|p| (p.namespace.as_str(), p.workload.as_str()))
        .collect();
    let grace = Duration::from_secs(s.fleet.cfg.router_policy_grace_secs);
    let mut since = s.fleet.router_orphans.lock();
    since.retain(|(r, n, w), _| r != router || orphans.contains(&(n.as_str(), w.as_str())));
    orphans
        .into_iter()
        .filter(|(n, w)| {
            let key = (router.to_owned(), (*n).to_owned(), (*w).to_owned());
            since.entry(key).or_insert_with(Instant::now).elapsed() >= grace
        })
        .map(|(n, w)| (n.to_owned(), w.to_owned()))
        .collect()
}

fn namespace_active(s: &HttpState, namespace: &str) -> bool {
    s.fleet
        .namespace(namespace)
        .is_some_and(|n| n.id == namespace && n.suspended_ms.is_none())
}

fn namespace_scope(
    s: &HttpState,
    caller: Option<&Token>,
    namespace: &str,
    allow_suspended: bool,
) -> Result<()> {
    if caller.is_some_and(|c| c.namespace.as_deref() != Some(namespace))
        || !s
            .fleet
            .namespace(namespace)
            .is_some_and(|n| n.id == namespace && (allow_suspended || n.suspended_ms.is_none()))
    {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(())
}

async fn authorize_access(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Extension(caller): Extension<Option<Token>>,
    Json(request): Json<RouterAuthorizeRequest>,
) -> Result<Json<RouterAccessBinding>> {
    // Business identities require a namespace delegate. The reserved control
    // service retains the separately authenticated administrator path.
    if (request.service == "control") != caller.is_none() {
        return Err(StatusCode::FORBIDDEN);
    }
    namespace_scope(&s, caller.as_ref(), &request.namespace, false)?;
    let state = load_router(&s, &id).await?;
    let auth = state.authorization.ok_or(StatusCode::FORBIDDEN)?;
    Ok(Json(
        auth.authorize(&request)
            .map_err(|_| StatusCode::FORBIDDEN)?,
    ))
}

/// Administrators set any policy. A namespace (manage) may only add an enabled policy for
/// one of its own workloads: namespace-wide defaults, and replacing or re-enabling a policy
/// that exists (an administrator's denial included), stay with the administrator.
async fn set_policy(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Extension(caller): Extension<Option<Token>>,
    Json(policy): Json<RouterAccessPolicy>,
) -> Result<Json<RouterAuthorization>> {
    policy.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
    if policy.enabled && policy.service == "control" && policy.workload == "*" {
        return Err(StatusCode::BAD_REQUEST);
    }
    let delegated = caller.is_some();
    if delegated && (policy.workload == "*" || !policy.enabled) {
        return Err(StatusCode::FORBIDDEN);
    }
    let _policies = s.fleet.router_policy_ops.lock().await;
    namespace_scope(&s, caller.as_ref(), &policy.namespace, !policy.enabled)?;
    let next = update_router(&s, &id, |next| {
        let auth = next
            .authorization
            .get_or_insert_with(RouterAuthorization::default);
        let old = auth.policies.iter_mut().find(|p| {
            p.namespace == policy.namespace
                && p.workload == policy.workload
                && p.service == policy.service
        });
        let disabling_existing = !policy.enabled && old.is_some();
        if policy.workload == "*"
            && !disabling_existing
            && !next
                .capabilities
                .iter()
                .any(|c| c == ROUTER_WORKLOAD_DEFAULTS)
        {
            return Err(StatusCode::CONFLICT);
        }
        if let Some(old) = old {
            // The same policy again changes nothing, whatever version it asks for: one
            // added after a retirement is stored above the version its client requested.
            if old.sha256 == policy.sha256 && old.enabled == policy.enabled && policy.version <= old.version {
                return Ok(());
            }
            if delegated {
                return Err(StatusCode::FORBIDDEN);
            }
            if policy.version <= old.version {
                return Err(StatusCode::CONFLICT);
            }
            *old = policy.clone();
        } else {
            let version = auth.new_policy_version(policy.version).ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
            auth.policies.push(RouterAccessPolicy { version, ..policy.clone() });
            auth.validate_namespace_capacity(&policy.namespace).map_err(|_| StatusCode::INSUFFICIENT_STORAGE)?;
        }
        auth.revision = auth
            .revision
            .checked_add(1)
            .ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
        auth.validate()
            .map_err(|_| StatusCode::INSUFFICIENT_STORAGE)
    })
    .await?;
    let mut authorization = next.authorization.unwrap();
    if delegated {
        authorization.policies.retain(|p| p.namespace == policy.namespace);
        authorization.revoked_subjects.retain(|r| r.namespace == policy.namespace);
    }
    Ok(Json(authorization))
}

async fn revoke_subject(
    State(s): State<HttpState>,
    Path(id): Path<String>,
    Extension(caller): Extension<Option<Token>>,
    Json(mut revocation): Json<RouterSubjectRevocation>,
) -> Result<Json<RouterAuthorization>> {
    // Fleet alone decides how long a denial lasts.
    if revocation.expires_at.is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    revocation.validate().map_err(|_| StatusCode::BAD_REQUEST)?;
    namespace_scope(&s, caller.as_ref(), &revocation.namespace, caller.is_none())?;
    if caller.is_some() { revocation.application_only = Some(true); }
    let next = update_router(&s, &id, |next| {
        if revocation.application_only == Some(true) && !next.capabilities.iter().any(|c|c == ROUTER_SCOPED_REVOCATIONS) {
            return Err(StatusCode::CONFLICT);
        }
        // A delegate's denial outlives every grant signed before it, so dropping
        // it later revives nothing; the delegate decides any later access itself.
        // Operator bans stay permanent.
        let expiring_relay = next.capabilities.iter().any(|c| c == ROUTER_REVOCATION_EXPIRY);
        let now = now_ms() / 1000;
        let mut revocation = revocation.clone();
        if expiring_relay && revocation.application_only == Some(true) {
            revocation.expires_at = Some(now + DELEGATE_REVOCATION_RETENTION_SECS);
        }
        let auth = next.authorization.as_mut().ok_or(StatusCode::FORBIDDEN)?;
        if !auth
            .policies
            .iter()
            .any(|p| p.namespace == revocation.namespace)
        {
            return Err(StatusCode::FORBIDDEN);
        }
        let dropped = expiring_relay && auth.drop_expired(now);
        let covered = auth.revoked_subjects.iter().any(|old| old.covers(&revocation));
        let previous_len = auth.revoked_subjects.len();
        // Only upgraded relays accept removing a record covered by a broader
        // or longer denial. Preserve old snapshots for legacy relays. CAS commits
        // the replacement and revision atomically, never an intermediate deletion.
        if expiring_relay || next.capabilities.iter().any(|c| c == ROUTER_REVOCATION_COMPACTION) {
            auth.revoked_subjects.retain(|old| !revocation.covers(old) || old.covers(&revocation));
        }
        if covered && previous_len == auth.revoked_subjects.len() && !dropped {
            return Ok(());
        }
        if !covered {
            auth.revoked_subjects.push(revocation.clone());
        }
        // Shrinking a legacy oversized namespace cannot consume another share.
        // Apply admission quotas only when this mutation allocates a new slot.
        if auth.revoked_subjects.len() > previous_len {
            if revocation.expires_at.is_some() {
                auth.validate_expiring_capacity(&revocation.namespace)
            } else {
                auth.validate_namespace_capacity(&revocation.namespace)
            }
            .map_err(|_| StatusCode::INSUFFICIENT_STORAGE)?;
        }
        auth.revision = auth
            .revision
            .checked_add(1)
            .ok_or(StatusCode::INSUFFICIENT_STORAGE)?;
        auth.validate()
            .map_err(|_| StatusCode::INSUFFICIENT_STORAGE)
    })
    .await?;
    Ok(Json(scoped_authorization(
        next.authorization.unwrap(),
        caller.as_ref(),
    )))
}

fn scoped_authorization(
    mut auth: RouterAuthorization,
    caller: Option<&Token>,
) -> RouterAuthorization {
    if let Some(caller) = caller {
        auth.policies
            .retain(|p| Some(&p.namespace) == caller.namespace.as_ref());
        auth.revoked_subjects
            .retain(|r| Some(&r.namespace) == caller.namespace.as_ref());
    }
    auth
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(name: &str, applied: Option<u64>, seen_ms: u64) -> RouterMember {
        RouterMember {
            name: name.into(), delivered_revision: 3, applied_revision: applied,
            delivered_authorization_revision: Some(7), applied_authorization_revision: applied.map(|a| a + 4),
            capabilities: vec![], seen_ms,
        }
    }
    fn applied(router: &RouterControl) -> (Option<u64>, Option<u64>) {
        (router.applied_revision, router.applied_authorization_revision)
    }

    // A revocation counts once every relay that may still serve has it.
    #[test]
    fn slowest_member() {
        let mut router = RouterControl::default();
        record_member(&mut router, member("a", Some(1), 1_000));
        assert_eq!(applied(&router), (Some(1), Some(5)));
        record_member(&mut router, member("b", None, 2_000));
        record_member(&mut router, member("a", Some(3), 3_000));
        assert_eq!(applied(&router), (Some(1), Some(5)));
        record_member(&mut router, member("b", Some(2), 4_000));
        assert_eq!(applied(&router), (Some(2), Some(6)));
        // Its lease runs until 34 s; after that it serves nothing.
        record_member(&mut router, member("a", Some(3), 33_999));
        assert_eq!(applied(&router), (Some(2), Some(6)));
        record_member(&mut router, member("a", Some(3), 34_000));
        assert_eq!(applied(&router), (Some(3), Some(7)));
        // Back with less, it takes nothing back: it applies the rest before it serves.
        record_member(&mut router, member("b", Some(2), 40_000));
        assert_eq!((applied(&router), router.members.len()), ((Some(3), Some(7)), 2));
    }

    // Whoever takes over may hold an older database than the relays before it.
    #[test]
    fn takeover() {
        let mut router = RouterControl { delivered_revision: 3, applied_revision: Some(3), ..Default::default() };
        assert_eq!(acknowledged(&router, None, false).applied_revision, Some(3));
        let new = acknowledged(&router, Some("a"), false);
        assert_eq!((new.delivered_revision, new.applied_revision), (3, None));
        router.members = vec![member("a", Some(2), 1)];
        assert_eq!(acknowledged(&router, None, false).applied_revision, None);
        assert_eq!(acknowledged(&router, Some("a"), false).applied_revision, Some(2));
        assert_eq!(acknowledged(&router, Some("a"), true).applied_revision, None);
    }

    // The one that takes over may be the one that was given the most.
    #[test]
    fn takeover_by_the_newest() {
        let mut router = RouterControl::default();
        record_member(&mut router, member("a", Some(3), 1_000));
        record_member(&mut router, RouterMember { delivered_revision: 5, delivered_authorization_revision: Some(9), ..member("b", Some(3), 2_000) });
        let single = acknowledged(&router, None, false);
        assert_eq!((single.delivered_revision, single.delivered_authorization_revision), (5, Some(9)));
    }

    // A relay that doesn't come back stops counting for capabilities and retirement too.
    #[test]
    fn gone_member() {
        let able = |name: &str, seen_ms| RouterMember { capabilities: vec!["new-v1".into()], ..member(name, Some(3), seen_ms) };
        let mut router = RouterControl::default();
        record_member(&mut router, member("old", Some(1), 1_000));
        record_member(&mut router, able("a", 60_000));
        assert_eq!((router.members.len(), router.capabilities.len()), (2, 0));
        record_member(&mut router, able("a", 1_000 + 24 * 3600 * 1000));
        assert_eq!((router.members.len(), router.capabilities.len()), (1, 1));
    }
}
