//! Projects (decision D-B3, docs/api.md): `POST|GET /v1/projects`,
//! `GET|PATCH|DELETE /v1/projects/{p}` and `GET /v1/projects/{p}/environments`.
//!
//! A project groups the services of one tenant and lists the environments they may be in. `{p}` is
//! the project's slug or its `prj_…` id. Reads need `services:read`, changes `services:write` and
//! a key that is not limited to some projects or environments (a project is a tenant-wide resource).

use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use rt_types::{NewProject, Project, ProjectId, ProjectPatch, Scope, TenantId};
use serde_json::{json, Value};

use crate::auth::Auth;
use crate::control::{audit, fingerprint, idem_replay, idem_store, page_req, value_resp};
use crate::dto::{
    CreateEnvironmentBody, CreateProjectBody, EnvironmentsView, PageQuery, PatchProjectBody, ProjectPage, ProjectView,
};
use crate::error::{ApiError, ErrorEnvelope};
use crate::extract::{ApiJson, ApiQuery};
use crate::state::ApiState;

type R<T> = Result<Json<T>, ApiError>;

pub(crate) fn project_view(s: &ApiState, p: &Project) -> ProjectView {
    let cfg = s.config.load();
    let plan = s.plans.plan_arc(p.tenant_id);
    let mut effective_tcp_ports = if cfg.egress.tcp_enabled {
        cfg.egress
            .tcp_allowed_ports
            .iter()
            .copied()
            .filter(|port| plan.egress_tcp_ports.contains(port))
            .filter(|port| p.egress.as_ref().is_none_or(|e| e.tcp_ports.contains(port)))
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    effective_tcp_ports.sort_unstable();
    effective_tcp_ports.dedup();
    ProjectView {
        id: p.id.to_string(),
        tenant_id: p.tenant_id.to_string(),
        slug: p.slug.clone(),
        name: p.name.clone(),
        environments: p.environments.clone(),
        egress: p.egress.as_ref().map(|e| crate::dto::ProjectEgressBody {
            tcp_ports: e.tcp_ports.clone(),
        }),
        effective_tcp_ports,
        created_at: p.created_at_ms,
        updated_at: p.updated_at_ms,
    }
}

/// A project of `tenant` by slug or `prj_…` id.
pub(crate) async fn find_project(s: &ApiState, tenant: TenantId, r: &str) -> Result<Option<Project>, ApiError> {
    if r.starts_with("prj_") {
        return match r.parse::<ProjectId>() {
            Ok(id) => Ok(s.meta.get_project_by_id(tenant, id).await?),
            Err(_) => Ok(None),
        };
    }
    Ok(s.meta.get_project(tenant, r).await?)
}

/// The slug of the project a request names (`None`: `default`). The project must exist; the
/// tenant's `default` project always passes, the store re-creates it when it was deleted.
pub(crate) async fn project_slug_of(s: &ApiState, tenant: TenantId, named: Option<&str>) -> Result<String, ApiError> {
    let Some(named) = named else {
        return Ok(rt_types::default_project());
    };
    match find_project(s, tenant, named).await? {
        Some(p) => Ok(p.slug),
        None if named == rt_types::DEFAULT_PROJECT => Ok(rt_types::default_project()),
        None => Err(ApiError::invalid(format!(
            "project `{named}` does not exist; create it with POST /v1/projects"
        ))
        .with_details(json!({"project": named}))),
    }
}

/// `422 validation_failed` unless `environment` is one of the project's environments (the store
/// checks again atomically).
pub(crate) async fn check_environment_in_project(
    s: &ApiState,
    tenant: TenantId,
    project: &str,
    environment: &str,
) -> Result<(), ApiError> {
    let allowed = match s.meta.get_project(tenant, project).await? {
        Some(p) => p.environments,
        None if project == rt_types::DEFAULT_PROJECT => rt_types::default_project_environments(),
        None => {
            return Err(ApiError::invalid(format!("project `{project}` does not exist"))
                .with_details(json!({"project": project})))
        }
    };
    if allowed.iter().any(|e| e == environment) {
        return Ok(());
    }
    Err(ApiError::invalid(format!(
        "environment `{environment}` is not an environment of project `{project}` (allowed: {}); add it with \
         PATCH /v1/projects/{project}",
        allowed.join(", ")
    ))
    .with_details(json!({"project": project, "environment": environment, "environments": allowed})))
}

/// Projects are tenant-wide: a key limited to some projects or environments may read them, not change them.
fn require_unrestricted(a: &Auth) -> Result<(), ApiError> {
    if crate::control::restricted(&a.principal) {
        return Err(ApiError::new(
            "insufficient_scope",
            "changing projects needs the operator or a tenant key that is not limited to some projects or environments",
        ));
    }
    Ok(())
}

fn check_slug(slug: &str) -> Result<(), ApiError> {
    if rt_types::valid_project_slug(slug) {
        Ok(())
    } else {
        Err(ApiError::invalid("`slug` must match ^[a-z][a-z0-9-]{1,62}$"))
    }
}

fn check_name(name: &str) -> Result<(), ApiError> {
    crate::control::check_display_name("name", name)
}

fn check_environments(envs: &[String]) -> Result<(), ApiError> {
    rt_types::check_project_environments(envs).map_err(ApiError::invalid)
}

async fn load(s: &ApiState, a: &Auth, p: &str) -> Result<Project, ApiError> {
    let tenant = a.tenant()?;
    find_project(s, tenant, p).await?.ok_or_else(ApiError::not_found)
}

/// Create a project. Its slug is unique within the tenant and cannot change.
#[utoipa::path(post, path = "/v1/projects", tag = "projects", request_body = CreateProjectBody,
    responses((status = 201, body = ProjectView), (status = 403, body = ErrorEnvelope),
        (status = 409, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn projects_create(
    State(s): State<ApiState>,
    a: Auth,
    h: HeaderMap,
    ApiJson(b): ApiJson<CreateProjectBody>,
) -> Result<Response, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    require_unrestricted(&a)?;
    let tenant = a.tenant()?;
    let fp = fingerprint(&[b"projects", tenant.to_string().as_bytes(), format!("{b:?}").as_bytes()]);
    let (replay, _idem_turn) = idem_replay(&s, &a, &h, fp).await?;
    if let Some(resp) = replay {
        return Ok(resp);
    }
    check_slug(&b.slug)?;
    if let Some(n) = &b.name {
        check_name(n)?;
    }
    let egress = b.egress.map(rt_types::project::ProjectEgress::from);
    if let Some(e) = &egress {
        e.validate().map_err(ApiError::invalid)?;
    }
    let environments = b.environments.unwrap_or_else(rt_types::default_project_environments);
    check_environments(&environments)?;
    let plan = s.plans.plan_arc(tenant);
    crate::limits::check_environment_count(&plan, environments.len(), 0)?;
    let counts = s.meta.tenant_counts(tenant).await?;
    crate::limits::check_count("max_projects", counts.projects, plan.max_projects)?;
    let project = s
        .meta
        .create_project(
            tenant,
            NewProject {
                slug: b.slug,
                name: b.name,
                environments,
                egress,
            },
        )
        .await?;
    audit(
        &s,
        &a,
        "project.created",
        Some(tenant),
        None,
        json!({"project": project.slug, "id": project.id.to_string(), "environments": project.environments}),
    );
    let view = serde_json::to_value(project_view(&s, &project)).unwrap_or(Value::Null);
    idem_store(&s, &a, &h, fp, StatusCode::CREATED, &view);
    Ok(value_resp(StatusCode::CREATED, &view))
}

/// The tenant's projects, ordered by slug.
#[utoipa::path(get, path = "/v1/projects", tag = "projects", params(PageQuery),
    responses((status = 200, body = ProjectPage)))]
pub(crate) async fn projects_list(
    State(s): State<ApiState>,
    a: Auth,
    ApiQuery(q): ApiQuery<PageQuery>,
) -> R<ProjectPage> {
    a.require_scope(Scope::ServicesRead)?;
    let tenant = a.tenant()?;
    let page = s.meta.list_projects(tenant, page_req(q.limit, q.cursor)).await?;
    Ok(Json(ProjectPage {
        items: page.items.iter().map(|p| project_view(&s, p)).collect(),
        next_cursor: page.next_cursor,
    }))
}

#[utoipa::path(get, path = "/v1/projects/{p}", tag = "projects",
    params(("p" = String, Path, description = "project slug or prj_ id")),
    responses((status = 200, body = ProjectView), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn projects_get(State(s): State<ApiState>, a: Auth, Path(p): Path<String>) -> R<ProjectView> {
    a.require_scope(Scope::ServicesRead)?;
    Ok(Json(project_view(&s, &load(&s, &a, &p).await?)))
}

/// Rename a project or replace its environment list. A service in an environment you drop makes
/// the change `409 environment_in_use`.
#[utoipa::path(patch, path = "/v1/projects/{p}", tag = "projects", request_body = PatchProjectBody,
    params(("p" = String, Path, description = "project slug or prj_ id")),
    responses((status = 200, body = ProjectView), (status = 409, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn projects_patch(
    State(s): State<ApiState>,
    a: Auth,
    Path(p): Path<String>,
    ApiJson(b): ApiJson<PatchProjectBody>,
) -> R<ProjectView> {
    a.require_scope(Scope::ServicesWrite)?;
    require_unrestricted(&a)?;
    let cur = load(&s, &a, &p).await?;
    let egress = b.egress.map(|e| e.map(rt_types::project::ProjectEgress::from));
    if let Some(Some(e)) = &egress {
        e.validate().map_err(ApiError::invalid)?;
    }
    if let Some(n) = &b.name {
        check_name(n)?;
    }
    if let Some(e) = &b.environments {
        check_environments(e)?;
        // A plan that shrank does not stop edits that do not grow the list.
        let plan = s.plans.plan_arc(cur.tenant_id);
        crate::limits::check_environment_count(&plan, e.len(), cur.environments.len())?;
        // Topics live in an environment too: dropping one that still has topics is refused.
        for gone in cur.environments.iter().filter(|x| !e.contains(x)) {
            if s.streams.count_topics_in(cur.tenant_id, cur.id, Some(gone)).await? > 0 {
                return Err(ApiError::new(
                    "environment_in_use",
                    format!("environment `{gone}` still has topics: delete them first"),
                ));
            }
        }
    }
    let updated = s
        .meta
        .update_project(
            cur.tenant_id,
            &cur.slug,
            ProjectPatch {
                name: b.name,
                environments: b.environments,
                egress,
            },
        )
        .await?;
    audit(
        &s,
        &a,
        "project.updated",
        Some(cur.tenant_id),
        None,
        json!({"project": cur.slug, "environments": updated.environments, "was": cur.environments,
            "egress": updated.egress, "previous_egress": cur.egress}),
    );
    Ok(Json(project_view(&s, &updated)))
}

/// Delete a project that has no services.
#[utoipa::path(delete, path = "/v1/projects/{p}", tag = "projects",
    params(("p" = String, Path, description = "project slug or prj_ id")),
    responses((status = 204), (status = 404, body = ErrorEnvelope), (status = 409, body = ErrorEnvelope)))]
pub(crate) async fn projects_delete(
    State(s): State<ApiState>,
    a: Auth,
    Path(p): Path<String>,
) -> Result<StatusCode, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    require_unrestricted(&a)?;
    let cur = load(&s, &a, &p).await?;
    if s.streams.count_topics_in(cur.tenant_id, cur.id, None).await? > 0 {
        return Err(ApiError::new(
            "project_not_empty",
            format!("project `{}` still has topics: delete them first", cur.slug),
        ));
    }
    s.meta.delete_project(cur.tenant_id, &cur.slug).await?;
    audit(
        &s,
        &a,
        "project.deleted",
        Some(cur.tenant_id),
        None,
        json!({"project": cur.slug}),
    );
    Ok(StatusCode::NO_CONTENT)
}

/// The environments services of the project may be in.
#[utoipa::path(get, path = "/v1/projects/{p}/environments", tag = "projects",
    params(("p" = String, Path, description = "project slug or prj_ id")),
    responses((status = 200, body = EnvironmentsView), (status = 404, body = ErrorEnvelope)))]
pub(crate) async fn environments_get(State(s): State<ApiState>, a: Auth, Path(p): Path<String>) -> R<EnvironmentsView> {
    a.require_scope(Scope::ServicesRead)?;
    let project = load(&s, &a, &p).await?;
    Ok(Json(EnvironmentsView {
        project: project.slug,
        environments: project.environments,
    }))
}

/// Add one environment to a project. Idempotent: `201` when added, `200` when already there.
#[utoipa::path(post, path = "/v1/projects/{p}/environments", tag = "projects", request_body = CreateEnvironmentBody,
    params(("p" = String, Path, description = "project slug or prj_ id")),
    responses((status = 201, body = EnvironmentsView), (status = 200, body = EnvironmentsView),
        (status = 404, body = ErrorEnvelope), (status = 422, body = ErrorEnvelope)))]
pub(crate) async fn environments_add(
    State(s): State<ApiState>,
    a: Auth,
    Path(p): Path<String>,
    ApiJson(b): ApiJson<CreateEnvironmentBody>,
) -> Result<Response, ApiError> {
    a.require_scope(Scope::ServicesWrite)?;
    require_unrestricted(&a)?;
    let cur = load(&s, &a, &p).await?;
    check_environments(std::slice::from_ref(&b.name))?;
    let mut status = StatusCode::OK;
    let mut envs = cur.environments.clone();
    if !envs.contains(&b.name) {
        let plan = s.plans.plan_arc(cur.tenant_id);
        crate::limits::check_environment_count(&plan, envs.len() + 1, envs.len())?;
        if s.meta
            .add_project_environment(cur.tenant_id, &cur.slug, &b.name)
            .await?
        {
            status = StatusCode::CREATED;
            audit(
                &s,
                &a,
                "project.updated",
                Some(cur.tenant_id),
                None,
                json!({"project": cur.slug, "environment_added": b.name}),
            );
        }
        envs = load(&s, &a, &p).await?.environments;
    }
    Ok(crate::control::json_resp(
        status,
        &EnvironmentsView {
            project: cur.slug,
            environments: envs,
        },
    ))
}

#[cfg(test)]
mod tests {
    use axum::http::{Method, StatusCode};

    use super::*;
    use crate::test_support;

    #[tokio::test]
    async fn project_tcp_policy_persists_and_null_restores_inheritance() {
        let node = test_support::node().await;
        let tenant = test_support::tenant(&node, "tcp-policy").await;
        let other = test_support::tenant(&node, "tcp-other").await;
        let (status, _, created) = node
            .call(
                Method::POST,
                "/v1/projects",
                Some(tenant),
                Some(json!({"slug":"tcp-project","egress":{"tcp_ports":[465,587]}})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{created}");
        assert_eq!(created["egress"], json!({"tcp_ports":[465,587]}));
        assert_eq!(created["effective_tcp_ports"], json!([]), "node TCP is off by default");

        let (_, _, renamed) = node
            .call(
                Method::PATCH,
                "/v1/projects/tcp-project",
                Some(tenant),
                Some(json!({"name":"Renamed"})),
            )
            .await;
        assert_eq!(renamed["egress"], created["egress"], "omitted leaves unchanged");
        let (status, _, _) = node
            .call(
                Method::PATCH,
                "/v1/projects/tcp-project",
                Some(other),
                Some(json!({"egress":null})),
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        for invalid in [
            json!({"tcp_ports":[0]}),
            json!({"tcp_ports":[65536]}),
            json!({"tcp_ports":[465],"allow_private":true}),
            json!({}),
        ] {
            let (status, _, _) = node
                .call(
                    Method::PATCH,
                    "/v1/projects/tcp-project",
                    Some(tenant),
                    Some(json!({"egress":invalid})),
                )
                .await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        }
        let (_, _, denied) = node
            .call(
                Method::PATCH,
                "/v1/projects/tcp-project",
                Some(tenant),
                Some(json!({"egress":{"tcp_ports":[]}})),
            )
            .await;
        assert_eq!(denied["egress"], json!({"tcp_ports":[]}));
        let (status, _, inherited) = node
            .call(
                Method::PATCH,
                "/v1/projects/tcp-project",
                Some(tenant),
                Some(json!({"egress":null})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{inherited}");
        assert!(inherited["egress"].is_null());
        let (_, _, reloaded) = node
            .call(Method::GET, "/v1/projects/tcp-project", Some(tenant), None)
            .await;
        assert!(reloaded["egress"].is_null());
    }

    #[tokio::test]
    async fn effective_project_ports_intersect_node_tenant_and_project() {
        struct TcpPlans;
        impl rt_sec::PlanSource for TcpPlans {
            fn plan_for(&self, _: TenantId) -> rt_types::Plan {
                rt_types::Plan {
                    egress_tcp_ports: vec![465, 587],
                    ..Default::default()
                }
            }
        }
        let mut node = test_support::node().await;
        node.state.plans = std::sync::Arc::new(TcpPlans);
        let tenant = test_support::tenant(&node, "tcp-effective").await;
        let mut cfg = (**node.state.config.load()).clone();
        cfg.egress.tcp_enabled = true;
        cfg.egress.tcp_allowed_ports = vec![2525, 587, 465, 587];
        node.state.config.store(std::sync::Arc::new(cfg));
        for (policy, expected) in [
            (json!({"tcp_ports":[587,2525]}), json!([587])),
            (json!({"tcp_ports":[]}), json!([])),
            (json!(null), json!([465, 587])),
        ] {
            let (status, _, view) = node
                .call(
                    Method::PATCH,
                    "/v1/projects/default",
                    Some(tenant),
                    Some(json!({"egress":policy})),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{view}");
            assert_eq!(view["effective_tcp_ports"], expected);
        }
    }

    #[tokio::test]
    async fn tenant_tcp_overrides_reject_null_zero_and_out_of_range_ports() {
        let node = test_support::node().await;
        let tenant = test_support::tenant(&node, "tcp-overrides").await;
        let uri = format!("/v1/tenants/{tenant}");
        for invalid in [json!(null), json!([0]), json!([65536]), json!("587")] {
            let (status, _, _) = node
                .call(
                    Method::PATCH,
                    &uri,
                    None,
                    Some(json!({"overrides":{"egress_tcp_ports":invalid}})),
                )
                .await;
            assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        }
        for ports in [json!([]), json!([465, 587])] {
            let (status, _, view) = node
                .call(
                    Method::PATCH,
                    &uri,
                    None,
                    Some(json!({"overrides":{"egress_tcp_ports":ports}})),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{view}");
            assert_eq!(view["overrides"]["egress_tcp_ports"], ports);
        }
    }

    #[test]
    fn project_patch_distinguishes_omitted_null_and_empty() {
        let omitted: PatchProjectBody = serde_json::from_value(json!({})).expect("patch");
        let inherited: PatchProjectBody = serde_json::from_value(json!({"egress":null})).expect("patch");
        let denied: PatchProjectBody = serde_json::from_value(json!({"egress":{"tcp_ports":[]}})).expect("patch");
        assert!(omitted.egress.is_none());
        assert!(matches!(inherited.egress, Some(None)));
        assert!(matches!(denied.egress, Some(Some(e)) if e.tcp_ports.is_empty()));
    }

    /// A malformed `prj_` id names no project (it is not an error to look one up).
    #[tokio::test]
    async fn a_malformed_project_id_finds_no_project() {
        let node = test_support::node().await;
        let t = test_support::tenant(&node, "acme").await;
        assert!(find_project(&node.state, t, "prj_not-a-project-id")
            .await
            .expect("lookup")
            .is_none());
    }

    /// The `default` project always exists with its own environments; any other unknown project
    /// is refused by name, and an environment outside the project's list is a validation error.
    #[tokio::test]
    async fn environments_are_checked_against_the_project_that_names_them() {
        let node = test_support::node().await;
        let t = test_support::tenant(&node, "acme").await;
        let env = rt_types::default_project_environments().remove(0);
        check_environment_in_project(&node.state, t, rt_types::DEFAULT_PROJECT, &env)
            .await
            .expect("default environment");

        let e = check_environment_in_project(&node.state, t, rt_types::DEFAULT_PROJECT, "not-a-default")
            .await
            .expect_err("not one of the default project's environments");
        assert_eq!(e.code, "validation_failed");

        let e = check_environment_in_project(&node.state, t, "ghost", &env)
            .await
            .expect_err("no such project");
        assert_eq!(e.code, "validation_failed");
        assert_eq!(e.details["project"], "ghost");
    }

    /// A request that names no project gets `default`; an unknown name is refused with its name.
    #[tokio::test]
    async fn a_request_without_a_project_lands_in_default_and_unknown_names_are_refused() {
        let node = test_support::node().await;
        let t = test_support::tenant(&node, "acme").await;
        assert_eq!(
            project_slug_of(&node.state, t, None).await.expect("default"),
            rt_types::default_project()
        );
        let e = project_slug_of(&node.state, t, Some("ghost"))
            .await
            .expect_err("unknown project");
        assert_eq!(e.details["project"], "ghost");
    }

    /// A repeated `POST /v1/projects` with the same `Idempotency-Key` answers the first response
    /// and creates nothing new.
    #[tokio::test]
    async fn a_repeated_project_create_with_the_same_key_replays_the_first_answer() {
        let node = test_support::node().await;
        let t = test_support::tenant(&node, "acme").await;
        let body = serde_json::json!({"slug": "shop"});
        let headers = [("idempotency-key", "create-shop-1")];
        let (first, _, one) = node
            .call_with(Method::POST, "/v1/projects", Some(t), &headers, Some(body.clone()))
            .await;
        assert_eq!(first, StatusCode::CREATED, "{one}");
        let (second, _, two) = node
            .call_with(Method::POST, "/v1/projects", Some(t), &headers, Some(body))
            .await;
        assert_eq!(second, StatusCode::CREATED);
        assert_eq!(one, two, "the replay is the stored answer");
        let (_, _, listed) = node.call(Method::GET, "/v1/projects", Some(t), None).await;
        let shops = listed["items"]
            .as_array()
            .expect("items")
            .iter()
            .filter(|p| p["slug"] == "shop")
            .count();
        assert_eq!(shops, 1, "the replay created nothing");
    }

    /// Adding an environment is idempotent (201 then 200), rejects bad labels, and the services
    /// list filters by owner only for the operator.
    #[tokio::test]
    async fn environments_are_added_once_and_services_list_filters_by_tenant() {
        let node = test_support::node().await;
        let t = test_support::tenant(&node, "acme").await;
        let other = test_support::tenant(&node, "other").await;
        let (st, _, body) = node
            .call(
                Method::POST,
                "/v1/projects/default/environments",
                Some(t),
                Some(serde_json::json!({"name": "staging"})),
            )
            .await;
        assert_eq!(st, StatusCode::CREATED, "{body}");
        assert!(body["environments"]
            .as_array()
            .expect("envs")
            .iter()
            .any(|e| e == "staging"));
        let (st, _, again) = node
            .call(
                Method::POST,
                "/v1/projects/default/environments",
                Some(t),
                Some(serde_json::json!({"name": "staging"})),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body, again);
        let (st, _, _) = node
            .call(
                Method::POST,
                "/v1/projects/default/environments",
                Some(t),
                Some(serde_json::json!({"name": "Bad Name"})),
            )
            .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);

        test_support::service(&node, t, "a-svc", serde_json::json!({})).await;
        test_support::service(&node, other, "b-svc", serde_json::json!({})).await;
        let (st, _, list) = node
            .call(Method::GET, &format!("/v1/services?tenant={t}"), None, None)
            .await;
        assert_eq!(st, StatusCode::OK, "{list}");
        let slugs: Vec<_> = list["items"]
            .as_array()
            .expect("items")
            .iter()
            .map(|x| x["slug"].clone())
            .collect();
        assert_eq!(slugs, vec![serde_json::json!("a-svc")]);
    }
}
