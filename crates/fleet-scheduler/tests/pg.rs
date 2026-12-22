//! The Postgres store against a real database: FLEET_TEST_PG_URL (a database the test
//! may fill: it makes and drops the schemas `fresh` and `incompatible`). Skipped without it.

use fleet_proto::fleet::v1::ProofKind;
use fleet_proto::stage::v1::Status as StageStatus;
use fleet_scheduler::quota::{Allocation, Quota};
use fleet_scheduler::store::SYSTEM_NAMESPACE;
use fleet_scheduler::store::{App, ProofJob, ProofJobFilter, ProofJobState, Namespace, PgStore, Store, Token};
use sqlx::{Executor, PgPool, Row};

/// An incomplete development schema requires explicit recovery, never invented identities.
const INCOMPATIBLE_SCHEMA: &str = r#"
CREATE TABLE fleet_schema (version INT PRIMARY KEY, applied_ms BIGINT NOT NULL);
INSERT INTO fleet_schema VALUES(9, 0);
CREATE TABLE fleet_jobs (id TEXT PRIMARY KEY, owner TEXT);
INSERT INTO fleet_jobs VALUES('unowned', NULL);
"#;

fn url() -> Option<String> {
    std::env::var("FLEET_TEST_PG_URL").ok()
}

fn in_schema(url: &str, schema: &str) -> String {
    let sep = if url.contains('?') { '&' } else { '?' };
    format!("{url}{sep}options=-c%20search_path%3D{schema}")
}

#[tokio::test]
async fn router_control_survives_restart_and_serializes_concurrent_changes() {
    use fleet_proto::model::v1::{RouterControl, RouterAuthorization, RouterAccessPolicy, RouterSubjectRevocation};
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "router_sync").await;
    let db = in_schema(&url, "router_sync");
    let store = PgStore::connect(&db).await.unwrap();
    // Exercise the production 16 -> current migration without touching old jobs,
    // tokens or allocations. Reuse the existing schema compatibility checks.
    sqlx::raw_sql("DROP TABLE router_sync.fleet_routers;
        DELETE FROM router_sync.fleet_schema; INSERT INTO router_sync.fleet_schema VALUES(16,0);
        ALTER TABLE router_sync.fleet_tokens DROP CONSTRAINT fleet_tokens_permissions_known,
        ADD CONSTRAINT fleet_tokens_permissions_known CHECK(permissions <@ ARRAY['read','submit','manage','admin']::text[]);")
        .execute(&admin).await.unwrap();
    drop(store);
    let store = PgStore::connect(&db).await.unwrap();
    let state = RouterControl {router_id:"edge-a".into(),issuer:"gateway".into(),epoch:"ab".repeat(16),
        token_id:"cd".repeat(16),namespace:SYSTEM_NAMESPACE.into(),
        authorization:Some(RouterAuthorization {revision:2,policies:vec![RouterAccessPolicy {
            namespace:"12".repeat(16),workload:"agent".into(),service:"chat".into(),version:1,sha256:"34".repeat(32),enabled:true}],
            revoked_subjects:vec![RouterSubjectRevocation {namespace:"12".repeat(16),principal:"56".repeat(32),session:Some("78".repeat(32)),application_only:Some(true),expires_at:None}],..Default::default()}),
        delivered_authorization_revision:Some(2),..Default::default()};
    assert!(store.save_router_control(None,&state).await.unwrap());
    assert!(!store.save_router_control(None,&state).await.unwrap());
    let mut duplicate = state.clone(); duplicate.router_id = "edge-b".into();
    assert!(store.save_router_control(None,&duplicate).await.unwrap_err().is::<fleet_scheduler::store::RouterTokenInUse>());
    let mut left = state.clone(); left.revoked_routes.push("ab".repeat(32));
    let mut right = state.clone(); right.revoked_routes.push("cd".repeat(32));
    let (a,b) = tokio::join!(store.save_router_control(Some(&state),&left),store.save_router_control(Some(&state),&right));
    assert_ne!(a.unwrap(),b.unwrap(), "only one writer may replace a given version");
    let saved = store.router_control("edge-a").await.unwrap().unwrap();
    assert_eq!(saved.revoked_routes.len(),1);
    drop(store);
    let recovered = PgStore::connect(&db).await.unwrap();
    assert_eq!(recovered.router_control("edge-a").await.unwrap(),Some(saved.clone()));
    let mut acknowledged = saved.clone();
    acknowledged.applied_authorization_revision=Some(2);
    acknowledged.delivered_revision=1; acknowledged.applied_revision=Some(1); acknowledged.applied_ms=Some(123);
    assert!(recovered.save_router_control(Some(&saved),&acknowledged).await.unwrap());
    assert!(!recovered.save_router_control(Some(&saved),&saved).await.unwrap());
    assert_eq!(recovered.router_control("edge-a").await.unwrap().unwrap(), acknowledged);
    admin.execute("DROP SCHEMA router_sync CASCADE").await.unwrap();
}

#[tokio::test]
async fn schema_17_through_19_router_rows_remain_writable_after_upgrade() {
    use fleet_proto::model::v1::{RouterControl, RouterAuthorization, RouterAccessPolicy};
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    for version in [17, 18, 19] {
        let schema = format!("router_upgrade_{version}");
        fresh_schema(&admin, &schema).await;
        let db = in_schema(&url, &schema);
        let store = PgStore::connect(&db).await.unwrap();
        let original = job("existing-proof", ProofJobState::Succeeded);
        store.upsert(&original).await.unwrap();
        let mut state = RouterControl {router_id:"old-router".into(),issuer:"gateway".into(),epoch:"ab".repeat(16),
            token_id:"cd".repeat(16),namespace:SYSTEM_NAMESPACE.into(),revoked_routes:vec!["ef".repeat(32)],
            delivered_revision:1,applied_revision:Some(1),applied_ms:Some(1),..Default::default()};
        if version >= 18 {
            state.authorization=Some(RouterAuthorization {revision:1,policies:vec![RouterAccessPolicy {
                namespace:SYSTEM_NAMESPACE.into(),workload:"*".into(),service:"chat".into(),version:1,sha256:"12".repeat(32),enabled:true}],
                revoked_subjects:vec![],..Default::default()});
            state.delivered_authorization_revision=Some(1);
        }
        let mut old = serde_json::to_value(&state).unwrap();
        if version < 19 { old.as_object_mut().unwrap().remove("capabilities"); }
        if version == 17 {
            for field in ["authorization","delivered_authorization_revision","applied_authorization_revision"] {
                old.as_object_mut().unwrap().remove(field);
            }
        }
        let pool=PgPool::connect(&db).await.unwrap();
        sqlx::query("INSERT INTO fleet_routers(id,state) VALUES($1,$2)").bind(&state.router_id).bind(old).execute(&pool).await.unwrap();
        sqlx::query("UPDATE fleet_schema SET version=$1").bind(version).execute(&pool).await.unwrap();
        drop(store);
        let upgraded=PgStore::connect(&db).await.unwrap();
        let loaded=upgraded.router_control(&state.router_id).await.unwrap().unwrap();
        assert_eq!(loaded,state);
        let persisted:serde_json::Value=sqlx::query_scalar("SELECT state FROM fleet_routers WHERE id=$1")
            .bind(&state.router_id).fetch_one(&pool).await.unwrap();
        assert_eq!(persisted,serde_json::to_value(&loaded).unwrap(), "CAS compares the actual stored JSONB");
        let mut next=loaded.clone();
        next.revoked_routes.push("34".repeat(32));
        next.delivered_revision=2; next.applied_revision=Some(2); next.applied_ms=Some(2);
        assert!(upgraded.save_router_control(Some(&loaded),&next).await.unwrap());
        assert!(!upgraded.save_router_control(Some(&loaded),&state).await.unwrap(), "stale writers still lose");
        assert_eq!(upgraded.get(&original.id).await.unwrap(),Some(original));
        assert_eq!(sqlx::query_scalar::<_,i32>("SELECT max(version) FROM fleet_schema").fetch_one(&pool).await.unwrap(),22);
        assert_eq!(PgStore::connect(&db).await.unwrap().router_control(&state.router_id).await.unwrap(),Some(next));
        admin.execute(format!("DROP SCHEMA {schema} CASCADE").as_str()).await.unwrap();
    }
}

#[tokio::test]
async fn postgres_namespace_suspension_withdraws_every_router_policy_and_retains_revocations() {
    use fleet_proto::model::v1::{RouterControl, RouterAuthorization, RouterAccessPolicy, RouterSubjectRevocation};
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin,"router_suspension").await;
    let db=in_schema(&url,"router_suspension");
    let store=PgStore::connect(&db).await.unwrap();
    let other="11".repeat(16);
    store.add_namespace(&Namespace {id:other.clone(),name:"other".into(),..Default::default()}).await.unwrap();
    let policy=|namespace:String|RouterAccessPolicy {namespace,workload:"agent".into(),service:"chat".into(),version:1,sha256:"ab".repeat(32),enabled:true};
    let state=RouterControl {router_id:"one".into(),issuer:"gateway".into(),epoch:"ab".repeat(16),token_id:"cd".repeat(16),namespace:SYSTEM_NAMESPACE.into(),
        authorization:Some(RouterAuthorization {revision:2,policies:vec![policy(SYSTEM_NAMESPACE.into()),policy(other.clone())],
            revoked_subjects:vec![RouterSubjectRevocation {namespace:other.clone(),principal:"22".repeat(32),session:None,application_only:None,expires_at:None}],..Default::default()}),..Default::default()};
    assert!(store.save_router_control(None,&state).await.unwrap());
    let mut second=state.clone(); second.router_id="two".into();
    // Simulate a pre-upgrade duplicate binding. New enrollment rejects it, but
    // existing rows must remain writable for suspension and credential repair.
    let pool=PgPool::connect(&db).await.unwrap();
    sqlx::query("INSERT INTO fleet_routers(id,state) VALUES($1,$2)")
        .bind(&second.router_id).bind(serde_json::to_value(&second).unwrap()).execute(&pool).await.unwrap();
    store.suspend_namespace(&other,Some(1)).await.unwrap();
    store.suspend_namespace(&other,Some(2)).await.unwrap(); // idempotent withdrawal
    store.suspend_namespace(&other,None).await.unwrap();
    let recovered=PgStore::connect(&db).await.unwrap();
    for id in ["one","two"] {
        let next=recovered.router_control(id).await.unwrap().unwrap();
        let auth=next.authorization.as_ref().unwrap();
        assert_eq!(auth.revision,3);
        assert!(auth.policies[0].enabled);
        assert!(!auth.policies[1].enabled);
        assert_eq!(auth.policies[1].version,2);
        assert_eq!(auth.revoked_subjects,state.authorization.as_ref().unwrap().revoked_subjects);
        assert!(recovered.save_router_control(Some(&next),&next).await.unwrap());
    }
    admin.execute("DROP SCHEMA router_suspension CASCADE").await.unwrap();
}

async fn fresh_schema(admin: &PgPool, name: &str) {
    admin.execute(format!("DROP SCHEMA IF EXISTS {name} CASCADE; CREATE SCHEMA {name}").as_str()).await.unwrap();
}

/// Columns, constraints and indexes of a schema's tables, without the schema's name.
async fn ddl(admin: &PgPool, schema: &str) -> Vec<String> {
    let q = format!(
        "SELECT 'col ' || table_name || '.' || column_name || ' ' || data_type || ' ' || is_nullable || ' ' ||
                coalesce(column_default, '-') AS d
           FROM information_schema.columns WHERE table_schema = '{schema}'
         UNION ALL
         SELECT 'con ' || conrelid::regclass::text || ' ' || conname || ' ' || pg_get_constraintdef(oid)
           FROM pg_constraint WHERE connamespace = '{schema}'::regnamespace
         UNION ALL
         SELECT 'idx ' || indexname || ' ' || indexdef FROM pg_indexes WHERE schemaname = '{schema}'
         UNION ALL
         SELECT 'cmt ' || c.relname || '.' || coalesce(a.attname, '') || ' ' || d.description
           FROM pg_description d JOIN pg_class c ON c.oid = d.objoid
           LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = d.objsubid AND d.objsubid > 0
          WHERE c.relnamespace = '{schema}'::regnamespace AND c.relname <> 'fleet_schema'
         ORDER BY 1"
    );
    let rows = sqlx::query(&q).fetch_all(admin).await.unwrap();
    rows.iter()
        .map(|r| r.get::<String, _>("d").replace(&format!("{schema}."), ""))
        .collect()
}

/// A registration of `name` (program `elf_id`) with the default policy.
fn app(namespace: &str, name: &str, elf_id: &str, created_ms: u64, priority: i32) -> App {
    App {
        namespace: namespace.into(), name: name.into(), elf_id: elf_id.into(), created_ms, priority,
        class: "batch".into(), anchor: "none".into(), max_queued: 64, ..Default::default()
    }
}

fn job(id: &str, state: ProofJobState) -> ProofJob {
    ProofJob { reported_by: None, zkm_version: None,
                inputs: None, outputs: None,
        owner: "ab".repeat(20),
        namespace: SYSTEM_NAMESPACE.into(),
        tag: String::new(),
        client_id: id.into(),
        id: id.into(),
        app: "goat".into(),
        elf_id: "b".repeat(64),
        kind: ProofKind::Groth16 as i32,
        priority: 0,
        state: state as i32,
        fail_status: (state == ProofJobState::Failed).then_some(StageStatus::InternalError as i32),
        error: String::new(),
        node: Some("g0".into()),
        attempts: 1,
        failed_on: vec!["g1".into()],
        cycles: 3,
        prove_ms: 9,
        created_ms: 2000,
        started_ms: Some(2001),
        finished_ms: state.is_terminal().then_some(2002),
    }
}

async fn check_job_identity(store: &dyn Store) {
    let mut original = job("immutable", ProofJobState::Running);
    let reference = fleet_proto::fleet::v1::ArtifactRef { uri:"file:///app/input".into(), sha256:"b".repeat(64), size:3,
    };
    original.inputs = Some(fleet_proto::fleet::v1::ProofInputs {input:Some(reference.clone()),elf:Some(reference.clone()),output_root:"file:///app/outputs".into(),
    });
    store.upsert(&original).await.unwrap();
    assert!(store.recent(&ProofJobFilter::default(),usize::MAX).await.unwrap().iter().any(|j|j.id==original.id),
        "unbounded drain queries must not produce a negative Postgres LIMIT");
    let mut changed = original.clone();
    changed.owner = "ff".repeat(20);
    changed.namespace = "1".repeat(32);
    changed.tag = "scope=other".into();
    changed.client_id = "replacement".into();
    changed.app = "eth".into();
    changed.elf_id = "a".repeat(64);
    changed.kind = ProofKind::Core as i32;
    changed.priority = 99;
    changed.created_ms += 1;
    changed.inputs.as_mut().unwrap().elf.as_mut().unwrap().sha256 = "a".repeat(64);
    changed.inputs.as_mut().unwrap().input.as_mut().unwrap().uri = "file:///replacement".into();
    changed.outputs = Some(fleet_proto::fleet::v1::ProofOutputs {machine: String::new(), proof:Some(reference.clone()),public_values:Some(reference),
    });
    changed.state = ProofJobState::Succeeded as i32;
    changed.finished_ms = Some(2003);
    store.upsert(&changed).await.unwrap();
    let restored = store.get(&original.id).await.unwrap().unwrap();
    assert_eq!((&restored.owner, &restored.namespace, &restored.tag, &restored.client_id),
        (&original.owner, &original.namespace, &original.tag, &original.client_id));
    assert_eq!((&restored.app, &restored.elf_id, restored.kind, restored.created_ms),
        (&original.app, &original.elf_id, original.kind, original.created_ms));
    assert_eq!(restored.inputs, original.inputs, "input references are immutable");
    assert_eq!(restored.outputs, changed.outputs, "completion metadata survives storage");
    assert_eq!(restored.priority, original.priority);
    assert_eq!(restored.state(), ProofJobState::Succeeded, "execution state can change");
    assert_eq!(restored.finished_ms, Some(2003));
    let mut duplicate = original.clone();
    duplicate.id = "duplicate-identity".into();
    assert!(store.upsert(&duplicate).await.is_err(), "client ID is unique within namespace and tag");
    for field in ["owner", "namespace", "client_id", "tag", "finished_ms"] {
        let mut invalid = job("invalid", ProofJobState::Queued);
        match field {
            "owner" => invalid.owner.clear(),
            "namespace" => invalid.namespace.clear(),
            "client_id" => invalid.client_id.clear(),
            "tag" => invalid.tag = "Bad Tag".into(),
            _ => invalid.finished_ms = Some(1),
        }
        assert!(store.upsert(&invalid).await.is_err(), "accepted invalid {field}");
        assert!(store.get("invalid").await.unwrap().is_none());
    }
}

#[tokio::test]
async fn memory_store_preserves_job_identity_and_validates_fields() {
    let store = fleet_scheduler::store::MemoryStore::default();
    check_job_identity(&store).await;
    check_registered_app_inventory(&store).await;
}

async fn check_registered_app_inventory(store: &dyn Store) {
    let mut rejected = job("unregistered-attempt", ProofJobState::Failed);
    rejected.fail_status = Some(StageStatus::InvalidParameter as i32);
    rejected.app = "unregistered".into();
    rejected.elf_id = "c".repeat(64);
    store.upsert(&rejected).await.unwrap();
    assert!(!store.apps().await.unwrap().iter().any(|a| a.name == rejected.app));
    assert!(store.get(&rejected.id).await.unwrap().is_some(), "rejected requests remain in job history");
    assert!(store.add_app(&app(SYSTEM_NAMESPACE, &rejected.app, &rejected.elf_id, 3000, 0)).await.unwrap());
    let registered = store.apps().await.unwrap().into_iter().find(|a| a.name == rejected.app).unwrap();
    assert_eq!((registered.jobs, registered.failed, registered.created_ms), (1, 1, 3000));
    store.delete_app(SYSTEM_NAMESPACE, &rejected.app).await.unwrap();
    assert!(!store.apps().await.unwrap().iter().any(|a| a.name == rejected.app));
    check_referenced_files(store).await;
}

/// A job's input and ELF are the files `referenced` names; its outputs and other files aren't.
async fn check_referenced_files(store: &dyn Store) {
    use fleet_proto::fleet::v1::{ArtifactRef, ProofInputs};
    let file = |path: &str, sha: &str| ArtifactRef { uri: format!("file:///store/{path}"), sha256: sha.into(), size: 1 };
    let mut j = job("with-files", ProofJobState::Failed);
    j.inputs = Some(ProofInputs { input: Some(file("inputs/i1", &"1".repeat(64))), elf: Some(file("elf/e", &j.elf_id)),
        output_root: "file:///store/outputs".into() });
    store.upsert(&j).await.unwrap();
    let asked = ["inputs/i1", "elf/e", "inputs/i2", "outputs"].map(|p| format!("file:///store/{p}"));
    let mut found: Vec<String> = store.referenced(&asked).await.unwrap().into_iter().collect();
    found.sort();
    assert_eq!(found, vec!["file:///store/elf/e", "file:///store/inputs/i1"]);
    assert!(store.referenced(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn fresh_schema_requires_complete_job_identity() {
    let Some(url) = url() else {
        tracing::warn!("FLEET_TEST_PG_URL unset: skipped");
        return;
    };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "fresh").await;
    fresh_schema(&admin, "incompatible").await;
    let mig = PgPool::connect(&in_schema(&url, "incompatible")).await.unwrap();
    sqlx::raw_sql(INCOMPATIBLE_SCHEMA).execute(&mig).await.unwrap();

    let fresh = PgStore::connect(&in_schema(&url, "fresh")).await.unwrap();
    let error = PgStore::connect(&in_schema(&url, "incompatible")).await.err().expect("old ownerless jobs require an explicit compatible recovery");
    assert!(error.to_string().contains("compatible scheduler or restore a verified backup"), "{error:#}");
    let owner: Option<String> = sqlx::query_scalar("SELECT owner FROM incompatible.fleet_jobs WHERE id='unowned'").fetch_one(&admin).await.unwrap();
    assert!(owner.is_none(), "startup does not backfill an invented owner");
    let before = ddl(&admin, "fresh").await;
    PgStore::connect(&in_schema(&url, "fresh")).await.unwrap();
    assert_eq!(before, ddl(&admin, "fresh").await, "restart preserves the schema");
    let versions: Vec<i32> = sqlx::query_scalar("SELECT version FROM fresh.fleet_schema").fetch_all(&admin).await.unwrap();
    assert_eq!(versions, vec![22]);

    let bb = "b".repeat(64);
    for store in [&fresh] {
        assert!(store.add_app(&app(SYSTEM_NAMESPACE, "goat", &bb, 1999, 0)).await.unwrap());
        assert!(!store.add_app(&app(SYSTEM_NAMESPACE, "goat", &"d".repeat(64), 2000, 0)).await.unwrap(), "a name is registered once");
        assert!(!store.add_app(&app(SYSTEM_NAMESPACE, "goat-again", &bb, 2000, 0)).await.unwrap(), "a program is one app of a namespace");
        let fresh_app = store.apps().await.unwrap().into_iter().find(|a| a.elf_id == bb).unwrap();
        assert_eq!((fresh_app.jobs, fresh_app.created_ms, fresh_app.last_created_ms), (0, 1999, None), "listed with no job yet");
        store.upsert(&job("g1", ProofJobState::Running)).await.unwrap();
        let mut failed = job("g2", ProofJobState::Failed);
        failed.fail_status = Some(StageStatus::SnarkError as i32);
        store.upsert(&failed).await.unwrap();
        store.upsert(&failed).await.unwrap();
        let active = store
            .recent(&ProofJobFilter { tag: None, namespace: None, owner: None, app: Some("goat".into()), active: true,
                }, 10,
            )
            .await
            .unwrap();
        assert_eq!(active.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), vec!["g1"]);
        let apps = store.apps().await.unwrap();
        let goat = apps.iter().find(|a| a.name == "goat").unwrap();
        assert_eq!((goat.jobs, goat.active, goat.failed), (2, 1, 1));
        assert_eq!((goat.class.as_str(), goat.anchor.as_str(), goat.max_queued), ("batch", "none", 64));
        store.set_app_disabled(SYSTEM_NAMESPACE, "goat", true, 5).await.unwrap();
        assert!(store.apps().await.unwrap().iter().find(|a| a.name == "goat").unwrap().disabled);
        store.set_app_disabled(SYSTEM_NAMESPACE, "goat", false, 7).await.unwrap();
        assert!(!store.apps().await.unwrap().iter().find(|a| a.name == "goat").unwrap().disabled);
        assert_eq!(store.delete_app(SYSTEM_NAMESPACE, "goat").await.unwrap().iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), vec!["g2"], "the running one stays");
        assert!(!store.apps().await.unwrap().iter().any(|a| a.name == "goat"), "the app is gone");
        assert_eq!(store.incomplete().await.unwrap().iter().filter(|j| j.id == "g1").count(), 1);
    }
    // what the constraints refuse
    let bad = [
        "INSERT INTO fresh.fleet_jobs (id, app, elf_id, kind, state, created_ms, owner, namespace, tag, client_id) VALUES ('b1', 't', 'e', 'core', 'done', 1, repeat('a',40), repeat('0',32), '', 'b1')",
        "INSERT INTO fresh.fleet_jobs (id, app, elf_id, kind, state, created_ms, finished_ms, owner, namespace, tag, client_id) VALUES ('b2', 't', 'e', 'core', 'failed', 1, 2, repeat('a',40), repeat('0',32), '', 'b2')",
        "INSERT INTO fresh.fleet_jobs (id, app, elf_id, kind, state, created_ms, owner, namespace, tag, client_id) VALUES ('b3', 't', 'e', 'core', 'succeeded', 1, repeat('a',40), repeat('0',32), '', 'b3')",
        "INSERT INTO fresh.fleet_tokens (id, address, created_ms) VALUES (repeat('1', 32), '0xABC', 1)",
        "INSERT INTO fresh.fleet_tokens (id, address, created_ms, permissions) VALUES (repeat('2', 32), repeat('2', 40), 1, '{read,root}')",
        "INSERT INTO fresh.fleet_tokens (id, address, created_ms) VALUES (repeat('3', 32), repeat('3', 40), 1)",
        "INSERT INTO fresh.fleet_tokens (id, address, created_ms, namespace, permissions) VALUES (repeat('4', 32), repeat('4', 40), 1, repeat('0',32), '{admin}')",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace) VALUES ('', repeat('a', 64), 1, repeat('0',32))",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace) VALUES ('t/e', repeat('a', 64), 1, repeat('0',32))",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace) VALUES ('t', 'abc', 1, repeat('0',32))",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace, class) VALUES ('t', repeat('a', 64), 1, repeat('0',32), 'fast')",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace, backends) VALUES ('t', repeat('a', 64), 1, repeat('0',32), '{tpu}')",
        "INSERT INTO fresh.fleet_apps (name, elf_id, created_ms, namespace, max_queued) VALUES ('t', repeat('a', 64), 1, repeat('0',32), 0)",
    ];
    for sql in bad {
        assert!(sqlx::query(sql).execute(&admin).await.is_err(), "accepted: {sql}");
    }
    let c = Token { id: "84".repeat(16), address: "84".repeat(20), label: String::new(), created_ms: 1, revoked_ms: None, token_hash: Some("84".repeat(32)), tag: None, namespace: None, permissions: vec!["admin".into()],
    };
    fresh.add_token(&c).await.unwrap();

    let namespace = Namespace { tag_quotas: Default::default(), quota: Default::default(), id: "1".repeat(32), name: "alice".into(), created_ms: 1, suspended_ms: None,
    };
    fresh.add_namespace(&namespace).await.unwrap();
    check_job_identity(&fresh).await;
    check_registered_app_inventory(&fresh).await;
    let shared_elf = "a".repeat(64);
    assert!(fresh.add_app(&app("missing-namespace", "goat", &shared_elf, 1, 0)).await.is_err());
    fresh.add_app(&app(SYSTEM_NAMESPACE, "goat", &shared_elf, 1, 0)).await.unwrap();
    let mut policy = app(&namespace.id, "goat", &shared_elf, 1, 7);
    (policy.class, policy.anchor, policy.backends, policy.zkm_version, policy.max_queued) =
        ("latency".into(), "exclusive".into(), vec!["cuda".into()], Some("v1.2".into()), 3);
    fresh.add_app(&policy).await.unwrap();
    fresh.set_app_disabled(&namespace.id, "goat", true, 2).await.unwrap();
    let app_priority = |apps: Vec<fleet_scheduler::store::App>| {
        apps.into_iter()
        .find(|a| a.namespace == namespace.id && a.elf_id == shared_elf).unwrap().priority
    };
    assert_eq!(app_priority(fresh.apps().await.unwrap()), 7);
    fresh.set_app_priority(&namespace.id, "goat", -5).await.unwrap();
    let reopened = PgStore::connect(&in_schema(&url, "fresh")).await.unwrap();
    assert_eq!(app_priority(reopened.apps().await.unwrap()), -5);

    let registered = fresh.apps().await.unwrap();
    let mine = registered.iter().find(|a| a.namespace == namespace.id).unwrap();
    assert_eq!((mine.disabled, mine.class.as_str(), mine.anchor.as_str(), mine.backends.clone(), mine.zkm_version.as_deref(), mine.max_queued),
        (true, "latency", "exclusive", vec!["cuda".to_string()], Some("v1.2"), 3));
    assert!(registered.iter().any(|a| a.namespace == SYSTEM_NAMESPACE && a.name == "goat" && !a.disabled));
    fresh.delete_app(&namespace.id, "goat").await.unwrap();
    assert!(fresh.apps().await.unwrap().iter().any(|a| a.namespace == SYSTEM_NAMESPACE && a.name == "goat"));
    let mut owned = job("owned", ProofJobState::Running);
    owned.namespace = namespace.id.clone();
    owned.tag = String::new();
    owned.client_id = "local-id".into();
    owned.owner = c.address.clone();
    fresh.upsert(&owned).await.unwrap();
    assert_eq!(fresh.get("owned").await.unwrap().unwrap().owner, c.address);
    owned.owner = "ff".repeat(20);
    fresh.upsert(&owned).await.unwrap();
    assert_eq!(fresh.get("owned").await.unwrap().unwrap().owner, c.address, "ownership is immutable on update");
    let filtered = fresh.recent(&ProofJobFilter { tag: None, namespace: None, owner: Some(c.address.clone()), ..Default::default() }, 1,
        ).await.unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].id, "owned");
    let scoped = Token { id: "85".repeat(16), namespace: Some(namespace.id.clone()), tag: None, address: "85".repeat(20), token_hash: Some("ab".repeat(32)), permissions: vec!["read".into()], ..c.clone() };
    fresh.add_token(&scoped).await.unwrap();
    let restored = fresh.tokens().await.unwrap().into_iter().find(|r| r.address == scoped.address).unwrap();
    assert_eq!(restored.token_hash, scoped.token_hash);
    assert!(serde_json::to_value(&restored).unwrap().get("token_hash").is_none());
    assert_eq!(fresh.namespace_job(&namespace.id, None, "local-id").await.unwrap().unwrap().id, "owned");
    let cap = Quota { gpus: Some(0.5), cpus: Some(4.0),
    };
    fresh.set_quota(&namespace.id, &cap).await.unwrap();
    let allocation = Allocation { id:"job:indefinite".into(), namespace:namespace.id.clone(), tag:None, gpus:0.5, cpus:4.0,
    };
    fresh.reserve(&allocation).await.unwrap();
    let restarted = PgStore::connect(&in_schema(&url, "fresh")).await.unwrap();
    assert_eq!(restarted.namespaces().await.unwrap()[0].quota.gpus, Some(0.5));
    assert_eq!(restarted.allocations().await.unwrap()[0].id, "job:indefinite", "no time expiry; allocation survives a restart");
    restarted.release("job:indefinite").await.unwrap();
    assert!(fresh.allocations().await.unwrap().is_empty());
    let mut research=owned.clone(); research.id="research-owned".into(); research.tag="scope=research".into();
    fresh.upsert(&research).await.unwrap();
    assert_eq!(fresh.namespace_job(&namespace.id,Some("scope=research"),"local-id").await.unwrap().unwrap().id,"research-owned");
    assert_eq!(fresh.recent(&ProofJobFilter { namespace:Some(namespace.id.clone()),tag:Some("scope=research".into()),..Default::default() },10).await.unwrap().len(),1);
    fresh.set_tag_quota(&namespace.id,"scope=research",&cap).await.unwrap();
    let tag_store=PgStore::connect(&in_schema(&url,"fresh")).await.unwrap();
    assert_eq!(tag_store.namespaces().await.unwrap()[0].tag_quotas["scope=research"].gpus,Some(0.5));

    fresh.suspend_namespace(&namespace.id, Some(99)).await.unwrap();
    assert_eq!(fresh.namespaces().await.unwrap()[0].suspended_ms, Some(99));

    // Direct SQL cannot bypass required identity, even when application validation is skipped.
    for column in ["owner", "namespace", "tag", "client_id"] {
        let sql = format!("UPDATE fresh.fleet_jobs SET {column}=NULL WHERE id='owned'");
        assert!(sqlx::query(&sql).execute(&admin).await.is_err(), "nullable {column}");
    }
    for (column, value) in [("owner", "''"), ("owner", "'0xABC'"), ("tag", "'Invalid Tag'"), ("client_id", "''"),
    ] {
        let sql = format!("UPDATE fresh.fleet_jobs SET {column}={value} WHERE id='owned'");
        assert!(sqlx::query(&sql).execute(&admin).await.is_err(), "accepted {column}={value}");
    }
    let mut duplicate = job("duplicate", ProofJobState::Queued);
    duplicate.namespace = namespace.id.clone();
    duplicate.client_id = "local-id".into();
    assert!(fresh.upsert(&duplicate).await.is_err(), "untagged client IDs are unique within a namespace");
    mig.close().await;
    admin.execute("DROP SCHEMA fresh CASCADE; DROP SCHEMA incompatible CASCADE").await.unwrap();
}

#[tokio::test]
async fn postgres_allows_only_one_scheduler_leader_per_database() {
    let Some(url) = url() else {
        tracing::warn!("FLEET_TEST_PG_URL unset: skipped");
        return;
    };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "leader").await;
    let scoped = in_schema(&url, "leader");
    let first = PgStore::connect(&scoped).await.unwrap();
    let lock = first.acquire_leader_lock().await.unwrap();
    let second = PgStore::connect(&scoped).await.unwrap();
    let mut waiting = Box::pin(second.acquire_leader_lock());
    let wait = std::time::Duration::from_secs(1);
    assert!(tokio::time::timeout(wait, &mut waiting).await.is_err(), "two schedulers hold one lock");
    // The next scheduler goes on once the one it replaces is gone.
    drop(lock);
    drop(first);
    tokio::time::timeout(wait * 10, waiting).await.unwrap().unwrap();
}

#[tokio::test]
async fn incompatible_schema_is_rejected_without_changing_jobs() {
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    for version in [12, 13] {
        let schema = format!("unsupported_{version}");
        fresh_schema(&admin, &schema).await;
        let db = in_schema(&url, &schema);
        let store = PgStore::connect(&db).await.unwrap();
        let original = job("saved-proof", ProofJobState::Succeeded);
        store.upsert(&original).await.unwrap();
        let pool = PgPool::connect(&db).await.unwrap();
        sqlx::query("UPDATE fleet_schema SET version=$1").bind(version).execute(&pool).await.unwrap();
        let before = ddl(&admin, &schema).await;
        assert!(PgStore::connect(&db).await.err().unwrap().to_string().contains("compatible scheduler or restore a verified backup"));
        assert_eq!(before, ddl(&admin, &schema).await);
        assert_eq!(store.get(&original.id).await.unwrap().unwrap().owner, original.owner);
        let saved_version: i32 = sqlx::query_scalar("SELECT max(version) FROM fleet_schema").fetch_one(&pool).await.unwrap();
        assert_eq!(saved_version, version);
    }
}

#[tokio::test]
async fn postgres_validates_key_value_tags_for_jobs_tokens_and_allocations() {
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "tags").await;
    let db = in_schema(&url, "tags");
    let store = PgStore::connect(&db).await.unwrap();
    let pool = PgPool::connect(&db).await.unwrap();
    for (index, tag) in ["scope=default", "network=Ethereum-mainnet", "Team_Name=release.2",
    ].into_iter().enumerate() {
        let mut tagged = job(&format!("tagged-{index}"), ProofJobState::Succeeded);
        tagged.tag = tag.into();
        store.upsert(&tagged).await.unwrap();
        let token = Token { id: format!("{index:032x}"), address: format!("{index:040x}"), label: tag.into(), created_ms: 1, revoked_ms: None,
            namespace: Some(SYSTEM_NAMESPACE.into()), tag: Some(tag.into()), token_hash: None, permissions: Vec::new(),
        };
        store.add_token(&token).await.unwrap();
        store.reserve(&Allocation { id: format!("allocation-{index}"), namespace: SYSTEM_NAMESPACE.into(), tag: Some(tag.into()), gpus: 1.0, cpus: 4.0,
            }).await.unwrap();
    }
    for tag in ["default", "team=", "=research", "team=one=two", "Invalid Tag", "team=ümlaut",
    ] {
        for (table, column, id) in [("fleet_jobs", "id", "tagged-0"), ("fleet_tokens", "label", "scope=default"), ("fleet_namespace_allocations", "id", "allocation-0"),
        ] {
            let query = format!("UPDATE {table} SET tag=$1 WHERE {column}=$2");
            assert!(sqlx::query(&query).bind(tag).bind(id).execute(&pool).await.is_err(), "accepted {table} tag {tag}");
        }
    }
    PgStore::connect(&db).await.unwrap();
    assert_eq!(store.get("tagged-0").await.unwrap().unwrap().tag, "scope=default");
}

/// Schema 14, as a production database had it.
const SCHEMA_14: &str = include_str!("fixtures/schema-14.sql");

#[tokio::test]
async fn schema_14_migrates_to_the_current_schema_and_keeps_its_records() {
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "v14").await;
    fresh_schema(&admin, "current").await;
    let db = in_schema(&url, "v14");
    let old = PgPool::connect(&db).await.unwrap();
    let (zkm, eth, goat, other) = ("5".repeat(32), "6f".repeat(32), "ab".repeat(32), "cd".repeat(32));
    sqlx::raw_sql(&format!("{SCHEMA_14}
        INSERT INTO fleet_schema VALUES (14, 1);
        INSERT INTO fleet_namespaces (id, name, created_ms) VALUES ('{SYSTEM_NAMESPACE}', 'system', 0), ('{zkm}', 'zkm', 1);
        INSERT INTO fleet_apps (namespace, tenant, elf_id, created_ms, priority, disabled_ms) VALUES
            ('{zkm}', 'ethproofs', '{eth}', 1, 3, NULL), ('{zkm}', 'goat', '{goat}', 2, 0, 9), ('{zkm}', 'goat', '{other}', 3, 0, NULL);
        INSERT INTO fleet_tokens (id, address, tenant, created_ms, namespace, tag, apps, token_hash, manage_apps) VALUES
            (repeat('1', 32), repeat('1', 40), 'goat', 1, '{zkm}', 'scope=default', NULL, repeat('1', 64), true),
            (repeat('2', 32), repeat('2', 40), 'ethproofs', 1, '{zkm}', 'scope=default', ARRAY['ethproofs/{eth}', 'ethproofs/{goat}', 'training'], repeat('2', 64), false),
            (repeat('3', 32), repeat('3', 40), 'ethproofs', 1, NULL, NULL, NULL, NULL, false);
        INSERT INTO fleet_jobs (id, owner, namespace, tag, client_id, tenant, elf_id, kind, state, created_ms) VALUES
            ('eth-job', repeat('2', 40), '{zkm}', 'scope=default', 'eth-job', 'ethproofs', '{eth}', 'groth16', 'queued', 5),
            ('lost-job', repeat('2', 40), '{zkm}', 'scope=default', 'lost-job', 'gone', '{eth}', 'groth16', 'queued', 6);
    ")).execute(&old).await.unwrap();
    let store = PgStore::connect(&db).await.unwrap();
    PgStore::connect(&in_schema(&url, "current")).await.unwrap();
    assert_eq!(ddl(&admin, "v14").await, ddl(&admin, "current").await, "a migrated database has the schema a new one has");
    let versions: Vec<i32> = sqlx::query_scalar("SELECT version FROM v14.fleet_schema ORDER BY 1").fetch_all(&admin).await.unwrap();
    assert_eq!(versions, vec![14, 22]);

    let apps = store.apps().await.unwrap();
    let named = |n: &str| apps.iter().find(|a| a.name == n).unwrap_or_else(|| panic!("no app {n}: {apps:?}"));
    let ethproofs = named("ethproofs");
    assert_eq!((ethproofs.elf_id.as_str(), ethproofs.priority, ethproofs.disabled, ethproofs.jobs), (eth.as_str(), 3, false, 1));
    assert_eq!((ethproofs.class.as_str(), ethproofs.anchor.as_str(), ethproofs.backends.len(), ethproofs.max_queued), ("batch", "none", 0, 64));
    assert!(named(&format!("goat-{}", &goat[..8])).disabled, "a tenant's several apps are told apart by their program");
    assert!(!named(&format!("goat-{}", &other[..8])).disabled);
    assert_eq!(store.get("eth-job").await.unwrap().unwrap().app, "ethproofs");
    assert_eq!(store.get("lost-job").await.unwrap().unwrap().app, "", "a job of no registered app keeps no app");

    let tokens = store.tokens().await.unwrap();
    assert_eq!(tokens.len(), 2, "a token without a namespace (a tenant's signer) goes");
    let token = |id: char| tokens.iter().find(|t| t.id == id.to_string().repeat(32)).unwrap();
    assert_eq!(token('1').permissions, vec!["read", "submit", "manage"]);
    assert_eq!(token('2').permissions, vec!["read", "submit"]);
    // Only an administrator's token has no namespace from now on.
    assert!(sqlx::query("INSERT INTO v14.fleet_tokens (id, address, created_ms) VALUES (repeat('4', 32), repeat('4', 40), 1)").execute(&admin).await.is_err());
    assert!(sqlx::query("INSERT INTO v14.fleet_tokens (id, address, created_ms, permissions) VALUES (repeat('4', 32), repeat('4', 40), 1, '{admin}')").execute(&admin).await.is_ok());
    old.close().await;
    admin.execute("DROP SCHEMA v14 CASCADE; DROP SCHEMA current CASCADE").await.unwrap();
}

#[tokio::test]
async fn admin_issue_writes_the_first_administrators_token_into_the_database() {
    use sha2::Digest;
    use std::os::unix::fs::PermissionsExt;
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "issue").await;
    let db = in_schema(&url, "issue");
    let dir = tempfile::tempdir().unwrap();
    let cfg: fleet_scheduler::config::SchedulerConfig = serde_yaml::from_str(&format!(
        "data_dir: {}\ncluster_token_file: unused\ndatabase_url: \"{db}\"\n", dir.path().display())).unwrap();
    let out = dir.path().join("admin.token");
    let token = fleet_scheduler::issue_admin_token(&cfg, "ops", &out).await.unwrap();
    let secret = std::fs::read_to_string(&out).unwrap();
    assert_eq!(std::fs::metadata(&out).unwrap().permissions().mode() & 0o777, 0o600);
    let stored = PgStore::connect(&db).await.unwrap().tokens().await.unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!((stored[0].id.as_str(), stored[0].label.as_str(), stored[0].permissions.clone(), stored[0].namespace.clone()),
        (token.id.as_str(), "ops", vec!["admin".to_string()], None));
    assert_eq!(stored[0].token_hash.as_deref(), Some(hex::encode(sha2::Sha256::digest(secret.trim().as_bytes()))).as_deref());
    assert!(fleet_scheduler::issue_admin_token(&cfg, "again", &out).await.is_err(), "an existing file is never overwritten");
    assert_eq!(PgStore::connect(&db).await.unwrap().tokens().await.unwrap().len(), 1, "and no token is added");
    admin.execute("DROP SCHEMA issue CASCADE").await.unwrap();
}

#[tokio::test]
async fn disabling_a_disabled_app_keeps_when_it_was_disabled() {
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "toggle").await;
    let db = in_schema(&url, "toggle");
    let store = PgStore::connect(&db).await.unwrap();
    store.add_app(&app(SYSTEM_NAMESPACE, "goat", &"a".repeat(64), 1, 0)).await.unwrap();
    let cfg: fleet_scheduler::config::SchedulerConfig = serde_yaml::from_str(
        "data_dir: /tmp/fleet\ncluster_token_file: unused\n").unwrap();
    let fleet = fleet_scheduler::fleet::Scheduler::new(cfg, std::sync::Arc::new(store), String::new());
    fleet.load_apps().await.unwrap();
    let disabled_ms = || async {
        sqlx::query("SELECT disabled_ms FROM toggle.fleet_apps WHERE name = 'goat'")
            .fetch_one(&admin).await.unwrap().get::<Option<i64>, _>("disabled_ms")
    };
    fleet.set_app_disabled(SYSTEM_NAMESPACE, "goat", true).await.unwrap();
    let since = disabled_ms().await.expect("disabled");
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    // A starting prover's state is mirrored onto its app on every heartbeat.
    fleet.set_app_disabled(SYSTEM_NAMESPACE, "goat", true).await.unwrap();
    assert_eq!(disabled_ms().await, Some(since));
    fleet.set_app_disabled(SYSTEM_NAMESPACE, "goat", false).await.unwrap();
    assert_eq!(disabled_ms().await, None);
    admin.execute("DROP SCHEMA toggle CASCADE").await.unwrap();
}

/// The explorer's queries answer in Postgres exactly as in memory.
#[tokio::test]
async fn explorer_queries_match() {
    use fleet_scheduler::store::{MemoryStore, AppRef};
    let Some(url) = url() else { return; };
    let admin = PgPool::connect(&url).await.unwrap();
    fresh_schema(&admin, "explorer").await;
    let pg = PgStore::connect(&in_schema(&url, "explorer")).await.unwrap();
    let memory = MemoryStore::default();
    let (public, private) = ("12".repeat(16), "34".repeat(16));
    for (id, name) in [(&public, "public"), (&private, "private")] {
        let ns = Namespace { id: id.clone(), name: name.into(), ..Default::default() };
        pg.add_namespace(&ns).await.unwrap();
        memory.add_namespace(&ns).await.unwrap();
    }
    const DAY: u64 = 86_400_000;
    let job = |id: &str, ns: &str, app: &str, state: ProofJobState, created_ms: u64, node: Option<&str>, attempts: u32| {
        let proven = state == ProofJobState::Succeeded;
        ProofJob { reported_by: None, zkm_version: None,
            id: id.into(), app: app.into(), owner: "ab".repeat(20), namespace: ns.into(), tag: String::new(),
            client_id: id.into(), elf_id: if app == "goat" { "ef".repeat(32) } else { "cd".repeat(32) },
            kind: ProofKind::Compressed as i32, priority: 0, state: state as i32,
            fail_status: (state == ProofJobState::Failed).then_some(StageStatus::InternalError as i32),
            error: String::new(), node: node.map(Into::into), attempts, failed_on: vec![],
            cycles: if proven { 7 * created_ms % 1000 + 1 } else { 0 }, prove_ms: if proven { 500 } else { 0 }, created_ms,
            started_ms: node.map(|_| created_ms + 1), finished_ms: state.is_terminal().then_some(created_ms + 2),
            inputs: None, outputs: None,
        }
    };
    let base = 20_000 * DAY;
    let jobs = vec![
        job("a1", &public, "mandate", ProofJobState::Succeeded, base, Some("n1"), 1),
        job("a2", &public, "mandate", ProofJobState::Succeeded, base + 10, Some("n1"), 1),
        job("a3", &public, "mandate", ProofJobState::Succeeded, base + 10, Some("n2"), 2),
        job("a4", &public, "mandate", ProofJobState::Failed, base + DAY, Some("n2"), 2),
        job("a5", &public, "mandate", ProofJobState::Failed, base + DAY, None, 0),
        job("a6", &public, "mandate", ProofJobState::Running, base + 2 * DAY, Some("n1"), 1),
        job("a7", &public, "mandate", ProofJobState::Queued, base + 2 * DAY + 5, None, 0),
        job("g1", &public, "goat", ProofJobState::Succeeded, base + DAY + 3, Some("n2"), 1),
        job("x1", &private, "mandate", ProofJobState::Succeeded, base + DAY, Some("n1"), 1),
        job("x2", &public, "other", ProofJobState::Succeeded, base + DAY, Some("n1"), 1),
    ];
    for j in &jobs {
        pg.upsert(j).await.unwrap();
        memory.upsert(j).await.unwrap();
    }
    let apps: Vec<AppRef> = vec![(public.clone(), "mandate".into()), (public.clone(), "goat".into())];
    for since in [0, base + DAY, base + 3 * DAY] {
        let totals = pg.job_totals(&apps, since).await.unwrap();
        assert_eq!(totals, memory.job_totals(&apps, since).await.unwrap(), "totals since {since}");
        assert_eq!(pg.job_days(&apps, since).await.unwrap(), memory.job_days(&apps, since).await.unwrap(), "days since {since}");
    }
    let all = pg.job_totals(&apps, 0).await.unwrap();
    let mandate = all.apps.iter().find(|a| a.app == "mandate").unwrap();
    assert_eq!((mandate.proofs, mandate.failed, mandate.active, all.programs()), (3, 1, 2, 2), "the refusal a5 is not counted");
    let days: Vec<(u64, String, u64)> = pg.job_days(&apps, 0).await.unwrap().into_iter().map(|d| (d.day, d.app, d.proofs)).collect();
    assert_eq!(days, [(20_000, "mandate".to_string(), 3), (20_001, "goat".to_string(), 1)]);
    // Pages walk every shown job once, newest first, ties broken by id.
    for state in [None, Some(ProofJobState::Succeeded), Some(ProofJobState::Failed)] {
        let (mut seen, mut before) = (Vec::new(), None);
        loop {
            let page = pg.job_page(&apps, state, None, before.clone(), 2).await.unwrap();
            assert_eq!(page.iter().map(|j| &j.id).collect::<Vec<_>>(),
                memory.job_page(&apps, state, None, before.clone(), 2).await.unwrap().iter().map(|j| &j.id).collect::<Vec<_>>());
            let Some(last) = page.last() else { break };
            before = Some((last.created_ms, last.id.clone()));
            seen.extend(page.iter().map(|j| j.id.clone()));
        }
        let expected: Vec<String> = match state {
            None => ["a7", "a6", "g1", "a4", "a3", "a2", "a1"].map(String::from).to_vec(),
            Some(ProofJobState::Succeeded) => ["g1", "a3", "a2", "a1"].map(String::from).to_vec(),
            _ => vec!["a4".to_string()],
        };
        assert_eq!(seen, expected, "{state:?}");
    }
    let goat = Some("ef".repeat(32));
    let page = pg.job_page(&apps, None, goat.as_deref(), None, 10).await.unwrap();
    assert_eq!(page.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(), ["g1"], "one program's jobs");
    assert_eq!(page, memory.job_page(&apps, None, goat.as_deref(), None, 10).await.unwrap());
    admin.execute("DROP SCHEMA explorer CASCADE").await.unwrap();
}
