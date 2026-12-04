//! Members of member-mode apps: placement, starts against node room and quota, the commands
//! their nodes get, and what their reports say.
use super::*;

const GIB: u64 = 1 << 30;

/// A node that runs members: 4 CPUs, 16 GiB of memory and a 20 GiB disk budget.
fn members_node(ns: &str) -> NodeReport {
    let mut report = inventory(ns);
    report.machine = "agents-machine".into();
    (report.total_gpus, report.free_gpus, report.total_cpus, report.free_cpus) = (0.0, 0.0, 4.0, 4.0);
    (report.total_memory_bytes, report.free_memory_bytes) = (Some(16 * GIB), Some(16 * GIB));
    (report.total_disk_bytes, report.free_disk_bytes) = (Some(20 * GIB), Some(20 * GIB));
    report.runtime_capabilities = ["shim-docker-v1", "shim-runtime-v2", "shim-automatic-port-v1", "shim-members-v1", "runtime-extension:example-v1"]
        .map(String::from).into();
    report.batches.clear();
    report
}

fn agents_spec() -> Value {
    json!({"kind":"app","image":"agent:1","port_base":0,"container_port":8080,"user":"1000:1000","members":{"max":3,
        "disk_target":"/home/agent","shapes":{
            "small":{"cpus":0.5,"cpu_limit":1,"memory_limit_gb":1,"memory_gb":0.5,"disk_gb":1},
            "huge":{"cpus":0,"cpu_limit":1,"memory_limit_gb":64,"disk_gb":1}}}})
}

async fn call(c: &Arc<WorkloadController>, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = scale_call(c.clone(), "admin", method, path, body).await;
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into())))
}

/// The open command `worker` was handed for member `key`.
fn member_command(c: &WorkloadController, key: &str) -> Option<CommandRecord> {
    c.inner.lock().commands.open().find(|o| o.member().is_some_and(|(_, k)| k == key)).cloned()
}

fn member(c: &WorkloadController, key: &str) -> members::Member {
    c.inner.lock().members[&format!("agents.{key}")].clone()
}

#[tokio::test]
async fn a_member_is_placed_once_started_against_its_nodes_room_and_quota_and_reported() {
    let (_dir, c, ns) = setup().await;
    // A bigger node that runs no members, and the members' node.
    c.report("gpu", "session", scale_inventory(&ns, false, true)).await.unwrap();
    let mut node = members_node(&ns);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (status, app) = call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await;
    assert_eq!(status, StatusCode::CREATED, "{app}");
    assert_eq!((&app["spec"]["replicas"], &app["spec"]["gpus"]), (&json!(0), &json!(0)), "it runs no replicas");
    assert!(fleet_proto::workload::canonical(&app["spec"]).contains(r#""gpus":0,"#), "integers stay integers in its revision");
    let base = format!("/apps/agents/members?namespace={ns}");
    let path = |key: &str, action: &str| format!("/apps/agents/members/{key}{action}?namespace={ns}");

    let (status, a1) = call(&c, "PUT", &path("a1", ""), json!({"shape":"small","env":{"A":"1"},"labels":{"team":"x"}})).await;
    assert_eq!(status, StatusCode::CREATED, "{a1}");
    assert_eq!((&a1["node"], &a1["state"], &a1["desired"], &a1["env"], &a1["latest"]),
        (&json!("agents-node"), &json!("pending"), &json!("stopped"), &json!(["A"]), &json!(true)));
    for (body, code) in [(json!({"shape":"medium"}), StatusCode::BAD_REQUEST), (json!({}), StatusCode::BAD_REQUEST),
        (json!({"shape":"small","env":{"1A":"x"}}), StatusCode::BAD_REQUEST), (json!({"shape":"small","other":1}), StatusCode::BAD_REQUEST),
        (json!({"shape":"small","extensions":{"other-v1":{}}}), StatusCode::BAD_REQUEST)] {
        assert_eq!(call(&c, "PUT", &path("a2", ""), body.clone()).await.0, code, "{body}");
    }
    assert_eq!(call(&c, "PUT", &path("A_1", ""), json!({"shape":"small"})).await.0, StatusCode::BAD_REQUEST);
    // Its node is told to create the app's entry; nothing is sent for the member before that.
    let create = c.inner.lock().commands.open().find(|o| o.worker == "agents-node" && o.created().is_some()).cloned().unwrap();
    c.advance_members().await.unwrap();
    assert!(member_command(&c, "a1").is_none());
    let mut entry = create.created().unwrap().0.clone();
    (entry["ready"], entry["cleaned"]) = (json!(true), json!(true));
    node.apps = vec![entry.clone().into()];
    node.results = vec![CommandResult { id: create.id.clone(), result: json!({}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.advance_members().await.unwrap();
    let stop = member_command(&c, "a1").unwrap();
    assert_eq!((stop.worker.as_str(), stop.desired()), ("agents-node", "stopped"));
    let template = &stop.parameters["template"];
    assert_eq!(stop.parameters["revision"], fleet_proto::workload::revision(template));
    assert!(template.get("disabled").is_none() && template["members"]["max"] == 3);
    assert_eq!(stop.parameters["shape"]["memory_limit_gb"], 1);
    assert_eq!((&stop.parameters["env"], &stop.parameters["labels"]), (&json!({"A":"1"}), &json!({"team":"x"})));
    // Unchanged, it is not sent again.
    node.results = vec![CommandResult { id: stop.id.clone(), result: json!({"member":"a1","state":"stopped","generation":0}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.advance_members().await.unwrap();
    assert!(member_command(&c, "a1").is_none());
    assert_eq!(member(&c, "a1").state, "stopped");

    // A start waits for the app's enable.
    let (status, _) = call(&c, "POST", &path("a1", "/start"), json!({"env_once":{"TOKEN":"secret"}})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);
    c.inner.lock().deployments.get_mut("agents-node-agents").unwrap().disabled = false;
    entry["disabled"] = json!(false);
    node.apps = vec![entry.clone().into()];
    node.results.clear();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let free = c.capacity("agents-node").unwrap();
    let (status, started) = call(&c, "POST", &path("a1", "/start"), json!({"env_once":{"TOKEN":"secret"}})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{started}");
    assert!(c.fleet.allocations(&ns).iter().any(|a| a.id == "member:agents.a1" && a.cpus == 0.5));
    c.advance_members().await.unwrap();
    let start = member_command(&c, "a1").unwrap();
    assert_eq!((start.desired(), &start.parameters["env_once"]), ("running", &json!({"TOKEN":"secret"})));
    assert!(member(&c, "a1").env_once.is_empty(), "the record keeps no env_once once it is sent");
    // Until its node counts it, the start's CPUs and memory limit are taken from the node's room.
    let room = c.capacity("agents-node").unwrap();
    assert_eq!((room.cpus, room.memory, room.disk), (free.cpus - 0.5, free.memory - GIB as f64, free.disk));
    node.results = vec![CommandResult { id: start.id.clone(), result: json!({"member":"a1","state":"starting","generation":1}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let stored = std::fs::read_to_string(c.dir.join("commands").join(format!("{}.json", start.id))).unwrap();
    assert!(!stored.contains("secret") && c.inner.lock().commands.get(&start.id).unwrap().parameters.get("env_once").is_none());
    assert!(c.inner.lock().commands.get(&stop.id).is_none(), "a member keeps only its last command");
    assert_eq!((member(&c, "a1").state.as_str(), member(&c, "a1").generation), ("starting", 1));

    // Report rows upsert; an older row changes nothing.
    node.results.clear();
    node.members = vec![serde_json::from_value(json!({"app":"agents","key":"a1","state":"running","revision":start.parameters["revision"],
        "generation":1,"env_once_keys":["TOKEN"],"updated_at":10.0})).unwrap()];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    node.members[0].state = "failed".into();
    node.members[0].updated_at = 5.0;
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (_, a1) = call(&c, "GET", &path("a1", ""), Value::Null).await;
    assert_eq!((&a1["state"], &a1["env_once_keys"]), (&json!("running"), &json!(["TOKEN"])), "{a1}");

    // Another member of a shape the node can't run is created, but not started.
    assert_eq!(call(&c, "PUT", &path("b1", ""), json!({"shape":"huge","labels":{"team":"y"}})).await.0, StatusCode::CREATED);
    let (status, refused) = call(&c, "POST", &path("b1", "/start"), json!({})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(refused.as_str().unwrap().contains("has no room for it"), "{refused}");
    assert_eq!(call(&c, "PUT", &path("c1", ""), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    let (status, full) = call(&c, "PUT", &path("d1", ""), json!({"shape":"small"})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{full}");
    let (_, listed) = call(&c, "GET", &format!("{base}&label=team=y"), Value::Null).await;
    assert_eq!(listed.as_array().unwrap().iter().map(|m| m["key"].as_str().unwrap()).collect::<Vec<_>>(), ["b1"]);

    // A running member is not deleted, and the app not while it has members.
    assert_eq!(call(&c, "DELETE", &path("a1", ""), Value::Null).await.0, StatusCode::CONFLICT);
    assert!(c.has_workload(&ns, "agents"));
    let app = c.inner.lock().apps["agents"].clone();
    assert!(c.still_running(&app).iter().any(|r| r.contains("3 member(s)")));
    // Stopped, its quota is released; deleted, it is gone with its disk.
    assert_eq!(call(&c, "POST", &path("a1", "/stop"), Value::Null).await.0, StatusCode::ACCEPTED);
    c.advance_members().await.unwrap();
    let stop = member_command(&c, "a1").unwrap();
    assert_eq!(stop.desired(), "stopped");
    node.members.clear();
    node.results = vec![CommandResult { id: stop.id.clone(), result: json!({"member":"a1","state":"stopped","generation":1}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert!(!c.fleet.allocations(&ns).iter().any(|a| a.id == "member:agents.a1"));
    assert_eq!(call(&c, "DELETE", &path("a1", ""), Value::Null).await.0, StatusCode::ACCEPTED);
    c.advance_members().await.unwrap();
    let delete = member_command(&c, "a1").unwrap();
    assert_eq!(delete.desired(), "deleted");
    node.results = vec![CommandResult { id: delete.id.clone(), result: json!({"member":"a1","deleted":true}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert!(!c.inner.lock().members.contains_key("agents.a1") && !c.dir.join("members/agents.a1.json").exists());
    assert!(c.inner.lock().commands.get(&delete.id).is_none());

    // A full listing without a member its node acknowledged says it is lost.
    c.advance_members().await.unwrap();
    for key in ["b1", "c1"] {
        let sent = member_command(&c, key).unwrap();
        node.results.push(CommandResult { id: sent.id, result: json!({"member":key,"state":"stopped","generation":0}).into(), error: None });
    }
    c.report("agents-node", "session", node.clone()).await.unwrap();
    node.results.clear();
    node.members = vec![serde_json::from_value(json!({"app":"agents","key":"c1","state":"stopped","revision":"r","generation":0,"updated_at":20.0})).unwrap()];
    node.members_full = Some(true);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (b1, c1) = (member(&c, "b1"), member(&c, "c1"));
    assert_eq!((b1.state.as_str(), c1.state.as_str()), ("failed", "stopped"));
    assert!(b1.error.unwrap().contains("no longer holds it"));

    // A restarted scheduler has its members and their revisions.
    let restarted = WorkloadController::new(c.fleet.clone(), "cluster".into()).unwrap();
    let i = restarted.inner.lock();
    assert_eq!(i.members.keys().collect::<Vec<_>>(), ["agents.b1", "agents.c1"]);
    assert!(i.revisions.contains_key(&b1.revision));
}

#[tokio::test]
async fn a_member_mode_app_has_no_replicas_to_scale_and_its_settings_are_its_next_revision() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", members_node(&ns)).await.unwrap();
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await.0, StatusCode::CREATED);
    let (status, _) = call(&c, "PUT", &format!("/apps/agents/scale?namespace={ns}"), json!({"replicas":2})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let mut members = agents_spec()["members"].clone();
    members["max"] = json!(10);
    let (status, view) = call(&c, "PUT", &format!("/apps/agents/settings?namespace={ns}"), json!({"image":"agent:2","members":members})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{view}");
    let spec = c.inner.lock().apps["agents"].spec.0.clone();
    assert_eq!((&spec["image"], &spec["members"]["max"]), (&json!("agent:2"), &json!(10)));
    members["shapes"] = json!({});
    assert_eq!(call(&c, "PUT", &format!("/apps/agents/settings?namespace={ns}"), json!({"members":members})).await.0, StatusCode::BAD_REQUEST);
    // Enabling it places nothing: its entry goes where its members are.
    c.deploy(&ns, "agents").await.unwrap();
    assert!(c.inner.lock().commands.open().next().is_none());
}

#[tokio::test]
async fn an_app_keeps_its_two_newest_revisions_and_a_member_on_an_older_one_moves_on() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", members_node(&ns)).await.unwrap();
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await.0, StatusCode::CREATED);
    let pin = |image: &str| {
        std::thread::sleep(std::time::Duration::from_millis(5));
        let mut app = c.inner.lock().apps["agents"].clone();
        app.spec.0["image"] = json!(image);
        c.inner.lock().apps.insert("agents".into(), app.clone());
        c.pin(&app).unwrap()
    };
    let kept = |c: &WorkloadController| c.inner.lock().revisions.iter()
        .filter(|(_, r)| r.app == "agents").map(|(n, _)| n.clone()).collect::<std::collections::BTreeSet<_>>();
    let (r1, r2, r3) = (pin("agent:1"), pin("agent:2"), pin("agent:3"));
    assert_eq!(kept(&c), [r2.clone(), r3.clone()].into());
    assert!(!c.dir.join("revisions").join(format!("{r1}.json")).exists());
    // Moving to a kept revision again makes it the newest; nothing is dropped.
    assert_eq!(pin("agent:2"), r2);
    assert_eq!(kept(&c), [r2.clone(), r3.clone()].into());
    assert_eq!(pin("agent:4").len(), r1.len());
    assert!(kept(&c).contains(&r2) && !kept(&c).contains(&r3), "the oldest goes: {:?}", kept(&c));

    // A member on a revision the app no longer keeps: running, its settings wait for a start.
    let path = format!("/apps/agents/members/a1?namespace={ns}");
    assert_eq!(call(&c, "PUT", &path, json!({"shape":"small"})).await.0, StatusCode::CREATED);
    {
        let mut i = c.inner.lock();
        let m = i.members.get_mut("agents.a1").unwrap();
        (m.revision, m.desired) = (r1.clone(), "running".into());
    }
    let (status, refused) = call(&c, "PUT", &path, json!({"shape":"small","env":{"A":"1"}})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(refused.as_str().unwrap().contains("revision latest"), "{refused}");
    // Stopped, its settings change against the app's latest template.
    c.inner.lock().members.get_mut("agents.a1").unwrap().desired = "stopped".into();
    assert_eq!(call(&c, "PUT", &path, json!({"shape":"small","env":{"A":"1"}})).await.0, StatusCode::OK);

    // A restarted scheduler keeps the same revisions, in the same order.
    let restarted = WorkloadController::new(c.fleet.clone(), "cluster".into()).unwrap();
    assert_eq!(kept(&restarted), kept(&c));
    // Deleting the app drops them all.
    c.forget_revisions("agents", 0).unwrap();
    assert!(kept(&c).is_empty() && std::fs::read_dir(c.dir.join("revisions")).unwrap().next().is_none());
}
