//! Pods of apps with pods: placement, starts against node room and quota, the commands
//! their nodes get, and what their reports say.
use super::*;

const GIB: u64 = 1 << 30;

/// A node that runs pods: 4 CPUs, 16 GiB of memory and a 20 GiB disk budget.
pub(super) fn pods_node(ns: &str) -> NodeReport {
    let mut report = inventory(ns);
    report.machine = "agents-machine".into();
    (report.total_gpus, report.free_gpus, report.total_cpus, report.free_cpus) = (0.0, 0.0, 4.0, 4.0);
    (report.total_memory_bytes, report.free_memory_bytes) = (Some(16 * GIB), Some(16 * GIB));
    (report.total_disk_bytes, report.free_disk_bytes) = (Some(20 * GIB), Some(20 * GIB));
    report.runtime_capabilities = ["shim-docker-v1", "shim-runtime-v2", "shim-automatic-port-v1", "shim-pods-v1", "runtime-extension:example-v1"]
        .map(String::from).into();
    report.batches.clear();
    report
}

pub(super) fn agents_spec() -> Value {
    json!({"kind":"app","image":"agent:1","port_base":0,"container_port":8080,"user":"1000:1000","pods":{"max":3,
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

/// The open command `worker` was handed for pod `key`.
fn pod_command(c: &WorkloadController, key: &str) -> Option<CommandRecord> {
    c.inner.lock().commands.open().find(|o| o.pod().is_some_and(|(_, k)| k == key)).cloned()
}

fn pod(c: &WorkloadController, key: &str) -> pods::Pod {
    c.inner.lock().pods[&format!("agents.{key}")].clone()
}

#[tokio::test]
async fn a_pod_is_placed_once_started_against_its_nodes_room_and_quota_and_reported() {
    let (_dir, c, ns) = setup().await;
    // A bigger node that runs no pods, and the pods' node.
    c.report("gpu", "session", scale_inventory(&ns, false, true)).await.unwrap();
    let mut node = pods_node(&ns);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (status, app) = call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await;
    assert_eq!(status, StatusCode::CREATED, "{app}");
    assert_eq!((&app["spec"]["replicas"], &app["spec"]["gpus"]), (&json!(0), &json!(0)), "it runs no replicas");
    assert!(fleet_proto::workload::canonical(&app["spec"]).contains(r#""gpus":0,"#), "integers stay integers in its revision");
    let base = format!("/apps/agents/pods?namespace={ns}");
    let path = |key: &str, action: &str| format!("/apps/agents/pods/{key}{action}?namespace={ns}");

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
    // Its node is told to create the app's entry; nothing is sent for the pod before that.
    let create = c.inner.lock().commands.open().find(|o| o.worker == "agents-node" && o.created().is_some()).cloned().unwrap();
    c.advance_pods().await.unwrap();
    assert!(pod_command(&c, "a1").is_none());
    let mut entry = create.created().unwrap().0.clone();
    // As its node reports it: with its app's name, as a node fills it in.
    (entry["ready"], entry["cleaned"], entry["app"]) = (json!(true), json!(true), json!("agents"));
    node.apps = vec![entry.clone().into()];
    node.results = vec![CommandResult { id: create.id.clone(), result: json!({}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.advance_pods().await.unwrap();
    let stop = pod_command(&c, "a1").unwrap();
    assert_eq!((stop.worker.as_str(), stop.desired()), ("agents-node", "stopped"));
    let template = &stop.parameters["template"];
    assert_eq!(stop.parameters["revision"], fleet_proto::workload::revision(template));
    assert!(template.get("disabled").is_none() && template["pods"]["max"] == 3);
    assert_eq!(stop.parameters["shape"]["memory_limit_gb"], 1);
    assert_eq!((&stop.parameters["env"], &stop.parameters["labels"]), (&json!({"A":"1"}), &json!({"team":"x"})));
    // Unchanged, it is not sent again.
    node.results = vec![CommandResult { id: stop.id.clone(), result: json!({"pod":"a1","state":"stopped","generation":0}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.advance_pods().await.unwrap();
    assert!(pod_command(&c, "a1").is_none());
    assert_eq!(pod(&c, "a1").state, "stopped");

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
    assert!(c.fleet.allocations(&ns).iter().any(|a| a.id == "pod:agents.a1" && a.cpus == 0.5));
    c.advance_pods().await.unwrap();
    let start = pod_command(&c, "a1").unwrap();
    assert_eq!((start.desired(), &start.parameters["env_once"]), ("running", &json!({"TOKEN":"secret"})));
    assert!(pod(&c, "a1").env_once.is_empty(), "the record keeps no env_once once it is sent");
    // Until its node counts it, the start's CPUs and memory limit are taken from the node's room.
    let room = c.capacity("agents-node").unwrap();
    assert_eq!((room.cpus, room.memory, room.disk), (free.cpus - 0.5, free.memory - GIB as f64, free.disk));
    node.results = vec![CommandResult { id: start.id.clone(), result: json!({"pod":"a1","state":"starting","generation":1}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let stored = std::fs::read_to_string(c.dir.join("commands").join(format!("{}.json", start.id))).unwrap();
    assert!(!stored.contains("secret") && c.inner.lock().commands.get(&start.id).unwrap().parameters.get("env_once").is_none());
    assert!(c.inner.lock().commands.get(&stop.id).is_none(), "a pod keeps only its last command");
    assert_eq!((pod(&c, "a1").state.as_str(), pod(&c, "a1").generation), ("starting", 1));

    // Report rows upsert; an older row changes nothing.
    node.results.clear();
    node.pods = vec![serde_json::from_value(json!({"app":"agents","key":"a1","state":"running","revision":start.parameters["revision"],
        "generation":1,"env_once_keys":["TOKEN"],"updated_at":10.0})).unwrap()];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    node.pods[0].state = "failed".into();
    node.pods[0].updated_at = 5.0;
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (_, a1) = call(&c, "GET", &path("a1", ""), Value::Null).await;
    assert_eq!((&a1["state"], &a1["env_once_keys"]), (&json!("running"), &json!(["TOKEN"])), "{a1}");
    assert!(a1["runtime_instance"].is_null(), "no instance until its node reports one: {a1}");

    // Its runtime instance, the identity the data router reaches it by, is in its record and the app's.
    let instance = |generation: u64| json!({"entry_name":"agents","ready":true,"services":[],"execution":{"namespace":ns,
        "workload":"agents","allocation_id":"a1","lease_id":"lease","generation":generation,"node_id":"agents-machine"}});
    node.runtime_instances = serde_json::from_value(json!([instance(1)])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (_, a1) = call(&c, "GET", &path("a1", ""), Value::Null).await;
    assert_eq!(a1["runtime_instance"], json!({"execution":instance(1)["execution"],"services":[]}), "{a1}");
    let (_, listed) = call(&c, "GET", &base, Value::Null).await;
    assert_eq!(listed[0]["runtime_instance"], a1["runtime_instance"]);
    let (_, app) = call(&c, "GET", &format!("/apps/agents?namespace={ns}"), Value::Null).await;
    assert_eq!(app["runtime_instances"], json!([instance(1)]), "{app}");
    // An instance of another generation is not its own.
    node.runtime_instances = serde_json::from_value(json!([instance(2)])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert!(call(&c, "GET", &path("a1", ""), Value::Null).await.1["runtime_instance"].is_null());
    node.runtime_instances.clear();

    // Another pod of a shape the node can't run is created, but not started.
    assert_eq!(call(&c, "PUT", &path("b1", ""), json!({"shape":"huge","labels":{"team":"y"}})).await.0, StatusCode::CREATED);
    let (status, refused) = call(&c, "POST", &path("b1", "/start"), json!({})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(refused.as_str().unwrap().contains("has no room for it"), "{refused}");
    assert_eq!(call(&c, "PUT", &path("c1", ""), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    let (status, full) = call(&c, "PUT", &path("d1", ""), json!({"shape":"small"})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{full}");
    let (_, listed) = call(&c, "GET", &format!("{base}&label=team=y"), Value::Null).await;
    assert_eq!(listed.as_array().unwrap().iter().map(|m| m["key"].as_str().unwrap()).collect::<Vec<_>>(), ["b1"]);

    // A running pod is not deleted, and the app not while it has pods.
    assert_eq!(call(&c, "DELETE", &path("a1", ""), Value::Null).await.0, StatusCode::CONFLICT);
    assert!(c.has_workload(&ns, "agents"));
    let app = c.inner.lock().apps["agents"].clone();
    assert!(c.still_running(&app).iter().any(|r| r.contains("3 pod(s)")));
    // Stopped, its quota is released; deleted, it is gone with its disk.
    assert_eq!(call(&c, "POST", &path("a1", "/stop"), Value::Null).await.0, StatusCode::ACCEPTED);
    c.advance_pods().await.unwrap();
    let stop = pod_command(&c, "a1").unwrap();
    assert_eq!(stop.desired(), "stopped");
    node.pods.clear();
    node.results = vec![CommandResult { id: stop.id.clone(), result: json!({"pod":"a1","state":"stopped","generation":1}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert!(!c.fleet.allocations(&ns).iter().any(|a| a.id == "pod:agents.a1"));
    assert_eq!(call(&c, "DELETE", &path("a1", ""), Value::Null).await.0, StatusCode::ACCEPTED);
    c.advance_pods().await.unwrap();
    let delete = pod_command(&c, "a1").unwrap();
    assert_eq!(delete.desired(), "deleted");
    node.results = vec![CommandResult { id: delete.id.clone(), result: json!({"pod":"a1","deleted":true}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert!(!c.inner.lock().pods.contains_key("agents.a1") && !c.dir.join("pods/agents.a1.json").exists());
    assert!(c.inner.lock().commands.get(&delete.id).is_none());

    // A full listing without a pod its node acknowledged says it is lost.
    c.advance_pods().await.unwrap();
    for key in ["b1", "c1"] {
        let sent = pod_command(&c, key).unwrap();
        node.results.push(CommandResult { id: sent.id, result: json!({"pod":key,"state":"stopped","generation":0}).into(), error: None });
    }
    c.report("agents-node", "session", node.clone()).await.unwrap();
    node.results.clear();
    node.pods = vec![serde_json::from_value(json!({"app":"agents","key":"c1","state":"stopped","revision":"r","generation":0,"updated_at":20.0})).unwrap()];
    node.pods_full = Some(true);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (b1, c1) = (pod(&c, "b1"), pod(&c, "c1"));
    assert_eq!((b1.state.as_str(), c1.state.as_str()), ("failed", "stopped"));
    assert!(b1.error.unwrap().contains("no longer holds it"));

    // A restarted scheduler has its pods and their revisions.
    let restarted = WorkloadController::new(c.fleet.clone(), "cluster".into()).unwrap();
    let i = restarted.inner.lock();
    assert_eq!(i.pods.keys().collect::<Vec<_>>(), ["agents.b1", "agents.c1"]);
    assert!(i.revisions.contains_key(&b1.revision));
}

#[tokio::test]
async fn a_pod_mode_app_has_no_replicas_to_scale_and_its_settings_are_its_next_revision() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", pods_node(&ns)).await.unwrap();
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await.0, StatusCode::CREATED);
    let (status, _) = call(&c, "PUT", &format!("/apps/agents/scale?namespace={ns}"), json!({"replicas":2})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let mut pods = agents_spec()["pods"].clone();
    pods["max"] = json!(10);
    let (status, view) = call(&c, "PUT", &format!("/apps/agents/settings?namespace={ns}"), json!({"image":"agent:2","pods":pods})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{view}");
    let spec = c.inner.lock().apps["agents"].spec.0.clone();
    assert_eq!((&spec["image"], &spec["pods"]["max"]), (&json!("agent:2"), &json!(10)));
    pods["shapes"] = json!({});
    assert_eq!(call(&c, "PUT", &format!("/apps/agents/settings?namespace={ns}"), json!({"pods":pods})).await.0, StatusCode::BAD_REQUEST);
    // Enabling it places nothing: its entry goes where its pods are.
    c.deploy(&ns, "agents").await.unwrap();
    assert!(c.inner.lock().commands.open().next().is_none());
}

#[tokio::test]
async fn an_apps_isolation_and_network_are_settings_of_its_own_that_need_an_isolating_node() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", pods_node(&ns)).await.unwrap();
    let mut spec = agents_spec();
    spec["isolation"] = json!({"read_only_root":true,"tmpfs_mb":{"/tmp":128},"pids":4096});
    // No node launches with isolation yet.
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await.0, StatusCode::CREATED);
    let settings = format!("/apps/agents/settings?namespace={ns}");
    assert_eq!(call(&c, "PUT", &settings, json!({"network":"isolated"})).await.0, StatusCode::CONFLICT);
    let mut node = pods_node(&ns);
    node.runtime_capabilities.push("shim-isolation-v1".into());
    c.report("agents-node", "session", node).await.unwrap();
    let (status, view) = call(&c, "PUT", &settings, json!({"network":"isolated","isolation":{"capabilities":["NET_BIND_SERVICE"]}})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{view}");
    let spec = c.inner.lock().apps["agents"].spec.0.clone();
    assert_eq!((&spec["network"], &spec["isolation"]), (&json!("isolated"), &json!({"capabilities":["NET_BIND_SERVICE"]})));
    for bad in [json!({"network":"host"}), json!({"isolation":{"pids":1}}), json!({"isolation":{"privileged":true}})] {
        assert_eq!(call(&c, "PUT", &settings, bad.clone()).await.0, StatusCode::BAD_REQUEST, "{bad}");
    }
}

#[tokio::test]
async fn a_pod_idle_past_its_apps_idle_stop_s_is_stopped_and_a_route_request_wakes_it() {
    let (_dir, c, ns) = setup().await;
    let mut node = pods_node(&ns);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let mut spec = agents_spec();
    spec["pods"]["idle_stop_s"] = json!(600);
    for bad in [json!(59), json!(604_801), json!("600")] {
        let mut s = spec.clone(); s["pods"]["idle_stop_s"] = bad.clone();
        assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":s})).await.0,
            StatusCode::BAD_REQUEST, "{bad}");
    }
    // An app that stops idle pods needs a node that reports their idleness.
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await.0, StatusCode::CREATED);
    assert!(!node.supports_runtime(c.inner.lock().apps["agents"].entry()));
    node.runtime_capabilities.push("shim-pods-idle-v1".into());
    assert!(node.supports_runtime(c.inner.lock().apps["agents"].entry()));
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let path = |key: &str, action: &str| format!("/apps/agents/pods/{key}{action}?namespace={ns}");
    assert_eq!(call(&c, "PUT", &path("a1", ""), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);

    // Running and idle for less than idle_stop_s, it keeps running; past it, it is stopped.
    let set = |desired: &str, state: &str, idle_since: Option<f64>| {
        let mut i = c.inner.lock();
        let m = i.pods.get_mut("agents.a1").unwrap();
        (m.desired, m.state, m.idle_since) = (desired.into(), state.into(), idle_since);
    };
    set("running", "running", Some(now() - 300.0));
    c.advance_pods().await.unwrap();
    assert_eq!(pod(&c, "a1").desired, "running");
    set("running", "running", Some(now() - 601.0));
    c.advance_pods().await.unwrap();
    assert_eq!(pod(&c, "a1").desired, "stopped");

    // A token that may only read wakes it (but may not start it), and waking a running pod changes nothing.
    let reader = user_token(&c, &ns, 7, "scope=default", false).await;
    let wake = |token: String| { let c = c.clone(); let p = path("a1", "/wake"); async move {
        scale_call(c, &token, "POST", &p, json!({})).await.status() } };
    assert_eq!(scale_call(c.clone(), &reader, "POST", &path("a1", "/start"), json!({})).await.status(), StatusCode::FORBIDDEN);
    set("stopped", "stopped", None);
    assert_eq!(wake(reader.clone()).await, StatusCode::ACCEPTED);
    assert_eq!(pod(&c, "a1").desired, "running");
    set("running", "running", None);
    assert_eq!(wake(reader.clone()).await, StatusCode::ACCEPTED);
    assert_eq!((pod(&c, "a1").desired.as_str(), pod(&c, "a1").state.as_str()), ("running", "running"));
    assert_eq!(scale_call(c.clone(), &reader, "POST", &path("nope", "/wake"), json!({})).await.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_app_keeps_its_two_newest_revisions_and_a_pod_on_an_older_one_moves_on() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", pods_node(&ns)).await.unwrap();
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

    // A pod on a revision the app no longer keeps: running, its settings wait for a start.
    let path = format!("/apps/agents/pods/a1?namespace={ns}");
    assert_eq!(call(&c, "PUT", &path, json!({"shape":"small"})).await.0, StatusCode::CREATED);
    {
        let mut i = c.inner.lock();
        let m = i.pods.get_mut("agents.a1").unwrap();
        (m.revision, m.desired) = (r1.clone(), "running".into());
    }
    let (status, refused) = call(&c, "PUT", &path, json!({"shape":"small","env":{"A":"1"}})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(refused.as_str().unwrap().contains("revision latest"), "{refused}");
    // Stopped, its settings change against the app's latest template.
    c.inner.lock().pods.get_mut("agents.a1").unwrap().desired = "stopped".into();
    assert_eq!(call(&c, "PUT", &path, json!({"shape":"small","env":{"A":"1"}})).await.0, StatusCode::OK);

    // A restarted scheduler keeps the same revisions, in the same order.
    let restarted = WorkloadController::new(c.fleet.clone(), "cluster".into()).unwrap();
    assert_eq!(kept(&restarted), kept(&c));
    // Deleting the app drops them all.
    c.forget_revisions("agents", 0).unwrap();
    assert!(kept(&c).is_empty() && std::fs::read_dir(c.dir.join("revisions")).unwrap().next().is_none());
}

#[tokio::test]
async fn a_pod_carries_its_own_launch_over_a_template_without_image_or_user() {
    let (_dir, c, ns) = setup().await;
    let mut node = pods_node(&ns);
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let mut spec = agents_spec();
    spec.as_object_mut().unwrap().retain(|k, _| k != "image" && k != "user");
    let (status, app) = call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await;
    assert_eq!(status, StatusCode::CREATED, "an app with pods may leave image and user to its pods: {app}");
    let path = |key: &str, action: &str| format!("/apps/agents/pods/{key}{action}?namespace={ns}");
    let launch = json!({"shape":"small","image":"openclaw:1","entrypoint":"sh","command":["-c","start"],"workdir":"/home/node",
        "user":"1000:1000","health_path":"/ready","disk_target":"/home/node"});
    for (field, value) in [("image", Value::Null), ("user", json!("0:0")), ("user", json!("agent")), ("disk_target", json!("home")),
        ("command", json!("start")), ("volumes", json!(["/:/host"]))] {
        let mut body = launch.clone();
        body[field] = value;
        assert_eq!(call(&c, "PUT", &path("a1", ""), body.clone()).await.0, StatusCode::BAD_REQUEST, "{body}");
    }
    let (status, a1) = call(&c, "PUT", &path("a1", ""), launch.clone()).await;
    assert_eq!(status, StatusCode::CREATED, "{a1}");
    assert_eq!(a1["launch"]["image"], "openclaw:1");
    assert_eq!(a1["launch"]["disk_target"], "/home/node");
    // A null env or labels clears it; a pod always has a shape.
    let (_, a1) = call(&c, "PUT", &path("a1", ""), json!({"env":{"A":"1"},"labels":{"t":"x"}})).await;
    assert_eq!((&a1["env"], &a1["labels"]), (&json!(["A"]), &json!({"t":"x"})));
    let (status, a1) = call(&c, "PUT", &path("a1", ""), json!({"env":null,"labels":null})).await;
    assert_eq!((status, &a1["env"], &a1["labels"], &a1["shape"]), (StatusCode::OK, &json!([]), &json!({}), &json!("small")));
    assert_eq!(call(&c, "PUT", &path("a1", ""), json!({"shape":null})).await.0, StatusCode::BAD_REQUEST);

    // Its node runs its effective template, named by that template's own hash.
    let create = c.inner.lock().commands.open().find(|o| o.created().is_some()).cloned().unwrap();
    let mut entry = create.created().unwrap().0.clone();
    // As its node reports it: with its app's name, as a node fills it in.
    (entry["ready"], entry["cleaned"], entry["app"]) = (json!(true), json!(true), json!("agents"));
    node.apps = vec![entry.clone().into()];
    node.results = vec![CommandResult { id: create.id.clone(), result: json!({}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);
    c.inner.lock().deployments.get_mut("agents-node-agents").unwrap().disabled = false;
    entry["disabled"] = json!(false);
    node.apps = vec![entry.clone().into()];
    node.results.clear();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    assert_eq!(call(&c, "POST", &path("a1", "/start"), json!({})).await.0, StatusCode::ACCEPTED);
    c.advance_pods().await.unwrap();
    let start = pod_command(&c, "a1").unwrap();
    let template = &start.parameters["template"];
    assert_eq!((&template["image"], &template["user"], &template["entrypoint"], &template["health_path"], &template["pods"]["disk_target"]),
        (&json!("openclaw:1"), &json!("1000:1000"), &json!("sh"), &json!("/ready"), &json!("/home/node")));
    assert_eq!(start.parameters["revision"], fleet_proto::workload::revision(template));
    assert_ne!(start.parameters["revision"], json!(pod(&c, "a1").revision), "the app's revision is not what the pod runs");
    node.results = vec![CommandResult { id: start.id.clone(), result: json!({"pod":"a1","state":"starting","generation":1}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();

    // Its disk was made for its user at its home; its image may change.
    for change in [json!({"user":"1001:1001"}), json!({"disk_target":"/home/agent"})] {
        assert_eq!(call(&c, "PUT", &path("a1", ""), change.clone()).await.0, StatusCode::CONFLICT, "{change}");
    }
    assert_eq!(call(&c, "PUT", &path("a1", ""), json!({"image": null})).await.0, StatusCode::BAD_REQUEST,
        "the template has no image to fall back to");
    let (status, changed) = call(&c, "PUT", &path("a1", ""), json!({"image":"openclaw:2"})).await;
    assert_eq!((status, &changed["launch"]["image"], &changed["launch"]["user"]), (StatusCode::OK, &json!("openclaw:2"), &json!("1000:1000")));
    c.advance_pods().await.unwrap();
    let restart = pod_command(&c, "a1").unwrap();
    assert_eq!((restart.desired(), &restart.parameters["template"]["image"]), ("running", &json!("openclaw:2")));
    node.results = vec![CommandResult { id: restart.id.clone(), result: json!({"pod":"a1","state":"starting","generation":2}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();

    // A running pod whose revision is dropped, but whose effective template the latest gives
    // too, moves to the latest instead of answering 409.
    c.forget_revisions("agents", 0).unwrap();
    let (status, moved) = call(&c, "PUT", &path("a1", ""), json!({"env":{"A":"2"}})).await;
    assert_eq!((status, &moved["latest"]), (StatusCode::OK, &json!(true)), "{moved}");
}

#[tokio::test]
async fn a_policy_bound_pod_is_launched_as_its_own_record_says() {
    let (_dir, c, ns) = setup().await;
    let mut node = pods_node(&ns);
    node.runtime_capabilities.extend(["shim-network-v1", "shim-openshell-services-v1", fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY].map(String::from));
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let mut spec = agents_spec();
    (spec["extensions"], spec["services"], spec["env"]) = (json!({"example-v1":{"mode":"shared"}}), json!(["app"]), json!({"A":"template"}));
    let (status, app) = call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await;
    assert_eq!(status, StatusCode::CREATED, "{app}");
    let path = |key: &str, action: &str| format!("/apps/agents/pods/{key}{action}?namespace={ns}");
    // A pod gives payloads only for the extensions its app names, and runs its image's own entrypoint.
    for body in [json!({"shape":"small","extensions":{"other-v1":{}}}), json!({"shape":"small","entrypoint":"sh"})] {
        assert_eq!(call(&c, "PUT", &path("a1", ""), body.clone()).await.0, StatusCode::BAD_REQUEST, "{body}");
    }
    let own = json!({"shape":"small","env":{"B":"pod"},"extensions":{"example-v1":{"mode":"own"}}});
    let (status, a1) = call(&c, "PUT", &path("a1", ""), own).await;
    assert_eq!(status, StatusCode::CREATED, "{a1}");
    let create = c.inner.lock().commands.open().find(|o| o.created().is_some()).cloned().unwrap();
    let mut entry = create.created().unwrap().0.clone();
    (entry["ready"], entry["cleaned"], entry["app"]) = (json!(true), json!(true), json!("agents"));
    node.apps = vec![entry.clone().into()];
    node.results = vec![CommandResult { id: create.id.clone(), result: json!({}).into(), error: None }];
    c.report("agents-node", "session", node.clone()).await.unwrap();
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);
    c.inner.lock().deployments.get_mut("agents-node-agents").unwrap().disabled = false;
    entry["disabled"] = json!(false);
    node.apps = vec![entry.into()];
    node.results.clear();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    // Fleet holds its launch to what it keeps of it, which a one-off environment is not.
    assert_eq!(call(&c, "POST", &path("a1", "/start"), json!({"env_once":{"T":"x"}})).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(call(&c, "POST", &path("a1", "/start"), json!({})).await.0, StatusCode::ACCEPTED);
    c.advance_pods().await.unwrap();
    let start = pod_command(&c, "a1").unwrap();
    assert_eq!(start.parameters["template"]["extensions"], json!({"example-v1":{"mode":"own"}}));
    node.results = vec![CommandResult { id: start.id.clone(), result: json!({"pod":"a1","state":"starting","generation":1}).into(), error: None }];

    // Its node reports its reservation: Fleet launches its pod's environment, its shape's
    // limits and its disk, under its pod's quota.
    let instance = |ready: bool| json!({"entry_name":"agents","ready":ready,"services":if ready { json!(["app"]) } else { json!([]) },
        "execution":{"namespace":ns,"workload":"agents","allocation_id":"a1","lease_id":start.id,"generation":1,"node_id":"agents-machine"}});
    node.runtime_instances = serde_json::from_value(json!([instance(false)])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let [r] = <[_; 1]>::try_from(c.native_reservations()).ok().expect("one reservation");
    assert_eq!(r.execution.allocation_id, "a1");
    assert_eq!(r.spec["env"], json!({"A":"template","B":"pod","HOME":"/home/agent","TMPDIR":"/home/agent"}));
    assert_eq!((&r.spec["cpus"], &r.spec["memory_gb"], &r.spec["extensions"]), (&json!(1.0), &json!(1.0), &json!({"example-v1":{"mode":"own"}})));
    let bytes = fleet_proto::workload::disk_image_bytes(1.0, fleet_proto::workload::DEFAULT_BYTES_PER_INODE);
    assert_eq!(r.spec["disks"], json!([{"name":"home","target":"/home/agent","bytes":bytes,"bytes_per_inode":fleet_proto::workload::DEFAULT_BYTES_PER_INODE}]));

    // Ready on its node, it is reachable only once its policy route is: here there is none.
    node.results.clear();
    node.pods = vec![serde_json::from_value(json!({"app":"agents","key":"a1","state":"running","revision":start.parameters["revision"],
        "generation":1,"updated_at":10.0})).unwrap()];
    node.runtime_instances = serde_json::from_value(json!([instance(true)])).unwrap();
    c.report("agents-node", "session", node.clone()).await.unwrap();
    let (_, a1) = call(&c, "GET", &path("a1", ""), Value::Null).await;
    assert_eq!(a1["state"], "running", "{a1}");
    assert!(a1["runtime_instance"].is_null(), "{a1}");

    // A pod that is not to run has no launch.
    assert_eq!(call(&c, "POST", &path("a1", "/stop"), json!({})).await.0, StatusCode::ACCEPTED);
    assert!(c.native_reservations().is_empty());
}

#[tokio::test]
async fn a_pods_logs_are_read_on_its_node_by_its_name_there() {
    let (_dir, c, ns) = setup().await;
    c.report("agents-node", "session", pods_node(&ns)).await.unwrap();
    c.fleet.log_relay.heartbeat("agents-node", "session");
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":agents_spec()})).await.0, StatusCode::CREATED);
    assert_eq!(call(&c, "PUT", &format!("/apps/agents/pods/a1?namespace={ns}"), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    assert_eq!(call(&c, "GET", &format!("/apps/agents/pods/a2/logs?namespace={ns}"), Value::Null).await.0, StatusCode::NOT_FOUND);
    assert_eq!(call(&c, "POST", &format!("/apps/agents/pods/a1/logs?namespace={ns}"), Value::Null).await.0, StatusCode::METHOD_NOT_ALLOWED);
    // A stopped pod's log is done once nothing more is in it.
    for (data, done) in [(&b"up\n"[..], false), (&b""[..], true)] {
        let path = format!("/apps/agents/pods/a1/logs?namespace={ns}&offset=3");
        let reading = { let c = c.clone(); tokio::spawn(async move { call(&c, "GET", &path, Value::Null).await }) };
        let asked = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                if let Some(r) = c.fleet.log_relay.heartbeat("agents-node", "session").into_iter().next() { break r; }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.unwrap();
        assert_eq!((asked.target.as_str(), asked.offset), ("agents@a1", Some(3)));
        let chunk = crate::log_relay::LogChunk { data: data.to_vec(), offset: 3 + data.len() as u64 };
        c.fleet.log_relay.claim(&asked.ticket, "agents-node", "session").unwrap().send(Ok(chunk)).unwrap();
        let (status, body) = reading.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({"data": String::from_utf8_lossy(data), "offset": 3 + data.len(), "done": done}));
    }
}

/// A scheduler whose gateway runs `mandate-v2`, with its issuer `clawup` bound to `bindings`.
async fn issuer_setup(bindings: &[&str]) -> (tempfile::TempDir, Arc<WorkloadController>, String) {
    let bindings: Vec<String> = bindings.iter().map(|b| b.to_string()).collect();
    setup_with(move |cfg, dir| {
        let elf = dir.join("guest.elf");
        std::fs::write(&elf, b"\x7fELF-policy-fixture").unwrap();
        cfg.policy_gateway = Some(crate::config::PolicyGatewayConfig {
            openshell: Some(crate::config::OpenShellConfig {
                embedded_args: vec!["--config".into(), "/c".into()],
                admission_policy: trusted_shim::openshell_gateway::resource_admission::DriverAdmissionConfig::default().acknowledgement(),
                gateway: None,
                extensions: [("mandate-v2".to_string(), json!({}))].into(),
                extension_issuers: [("mandate-v2".to_string(), [("clawup".to_string(), bindings)].into())].into(),
            }),
            program_sha256: hex::encode(sha2::Sha256::digest(std::fs::read(&elf).unwrap())),
            program_elf: elf,
            program_vkey: "01".repeat(32),
            preflight: None,
        });
    }).await
}

fn mandates(issuer: Option<&str>) -> Value {
    let mut payload = json!({"owner":"u1","agent":"a1","names":["m"]});
    if let Some(issuer) = issuer {
        payload["issuer"] = json!(issuer);
    }
    json!({"shape":"small","extensions":{"mandate-v2":payload}})
}

#[tokio::test]
async fn pod_issuer_bound() {
    // The test namespace may give clawup's payloads; another namespace may not.
    let (_dir, c, ns) = issuer_setup(&["test"]).await;
    let mut node = pods_node(&ns);
    node.runtime_capabilities.extend(["shim-network-v1", "shim-openshell-services-v1", "shim-openshell-provisioning-v1",
        "runtime-extension:mandate-v2", fleet_proto::workload::POD_NATIVE_DISKS_CAPABILITY].map(String::from));
    c.report("agents-node", "session", node).await.unwrap();
    let mut spec = agents_spec();
    (spec["extensions"], spec["services"]) = (json!({"mandate-v2":{}}), json!(["app"]));
    let (status, app) = call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await;
    assert_eq!(status, StatusCode::CREATED, "{app}");
    let path = |key: &str| format!("/apps/agents/pods/{key}?namespace={ns}");
    let (status, pod) = call(&c, "PUT", &path("a1"), mandates(Some("clawup"))).await;
    assert_eq!(status, StatusCode::CREATED, "{pod}");
    // An issuer not bound here, or none, is refused.
    let (status, refused) = call(&c, "PUT", &path("a2"), mandates(Some("other"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(refused.as_str().unwrap().contains("issuer other"), "{refused}");
    assert_eq!(call(&c, "PUT", &path("a3"), mandates(None)).await.0, StatusCode::BAD_REQUEST);
    // A pod not given its payload yet is created, and checked when it starts.
    assert_eq!(call(&c, "PUT", &path("a4"), json!({"shape":"small"})).await.0, StatusCode::CREATED);
    c.inner.lock().apps.get_mut("agents").unwrap().set_disabled(false);
    let (status, refused) = call(&c, "POST", &format!("/apps/agents/pods/a4/start?namespace={ns}"), json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(refused.as_str().unwrap().contains("names no issuer"), "{refused}");
    // An app's own payload is checked too, when it is set and when it is created.
    let set = json!({"extensions":{"mandate-v2":{"issuer":"other"}}});
    assert_eq!(call(&c, "PUT", &format!("/apps/agents/settings?namespace={ns}"), set).await.0, StatusCode::BAD_REQUEST);
    let mut own = agents_spec();
    (own["extensions"], own["services"]) = (json!({"mandate-v2":{"issuer":"other"}}), json!(["app"]));
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"own","spec":own})).await.0, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn pod_issuer_app_bound() {
    // Bound to another app of the namespace: this app's pods may not use the issuer.
    let (_dir, c, ns) = issuer_setup(&["test/prod-agents"]).await;
    let mut spec = agents_spec();
    (spec["extensions"], spec["services"]) = (json!({"mandate-v2":{}}), json!(["app"]));
    assert_eq!(call(&c, "POST", &format!("/apps?namespace={ns}"), json!({"name":"agents","spec":spec})).await.0, StatusCode::CREATED);
    let (status, refused) = call(&c, "PUT", &format!("/apps/agents/pods/a1?namespace={ns}"), mandates(Some("clawup"))).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{refused}");
}
