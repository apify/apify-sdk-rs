//! The Actor lifecycle, end to end. An Actor owns the process (global services, `exit`), so every
//! scenario runs in a child process: this test binary again, running only [`child`].

mod common;

use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use std::time::{Duration, Instant};

use apify::Actor;
use crawlee::StorageIdentifier;
use crawlee::core::StorageResult;
use crawlee::core::storage::backend::{DatasetBackend, KeyValueStoreBackend, RequestQueueBackend, StorageBackend};
use serde_json::{Value, json};

use common::{DEFAULT_DATASET, DEFAULT_QUEUE, DEFAULT_STORE, FakeApi, RunUpdateFault, TOKEN};

const SCENARIO: &str = "APIFY_SDK_TEST_SCENARIO";

/// Runs `scenario` of [`child`] in a new process, with `vars` as its whole environment. The wait
/// is off the runtime, which serves the fake API meanwhile.
async fn run_child(scenario: &str, vars: &[(&str, String)], cwd: &Path) -> Output {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command.args(["child", "--exact", "--nocapture", "--test-threads=1"]).env_clear().current_dir(cwd);
    command.env(SCENARIO, scenario).env("RUST_BACKTRACE", "1");
    for (name, value) in vars {
        command.env(name, value);
    }
    tokio::task::spawn_blocking(move || command.output().unwrap()).await.unwrap()
}

fn platform_env(api: &FakeApi, events_url: Option<String>) -> Vec<(&'static str, String)> {
    let mut vars = vec![
        ("APIFY_IS_AT_HOME", "1".to_owned()),
        ("APIFY_TOKEN", TOKEN.to_owned()),
        ("APIFY_API_BASE_URL", api.url.clone()),
        ("APIFY_API_PUBLIC_BASE_URL", api.url.clone()),
        ("ACTOR_DEFAULT_DATASET_ID", DEFAULT_DATASET.to_owned()),
        ("ACTOR_DEFAULT_KEY_VALUE_STORE_ID", DEFAULT_STORE.to_owned()),
        ("ACTOR_DEFAULT_REQUEST_QUEUE_ID", DEFAULT_QUEUE.to_owned()),
        ("ACTOR_RUN_ID", "run-1".to_owned()),
        ("ACTOR_MEMORY_MBYTES", "1024".to_owned()),
        ("APIFY_METAMORPH_AFTER_SLEEP_MILLIS", "100".to_owned()),
    ];
    if let Some(url) = events_url {
        vars.push(("ACTOR_EVENTS_WEBSOCKET_URL", url));
    }
    vars
}

fn assert_exit(output: &Output, code: i32) {
    assert_eq!(
        output.status.code(),
        Some(code),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn terminal_messages(api: &FakeApi) -> Vec<String> {
    api.run_updates()
        .iter()
        .filter(|update| update["isStatusMessageTerminal"] == true)
        .map(|update| update["statusMessage"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn input_and_output_on_the_platform() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", br#"{"greeting":"hi"}"#, "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("echo", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "echo": { "greeting": "hi" } })]);
    assert_eq!(terminal_messages(&api), ["Echoed"]);
    assert!(!dir.path().join("storage").exists(), "nothing is stored locally");
}

/// Google Sheets sharing links in `requestsFromUrl` entries come as the links of their CSV exports.
#[tokio::test]
async fn the_input_has_google_sheets_csv_export_links() {
    let api = FakeApi::start().await;
    let input = json!({
        "startUrls": [{ "requestsFromUrl": "https://docs.google.com/spreadsheets/d/abc-123/edit?usp=sharing" }],
    });
    api.put_record(DEFAULT_STORE, "INPUT", input.to_string().as_bytes(), "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("echo", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let expected = json!({
        "startUrls": [{ "requestsFromUrl": "https://docs.google.com/spreadsheets/d/abc-123/gviz/tq?tqx=out:csv" }],
    });
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "echo": expected })]);
}

/// A multi-tenant Server Actor run charges per request: items pushed with an event are refused,
/// and the other items are not charged.
#[tokio::test]
async fn a_multi_tenant_run_charges_per_request_only() {
    let api = FakeApi::start().await;
    api.put_run(json!({
        "id": "run-1",
        "standby": { "deployment": "MULTI_TENANT_PAYING_USERS" },
        "options": {},
        "chargedEventCounts": {},
    }));
    let pricing = json!({
        "pricingModel": "PAY_PER_EVENT",
        "startedAt": "2020-01-01T00:00:00.000Z",
        "pricingPerEvent": { "actorChargeEvents": {
            "test-event": { "eventTitle": "Test", "eventPriceUsd": 1 },
            "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.001 },
        }},
    });
    api.put_actor(json!({ "id": "actor-1", "pricingInfos": [pricing] }));
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_META_ORIGIN", "STANDBY".to_owned()));
    vars.push(("ACTOR_ID", "actor-1".to_owned()));
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("multi-tenant", &vars, dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("CURRENT RUN run-1"), "{stdout}");
    assert!(stdout.contains("PUSH AND CHARGE Charging for pushed items is not supported"), "{stdout}");
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "id": 3 })]);
    let charges: Vec<Value> = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body)
        .collect();
    assert_eq!(charges, [json!({ "eventName": "test-event", "count": 1, "requestId": "some-request-id" })]);
    assert_eq!(api.count_calls("GET /v2/actor-runs/run-1"), 1, "the run is fetched once");
}

#[tokio::test]
async fn a_failing_user_function_exits_with_91() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("fail", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 91);
    assert!(String::from_utf8_lossy(&output.stdout).contains("boom"));
    // The exit options of `main_with` are kept.
    assert_eq!(terminal_messages(&api), ["Done"]);
}

#[tokio::test]
async fn fail_exits_with_1_or_the_code_given() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("fail-default", &platform_env(&api, None), dir.path()).await, 1);
    assert_exit(&run_child("fail-code", &platform_env(&api, None), dir.path()).await, 3);
    // As `fail({ exitCode: 0 })` in JS.
    assert_exit(&run_child("fail-zero", &platform_env(&api, None), dir.path()).await, 0);
}

/// `Actor::init` and `exit` without `Actor::main`, and the functions of the Actor in between.
#[tokio::test]
async fn an_actor_initialized_and_exited_explicitly() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", br#"{"greeting":"hi"}"#, "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("init-exit", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "echo": { "greeting": "hi" } })]);
    assert_eq!(terminal_messages(&api), ["Echoed"]);
}

#[tokio::test]
async fn listeners_registered_before_init_are_attached_by_init() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("listen-before-init", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    // The listeners of the exit see its options.
    assert!(stdout.contains(r#"EXIT LISTENER kept Some("Bye")"#), "{stdout}");
    assert!(!stdout.contains("EXIT LISTENER removed"), "{stdout}");
}

#[tokio::test]
async fn status_messages_are_logged_at_their_level_and_return_the_updated_run() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("status-local", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("[Status message]: at info by default"), "{stdout}");
    assert!(!stdout.contains("[Status message]: at debug"), "{stdout}");
}

#[tokio::test]
async fn every_child_run_is_recorded_listed_after_a_restart_and_aborted_with_the_parent_on_exit() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let vars = platform_env(&api, None);
    let calls = |api: &FakeApi| -> Vec<String> { api.platform_calls().into_iter().map(|(path, _, _)| path).collect() };

    let output = run_child("child-runs", &vars, dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("RUNS child-1 child-2 child-3"), "{stdout}");
    assert!(stdout.contains(r#"CHILD RUNS ["child-1:false", "child-2:false", "child-3:true"]"#), "{stdout}");
    assert_eq!(
        calls(&api),
        [
            "/v2/actors/user~a/runs",
            "/v2/actor-tasks/user~b/runs",
            "/v2/actors/user~c/runs",
            "/v2/actor-runs/child-3/abort"
        ]
    );

    // After a restart, the runs recorded earlier are listed first.
    let output = run_child("child-runs", &vars, dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("RUNS child-4 child-5 child-6"), "{stdout}");
    assert!(
        stdout.contains(
            r#"CHILD RUNS ["child-1:false", "child-2:false", "child-3:true", "child-4:false", "child-5:false", "child-6:true"]"#
        ),
        "{stdout}"
    );
    let (stored, _) = api.record(DEFAULT_STORE, "APIFY_ACTOR_CHILD_RUNS").unwrap();
    let stored: Value = serde_json::from_slice(&stored).unwrap();
    let keys: Vec<&String> = stored["runs"].as_object().unwrap().keys().collect();
    assert_eq!(keys, ["run:child-1", "run:child-2", "run:child-3", "run:child-4", "run:child-5", "run:child-6"]);
    assert_eq!(
        stored["runs"]["run:child-6"],
        json!({ "runId": "child-6", "status": "READY", "abortWithParent": true })
    );
    // Its recorded status is still active, so the earlier run is aborted again.
    let mut aborts: Vec<String> = calls(&api)[7..].to_vec();
    aborts.sort();
    assert_eq!(aborts, ["/v2/actor-runs/child-3/abort", "/v2/actor-runs/child-6/abort"]);
}

/// apify-sdk-js#961: identical calls return one run with `APIFY_AUTO_MEMOIZE_CHILD_RUNS`.
#[tokio::test]
async fn identical_child_runs_are_started_once_when_memoized() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_AUTO_MEMOIZE_CHILD_RUNS", "1".to_owned()));
    let output = run_child("memoized-child-runs", &vars, dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("RUNS child-1 child-1 child-2 child-3"), "{stdout}");
    let starts: Vec<String> = api.platform_calls().into_iter().map(|(path, _, _)| path).collect();
    assert_eq!(starts, ["/v2/actors/user~a/runs", "/v2/actors/user~a/runs", "/v2/actor-tasks/user~a/runs"]);
}

/// apify-sdk-js#967: the platform may announce an abort before the Actor listens for it.
#[tokio::test]
async fn an_aborting_event_is_replayed_to_later_listeners() {
    let api = FakeApi::start().await;
    let events = common::serve_events(Duration::ZERO, vec![json!({ "name": "aborting", "data": null })]).await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("late-listener", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("FIRST aborting") && stdout.contains("REPLAYED aborting"), "{stdout}");
}

/// An empty state key is the default one, and a state can live in another store (x08).
#[tokio::test]
async fn states_default_their_key_and_can_live_in_a_named_store() {
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("use-state", &[], dir.path()).await, 0);
    let read = |path: &str| -> Value {
        serde_json::from_slice(&std::fs::read(dir.path().join("storage/key_value_stores").join(path)).unwrap()).unwrap()
    };
    assert_eq!(read("default/APIFY_GLOBAL_STATE"), json!({ "n": 1 }));
    assert_eq!(read("states/APIFY_GLOBAL_STATE"), json!({ "m": 2 }));
    // A value of a content type of its own (x09).
    let page = dir.path().join("storage/key_value_stores/default/PAGE");
    assert_eq!(std::fs::read_to_string(page).unwrap(), "<p>hi</p>");
}

/// A failure to read the input record is passed through, not reported as a missing input.
#[tokio::test]
async fn a_failure_to_read_the_input_is_not_a_missing_input() {
    use axum::http::StatusCode;
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", br#"{"a": 1}"#, "application/json");
    api.fail_next(&format!("GET /v2/key-value-stores/{DEFAULT_STORE}/records/INPUT"), 100, StatusCode::BAD_REQUEST);
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("input-error-kind", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("STORAGE ERROR"), "{stdout}");
}

/// The SDK opens `force_cloud` storages through its own backend, also when `init` got a storage
/// of the Actor's own.
#[tokio::test]
async fn force_cloud_storages_bypass_a_custom_storage() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("force-cloud-custom-storage", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "where": "cloud" })]);
}

/// A storage installed before `init` is kept, as in JS; another one given to `init` then fails.
#[tokio::test]
async fn a_storage_installed_before_init_is_kept() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("storage-before-init", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert!(String::from_utf8_lossy(&output.stdout).contains(r#"KEPT [{"where":"memory"}]"#), "{output:?}");
    assert!(api.dataset_items(DEFAULT_DATASET).is_empty());
    assert_exit(&run_child("storage-conflict", &[], dir.path()).await, 0);
}

#[tokio::test]
async fn the_actor_panics_before_init() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("before-init", &[], dir.path()).await;
    assert_exit(&output, 101);
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("Actor::init() must be called before the other functions of Actor")
    );
}

#[tokio::test]
async fn an_aborted_run_exits_gracefully_after_saving_its_state() {
    let api = FakeApi::start().await;
    let events =
        common::serve_events(Duration::from_millis(500), vec![json!({ "name": "aborting", "data": null })]).await;
    let dir = tempfile::tempdir().unwrap();

    let started = Instant::now();
    let output = run_child("wait", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    assert!(started.elapsed() < Duration::from_secs(20), "did not wait for the user function");
    let (state, _) = api.record(DEFAULT_STORE, "STATE").expect("state saved on exit");
    assert_eq!(serde_json::from_slice::<Value>(&state).unwrap(), json!({ "count": 1 }));
}

#[tokio::test]
async fn child_runs_started_with_abort_with_parent_are_aborted_gracefully_with_the_run() {
    let api = FakeApi::start().await;
    let events =
        common::serve_events(Duration::from_millis(1500), vec![json!({ "name": "aborting", "data": null })]).await;
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("abort-with-parent", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    let aborts: Vec<_> = api.platform_calls().into_iter().filter(|(path, _, _)| path.ends_with("/abort")).collect();
    assert_eq!(aborts.len(), 1, "{aborts:?}");
    assert_eq!(aborts[0].0, "/v2/actor-runs/child-1/abort");
    assert_eq!(aborts[0].1.get("gracefully").map(String::as_str), Some("1"));
    let (stored, _) = api.record(DEFAULT_STORE, "APIFY_ACTOR_CHILD_RUNS").unwrap();
    let stored: Value = serde_json::from_slice(&stored).unwrap();
    assert_eq!(stored["runs"]["run:child-1"]["abortWithParent"], true);
    assert_eq!(stored["runs"]["run:child-2"]["abortWithParent"], false);
}

/// `is_at_home`, `new_client`, `start` and `get_current_run` work before `init`, as in JS; a run
/// started then is not tracked.
#[tokio::test]
async fn platform_functions_work_before_init() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("platform-before-init", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("started child-1"), "{stdout}");
    assert!(stdout.contains("current run-1"), "{stdout}");
    assert!(stdout.contains("tracked 0"), "{stdout}");
}

#[tokio::test]
async fn a_migrating_run_saves_its_state_and_reboots() {
    let api = FakeApi::start().await;
    // Once the user function has registered its state.
    let events = common::serve_events(Duration::from_millis(500), vec![
        json!({ "name": "systemInfo", "data": { "cpuCurrentUsage": 10.0, "isCpuOverloaded": false, "memCurrentBytes": 1 } }),
        json!({ "name": "migrating", "data": null }),
    ])
    .await;
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("migrate", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    let calls = api.calls();
    let reboot = calls.iter().position(|call| call == "POST /v2/actor-runs/run-1/reboot").expect("rebooted");
    let saved = calls.iter().position(|call| call == "PUT /v2/key-value-stores/default-store/records/STATE").unwrap();
    assert!(saved < reboot, "the state is saved before the reboot: {calls:?}");
}

/// apify-sdk-js#827: a reboot waits for hanging listeners only up to its timeout, tells the
/// `PersistState` listeners that the run migrates, and can be retried after a failure.
#[tokio::test]
async fn a_failed_reboot_can_be_retried_and_does_not_wait_for_hanging_listeners() {
    use axum::http::StatusCode;
    let api = FakeApi::start().await;
    api.fail_next("POST /v2/actor-runs/run-1/reboot", 1, StatusCode::BAD_REQUEST);
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("reboot-retry", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert_eq!(api.count_calls("POST /v2/actor-runs/run-1/reboot"), 2);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("PERSIST_STATE is_migrating=true"), "{stdout}");
    assert!(stdout.contains("FIRST_REBOOT_FAILED"), "{stdout}");
    assert!(stdout.contains("LISTENERS_NOT_AWAITED"), "the hanging listener is not waited for: {stdout}");
}

/// A reboot waits for the listeners it calls, not for those still running from earlier events.
#[tokio::test]
async fn a_reboot_waits_only_for_the_listeners_it_calls() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("reboot-earlier-listeners", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("SAVED_FOR_REBOOT"), "{stdout}");
    assert!(stdout.contains("EARLIER_NOT_AWAITED"), "{stdout}");
}

fn queue_calls(api: &FakeApi) -> Vec<String> {
    api.calls().into_iter().filter(|call| call.contains("/v2/request-queues")).collect()
}

/// The listing of one request that tells whether the default queue holds requests already.
const QUEUE_CHECK: &str = "GET /v2/request-queues/default-queue/requests";

/// The handled flags of the requests of the default queue on the platform, by URL.
fn platform_queue(api: &FakeApi, urls: &[&str]) -> Vec<Option<bool>> {
    urls.iter()
        .map(|url| {
            let id = crawlee::core::request::unique_key_to_request_id(url);
            api.queue_request(DEFAULT_QUEUE, &id).map(|request| !request["handledAt"].is_null())
        })
        .collect()
}

const QUEUE_URLS: [&str; 3] = ["https://a.test/1", "https://a.test/2", "https://a.test/3"];

#[tokio::test]
async fn a_short_run_makes_only_the_check_that_its_queue_is_empty() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("queue-short", &platform_env(&api, None), dir.path()).await, 0);
    assert_eq!(queue_calls(&api), [QUEUE_CHECK], "only the check that the queue is empty");
}

#[tokio::test]
async fn a_run_ending_with_requests_left_in_memory_does_not_commit_them() {
    // A run that succeeds left them on purpose (it stopped or aborted its crawl), and one that fails
    // ends there: writing them would cost a write each, for nothing. A run that goes on elsewhere
    // (migrating, aborting) moves them on that event.
    for (scenario, succeeds) in [("queue-pending", true), ("queue-pending-fail", false)] {
        let api = FakeApi::start().await;
        let dir = tempfile::tempdir().unwrap();
        let output = run_child(scenario, &platform_env(&api, None), dir.path()).await;
        assert_eq!(output.status.code() == Some(0), succeeds, "{scenario}: {output:?}");
        assert_eq!(platform_queue(&api, &QUEUE_URLS), [None, None, None], "{scenario}");
        assert_eq!(queue_calls(&api), [QUEUE_CHECK], "{scenario}");
    }
}

#[tokio::test]
async fn a_migrating_run_commits_its_queue_before_it_reboots() {
    let api = FakeApi::start().await;
    let events =
        common::serve_events(Duration::from_millis(500), vec![json!({ "name": "migrating", "data": null })]).await;
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("queue-migrate", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    assert_eq!(platform_queue(&api, &QUEUE_URLS), [Some(true), Some(false), Some(false)]);
    let calls = api.calls();
    let reboot = calls.iter().position(|call| call == "POST /v2/actor-runs/run-1/reboot").expect("rebooted");
    let committed = calls.iter().rposition(|call| call.ends_with("/requests/batch")).unwrap();
    assert!(committed < reboot, "{calls:?}");
}

/// The target Actor of a metamorph goes on with the storages of the run: what the SDK holds in
/// memory has to be there before.
#[tokio::test]
async fn a_metamorph_stores_the_queue_and_the_buffered_items_first() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("metamorph-in-memory", &platform_env(&api, None), dir.path()).await, 0);

    assert_eq!(platform_queue(&api, &QUEUE_URLS), [Some(false), Some(false), Some(false)]);
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "n": 1 })]);
    let calls = api.calls();
    let position = |suffix: &str| calls.iter().rposition(|call| call.ends_with(suffix)).unwrap();
    let metamorph = position("/v2/actor-runs/run-1/metamorph");
    assert!(position("/requests/batch") < metamorph, "{calls:?}");
    assert!(position("/items") < metamorph, "{calls:?}");
}

/// The target Actor would miss the requests, so the metamorph fails instead.
#[tokio::test]
async fn a_metamorph_fails_when_the_queue_cannot_be_stored() {
    use axum::http::StatusCode;
    let api = FakeApi::start().await;
    api.fail_next("POST /v2/request-queues/default-queue/requests/batch", 1, StatusCode::FORBIDDEN);
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("metamorph-in-memory", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 91);
    assert_eq!(api.count_calls("POST /v2/actor-runs/run-1/metamorph"), 0);
}

/// Items pushed by a request that finishes while the reboot waits for the crawlers are stored too.
#[tokio::test]
async fn a_reboot_stores_the_items_buffered_while_its_listeners_run() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("reboot-buffered", &platform_env(&api, None), dir.path()).await, 0);

    let calls = api.calls();
    let stored = calls.iter().position(|call| call.ends_with("/items")).expect("stored");
    let reboot = calls.iter().position(|call| call.ends_with("/reboot")).expect("rebooted");
    assert!(stored < reboot, "{calls:?}");
}

#[tokio::test]
async fn a_resumed_run_whose_queue_holds_requests_uses_the_platform_queue() {
    let api = FakeApi::start().await;
    api.add_request(DEFAULT_QUEUE, "https://a.test/left");
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("queue-resumed", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("FETCHED https://a.test/left"), "the request committed before:\n{stdout}");
    assert!(stdout.contains("FETCHED https://a.test/new"), "{stdout}");
    assert!(!queue_calls(&api).is_empty());
}

#[tokio::test]
async fn a_local_run_reads_its_input_from_the_working_directory() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("INPUT.json"), r#"{"greeting":"hello"}"#).unwrap();
    std::fs::create_dir(dir.path().join(".actor")).unwrap();
    let schema = json!({ "input": { "properties": { "maxPages": { "type": "integer", "default": 5 } } } });
    std::fs::write(dir.path().join(".actor/actor.json"), schema.to_string()).unwrap();

    let output = run_child("echo", &[], dir.path()).await;
    assert_exit(&output, 0);
    let item: Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("storage/datasets/default/000000001.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(item, json!({ "echo": { "maxPages": 5, "greeting": "hello" } }));

    // A second run finds the input in the store, which purging on start keeps.
    std::fs::remove_file(dir.path().join("INPUT.json")).unwrap();
    std::fs::write(dir.path().join("storage/key_value_stores/default/INPUT.json"), r#"{"greeting":"again"}"#).unwrap();
    assert_exit(&run_child("echo", &[], dir.path()).await, 0);
    let item: Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("storage/datasets/default/000000001.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(item["echo"]["greeting"], "again");
    assert!(!dir.path().join("storage/datasets/default/000000002.json").exists(), "the dataset was purged");
}

#[tokio::test]
async fn a_local_run_reads_the_default_store_directory_but_not_next_to_a_working_directory_file() {
    let dir = tempfile::tempdir().unwrap();
    // Where `apify run` writes the input; the in-memory backend never reads it.
    let in_memory = [("CRAWLEE_PERSIST_STORAGE", "false".to_owned())];
    std::fs::create_dir_all(dir.path().join("storage/key_value_stores/default")).unwrap();
    std::fs::write(dir.path().join("storage/key_value_stores/default/INPUT.json"), r#"{"from":"storage"}"#).unwrap();
    // The storage root is not looked at.
    std::fs::write(dir.path().join("storage/INPUT.json"), r#"{"from":"root"}"#).unwrap();
    let output = run_child("echo-stdout", &in_memory, dir.path()).await;
    assert_exit(&output, 0);
    assert!(String::from_utf8_lossy(&output.stdout).contains(r#"ECHO {"from":"storage"}"#));

    std::fs::write(dir.path().join("INPUT.json"), r#"{"from":"cwd"}"#).unwrap();
    for vars in [&in_memory[..], &[]] {
        let output = run_child("echo-stdout", vars, dir.path()).await;
        assert_exit(&output, 91);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            stdout.contains(
                r#"Found the input both in the default key-value store and in a "INPUT" or "INPUT.json" file in the working directory. Keep only one of them."#
            ),
            "{stdout}"
        );
    }
}

#[tokio::test]
async fn missing_input_and_late_init_are_errors() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("echo", &[], dir.path()).await;
    assert_exit(&output, 91);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(
            r#"Input does not exist. Expected the "INPUT" record of the default key-value store or a "INPUT" or "INPUT.json" file in the working or default key-value store directory."#
        ),
        "{stdout}"
    );

    assert_exit(&run_child("late-init", &[], dir.path()).await, 0);
}

#[tokio::test]
async fn the_platform_api() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let mut vars = platform_env(&api, None);
    vars.push(("ACTOR_TIMEOUT_AT", (chrono::Utc::now() + chrono::Duration::seconds(100)).to_rfc3339()));
    let log = "2026-01-01T00:00:00.000Z Hello from the child\n  with a second line\n2026-01-01T00:00:01.000Z Done";
    api.set_run_log("child-1", log);
    api.set_run_log("child-2", "2026-01-01T00:00:00.000Z Hello from the task");
    let output = run_child("platform", &vars, dir.path()).await;
    assert_exit(&output, 0);
    // The log of a called run is redirected into this run's log.
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in ["2026-01-01T00:00:00.000Z Hello from the child\n  with a second line", "2026-01-01T00:00:01.000Z Done"]
    {
        assert!(stdout.contains(&format!("hello-world runId:child-1 -> {line}")), "{stdout}");
    }
    // And so is the log of a called task (JS #908).
    assert!(stdout.contains("runId:child-2 -> 2026-01-01T00:00:00.000Z Hello from the task"), "{stdout}");

    let calls = api.platform_calls();
    let paths: Vec<&str> = calls.iter().map(|(path, _, _)| path.as_str()).collect();
    assert_eq!(
        paths,
        [
            "/v2/actors/apify~hello-world/runs",
            "/v2/actor-tasks/user~task/runs",
            "/v2/actor-tasks/user~task/runs",
            "/v2/actor-runs/old-run/resurrect",
            "/v2/actor-runs/other-run/abort",
            "/v2/actor-runs/quiet-run/abort",
            "/v2/webhooks",
            "/v2/actor-runs/run-1/metamorph",
        ]
    );
    let (_, query, input) = &calls[0];
    assert_eq!(input, &json!({ "a": 1 }));
    let timeout: i64 = query["timeout"].parse().unwrap();
    assert!((95..=100).contains(&timeout), "the remaining time of this run: {timeout}");
    assert_eq!(calls[1].1["memory"], "512");
    assert_eq!((&calls[2].1["timeout"], &calls[2].2), (&"60".to_owned(), &json!({ "b": 2 })));
    assert_eq!((&calls[3].1["timeout"], &calls[3].1["memory"]), (&"60".to_owned(), &"256".to_owned()));
    assert_eq!(calls[4].1["gracefully"], "1");
    assert_eq!(
        calls[6].2,
        json!({ "eventTypes": ["ACTOR.RUN.SUCCEEDED"], "requestUrl": "https://example.com/hook", "isAdHoc": true,
                "condition": { "actorRunId": "run-1" } })
    );
    assert_eq!((&calls[7].1["targetActorId"], &calls[7].2), (&"apify~other".to_owned(), &json!({ "m": 1 })));
    // The status message of an aborted run goes to that run; an empty one is not set.
    let updates = api.run_updates();
    assert_eq!(updates, [json!({ "statusMessage": "Stopped by the parent", "isStatusMessageTerminal": true })]);
    let (state, _) = api.record(DEFAULT_STORE, "APIFY_GLOBAL_STATE").expect("state saved");
    assert_eq!(serde_json::from_slice::<Value>(&state).unwrap(), json!({ "calls": 5 }));
}

#[tokio::test]
async fn pay_per_event_charges_stay_within_the_budget() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "5".to_owned()));
    assert_exit(&run_child("ppe", &vars, dir.path()).await, 0);

    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 10, "5 USD buy 10 items at 0.5");
    let charges: Vec<Value> = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body)
        .collect();
    // Dataset items are charged by the platform itself; `page` once, over the budget.
    assert_eq!(charges, [json!({ "eventName": "page", "count": 1 })]);
}

/// The charged event counts are kept in the default store, as the env var only has those of the
/// run's start: a restarted container continues from the higher ones, and the exit saves them.
#[tokio::test]
async fn charged_event_counts_survive_a_container_restart() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "other": { "eventTitle": "Other", "eventPriceUsd": 1.0 },
    }}});
    let persisted = json!({ "chargedEventCounts": { "page": 5, "other": 1 } });
    api.put_record(DEFAULT_STORE, "APIFY_ACTOR_CHARGING_STATE", persisted.to_string().as_bytes(), "application/json");
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", json!({ "page": 2, "other": 2 }).to_string()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "100".to_owned()));
    assert_exit(&run_child("ppe-persisted", &vars, dir.path()).await, 0);

    let (record, _) = api.record(DEFAULT_STORE, "APIFY_ACTOR_CHARGING_STATE").unwrap();
    let record: Value = serde_json::from_slice(&record).unwrap();
    assert_eq!(record, json!({ "chargedEventCounts": { "page": 6, "other": 2 } }));
}

#[tokio::test]
async fn an_event_listed_more_than_once_is_charged_as_many_times_per_item() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "post": { "eventTitle": "Post", "eventPriceUsd": 1.0 },
        "comment": { "eventTitle": "Comment", "eventPriceUsd": 0.1 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "5".to_owned()));
    assert_exit(&run_child("ppe-counts", &vars, dir.path()).await, 0);

    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 3);
    let charges: Vec<Value> = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body)
        .collect();
    // One call per event, for all the items of the push.
    assert_eq!(
        charges,
        [
            json!({ "eventName": "post", "count": 2 }),
            json!({ "eventName": "comment", "count": 6 }),
            json!({ "eventName": "post", "count": 1 }),
            json!({ "eventName": "comment", "count": 3 }),
        ]
    );
}

#[tokio::test]
async fn buffered_pushes_are_stored_together_and_invalid_items_go_back_to_their_caller() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "profile": { "eventTitle": "Profile", "eventPriceUsd": 1.0 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "100".to_owned()));
    assert_exit(&run_child("buffered", &vars, dir.path()).await, 0);

    let stored: Vec<Value> = api.dataset_items(DEFAULT_DATASET).into_iter().map(|item| item["n"].clone()).collect();
    assert_eq!(stored, [json!(1), json!(2), json!(3), json!(5), json!(6), json!(7)]);
    // The batch, rejected for its invalid item, then again without it; the last item at the exit.
    assert_eq!(api.count_calls(&format!("POST /v2/datasets/{DEFAULT_DATASET}/items")), 3);
    let charges: Vec<Value> = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body)
        .collect();
    // One charge per event for the batch's stored items, whatever the events of each push; the
    // invalid item is not charged.
    assert_eq!(charges, [json!({ "eventName": "page", "count": 5 }), json!({ "eventName": "profile", "count": 1 })]);
}

#[tokio::test]
async fn buffered_pushes_reaching_the_budget_mid_batch_are_cut() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "5".to_owned()));
    assert_exit(&run_child("buffered-budget", &vars, dir.path()).await, 0);

    // 5 USD buy 3 items at 1.5: the second push gets one, the third the one over the budget.
    let stored: Vec<Value> = api.dataset_items(DEFAULT_DATASET).into_iter().map(|item| item["n"].clone()).collect();
    assert_eq!(stored, [json!(1), json!(2), json!(3), json!(5)]);
    assert_eq!(api.count_calls(&format!("POST /v2/datasets/{DEFAULT_DATASET}/items")), 1);
    let charges: Vec<Value> = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body)
        .collect();
    assert_eq!(charges, [json!({ "eventName": "page", "count": 4 })]);
}

#[tokio::test]
async fn pushes_repair_drop_or_return_the_items_the_schema_rejects() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("buffered-repair", &platform_env(&api, None), dir.path()).await, 0);

    // Repaired: the failing field removed, the missing name filled in over two rounds. Dropped and
    // returned items are not stored. Buffered first, then unbuffered.
    assert_eq!(
        api.dataset_items(DEFAULT_DATASET),
        [
            json!({ "n": 1 }),
            json!({ "n": 2, "needsName": true, "name": "" }),
            json!({ "n": 5 }),
            json!({ "n": 7 }),
            json!({ "n": 8, "needsName": true, "name": "" }),
            json!({ "n": 9 }),
            json!({ "n": 10 }),
        ]
    );
}

#[tokio::test]
async fn the_first_buffered_pushes_are_stored_at_once() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("buffered-first", &platform_env(&api, None), dir.path()).await, 0);

    let stored: Vec<Value> = api.dataset_items(DEFAULT_DATASET).into_iter().map(|item| item["n"].clone()).collect();
    assert_eq!(stored, [json!(1), json!(2), json!(3), json!(4)]);
    // The first two on their own, then the buffered ones together.
    assert_eq!(api.count_calls(&format!("POST /v2/datasets/{DEFAULT_DATASET}/items")), 3);
}

#[tokio::test]
async fn concurrent_pay_per_event_pushes_do_not_wait_for_each_other() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "30".to_owned()));
    assert_exit(&run_child("ppe-concurrent", &vars, dir.path()).await, 0);

    // 30 USD buy 20 items at 1.5, and one more is charged, so that the platform stops the run.
    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 21);
    let pages: u64 = api
        .platform_calls()
        .into_iter()
        .filter(|(path, _, _)| path.ends_with("/charge"))
        .map(|(_, _, body)| body["count"].as_u64().unwrap())
        .sum();
    assert_eq!(pages, 21, "each stored item is charged once");
}

#[tokio::test]
async fn items_pushed_by_a_crawler_or_to_an_opened_default_dataset_are_charged() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "5".to_owned()));
    assert_exit(&run_child("ppe-datasets", &vars, dir.path()).await, 0);

    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 5);
}

/// The default dataset item event is charged when the transaction of a request handler commits
/// (the "storage transactions" tests of `charging.test.ts` in JS): once per stored item, and not at
/// all for a request that is rolled back and retried.
#[tokio::test]
async fn items_pushed_in_a_storage_transaction_are_charged_once_when_it_commits() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "5".to_owned()));
    assert_exit(&run_child("ppe-transactions", &vars, dir.path()).await, 0);

    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 10, "as many as the budget allows");
}

/// The client retries a 5xx 8 times over about two minutes, so the failures are 4xx, given up on
/// at once.
#[tokio::test]
async fn a_refused_store_takes_its_charges_back_and_a_refused_charge_keeps_the_items() {
    use axum::http::StatusCode;

    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "page": { "eventTitle": "Page", "eventPriceUsd": 1.0 },
        "apify-default-dataset-item": { "eventTitle": "Item", "eventPriceUsd": 0.5 },
    }}});
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_ACTOR_PRICING_INFO", pricing.to_string()));
    vars.push(("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()));
    vars.push(("ACTOR_MAX_TOTAL_CHARGE_USD", "10".to_owned()));
    api.fail_next(&format!("POST /v2/datasets/{DEFAULT_DATASET}/items"), 1, StatusCode::FORBIDDEN);
    api.fail_next("POST /v2/actor-runs/run-1/charge", 1, StatusCode::BAD_REQUEST);
    assert_exit(&run_child("ppe-failures", &vars, dir.path()).await, 0);

    // The first push refused, the second stored.
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "n": 1 }), json!({ "n": 2 })]);
    assert_eq!(api.count_calls("POST /v2/actor-runs/run-1/charge"), 1, "the refused store was not charged");
}

/// A push to a deleted dataset fails with `record-not-found`, which is the storage's `NotFound`;
/// another 404 or 4xx is not.
#[tokio::test]
async fn a_push_to_a_deleted_dataset_fails_as_not_found() {
    use axum::http::StatusCode;

    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let items = format!("POST /v2/datasets/{DEFAULT_DATASET}/items");
    api.fail_next(&items, 1, StatusCode::NOT_FOUND);
    api.fail_next(&items, 1, StatusCode::BAD_REQUEST);
    assert_exit(&run_child("deleted-dataset", &platform_env(&api, None), dir.path()).await, 0);
    assert_eq!(api.count_calls(&items), 5);
}

#[tokio::test]
async fn local_pay_per_event_runs_log_their_charges() {
    let dir = tempfile::tempdir().unwrap();
    let vars = [("ACTOR_TEST_PAY_PER_EVENT", "1".to_owned()), ("ACTOR_MAX_TOTAL_CHARGE_USD", "3".to_owned())];
    assert_exit(&run_child("ppe-local", &vars, dir.path()).await, 0);
    let items = std::fs::read_dir(dir.path().join("storage/datasets/default")).unwrap().count() - 1;
    assert_eq!(items, 3, "every event costs 1 locally");
    let log: Value = serde_json::from_str(
        &std::fs::read_to_string(dir.path().join("storage/datasets/charging-log/000000001.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(log["eventName"], "apify-default-dataset-item");
    assert_eq!(log["chargedCount"], 3);
}

#[tokio::test]
async fn secret_input_fields_are_decrypted() {
    let api = FakeApi::start().await;
    let fixture: Value = serde_json::from_str(include_str!("fixtures/input_secrets.json")).unwrap();
    api.put_record(DEFAULT_STORE, "INPUT", fixture["encrypted"].to_string().as_bytes(), "application/json");
    let dir = tempfile::tempdir().unwrap();
    let mut vars = platform_env(&api, None);
    vars.push(("APIFY_INPUT_SECRETS_PRIVATE_KEY_FILE", fixture["privateKeyFile"].as_str().unwrap().to_owned()));
    vars.push(("APIFY_INPUT_SECRETS_PRIVATE_KEY_PASSPHRASE", "pwd1234".to_owned()));
    assert_exit(&run_child("echo", &vars, dir.path()).await, 0);
    assert_eq!(api.dataset_items(DEFAULT_DATASET), [json!({ "echo": fixture["decrypted"] })]);

    // A wrong passphrase fails the input.
    let vars: Vec<_> = vars
        .into_iter()
        .map(|(name, value)| if name.ends_with("PASSPHRASE") { (name, "wrong".to_owned()) } else { (name, value) })
        .collect();
    let output = run_child("echo", &vars, dir.path()).await;
    assert_exit(&output, 91);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Failed to decrypt the secret fields of the input."));
}

/// The API calls of `init` are made at the same time, and the records every run reads (and those
/// asked for) are read during `init`, so reading them later does not wait for the API.
#[tokio::test]
async fn init_makes_its_calls_at_once_and_reads_records_ahead() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", br#"{"greeting":"hi"}"#, "application/json; charset=utf-8");
    api.put_record(DEFAULT_STORE, "STATE", br#"{"count":1}"#, "application/json; charset=utf-8");
    let slow = Duration::from_millis(500);
    // The run, for its pricing, the storages, the listing of the store's keys and the records: one
    // after another, they would take 3.5 s. A record the store holds is read once it is listed.
    api.delay("GET /v2/actor-runs/run-1", slow);
    api.delay("GET /v2/key-value-stores", slow);
    api.delay("GET /v2/datasets", slow);
    // Whether the default request queue is empty, read beside the records: opening the queue
    // within the time below means the check did not wait for them, nor they for it.
    api.delay(QUEUE_CHECK, slow);
    let events = common::serve_events(Duration::ZERO, Vec::new()).await;
    let dir = tempfile::tempdir().unwrap();

    let output = run_child("prefetch", &platform_env(&api, Some(events)), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let elapsed: u64 =
        stdout.split("ELAPSED ").nth(1).and_then(|rest| rest.split_whitespace().next()).unwrap().parse().unwrap();
    // The listing, then the record: the two round trips the reads wait for, the rest made meanwhile.
    assert!(elapsed < 1500, "init and the reads took {elapsed} ms:\n{stdout}");
    assert_eq!(api.count_calls("GET /v2/key-value-stores/default-store/keys"), 1);
    assert_eq!(api.count_calls("GET /v2/key-value-stores/default-store/records/INPUT"), 1);
    assert_eq!(api.count_calls("GET /v2/datasets/default-dataset"), 1);
    assert_eq!(queue_calls(&api), [QUEUE_CHECK], "checked once, and the queue kept in memory:\n{stdout}");
    // Read once ahead, and again after it was written.
    assert_eq!(api.count_calls("GET /v2/key-value-stores/default-store/records/STATE"), 2, "{:?}", api.calls());
}

/// A status message set in the background is set before the process exits, and does not overwrite
/// a later one.
#[tokio::test]
async fn status_messages_set_in_the_background_keep_their_order_and_are_waited_for() {
    let api = FakeApi::start().await;
    api.delay("PUT /v2/actor-runs/run-1", Duration::from_millis(200));
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("status-background", &platform_env(&api, None), dir.path()).await, 0);
    let messages: Vec<String> =
        api.run_updates().iter().map(|update| update["statusMessage"].as_str().unwrap().to_owned()).collect();
    // The first one is sent before the second, or not at all.
    let expected = if messages.len() == 3 { vec!["First", "Second", "Last"] } else { vec!["Second", "Last"] };
    assert_eq!(messages, expected);
}

/// A status message set in the background right after a crawler emitted one (as at its end) is
/// the last one, even though the crawler's is forwarded in a listener that may run later.
#[tokio::test]
async fn a_status_message_set_after_a_crawler_one_is_the_last() {
    let api = FakeApi::start().await;
    api.delay("PUT /v2/actor-runs/run-1", Duration::from_millis(100));
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("status-after-crawler", &platform_env(&api, None), dir.path()).await, 0);
    let messages: Vec<String> =
        api.run_updates().iter().map(|update| update["statusMessage"].as_str().unwrap().to_owned()).collect();
    assert_eq!(messages.last().map(String::as_str), Some("Scraper finished"), "{messages:?}");
}

#[tokio::test]
async fn the_log_keeps_the_debug_lines_of_the_start_until_its_level_is_set() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("log", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let lines: Vec<&str> = ["made at the start", "an info line", "a debug line"]
        .into_iter()
        .filter(|line| stdout.contains(line))
        .collect();
    assert_eq!(lines.len(), 3, "{stdout}");
    // Warnings and errors go to stderr, as JS logs them with `console.warn` and `console.error`.
    assert!(!stdout.contains("a warning"), "{stdout}");
    assert!(String::from_utf8_lossy(&output.stderr).contains("a warning"), "{output:?}");
    // The kept lines are logged when the level is set, before the debug lines after it.
    let position = |line: &str| stdout.find(line).unwrap();
    assert!(position("an info line") < position("made at the start"), "{stdout}");
    assert!(position("made at the start") < position("a debug line"), "{stdout}");
    assert!(!stdout.contains("of a crate underneath"), "{stdout}");
    assert!(!stdout.contains("at warning level"), "{stdout}");

    // A level set by the environment is kept, and nothing is kept at the start.
    let output = run_child("log", &[("APIFY_LOG_LEVEL", "WARNING".to_owned())], dir.path()).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("an info line") && !stdout.contains("made at the start"), "{stdout}");

    // `APIFY_LOG_FORMAT=json` writes JSON lines, the kept ones too.
    let output = run_child("log", &[("APIFY_LOG_FORMAT", "JSON".to_owned())], dir.path()).await;
    let stdout = String::from_utf8_lossy(&output.stdout);
    // After the test harness's own lines.
    let records: Vec<Value> = stdout
        .lines()
        .filter_map(|line| line.find('{').map(|start| serde_json::from_str(&line[start..]).unwrap()))
        .collect();
    let messages: Vec<&str> = records.iter().map(|record| record["msg"].as_str().unwrap()).collect();
    assert_eq!(messages, ["my_actor: an info line", "apify::client: made at the start", "my_actor: a debug line"]);
    assert_eq!(records[2]["level"], "DEBUG");
}

/// The scenarios, run by [`run_child`]. Does nothing in a normal test run.
/// `main` returns the error of an init that fails, before the user function runs: here, the
/// platform events cannot be connected to.
#[tokio::test]
async fn an_unreachable_events_websocket_fails_the_init() {
    let api = FakeApi::start().await;
    let refused = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("echo", &platform_env(&api, Some(format!("ws://{refused}"))), dir.path()).await;
    assert_exit(&output, 1);
    assert!(String::from_utf8_lossy(&output.stdout).contains("Initializing the Actor failed"));
    assert!(api.dataset_items(DEFAULT_DATASET).is_empty(), "the user function did not run");
}

/// Tracked child runs that cannot be read fail the init too.
#[tokio::test]
async fn malformed_tracked_child_runs_fail_the_init() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "APIFY_ACTOR_CHILD_RUNS", br#"["not", "a map"]"#, "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("echo", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 1);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Initializing the Actor failed"), "{stdout}");
    assert!(stdout.contains("are malformed"), "{stdout}");
}

/// An exit whose listeners do not end in `ExitOptions::timeout` gives up on them. (With the
/// process exit, the deadline of the next test ends the process first.)
#[tokio::test]
async fn an_exit_listener_that_never_ends_holds_the_exit_up_to_its_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("exit-stuck-listener", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("Waiting for all event listeners to complete their execution timed out after 1 seconds"),
        "{stdout}"
    );
    let returned_after = stdout
        .lines()
        .find_map(|line| line.strip_prefix("RETURNED FROM EXIT AFTER ")?.strip_suffix(" ms")?.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("exit did not return: {stdout}"));
    assert!((1000..5000).contains(&returned_after), "{returned_after} ms");
}

/// The exit's own deadline runs on a thread of its own: a runtime too busy to run a timer, here
/// blocked by a listener, still exits on time.
#[tokio::test]
async fn a_blocked_runtime_still_exits_after_the_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let started = Instant::now();
    let output = run_child("exit-blocked-runtime", &[], dir.path()).await;
    assert_exit(&output, 7);
    assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Exiting the Actor timed out after 1 seconds"), "{stdout}");
}

/// A second `exit` while one is in progress waits for it: `main` returning would drop the runtime
/// mid-teardown. The first exit's code and status message win.
#[tokio::test]
async fn a_concurrent_exit_waits_for_the_one_in_progress() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("exit-concurrent", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 3);
    assert!(String::from_utf8_lossy(&output.stdout).contains("EXIT LISTENER DONE"));
    assert_eq!(terminal_messages(&api), ["First"]);
}

/// A panic in the user function of `main` is a failure, as a throw is in JS: the run is torn down
/// (its state saved, the terminal status message set) and exits with 91.
#[tokio::test]
async fn a_panicking_user_function_exits_with_91_after_the_teardown() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("panic", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 91);
    assert!(String::from_utf8_lossy(&output.stdout).contains("The user function panicked: the user function panics"));
    let (state, _) = api.record(DEFAULT_STORE, "STATE").expect("state saved on exit");
    assert_eq!(serde_json::from_slice::<Value>(&state).unwrap(), json!({ "count": 1 }));
    assert_eq!(terminal_messages(&api), ["Done"]);
}

/// `Actor::open_*` give the instances the crawlers get from the services.
#[tokio::test]
async fn actor_storages_are_the_instances_of_the_services() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("open-shared", &[], dir.path()).await;
    assert_exit(&output, 0);
    assert!(String::from_utf8_lossy(&output.stdout).contains("SHARED"));
}

/// With `exit: false`, `exit` tears the Actor down and returns, and a later `exit` ends the run.
#[tokio::test]
async fn an_exit_without_exiting_returns() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("exit-twice", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 4);
    assert!(String::from_utf8_lossy(&output.stdout).contains("RETURNED FROM EXIT"));
    assert_eq!(terminal_messages(&api), ["Torn down"]);
}

/// `main` returns the user function's value when its exit does not end the process.
#[tokio::test]
async fn main_returns_the_value_of_the_user_function() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("main-value", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    assert!(String::from_utf8_lossy(&output.stdout).contains("MAIN RETURNED Some(42)"));
}

/// Runs the `graceful` scenario, aborted 500 ms after it connected to the platform events.
async fn aborted_run(graceful: bool, delay_millis: u64, work_millis: u64) -> String {
    let api = FakeApi::start().await;
    let events =
        common::serve_events(Duration::from_millis(500), vec![json!({ "name": "aborting", "data": null })]).await;
    let dir = tempfile::tempdir().unwrap();
    let mut vars = platform_env(&api, Some(events));
    vars.push(("TEST_GRACEFUL", u8::from(graceful).to_string()));
    vars.push(("TEST_DELAY_MILLIS", delay_millis.to_string()));
    vars.push(("TEST_WORK_MILLIS", work_millis.to_string()));
    let output = run_child("graceful", &vars, dir.path()).await;
    assert_exit(&output, 0);
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// Without `graceful_shutdown`, an abort is left to the Actor: the user function runs on.
#[tokio::test]
async fn without_graceful_shutdown_an_aborted_run_goes_on() {
    let stdout = aborted_run(false, 0, 2000).await;
    assert!(stdout.contains("USER FUNCTION FINISHED"), "{stdout}");
}

/// `graceful_shutdown_delay` puts the exit off after the abort.
#[tokio::test]
async fn a_graceful_shutdown_exits_after_its_delay() {
    let stdout = aborted_run(true, 1500, 60_000).await;
    assert!(!stdout.contains("USER FUNCTION FINISHED"), "{stdout}");
    let since_abort = stdout
        .lines()
        .find_map(|line| line.strip_prefix("EXIT AFTER ABORTING Some(")?.strip_suffix(')')?.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("no exit after the abort: {stdout}"));
    assert!((1500..5000).contains(&since_abort), "{since_abort} ms");
}

/// Setting a status message is best effort: an update that is slow (beyond 1 s) or refused is
/// logged, and the run goes on.
#[tokio::test]
async fn a_slow_or_refused_status_message_is_logged_and_skipped() {
    let api = FakeApi::start().await;
    api.fault_run_updates(&[RunUpdateFault::Slow, RunUpdateFault::Refused]);
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("status-faults", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Setting status message timed out after 1s"), "{stdout}");
    assert!(stdout.contains("Setting the status message failed"), "{stdout}");
    let messages: Vec<_> = api.run_updates().iter().map(|update| update["statusMessage"].clone()).collect();
    assert!(!messages.contains(&json!("Refused")), "{messages:?}");
    assert!(messages.ends_with(&[json!("Fine"), json!("Done")]), "{messages:?}");
}

/// An input that is `null` is no input, in the store and in a file.
#[tokio::test]
async fn a_null_input_is_a_missing_input() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", b"null", "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("echo", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 91);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Input does not exist."), "{stdout}");

    std::fs::write(dir.path().join("INPUT.json"), "null").unwrap();
    let output = run_child("echo", &[], dir.path()).await;
    assert_exit(&output, 91);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Input does not exist."), "{stdout}");

    // Nor does it count as a second input next to a file.
    std::fs::write(dir.path().join("INPUT.json"), r#"{"cwd":1}"#).unwrap();
    std::fs::create_dir_all(dir.path().join("storage/key_value_stores/default")).unwrap();
    std::fs::write(dir.path().join("storage/key_value_stores/default/INPUT.json"), "null").unwrap();
    let output = run_child("echo-stdout", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains(r#"ECHO {"cwd":1}"#), "{stdout}");
}

/// An update that is not through in a second is not waited for, but goes on being retried, until
/// a later message is set.
#[tokio::test]
async fn a_status_message_is_retried_after_its_timeout_until_a_later_one() {
    let api = FakeApi::start().await;
    let failure = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
    api.fail_next("PUT /v2/actor-runs/run-1", 2, failure);
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("status-retried", &platform_env(&api, None), dir.path()).await, 0);
    assert_eq!(api.run_updates(), [json!({ "statusMessage": "Retried" })]);

    api.fail_next("PUT /v2/actor-runs/run-1", 2, failure);
    assert_exit(&run_child("status-replaced", &platform_env(&api, None), dir.path()).await, 0);
    assert_eq!(api.run_updates()[1..], [json!({ "statusMessage": "New" })]);
}

/// Inputs are sent with the content type they have: none for no input, which `null` is too.
#[tokio::test]
async fn inputs_are_sent_with_their_content_type() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("inputs", &platform_env(&api, None), dir.path()).await, 0);
    let input = |content_type: Option<&str>, body: &str| (content_type.map(str::to_owned), body.as_bytes().to_vec());
    assert_eq!(
        api.inputs(),
        [
            input(None, ""),
            input(None, ""),
            input(Some("application/json"), r#"{"a":1}"#),
            input(None, "text"),
            input(Some("text/plain"), "text"),
            input(None, ""),
            input(Some("application/json"), r#"{"m":1}"#),
            input(None, "PK"),
            input(Some("application/zip"), "PK"),
        ]
    );
}

/// The API takes whole seconds: a part of one is rounded up, since 0 means no timeout.
#[tokio::test]
async fn run_timeouts_are_rounded_up_to_seconds() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("run-timeouts", &platform_env(&api, None), dir.path()).await, 0);
    let timeouts: Vec<String> = api.platform_calls().iter().map(|(_, query, _)| query["timeout"].clone()).collect();
    assert_eq!(timeouts, ["1", "2", "2", "0"]);
}

/// A failing call is retried silently until half of its retries are used, and a start waiting for
/// resources logs each wait.
#[tokio::test]
async fn retries_and_waits_for_resources_are_logged() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let file = r#"{"storageClientOptions": {"minDelayBetweenRetriesMillis": 1}}"#;
    std::fs::write(dir.path().join("crawlee.json"), file).unwrap();
    let failure = axum::http::StatusCode::INTERNAL_SERVER_ERROR;
    api.fail_next("POST /v2/actors/user~a/runs", 5, failure);
    api.fail_next("GET /v2/key-value-stores/default-store/records/FAILING", 2, failure);
    api.refuse_starts_over_memory(1);
    let output = run_child("resources", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let cause = "Cause:Apify API error (status 500, type injected-failure): injected-failure";
    for line in [
        format!("API request failed 4 times. Max attempts: 9.\n{cause}"),
        format!("API request failed 2 times. Max attempts: 4.\n{cause}"),
    ] {
        assert_eq!(stdout.matches(&line).count(), 1, "{line}: {stdout}");
    }
    assert!(stdout.contains("Not enough resources to start the run, retrying in 0."), "{stdout}");
    assert_eq!(stdout.matches("Not enough resources").count(), 1, "{stdout}");
    assert!(stdout.contains("STARTED child-1"), "{stdout}");
}

/// A record of child runs that is `null` holds no runs.
#[tokio::test]
async fn a_null_record_of_child_runs_holds_no_runs() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "APIFY_ACTOR_CHILD_RUNS", b"null", "application/json; charset=utf-8");
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("child-runs", &platform_env(&api, None), dir.path()).await;
    assert_exit(&output, 0);
}

/// The timeout of an exit bounds the wait for the listeners of the final `PersistState` too.
#[tokio::test]
async fn a_persist_state_listener_that_never_ends_holds_the_exit_up_to_its_timeout() {
    let dir = tempfile::tempdir().unwrap();
    let started = Instant::now();
    assert_exit(&run_child("exit-stuck-persist-state", &[], dir.path()).await, 7);
    assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());

    let started = Instant::now();
    let output = run_child("exit-stuck-persist-state-returning", &[], dir.path()).await;
    assert_exit(&output, 0);
    assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
    assert!(String::from_utf8_lossy(&output.stdout).contains("EXIT LISTENER CALLED"));
}

#[tokio::test]
async fn an_exit_waiting_for_the_storage_says_so() {
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("exit-slow-storage", &[], dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("Waiting for the storage to write its state to file system."), "{stdout}");
}

/// An empty id, name or alias is that of the default storage.
#[tokio::test]
async fn empty_identifiers_open_the_default_storages() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let storages = api.storage_count();
    assert_exit(&run_child("empty-identifiers", &platform_env(&api, None), dir.path()).await, 0);
    let items: Vec<Value> = (0..3).map(|n| json!({ "n": n })).collect();
    assert_eq!(api.dataset_items(DEFAULT_DATASET), items);
    assert_eq!(api.storage_count(), storages, "nothing is created");
}

/// The local charging log has the titles the pricing has.
#[tokio::test]
async fn the_local_charging_log_leaves_a_missing_title_out() {
    let pricing = json!({ "pricingModel": "PAY_PER_EVENT", "pricingPerEvent": { "actorChargeEvents": {
        "untitled": { "eventPriceUsd": 0.1 }, "titled": { "eventTitle": "Titled", "eventPriceUsd": 0.1 },
    }}});
    let vars = [
        ("ACTOR_TEST_PAY_PER_EVENT", "1".to_owned()),
        ("APIFY_ACTOR_PRICING_INFO", pricing.to_string()),
        ("APIFY_CHARGED_ACTOR_EVENT_COUNTS", "{}".to_owned()),
    ];
    let dir = tempfile::tempdir().unwrap();
    assert_exit(&run_child("charging-log-titles", &vars, dir.path()).await, 0);
    let logged = |index: u32| -> Value {
        let path = dir.path().join(format!("storage/datasets/charging-log/00000000{index}.json"));
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
    };
    assert_eq!((logged(1).get("eventTitle"), &logged(1)["eventName"]), (None, &json!("untitled")));
    assert_eq!(logged(2)["eventTitle"], "Titled");
}

/// A close of the platform events websocket is logged with its code and reason, and a connection
/// dropped without one only as lost.
#[tokio::test]
async fn websocket_closes_are_logged_with_their_reason() {
    use futures_util::StreamExt as _;
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        socket.close(Some(CloseFrame { code: CloseCode::Away, reason: "why".into() })).await.unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        drop(tokio_tungstenite::accept_async(stream).await.unwrap());
        while let Ok((stream, _)) = listener.accept().await {
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(_)) = socket.next().await {}
        }
    });
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let output = run_child("migrate", &platform_env(&api, Some(url)), dir.path()).await;
    assert_exit(&output, 0);
    let stdout = String::from_utf8_lossy(&output.stdout);
    for line in [
        r#"websocket was closed (code=1001, reason="why"), reconnecting..."#,
        r#"websocket was lost (code=1006, reason=""), reconnecting..."#,
    ] {
        assert!(stdout.contains(line), "{line}: {stdout}");
    }
    assert!(!stdout.contains("websocket error"), "{stdout}");
}

/// A memory storage whose teardown takes 1.5 s.
struct SlowTeardown(crawlee::core::MemoryStorageBackend);

#[async_trait::async_trait]
impl StorageBackend for SlowTeardown {
    async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>> {
        self.0.create_dataset_backend(id).await
    }

    async fn create_key_value_store_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn KeyValueStoreBackend>> {
        self.0.create_key_value_store_backend(id).await
    }

    async fn create_request_queue_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn RequestQueueBackend>> {
        self.0.create_request_queue_backend(id).await
    }

    async fn teardown(&self) -> StorageResult<()> {
        tokio::time::sleep(Duration::from_millis(1500)).await;
        Ok(())
    }
}

#[test]
fn child() {
    let Ok(scenario) = std::env::var(SCENARIO) else { return };
    // On a thread with a large stack: in debug builds, polling the `match` of all the scenarios
    // takes about 1.5 MiB of stack, close to the 2 MiB of the test thread.
    let thread = std::thread::Builder::new().stack_size(16 << 20).spawn(move || run_scenario(scenario));
    thread.unwrap().join().unwrap();
}

fn run_scenario(scenario: String) {
    if scenario == "log" {
        let options = apify::log::LogOptions { crates: vec!["my_actor".to_owned()], buffer_startup_debug: true };
        apify::log::init(options).unwrap();
    } else {
        tracing_subscriber::fmt().with_writer(std::io::stdout).init();
    }
    // A single thread, which the scenario can block.
    let runtime = if scenario == "exit-blocked-runtime" {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
    } else {
        tokio::runtime::Runtime::new().unwrap()
    };
    // On the heap: the scenarios make one large future, too large for the test thread's stack.
    runtime.block_on(Box::pin(async move {
        match scenario.as_str() {
            "log" => {
                tracing::debug!(target: "apify::client", "made at the start");
                tracing::debug!(target: "hyper", "of a crate underneath");
                tracing::info!(target: "my_actor", "an info line");
                apify::log::set_level(apify::log::LogLevel::Debug);
                tracing::debug!(target: "my_actor", "a debug line");
                apify::log::set_level(apify::log::LogLevel::Warning);
                tracing::info!(target: "my_actor", "an info line at warning level");
                tracing::warn!(target: "my_actor", "a warning");
                std::process::exit(0);
            }
            "echo" => {
                let exit = apify::ExitOptions::message("Echoed");
                let result = Actor::main_with(apify::InitOptions::default(), exit, || async move {
                    let input: Value = Actor::get_input().await?;
                    Actor::push_data(&json!({ "echo": input })).await?;
                    Ok(())
                })
                .await;
                // What a `main` returning the error does.
                if let Err(err) = result {
                    println!("Initializing the Actor failed: {err}");
                    std::process::exit(1);
                }
            }
            "multi-tenant" => {
                Actor::main(|| async move {
                    let run = Actor::get_current_run().await?.expect("a run on the platform");
                    println!("CURRENT RUN {}", run.id);
                    // Rejected before anything is stored or charged.
                    let err = Actor::push_data_and_charge(&json!({ "id": 1 }), "test-event").await.unwrap_err();
                    println!("PUSH AND CHARGE {err}");
                    let options = apify::PushOptions { charge_events: vec!["test-event".to_owned()], ..Default::default() };
                    assert!(Actor::push_data_buffered_with(&json!({ "id": 2 }), &options).is_err());
                    // Stored, and charged nothing: the platform charges per request.
                    let pushed = Actor::push_data(&json!({ "id": 3 })).await?;
                    assert_eq!(pushed.charged_count, 0);
                    let charge = apify::charging::ChargeOptions {
                        request_id: Some("some-request-id".to_owned()),
                        ..apify::charging::ChargeOptions::new("test-event", 1)
                    };
                    assert_eq!(Actor::charge(charge).await?.charged_count, 1);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "echo-stdout" => {
                Actor::main(|| async move {
                    let input: Value = Actor::get_input().await?;
                    println!("ECHO {input}");
                    Ok(())
                })
                .await
                .unwrap();
            }
            "fail" => {
                let exit = apify::ExitOptions::message("Done");
                Actor::main_with::<(), _, _>(apify::InitOptions::default(), exit, || async { anyhow::bail!("boom") }).await.unwrap();
            }
            "platform-before-init" => {
                // What JS lets run before `Actor.init()`, on the configuration from the environment.
                assert!(Actor::is_at_home());
                let _other = Actor::new_client("other");
                let run = Actor::start("user/a", None::<&Value>, apify::StartOptions::default()).await.unwrap();
                println!("started {}", run.id);
                let current = Actor::get_current_run().await.unwrap().unwrap();
                println!("current {}", current.id);
                let marked = apify::StartOptions { abort_with_parent: Some(true), ..apify::StartOptions::default() };
                assert!(Actor::start("user/b", None::<&Value>, marked).await.is_err(), "tracking starts in init");
                Actor::main(|| async move {
                    println!("tracked {}", Actor::child_runs().await?.len());
                    Ok(())
                })
                .await
                .unwrap();
            }
            "abort-with-parent" => {
                Actor::main(|| async move {
                    let options = |abort_with_parent, token: Option<&str>| apify::StartOptions {
                        abort_with_parent: Some(abort_with_parent),
                        token: token.map(str::to_owned),
                        ..apify::StartOptions::default()
                    };
                    Actor::start("user/a", None::<&Value>, options(true, None)).await?;
                    Actor::start("user/b", None::<&Value>, options(false, None)).await?;
                    // The token of a run to abort later is not stored.
                    assert!(Actor::start("user/c", None::<&Value>, options(true, Some("other"))).await.is_err());
                    tokio::time::sleep(Duration::from_secs(60)).await;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "memoized-child-runs" => {
                let untracked = apify::InitOptions { track_child_runs: false, ..Default::default() };
                let refused = Actor::init(untracked).await.unwrap_err().to_string();
                assert!(refused.contains("`auto_memoize_child_runs` requires child run tracking"), "{refused}");
                Actor::main(|| async move {
                    let input = json!({ "foo": "bar" });
                    let start = |run_name: Option<&str>| apify::StartOptions {
                        run_name: run_name.map(str::to_owned),
                        ..apify::StartOptions::default()
                    };
                    let first = Actor::start("user/a", Some(&input), start(None)).await?;
                    let again = Actor::start("user/a", Some(&input), start(None)).await?;
                    let named = Actor::start("user/a", Some(&input), start(Some("second"))).await?;
                    let task = Actor::start_task("user/a", Some(&input), Default::default()).await?;
                    println!("RUNS {} {} {} {}", first.id, again.id, named.id, task.id);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "late-listener" => {
                let options = apify::InitOptions { graceful_shutdown: false, ..Default::default() };
                Actor::main_with(options, apify::ExitOptions::default(), || async move {
                    use crawlee::core::EventKind;
                    for name in ["FIRST", "REPLAYED"] {
                        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
                        Actor::events().on(EventKind::Aborting, move |_| {
                            let _ = sender.send(());
                            async {}
                        });
                        tokio::time::timeout(Duration::from_secs(10), receiver.recv()).await?;
                        println!("{name} aborting");
                    }
                    Ok(())
                })
                .await
                .unwrap();
            }
            "reboot-earlier-listeners" => {
                Actor::main(|| async move {
                    use crawlee::core::{Event, EventKind};
                    let events = Actor::events();
                    events.on(EventKind::PersistState, |event| async move {
                        match event {
                            Event::PersistState { is_migrating: false } => tokio::time::sleep(Duration::from_secs(3)).await,
                            _ => println!("SAVED_FOR_REBOOT"),
                        }
                    });
                    events.emit(Event::PersistState { is_migrating: false });
                    let options = apify::RebootOptions { after_sleep: Some(Duration::ZERO), ..Default::default() };
                    let started = std::time::Instant::now();
                    Actor::reboot_with(options).await?;
                    if started.elapsed() < Duration::from_secs(2) {
                        println!("EARLIER_NOT_AWAITED");
                    }
                    Ok(())
                })
                .await
                .unwrap();
            }
            "reboot-retry" => {
                Actor::main(|| async move {
                    use crawlee::core::{Event, EventKind};
                    let events = Actor::events();
                    events.on(EventKind::PersistState, |event| async move {
                        if let Event::PersistState { is_migrating } = event {
                            println!("PERSIST_STATE is_migrating={is_migrating}");
                        }
                    });
                    events.on(EventKind::Migrating, |_| tokio::time::sleep(Duration::from_secs(3)));
                    let options = apify::RebootOptions { timeout: Duration::from_millis(300), ..Default::default() };
                    let started = std::time::Instant::now();
                    if Actor::reboot_with(options.clone()).await.is_err() {
                        println!("FIRST_REBOOT_FAILED");
                    }
                    if started.elapsed() < Duration::from_secs(2) {
                        println!("LISTENERS_NOT_AWAITED");
                    }
                    Actor::reboot_with(options).await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "wait" | "migrate" => {
                Actor::main(|| async move {
                    let state = Actor::services().auto_saved_value("STATE", || json!({ "count": 0 })).await?;
                    state.lock()["count"] = json!(1);
                    let wait = if scenario == "wait" { 60 } else { 2 };
                    tokio::time::sleep(Duration::from_secs(wait)).await;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "queue-short" | "queue-pending" | "queue-pending-fail" | "queue-migrate" => {
                Actor::main(|| async move {
                    use crawlee::core::RequestLoader as _;
                    let queue =
                        Actor::open_request_queue(&crawlee::StorageIdentifier::Default, Default::default()).await?;
                    let urls: [&str; 3] = ["https://a.test/1", "https://a.test/2", "https://a.test/3"];
                    queue.add_requests(urls.iter().map(|&url| url.into()).collect(), false).await?;
                    let handle_all = scenario == "queue-short";
                    while let Some(mut request) = queue.fetch_next_request().await? {
                        queue.mark_request_as_handled(&mut request).await?;
                        if !handle_all {
                            break;
                        }
                    }
                    if scenario == "queue-migrate" {
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    if scenario == "queue-pending-fail" {
                        anyhow::bail!("the run fails");
                    }
                    Ok(())
                })
                .await
                .unwrap();
            }
            "queue-resumed" => {
                Actor::main(|| async move {
                    use crawlee::core::RequestLoader as _;
                    let queue =
                        Actor::open_request_queue(&crawlee::StorageIdentifier::Default, Default::default()).await?;
                    queue.add_requests(vec!["https://a.test/new".into()], false).await?;
                    while let Some(mut request) = queue.fetch_next_request().await? {
                        println!("FETCHED {}", request.url);
                        queue.mark_request_as_handled(&mut request).await?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
            }
            "platform" => {
                Actor::main(|| async move {
                    let state = Actor::use_state(None, || json!({ "calls": 0 })).await?;
                    let inherit =
                        apify::CallOptions { timeout: Some(apify::RunTimeout::Inherit), ..Default::default() };
                    let run = Actor::call("apify/hello-world", Some(&json!({ "a": 1 })), inherit).await?;
                    assert_eq!(run.status.as_deref(), Some("SUCCEEDED"));
                    let options = apify::CallTaskOptions { memory_mbytes: Some(512), ..Default::default() };
                    Actor::call_task("user/task", None::<&Value>, options).await?;
                    let minute = apify::RunTimeout::Duration(Duration::from_secs(60));
                    let options = apify::StartTaskOptions { timeout: Some(minute), ..Default::default() };
                    let run = Actor::start_task("user/task", Some(&json!({ "b": 2 })), options).await?;
                    assert_eq!(run.status.as_deref(), Some("READY"), "not waited for");
                    let resurrect =
                        apify::ResurrectOptions { timeout: Some(minute), memory_mbytes: Some(256), ..Default::default() };
                    Actor::resurrect("old-run", resurrect).await?;
                    let abort = apify::AbortOptions {
                        status_message: Some("Stopped by the parent".to_owned()),
                        gracefully: Some(true),
                        ..Default::default()
                    };
                    Actor::abort("other-run", abort).await?;
                    let quiet = apify::AbortOptions { status_message: Some(String::new()), ..Default::default() };
                    Actor::abort("quiet-run", quiet).await?;
                    let webhook = apify::WebhookOptions {
                        event_types: vec!["ACTOR.RUN.SUCCEEDED".to_owned()],
                        request_url: "https://example.com/hook".to_owned(),
                        ..Default::default()
                    };
                    assert!(Actor::add_webhook(webhook).await?.is_some());
                    Actor::metamorph("apify/other", Some(&json!({ "m": 1 })), Default::default()).await?;
                    state.lock()["calls"] = json!(5);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe" => {
                Actor::main(|| async move {
                    assert!(Actor::charging_manager().is_pay_per_event());
                    let items: Vec<Value> = (0..20).map(|n| json!({ "n": n })).collect();
                    let result = Actor::push_data(&items).await?;
                    assert_eq!(result.charged_count, 10);
                    assert!(result.event_charge_limit_reached);
                    let result = Actor::charge(apify::charging::ChargeOptions::new("page", 1)).await?;
                    assert_eq!(result.charged_count, 1, "one over the budget, so that the platform stops the run");
                    // In a request handler's transaction: the charge could not be rolled back.
                    let in_transaction = crawlee::core::with_storage_transaction(
                        |_| async { Ok(Actor::push_data_and_charge(&json!({ "n": 0 }), "page").await) },
                        Default::default(),
                    )
                    .await?;
                    let err = in_transaction.unwrap_err().to_string();
                    assert!(err.contains("cannot be used inside a storage transaction"), "{err}");
                    let result = Actor::push_data_and_charge(&items[..3], "page").await?;
                    assert_eq!((result.charged_count, result.event_charge_limit_reached), (0, true));
                    // Nothing to push: the limit is not what stopped it, as in JS.
                    let result = Actor::push_data_and_charge(&[] as &[Value], "page").await?;
                    assert_eq!((result.charged_count, result.event_charge_limit_reached), (0, false));
                    assert!(Actor::push_data_and_charge(&items[0], "apify-default-dataset-item").await.is_err());
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-persisted" => {
                Actor::main(|| async move {
                    let charging = Actor::charging_manager();
                    // The persisted count is higher than the env var's: an earlier container charged more.
                    assert_eq!(charging.charged_event_count("page").unwrap(), 5);
                    assert_eq!(charging.charged_event_count("other").unwrap(), 2, "only in the env var");
                    Actor::charge(apify::charging::ChargeOptions::new("page", 1)).await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-counts" => {
                let init = apify::InitOptions { unbuffered_first_pushes: 0, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    // A post with 3 comments: 1.8 USD with the dataset item.
                    let events = ["post", "comment", "comment", "comment"];
                    let items: Vec<Value> = (0..3).map(|n| json!({ "n": n })).collect();
                    let result = Actor::push_data_and_charge_events(&items[..2], &events).await?;
                    assert_eq!((result.charged_count, result.event_charge_limit_reached), (2, false));
                    // 1.4 USD left: one more, over the budget.
                    let options = apify::PushOptions {
                        charge_events: events.map(str::to_owned).to_vec(),
                        ..Default::default()
                    };
                    let push = Actor::push_data_buffered_with(&items, &options)?;
                    assert_eq!(push.charge_result().charged_count, 1);
                    assert!(push.charge_result().event_charge_limit_reached);
                    assert_eq!(push.await?.charge.charged_count, 1);
                    let charging = Actor::charging_manager();
                    assert_eq!(charging.charged_event_count("comment").unwrap(), 9);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-concurrent" => {
                Actor::main(|| async move {
                    let started = std::time::Instant::now();
                    let pushes = (0..30).map(|n| {
                        tokio::spawn(async move { Actor::push_data_and_charge(&json!({ "n": n }), "page").await })
                    });
                    let mut stored = 0;
                    for push in pushes.collect::<Vec<_>>() {
                        stored += push.await.unwrap()?.charged_count;
                    }
                    assert_eq!(stored, 21);
                    // Each charge call takes 300 ms: one after another, 21 would take over 6 s.
                    let elapsed = started.elapsed();
                    assert!(elapsed < Duration::from_secs(2), "the pushes waited for each other: {elapsed:?}");
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-failures" => {
                Actor::main(|| async move {
                    let charging = Actor::charging_manager();
                    let items = [json!({ "n": 1 }), json!({ "n": 2 })];
                    assert!(Actor::push_data_and_charge(&items, "page").await.is_err(), "the store is refused");
                    assert_eq!(charging.charged_event_count("page").unwrap(), 0);
                    assert_eq!(charging.charged_event_count("apify-default-dataset-item").unwrap(), 0);
                    let page = apify::PushOptions { charge_events: vec!["page".to_owned()], ..Default::default() };
                    let result = Actor::push_data_with(&items, &page).await;
                    assert!(matches!(result, Err(apify::PushError::Charge(_))), "the charge is refused: {result:?}");
                    // Only the charges made are counted: the item event, not the refused one.
                    assert_eq!(charging.charged_event_count("page").unwrap(), 0);
                    assert_eq!(charging.charged_event_count("apify-default-dataset-item").unwrap(), 2);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "deleted-dataset" => {
                Actor::main(|| async move {
                    use crawlee::core::StorageError;
                    let not_found = |result: &Result<apify::PushResult, apify::PushError>| {
                        matches!(result, Err(apify::PushError::Failed(err)) if matches!(**err, StorageError::NotFound(_)))
                    };
                    let item = json!({ "n": 1 });
                    let options = apify::PushOptions::default();
                    // A 404 of another type, then a 400.
                    for _ in 0..2 {
                        let result = Actor::push_data_with(&item, &options).await;
                        assert!(result.is_err() && !not_found(&result), "{result:?}");
                    }
                    // Then the dataset is deleted during the run: every kind of push fails as not found.
                    Actor::client().dataset(DEFAULT_DATASET).delete().await?;
                    let result = Actor::push_data_with(&item, &options).await;
                    assert!(not_found(&result), "{result:?}");
                    let message = result.unwrap_err().to_string();
                    assert!(message.contains("(status 404, type record-not-found)"), "the API's error: {message}");
                    let result = Actor::push_data_buffered(&item)?.await;
                    assert!(not_found(&result), "{result:?}");
                    let result = Actor::push_data(&item).await;
                    assert!(
                        matches!(result, Err(apify::charging::ChargingError::Storage(StorageError::NotFound(_)))),
                        "{result:?}"
                    );
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-transactions" => {
                Actor::main(|| async move {
                    use crawlee::core::{StorageTransaction, with_storage_transaction};
                    let charged = || Actor::charging_manager().charged_event_count("apify-default-dataset-item").unwrap();
                    let in_transaction = with_storage_transaction(
                        |_| async {
                            let pushed = Actor::push_data(&[json!({ "n": 1 }), json!({ "n": 2 })]).await?;
                            assert_eq!(pushed.charged_count, 0);
                            assert!(!pushed.event_charge_limit_reached);
                            let pushed = Actor::push_data_with(&json!({ "n": 3 }), &Default::default()).await?;
                            assert_eq!(pushed.charge.charged_count, 0);
                            Ok(Actor::charging_manager().charged_event_count("apify-default-dataset-item").unwrap())
                        },
                        Default::default(),
                    );
                    assert_eq!(in_transaction.await?, 0);
                    assert_eq!(charged(), 3);

                    let transaction = Arc::new(StorageTransaction::new());
                    transaction.run(Actor::push_data(&[json!({ "n": 4 }), json!({ "n": 5 })])).await?;
                    transaction.rollback();
                    assert_eq!(charged(), 3);

                    // Each request fails once. With these, as many items as the budget allows.
                    let crawler = crawlee::BasicCrawler::builder()
                        .max_request_retries(1)
                        .request_handler(|ctx: crawlee::BasicContext| async move {
                            Actor::push_data(&json!({ "url": ctx.request().url })).await?;
                            anyhow::ensure!(ctx.request().retry_count > 0, "the first attempt fails");
                            Ok(())
                        })
                        .build()?;
                    crawler.run((0..7).map(|n| format!("https://a.dev/{n}")).collect::<Vec<_>>()).await?;
                    assert_eq!(charged(), 10);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "metamorph-in-memory" => {
                // All buffered.
                let init = apify::InitOptions { unbuffered_first_pushes: 0, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    let queue =
                        Actor::open_request_queue(&crawlee::StorageIdentifier::Default, Default::default()).await?;
                    let urls: [&str; 3] = ["https://a.test/1", "https://a.test/2", "https://a.test/3"];
                    queue.add_requests(urls.iter().map(|&url| url.into()).collect(), false).await?;
                    drop(Actor::push_data_buffered(&json!({ "n": 1 }))?);
                    let options =
                        apify::MetamorphOptions { after_sleep: Some(Duration::ZERO), ..Default::default() };
                    Actor::metamorph("apify/other", None::<&Value>, options).await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "reboot-buffered" => {
                use crawlee::core::EventKind;
                // All buffered, for longer than the reboot takes.
                let init = apify::InitOptions {
                    unbuffered_first_pushes: 0,
                    push_buffer_window: Duration::from_secs(5),
                    ..Default::default()
                };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    // As a crawler, which waits for its running requests.
                    Actor::events().on(EventKind::Migrating, |_| async {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        drop(Actor::push_data_buffered(&json!({ "n": 1 })).unwrap());
                    });
                    let options = apify::RebootOptions { after_sleep: Some(Duration::ZERO), ..Default::default() };
                    Actor::reboot_with(options).await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-datasets" => {
                Actor::main(|| async move {
                    use crawlee::StorageIdentifier;
                    let charged = || Actor::charging_manager().charged_event_count("apify-default-dataset-item").unwrap();
                    let open = |id| Actor::open_dataset(id, apify::OpenOptions::default());
                    open(&StorageIdentifier::Default).await?.push_data(&[json!({ "n": 1 }), json!({ "n": 2 })]).await?;
                    assert_eq!(charged(), 2);
                    open(&StorageIdentifier::id(DEFAULT_DATASET)).await?.push_data(&json!({ "n": 3 })).await?;
                    assert_eq!(charged(), 3);
                    let crawler = crawlee::BasicCrawler::builder()
                        .request_handler(|ctx: crawlee::BasicContext| async move {
                            ctx.push_data(&json!({ "url": ctx.request().url })).await?;
                            Ok(())
                        })
                        .build()?;
                    crawler.run(["https://a.dev/1", "https://a.dev/2"]).await?;
                    assert_eq!(charged(), 5);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "buffered" => {
                // All buffered.
                let init = apify::InitOptions { unbuffered_first_pushes: 0, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    let started = std::time::Instant::now();
                    // Three pushes within the buffer's window: one request.
                    let first = Actor::push_data_and_charge_buffered(&[json!({ "n": 1 }), json!({ "n": 2 })], "page")?;
                    let second = Actor::push_data_and_charge_buffered(
                        &[json!({ "n": 3 }), json!({ "n": 4, "invalid": true }), json!({ "n": 5 })],
                        "page",
                    )?;
                    // Not awaited: stored all the same. Charges two events.
                    let both = apify::PushOptions {
                        charge_events: vec!["page".to_owned(), "profile".to_owned()],
                        ..Default::default()
                    };
                    drop(Actor::push_data_buffered_with(&json!({ "n": 6 }), &both)?);
                    // The budget is reserved at once, before the items are stored.
                    assert_eq!(first.charge_result().charged_count, 2);
                    assert_eq!(second.charge_result().charged_count, 3);

                    assert!(first.await?.invalid_items.is_empty());
                    // The push succeeded, its valid items stored; the invalid one comes back.
                    let second = second.await?;
                    let invalid = &second.invalid_items;
                    assert_eq!(invalid.len(), 1);
                    assert_eq!(invalid[0].index, 1, "the index in the items of this push");
                    let item: Value = serde_json::from_str(invalid[0].item.get())?;
                    assert_eq!(item, json!({ "n": 4, "invalid": true }));
                    assert_eq!(invalid[0].validation_errors[0]["message"], "must be equal to constant");
                    assert_eq!(second.charge.charged_count, 2, "the invalid item is not charged");
                    let elapsed = started.elapsed();
                    assert!(elapsed < Duration::from_secs(2), "stored after {elapsed:?}");
                    // Left in the buffer: the exit stores it.
                    drop(Actor::push_data_buffered(&json!({ "n": 7 }))?);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "buffered-budget" => {
                // All buffered.
                let init = apify::InitOptions { unbuffered_first_pushes: 0, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    let push = |n: u64| {
                        Actor::push_data_and_charge_buffered(&[json!({ "n": n }), json!({ "n": n + 1 })], "page")
                    };
                    let pushes = [push(1)?, push(3)?, push(5)?];
                    let reserved: Vec<(u64, bool)> = pushes
                        .iter()
                        .map(|push| {
                            (push.charge_result().charged_count, push.charge_result().event_charge_limit_reached)
                        })
                        .collect();
                    assert_eq!(reserved, [(2, false), (1, true), (1, true)]);
                    for (push, count) in pushes.into_iter().zip([2, 1, 1]) {
                        assert_eq!(push.await?.charge.charged_count, count);
                    }
                    let charging = Actor::charging_manager();
                    assert_eq!(charging.charged_event_count("page").unwrap(), 4);
                    assert_eq!(charging.charged_event_count("apify-default-dataset-item").unwrap(), 4);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "buffered-first" => {
                let init = apify::InitOptions { unbuffered_first_pushes: 2, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    // Stored without waiting for the buffer's window.
                    for n in [1, 2] {
                        let started = std::time::Instant::now();
                        Actor::push_data_buffered(&json!({ "n": n }))?.await?;
                        let elapsed = started.elapsed();
                        assert!(elapsed < Duration::from_millis(300), "push {n} stored after {elapsed:?}");
                    }
                    // Buffered from then on.
                    let third = Actor::push_data_buffered(&json!({ "n": 3 }))?;
                    let fourth = Actor::push_data_buffered(&json!({ "n": 4 }))?;
                    third.await?;
                    fourth.await?;
                    Ok(())
                })
                .await
                .unwrap();
            }
            "buffered-repair" => {
                // All buffered.
                let init = apify::InitOptions { unbuffered_first_pushes: 0, ..Default::default() };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    use apify::{OnInvalidItems, PushOptions};
                    let options = |on_invalid_items| PushOptions { on_invalid_items, ..Default::default() };
                    let repaired = Actor::push_data_buffered_with(
                        &[
                            json!({ "n": 1, "invalid": true }),
                            json!({ "n": 2, "needsName": true }),
                            json!({ "n": 3, "needsCount": true }),
                        ],
                        &options(OnInvalidItems::Repair),
                    )?;
                    let dropped = Actor::push_data_buffered_with(
                        &[json!({ "n": 4, "invalid": true }), json!({ "n": 5 })],
                        &options(OnInvalidItems::Drop),
                    )?;
                    let returned = Actor::push_data_buffered(&json!({ "n": 6, "invalid": true }))?;

                    // A required integer has no placeholder: that item comes back, with the error
                    // that kept it from being repaired.
                    let invalid = repaired.await?.invalid_items;
                    assert_eq!(invalid.len(), 1);
                    assert_eq!(invalid[0].index, 2);
                    let item: Value = serde_json::from_str(invalid[0].item.get())?;
                    assert_eq!(item, json!({ "n": 3, "needsCount": true }), "as it was pushed");
                    assert_eq!(invalid[0].validation_errors[0]["params"]["type"], "integer");
                    assert!(dropped.await?.invalid_items.is_empty());
                    assert_eq!(returned.await?.invalid_items.len(), 1);

                    // The same without the buffer.
                    let result = Actor::push_data_with(
                        &[json!({ "n": 7, "invalid": true }), json!({ "n": 8, "needsName": true }), json!({ "n": 9 })],
                        &options(OnInvalidItems::Repair),
                    )
                    .await?;
                    assert!(result.invalid_items.is_empty());
                    let result = Actor::push_data_with(
                        &[json!({ "n": 10 }), json!({ "n": 11, "invalid": true })],
                        &options(OnInvalidItems::Return),
                    )
                    .await?;
                    assert_eq!(result.invalid_items.iter().map(|item| item.index).collect::<Vec<_>>(), [1]);
                    let result =
                        Actor::push_data_with(&json!({ "n": 12, "invalid": true }), &options(OnInvalidItems::Drop))
                            .await?;
                    assert!(result.invalid_items.is_empty());
                    Ok(())
                })
                .await
                .unwrap();
            }
            "ppe-local" => {
                Actor::main(|| async move {
                    let items: Vec<Value> = (0..5).map(|n| json!({ "n": n })).collect();
                    assert_eq!(Actor::push_data(&items).await?.charged_count, 3);
                    Ok(())
                })
                .await
                .unwrap();
            }
            "init-exit" => {
                async fn echo() -> anyhow::Result<()> {
                    let input: Value = Actor::get_input().await?;
                    Actor::push_data(&json!({ "echo": input })).await?;
                    Ok(())
                }
                Actor::init(apify::InitOptions::default()).await.unwrap();
                echo().await.unwrap();
                assert_eq!(Actor::get_value_or("MISSING", json!({ "default": true })).await.unwrap()["default"], true);
                assert_eq!(Actor::get_value_or("INPUT", json!(null)).await.unwrap()["greeting"], "hi");
                let run = Actor::set_status_message("Working", apify::StatusMessageOptions::default()).await;
                assert!(run.is_some(), "the updated run");
                Actor::exit(apify::ExitOptions::message("Echoed")).await;
            }
            "prefetch" => {
                let started = Instant::now();
                let options = apify::InitOptions { prefetch_records: vec!["STATE".to_owned()], ..Default::default() };
                Actor::init(options).await.unwrap();
                let input: Value = Actor::get_input().await.unwrap();
                assert_eq!(input["greeting"], "hi");
                let state: Value = Actor::get_value("STATE").await.unwrap().unwrap();
                assert_eq!(state["count"], 1);
                Actor::services().open_dataset(&crawlee::StorageIdentifier::Default).await.unwrap();
                Actor::services().open_request_queue(&crawlee::StorageIdentifier::Default).await.unwrap();
                println!("ELAPSED {}", started.elapsed().as_millis());
                Actor::set_value("STATE", &json!({ "count": 2 })).await.unwrap();
                let state: Value = Actor::get_value("STATE").await.unwrap().unwrap();
                assert_eq!(state["count"], 2);
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "status-background" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                // Sent after the second, which it must not overwrite.
                Actor::set_status_message_in_background("First", apify::StatusMessageOptions::default());
                Actor::set_status_message("Second", apify::StatusMessageOptions::default()).await;
                Actor::set_status_message_in_background("Last", apify::StatusMessageOptions::default());
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "status-after-crawler" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                for _ in 0..20 {
                    Actor::events().emit(crawlee::core::Event::StatusMessage(crawlee::core::StatusMessage {
                        crawler_id: "0".to_owned(),
                        message: "Finished!".to_owned(),
                        is_terminal: true,
                        level: crawlee::core::StatusLevel::Info,
                    }));
                }
                Actor::set_status_message_in_background("Scraper finished", apify::StatusMessageOptions::default());
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "fail-default" | "fail-code" | "fail-zero" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let exit_code = match scenario.as_str() {
                    "fail-code" => Some(3),
                    "fail-zero" => Some(apify::exit_codes::SUCCESS),
                    _ => None,
                };
                Actor::fail(apify::ExitOptions { exit_code, ..apify::ExitOptions::default() }).await;
            }
            "status-local" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let debug = apify::StatusMessageOptions {
                    level: Some(crawlee::core::StatusLevel::Debug),
                    ..apify::StatusMessageOptions::default()
                };
                assert!(Actor::set_status_message("at debug", debug).await.is_none(), "no run to update");
                Actor::set_status_message("at info by default", apify::StatusMessageOptions::default()).await;
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "child-runs" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let a = Actor::start("user/a", Some(&json!({ "n": 1 })), apify::StartOptions::default()).await.unwrap();
                let b = Actor::start_task("user/b", None::<&Value>, apify::StartTaskOptions::default()).await.unwrap();
                let with_parent = apify::StartOptions { abort_with_parent: Some(true), ..apify::StartOptions::default() };
                let c = Actor::start("user/c", None::<&Value>, with_parent).await.unwrap();
                println!("RUNS {} {} {}", a.id, b.id, c.id);
                let listed: Vec<String> = Actor::child_runs()
                    .await
                    .unwrap()
                    .iter()
                    .map(|run| format!("{}:{}", run.run_id, run.abort_with_parent))
                    .collect();
                println!("CHILD RUNS {listed:?}");
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "force-cloud-custom-storage" => {
                let storage = Arc::new(crawlee::core::MemoryStorageBackend::new());
                Actor::init(apify::InitOptions { storage: Some(storage), ..apify::InitOptions::default() }).await.unwrap();
                Actor::push_data(&json!({ "where": "memory" })).await.unwrap();
                let cloud = apify::OpenOptions { force_cloud: true };
                let dataset = Actor::open_dataset(&crawlee::StorageIdentifier::Default, cloud).await.unwrap();
                dataset.push_data(&json!({ "where": "cloud" })).await.unwrap();
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "input-error-kind" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                match Actor::get_input::<Value>().await {
                    Err(apify::GetInputError::Storage(err)) => println!("STORAGE ERROR {err}"),
                    other => println!("OTHER {other:?}"),
                }
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "use-state" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let global = Actor::use_state(Some(""), || json!({ "n": 0 })).await.unwrap();
                global.lock()["n"] = json!(1);
                let named = crawlee::StorageIdentifier::name("states");
                let elsewhere = Actor::use_state_in(None, &named, || json!({ "m": 0 })).await.unwrap();
                elsewhere.lock()["m"] = json!(2);
                Actor::set_bytes("PAGE", "<p>hi</p>", Some("text/html")).await.unwrap();
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "listen-before-init" => {
                let listener = |name: &'static str| {
                    move |event| async move {
                        let crawlee::core::Event::Exit(options) = event else { return };
                        let message = options.status_message;
                        println!("EXIT LISTENER {name} {message:?}");
                    }
                };
                Actor::on(crawlee::core::EventKind::Exit, listener("kept"));
                let removed = Actor::on(crawlee::core::EventKind::Exit, listener("removed"));
                Actor::off(removed);
                Actor::init(apify::InitOptions::default()).await.unwrap();
                Actor::exit(apify::ExitOptions::message("Bye")).await;
            }
            "exit-stuck-listener" | "exit-blocked-runtime" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let blocking = scenario == "exit-blocked-runtime";
                Actor::on(crawlee::core::EventKind::Exit, move |_| async move {
                    if blocking {
                        std::thread::sleep(Duration::from_secs(60));
                    } else {
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                });
                // Without the process exit, the teardown's own deadline returns from `exit`.
                let options = apify::ExitOptions {
                    exit_code: Some(7),
                    timeout: Duration::from_secs(1),
                    exit: blocking,
                    ..apify::ExitOptions::default()
                };
                let started = Instant::now();
                Actor::exit(options).await;
                println!("RETURNED FROM EXIT AFTER {} ms", started.elapsed().as_millis());
                std::process::exit(0);
            }
            "main-value" => {
                let torn_down = apify::ExitOptions { exit: false, ..apify::ExitOptions::message("Torn down") };
                let value = Actor::main_with(apify::InitOptions::default(), torn_down, || async { Ok(42) }).await;
                println!("MAIN RETURNED {:?}", value.unwrap());
                std::process::exit(0);
            }
            "exit-twice" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let torn_down = apify::ExitOptions { exit: false, ..apify::ExitOptions::message("Torn down") };
                Actor::exit(torn_down).await;
                println!("RETURNED FROM EXIT");
                Actor::exit(apify::ExitOptions { exit_code: Some(4), ..apify::ExitOptions::default() }).await;
                unreachable!("exited");
            }
            "exit-concurrent" => {
                Actor::main(|| async {
                    // A slow exit listener, so that `main`'s own exit comes while this one is on.
                    Actor::on(crawlee::core::EventKind::Exit, |_| async {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        println!("EXIT LISTENER DONE");
                    });
                    tokio::spawn(Actor::exit(apify::ExitOptions { exit_code: Some(3), ..apify::ExitOptions::message("First") }));
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    Ok(())
                })
                .await
                .unwrap();
                // `main`'s exit waits for the first one, which ends the process.
                unreachable!("exited");
            }
            "panic" => {
                let exit = apify::ExitOptions::message("Done");
                Actor::main_with::<(), _, _>(apify::InitOptions::default(), exit, || async {
                    let state = Actor::services().auto_saved_value("STATE", || json!({ "count": 0 })).await?;
                    state.lock()["count"] = json!(1);
                    panic!("the user function panics");
                })
                .await
                .unwrap();
            }
            "open-shared" => {
                Actor::main(|| async {
                    use crawlee::StorageIdentifier;
                    let queue = Actor::open_request_queue(&StorageIdentifier::Default, Default::default()).await?;
                    let same = Actor::services().open_request_queue(&StorageIdentifier::Default).await?;
                    assert!(queue.same_storage(&same) && same.same_storage(&queue));
                    let named = StorageIdentifier::name("named");
                    let store = Actor::open_key_value_store(&named, Default::default()).await?;
                    store.set_value("a", &1).await?;
                    let again = Actor::services().open_key_value_store(&named).await?;
                    assert_eq!(again.id(), store.id());
                    println!("SHARED");
                    Ok(())
                })
                .await
                .unwrap();
            }
            "graceful" => {
                let var = |name: &str| std::env::var(name).unwrap().parse::<u64>().unwrap();
                let (graceful, delay, work) =
                    (var("TEST_GRACEFUL") == 1, var("TEST_DELAY_MILLIS"), var("TEST_WORK_MILLIS"));
                let aborted_at = Arc::new(parking_lot::Mutex::new(None));
                Actor::on(crawlee::core::EventKind::Aborting, {
                    let aborted_at = aborted_at.clone();
                    move |_| {
                        aborted_at.lock().get_or_insert_with(Instant::now);
                        async {}
                    }
                });
                Actor::on(crawlee::core::EventKind::Exit, move |_| {
                    let since_abort = aborted_at.lock().map(|at| at.elapsed().as_millis());
                    println!("EXIT AFTER ABORTING {since_abort:?}");
                    async {}
                });
                let init = apify::InitOptions {
                    graceful_shutdown: graceful,
                    graceful_shutdown_delay: Duration::from_millis(delay),
                    ..apify::InitOptions::default()
                };
                Actor::main_with(init, apify::ExitOptions::default(), || async move {
                    tokio::time::sleep(Duration::from_millis(work)).await;
                    println!("USER FUNCTION FINISHED");
                    Ok(())
                })
                .await
                .unwrap();
            }
            "status-faults" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let options = apify::StatusMessageOptions::default;
                let started = Instant::now();
                assert!(Actor::set_status_message("Slow", options()).await.is_none());
                assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
                assert!(Actor::set_status_message("Refused", options()).await.is_none());
                assert!(Actor::set_status_message("Fine", options()).await.is_some());
                Actor::exit(apify::ExitOptions::message("Done")).await;
            }
            "status-retried" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let options = apify::StatusMessageOptions::default;
                assert!(Actor::set_status_message("Retried", options()).await.is_none());
                tokio::time::sleep(Duration::from_secs(4)).await;
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "status-replaced" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let options = apify::StatusMessageOptions::default;
                assert!(Actor::set_status_message("Old", options()).await.is_none());
                Actor::set_status_message("New", options()).await;
                tokio::time::sleep(Duration::from_secs(4)).await;
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "inputs" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                Actor::start("user/a", None::<&Value>, Default::default()).await.unwrap();
                Actor::start("user/a", Some(&Value::Null), Default::default()).await.unwrap();
                Actor::start("user/a", Some(&json!({ "a": 1 })), Default::default()).await.unwrap();
                Actor::start_raw("user/a", b"text", Default::default()).await.unwrap();
                let text = apify::CallOptions { content_type: Some("text/plain".to_owned()), ..Default::default() };
                Actor::call_raw("user/a", b"text", text).await.unwrap();
                let options = |content_type: Option<&str>| apify::MetamorphOptions {
                    content_type: content_type.map(str::to_owned),
                    after_sleep: Some(Duration::ZERO),
                    ..apify::MetamorphOptions::default()
                };
                Actor::metamorph("user/b", None::<&Value>, options(None)).await.unwrap();
                Actor::metamorph("user/b", Some(&json!({ "m": 1 })), options(None)).await.unwrap();
                Actor::metamorph_raw("user/b", b"PK", options(None)).await.unwrap();
                Actor::metamorph_raw("user/b", b"PK", options(Some("application/zip"))).await.unwrap();
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "run-timeouts" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                for millis in [500, 1500, 2000, 0] {
                    let options = apify::StartOptions {
                        timeout: Some(apify::RunTimeout::Duration(Duration::from_millis(millis))),
                        ..apify::StartOptions::default()
                    };
                    Actor::start("user/a", None::<&Value>, options).await.unwrap();
                }
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "resources" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let options = apify::StartOptions {
                    wait_for_resources: Some(apify_client::WaitForResources::ForSecs(0.3)),
                    ..apify::StartOptions::default()
                };
                let run = Actor::start("user/a", None::<&Value>, options).await.unwrap();
                println!("STARTED {}", run.id);
                assert_eq!(Actor::get_value::<Value>("FAILING").await.unwrap(), None);
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "exit-stuck-persist-state" | "exit-stuck-persist-state-returning" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                Actor::on(crawlee::core::EventKind::PersistState, |_| tokio::time::sleep(Duration::from_secs(20)));
                Actor::on(crawlee::core::EventKind::Exit, |_| async { println!("EXIT LISTENER CALLED") });
                let options = apify::ExitOptions {
                    exit_code: Some(7),
                    timeout: Duration::from_secs(1),
                    exit: scenario == "exit-stuck-persist-state",
                    ..apify::ExitOptions::default()
                };
                Actor::exit(options).await;
                std::process::exit(0);
            }
            "exit-slow-storage" => {
                let storage = Arc::new(SlowTeardown(crawlee::core::MemoryStorageBackend::new()));
                Actor::init(apify::InitOptions { storage: Some(storage), ..apify::InitOptions::default() }).await.unwrap();
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "empty-identifiers" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                let identifiers = [StorageIdentifier::id(""), StorageIdentifier::name(""), StorageIdentifier::alias("")];
                for (n, identifier) in identifiers.iter().enumerate() {
                    let dataset = Actor::open_dataset(identifier, Default::default()).await.unwrap();
                    dataset.push_data(&json!({ "n": n })).await.unwrap();
                    Actor::open_key_value_store(identifier, Default::default()).await.unwrap();
                    Actor::open_request_queue(identifier, Default::default()).await.unwrap();
                }
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "charging-log-titles" => {
                Actor::init(apify::InitOptions::default()).await.unwrap();
                for event in ["untitled", "titled"] {
                    Actor::charge(apify::charging::ChargeOptions::new(event, 1)).await.unwrap();
                }
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "before-init" => {
                Actor::services();
            }
            "storage-before-init" => {
                let storage = Arc::new(crawlee::core::MemoryStorageBackend::new());
                crawlee::Services::set_global_storage(storage.clone()).unwrap();
                Actor::init(apify::InitOptions::default()).await.unwrap();
                Actor::push_data(&json!({ "where": "memory" })).await.unwrap();
                let dataset = crawlee::Dataset::open(storage.as_ref(), crawlee::StorageIdentifier::Default).await;
                let items = dataset.unwrap().get_data::<Value>(Default::default()).await.unwrap().items;
                println!("KEPT {}", serde_json::to_string(&items).unwrap());
                Actor::exit(apify::ExitOptions::default()).await;
            }
            "storage-conflict" => {
                crawlee::Services::set_global_storage(Arc::new(crawlee::core::MemoryStorageBackend::new())).unwrap();
                let storage = Arc::new(crawlee::core::MemoryStorageBackend::new());
                let result = Actor::init(apify::InitOptions { storage: Some(storage), ..Default::default() }).await;
                assert!(matches!(result, Err(apify::InitError::StorageAlreadySet(_))), "{result:?}");
                std::process::exit(0);
            }
            "late-init" => {
                crawlee::Services::global();
                let result = Actor::init(apify::InitOptions::default()).await;
                assert!(matches!(result, Err(apify::InitError::ServiceConflict(_))), "{result:?}");
                std::process::exit(0);
            }
            other => panic!("unknown scenario {other}"),
        }
    }));
    unreachable!("the Actor exits the process");
}
