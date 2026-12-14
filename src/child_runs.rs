//! Child run tracking (`ChildRunTracker` in JS): every run this one starts with [`Actor::start`],
//! [`Actor::call`], [`Actor::start_task`] or [`Actor::call_task`] after [`Actor::init`] is recorded
//! in the default key-value store, so that it can be listed, aborted together with this run and
//! counted against the concurrency limit, also after a migration, reboot or resurrection of this
//! run.
//!
//! [`Actor::start`]: crate::Actor::start
//! [`Actor::call`]: crate::Actor::call
//! [`Actor::start_task`]: crate::Actor::start_task
//! [`Actor::call_task`]: crate::Actor::call_task
//! [`Actor::init`]: crate::Actor::init

use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use apify_client::clients::run::RunClient;
use apify_client::models::ActorRun;
use apify_client::{ApifyClient, ApifyClientError, ApifyClientResult};
use crawlee::{Services, StorageIdentifier};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

/// The key of the child run registry in the default key-value store.
pub const CHILD_RUNS_KVS_KEY: &str = "APIFY_ACTOR_CHILD_RUNS";
const RUN_KEY_PREFIX: &str = "run:";
const NAME_KEY_PREFIX: &str = "name:";
/// The longest run name.
const RUN_NAME_MAX_LENGTH: usize = 63;

const ACTIVE_STATUSES: [&str; 4] = ["READY", "RUNNING", "ABORTING", "TIMING-OUT"];
const ABORTED_STATUSES: [&str; 2] = ["ABORTING", "ABORTED"];

/// How long `abort_runs_with_parent` waits for the child runs to be aborted. The platform stops a
/// gracefully aborted run 30 seconds after the `aborting` event, which has to leave
/// `Actor::exit` time for the rest of its work.
pub const ABORT_WITH_PARENT_TIMEOUT: Duration = Duration::from_secs(10);
/// How long a metamorph or reboot waits for the started runs to be recorded.
pub const STARTS_IN_FLIGHT_TIMEOUT: Duration = Duration::from_secs(10);
/// Number of recorded runs above which a warning about the size of the registry is logged, once
/// per process.
pub const EXCESSIVE_CHILD_RUNS_THRESHOLD: usize = 50;
/// How old a recorded active status can be before the concurrency limit fetches the run again.
const STATUS_MAX_AGE: Duration = Duration::from_secs(10);
/// How often a start waiting for a concurrency slot counts the active runs again.
const CONCURRENCY_POLL_INTERVAL: Duration = Duration::from_secs(1);
/// How many times a run recorded under a run name that the API does not find is fetched again
/// before a new run replaces it. A run started moments ago may not be on every API replica yet.
const NOT_FOUND_RETRIES: usize = 12;
const NOT_FOUND_RETRY_INTERVAL: Duration = Duration::from_millis(250);

/// The API's refusals of a start for lack of memory or Actor jobs on the account, which
/// [`CapacityQueue`] retries.
const CAPACITY_ERROR_TYPES: [&str; 2] = ["actor-memory-limit-exceeded", "concurrent-runs-limit-exceeded"];
/// How long no start is tried after one was refused for lack of capacity (`MAIN_LOOP_COOLDOWN_MS`
/// of `apify-orchestrator`).
const CAPACITY_COOLDOWN: Duration = Duration::from_secs(10);
/// How often a waiting start checks whether it can go (`MAIN_LOOP_INTERVAL_MS`).
const CAPACITY_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// The child runs as stored. Members this SDK does not know, e.g. written by a newer SDK before a
/// metamorph, are kept.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
struct Registry {
    runs: IndexMap<String, ChildRunRecord>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ChildRunRecord {
    run_id: String,
    /// Last status observed by this run. It can be out of date.
    status: String,
    abort_with_parent: bool,
    /// Identifies the Actor or task, input and run options of a run recorded under a run name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    checksum: Option<String>,
    #[serde(flatten)]
    extra: Map<String, Value>,
}

/// A client of a child run, as [`Actor::child_runs`](crate::Actor::child_runs) returns it.
#[derive(Clone, Debug)]
pub struct ChildRunClient {
    pub run_id: String,
    pub client: RunClient,
    /// The run name of the call that recorded the run, if it had one.
    pub run_name: Option<String>,
    /// Whether the run is aborted together with this run, as recorded at the time of the call.
    pub abort_with_parent: bool,
}

/// What a child run starts, which a run name checks (`ChildRunRequest` in JS).
#[derive(Clone, Debug, Default)]
pub(crate) struct ChildRunRequest<'a> {
    /// `"actor"` or `"task"`.
    pub kind: &'static str,
    pub id: &'a str,
    /// The input as the client sends it, as JSON. Only needed with a run name.
    pub input: Option<Value>,
    pub content_type: Option<&'a str>,
    pub build: Option<&'a str>,
    pub force_permission_level: Option<&'a str>,
    pub webhooks: Option<&'a [Value]>,
}

/// The child run options of a start or a call.
#[derive(Clone, Debug, Default)]
pub(crate) struct ChildRunOptions<'a> {
    /// `None` keeps the value recorded under the run name, or is `false` for a new run.
    pub abort_with_parent: Option<bool>,
    pub run_name: Option<&'a str>,
    pub request: ChildRunRequest<'a>,
}

impl std::ops::Deref for ChildRunClient {
    type Target = RunClient;

    fn deref(&self) -> &RunClient {
        &self.client
    }
}

/// The child run options of [`InitOptions`](crate::InitOptions).
#[derive(Clone, Copy, Debug)]
pub(crate) struct TrackingOptions {
    pub track_child_runs: bool,
    pub disable_excessive_child_run_warning: bool,
    pub max_concurrent_child_runs: Option<usize>,
}

impl TrackingOptions {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if let Some(max_runs) = self.max_concurrent_child_runs {
            if max_runs < 1 {
                return Err("`max_concurrent_child_runs` must be a positive integer.".to_owned());
            }
            if !self.track_child_runs {
                return Err("`max_concurrent_child_runs` requires child run tracking, which is turned off with \
                            `track_child_runs: false`."
                    .to_owned());
            }
        }
        Ok(())
    }
}

/// Whether `run_name` has 1 to 63 letters, digits, `_` or `-`.
fn is_valid_run_name(run_name: &str) -> bool {
    (1..=RUN_NAME_MAX_LENGTH).contains(&run_name.len())
        && run_name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Writes `value` as canonical JSON (RFC 8785): the keys sorted by their UTF-16 code units, and
/// the numbers as JavaScript writes them.
fn canonical_json(value: &Value, out: &mut String) {
    match value {
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                canonical_json(item, out);
            }
            out.push(']');
        }
        Value::Object(members) => {
            let mut keys: Vec<&String> = members.keys().collect();
            keys.sort_by(|a, b| a.encode_utf16().cmp(b.encode_utf16()));
            out.push('{');
            for (index, key) in keys.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&Value::String(key.clone()).to_string());
                out.push(':');
                canonical_json(&members[key], out);
            }
            out.push('}');
        }
        Value::Number(number) => out.push_str(&js_number(number)),
        other => out.push_str(&other.to_string()),
    }
}

/// A number as JavaScript's `JSON.stringify` writes it (ECMAScript `Number::toString`).
fn js_number(number: &serde_json::Number) -> String {
    if number.is_i64() || number.is_u64() {
        return number.to_string();
    }
    let value = number.as_f64().unwrap_or_default();
    if value == 0.0 {
        return "0".to_owned();
    }
    // The shortest digits that read back as the value, and the exponent of the first one.
    let scientific = format!("{:e}", value.abs());
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let k = digits.len() as i32;
    let n = exponent.parse::<i32>().unwrap_or_default() + 1;
    let body = if k <= n && n <= 21 {
        format!("{digits}{}", "0".repeat((n - k) as usize))
    } else if 0 < n && n <= 21 {
        format!("{}.{}", &digits[..n as usize], &digits[n as usize..])
    } else if -6 < n && n <= 0 {
        format!("0.{}{digits}", "0".repeat(-n as usize))
    } else {
        let sign = if n > 0 { '+' } else { '-' };
        let mantissa = if k == 1 { digits.clone() } else { format!("{}.{}", &digits[..1], &digits[1..]) };
        format!("{mantissa}e{sign}{}", (n - 1).abs())
    };
    if value < 0.0 { format!("-{body}") } else { body }
}

/// A JSON object without its `null` members.
fn without_null_fields(value: &Value) -> Value {
    match value {
        Value::Object(members) => {
            Value::Object(members.iter().filter(|(_, v)| !v.is_null()).map(|(k, v)| (k.clone(), v.clone())).collect())
        }
        other => other.clone(),
    }
}

/// Hashes the Actor or task, the input, and the `build`, `force_permission_level` and `webhooks`
/// options, as the client sends them. An input sent under a content type that is not JSON is left
/// out, and a warning is logged.
fn checksum_request(request: &ChildRunRequest<'_>, run_name: &str) -> String {
    let mut document = Map::new();
    document.insert("id".to_owned(), Value::from(request.id));
    document.insert("type".to_owned(), Value::from(request.kind));

    let is_json =
        request.content_type.is_none_or(|content_type| content_type.to_ascii_lowercase().contains("application/json"));
    match &request.input {
        None | Some(Value::Null) => {}
        Some(_) if !is_json => tracing::warn!(
            "The input of child run \"{run_name}\" is not JSON, so it could not be checked against the recorded run."
        ),
        Some(input) => {
            document.insert("input".to_owned(), input.clone());
        }
    }

    let mut options = Map::new();
    if let Some(build) = request.build {
        options.insert("build".to_owned(), Value::from(build));
    }
    if let Some(level) = request.force_permission_level {
        options.insert("forcePermissionLevel".to_owned(), Value::from(level));
    }
    if let Some(webhooks) = request.webhooks.filter(|webhooks| !webhooks.is_empty()) {
        options.insert("webhooks".to_owned(), webhooks.iter().map(without_null_fields).collect());
    }
    if !options.is_empty() {
        document.insert("options".to_owned(), Value::Object(options));
    }

    let mut canonical = String::new();
    canonical_json(&Value::Object(document), &mut canonical);
    Sha256::digest(canonical.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect()
}

fn status(run: &ActorRun) -> &str {
    run.status.as_deref().unwrap_or_default()
}

fn is_active(status: &str) -> bool {
    ACTIVE_STATUSES.contains(&status)
}

fn invalid(message: impl Into<String>) -> ApifyClientError {
    ApifyClientError::InvalidArgument(message.into())
}

fn storage_error(err: crawlee::core::StorageError) -> ApifyClientError {
    ApifyClientError::InvalidResponse(err.to_string())
}

/// Records every child run of this run (`ChildRunTracker` in JS).
pub(crate) struct ChildRunTracker {
    services: Services,
    default_client: ApifyClient,
    /// Set by `configure` in `Actor::init`. Child runs started before it are not tracked.
    enabled: Mutex<Option<bool>>,
    warn_on_excessive_runs: AtomicBool,
    warned_excessive_runs: AtomicBool,
    max_concurrent_runs: Mutex<Option<usize>>,

    registry: Mutex<Registry>,
    /// Whether the registry was loaded; held while it is loaded, so that it is loaded once.
    loaded: tokio::sync::Mutex<bool>,
    /// Bumped on each change of the registry.
    version: AtomicU64,
    /// The version last written; held while writing, so that the writes go in order and the
    /// changes made during one are written together by the next.
    written: tokio::sync::Mutex<u64>,
    /// The client each run was last started or returned with in this process, if it is not the
    /// default one.
    clients: Mutex<HashMap<String, ApifyClient>>,
    /// When the status of each record was last returned by the API, in this process.
    observed_at: Mutex<HashMap<String, Instant>>,
    /// The starts whose runs are not recorded yet.
    starts_in_flight: tokio::sync::watch::Sender<BTreeSet<u64>>,
    next_start: AtomicU64,
    /// Start requests that have not returned yet, which the concurrency limit counts.
    pending_start_requests: AtomicUsize,
    /// One start at a time is admitted, so that it is counted before the next one checks the limit.
    admission: tokio::sync::Mutex<()>,
    /// Makes the calls with the same run name wait for each other, with the number of calls that
    /// hold or wait for each lock.
    name_locks: NameLocks,
    /// Set once this run starts aborting its child runs, after which no run with
    /// `abort_with_parent` is started.
    aborting: AtomicBool,
    /// Whether the runs were aborted; held while they are, so that they are aborted once.
    aborted: tokio::sync::Mutex<bool>,
    /// The starts of [`CallOptions::wait_for_capacity`](crate::CallOptions::wait_for_capacity).
    pub(crate) capacity: CapacityQueue,
}

/// Takes a start out of the pending start requests when it returns or is dropped.
struct PendingStart<'a>(&'a AtomicUsize);

impl Drop for PendingStart<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Takes a start out of the starts in flight once its run is recorded, or it is dropped.
struct StartInFlight<'a>(&'a tokio::sync::watch::Sender<BTreeSet<u64>>, u64);

impl Drop for StartInFlight<'_> {
    fn drop(&mut self) {
        self.0.send_modify(|starts| {
            starts.remove(&self.1);
        });
    }
}

/// The lock of each run name, with the number of calls that hold or wait for it.
type NameLocks = Mutex<HashMap<String, (Arc<tokio::sync::Mutex<()>>, usize)>>;

/// Counts a call that holds or waits for the lock of a run name, and drops the lock once no call
/// holds it or waits for it.
struct NameLockUse<'a> {
    locks: &'a NameLocks,
    key: &'a str,
}

impl Drop for NameLockUse<'_> {
    fn drop(&mut self) {
        let mut locks = self.locks.lock();
        if let Some((_, calls)) = locks.get_mut(self.key) {
            *calls -= 1;
            if *calls == 0 {
                locks.remove(self.key);
            }
        }
    }
}

impl ChildRunTracker {
    pub(crate) fn new(services: Services, default_client: ApifyClient) -> Self {
        ChildRunTracker {
            services,
            default_client,
            enabled: Mutex::new(None),
            warn_on_excessive_runs: AtomicBool::new(true),
            warned_excessive_runs: AtomicBool::new(false),
            max_concurrent_runs: Mutex::new(None),
            registry: Mutex::default(),
            loaded: tokio::sync::Mutex::new(false),
            version: AtomicU64::new(0),
            written: tokio::sync::Mutex::new(0),
            clients: Mutex::default(),
            observed_at: Mutex::default(),
            starts_in_flight: tokio::sync::watch::Sender::new(BTreeSet::new()),
            next_start: AtomicU64::new(0),
            pending_start_requests: AtomicUsize::new(0),
            admission: tokio::sync::Mutex::new(()),
            name_locks: Mutex::default(),
            aborting: AtomicBool::new(false),
            aborted: tokio::sync::Mutex::new(false),
            capacity: CapacityQueue::default(),
        }
    }

    fn enabled(&self) -> Option<bool> {
        *self.enabled.lock()
    }

    /// Applies the options of `Actor::init`, before the registry is loaded.
    pub(crate) fn configure(&self, options: TrackingOptions) -> Result<(), String> {
        options.validate()?;
        *self.enabled.lock() = Some(options.track_child_runs);
        self.warn_on_excessive_runs.store(!options.disable_excessive_child_run_warning, Ordering::Release);
        *self.max_concurrent_runs.lock() = options.max_concurrent_child_runs;
        Ok(())
    }

    /// Starts a child run with `start`, and records it before returning it. Waits for a slot
    /// first, if the concurrency limit is set. With a run name, returns the run recorded under the
    /// name instead, if there is one. `client` is the client `start` uses, `None` for the default
    /// one.
    pub(crate) async fn start_child_run<F, Fut>(
        &self,
        client: Option<&ApifyClient>,
        options: ChildRunOptions<'_>,
        start: F,
    ) -> ApifyClientResult<ActorRun>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ApifyClientResult<ActorRun>>,
    {
        let ChildRunOptions { abort_with_parent, run_name, request } = options;
        if let Some(run_name) = run_name {
            if !is_valid_run_name(run_name) {
                return Err(invalid(format!(
                    "`run_name` must have 1 to 63 letters, digits, `_` or `-`, got \"{run_name}\"."
                )));
            }
            self.assert_enabled("`run_name`")?;
        }
        if abort_with_parent == Some(true) {
            self.assert_enabled("`abort_with_parent`")?;
            // A later process would abort the run with the default client.
            if client.is_some() {
                return Err(invalid(
                    "`abort_with_parent` cannot be combined with `token`, since the token is not stored.",
                ));
            }
        }
        if self.enabled() != Some(true) {
            return start().await;
        }
        self.load().await?;
        let Some(run_name) = run_name else {
            return self.start_and_record(client, abort_with_parent.unwrap_or(false), start, None).await;
        };

        let key = format!("{NAME_KEY_PREFIX}{run_name}");
        let checksum = checksum_request(&request, run_name);
        let (_use, lock) = self.use_name_lock(&key);
        let _locked = lock.lock().await;

        let recorded = self.registry.lock().runs.get(&key).cloned();
        let Some(recorded) = recorded else {
            let named = Some((key.as_str(), checksum));
            return self.start_and_record(client, abort_with_parent.unwrap_or(false), start, named).await;
        };
        if recorded.checksum.as_deref() != Some(checksum.as_str()) {
            return Err(invalid(format!(
                "The run name \"{run_name}\" was already used for a different Actor, task, input or run options. \
                 Use a unique `run_name` for each child run."
            )));
        }

        let Some(run) = get_recorded_run(client.unwrap_or(&self.default_client), &recorded.run_id).await? else {
            tracing::warn!(run_id = %recorded.run_id, "Child run \"{run_name}\" was not found, starting a new one");
            let named = Some((key.as_str(), checksum));
            return self.start_and_record(client, abort_with_parent.unwrap_or(false), start, named).await;
        };

        // A run marked only now could be missed by an abort that has read the registry already. A
        // finished run needs no abort.
        let marks_run = abort_with_parent == Some(true) && !recorded.abort_with_parent && is_active(status(&run));
        if marks_run && self.aborting.load(Ordering::Acquire) {
            return Err(invalid(
                "A child run with `abort_with_parent` was not returned, because this run is being aborted or is \
                 exiting.",
            ));
        }
        self.set_client(&key, client);
        let record = ChildRunRecord {
            status: status(&run).to_owned(),
            abort_with_parent: abort_with_parent.unwrap_or(recorded.abort_with_parent),
            ..recorded
        };
        self.record(&key, record).await;
        Ok(run)
    }

    /// Starts a child run with `start` once the concurrency limit admits it, and records it under
    /// the key of `named` with its checksum, or under its run id.
    async fn start_and_record<F, Fut>(
        &self,
        client: Option<&ApifyClient>,
        abort_with_parent: bool,
        start: F,
        named: Option<(&str, String)>,
    ) -> ApifyClientResult<ActorRun>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ApifyClientResult<ActorRun>>,
    {
        let (pending, in_flight) = {
            let _admission = self.admission.lock().await;
            self.wait_for_slot().await?;
            if abort_with_parent && self.aborting.load(Ordering::Acquire) {
                return Err(invalid(
                    "A child run with `abort_with_parent` was not started, because this run is being aborted or is \
                     exiting.",
                ));
            }
            self.pending_start_requests.fetch_add(1, Ordering::AcqRel);
            let id = self.next_start.fetch_add(1, Ordering::Relaxed);
            self.starts_in_flight.send_modify(|starts| {
                starts.insert(id);
            });
            (PendingStart(&self.pending_start_requests), StartInFlight(&self.starts_in_flight, id))
        };

        let run = start().await;
        // The run is recorded right after this, so it never counts twice or not at all.
        drop(pending);
        let run = run?;
        let (key, checksum) = match named {
            Some((key, checksum)) => (key.to_owned(), Some(checksum)),
            None => (format!("{RUN_KEY_PREFIX}{}", run.id), None),
        };
        self.set_client(&key, client);
        let record = ChildRunRecord {
            run_id: run.id.clone(),
            status: status(&run).to_owned(),
            abort_with_parent,
            checksum,
            extra: Map::new(),
        };
        self.record(&key, record).await;
        drop(in_flight);
        Ok(run)
    }

    /// Counts a call for the lock of the run name under `key`, creating the lock if needed.
    fn use_name_lock<'a>(&'a self, key: &'a str) -> (NameLockUse<'a>, Arc<tokio::sync::Mutex<()>>) {
        let mut locks = self.name_locks.lock();
        let (lock, calls) = locks.entry(key.to_owned()).or_insert_with(|| (Arc::default(), 0));
        *calls += 1;
        (NameLockUse { locks: &self.name_locks, key }, lock.clone())
    }

    /// Remembers the client a run was last started or returned with.
    fn set_client(&self, key: &str, client: Option<&ApifyClient>) {
        let mut clients = self.clients.lock();
        match client {
            Some(client) => clients.insert(key.to_owned(), client.clone()),
            None => clients.remove(key),
        };
    }

    /// Records the latest observed status of a child run.
    pub(crate) async fn update(&self, run: &ActorRun) -> ApifyClientResult<()> {
        if self.enabled() != Some(true) {
            return Ok(());
        }
        self.load().await?;
        let recorded = {
            let registry = self.registry.lock();
            registry.runs.iter().find(|(_, record)| record.run_id == run.id).map(|(k, r)| (k.clone(), r.clone()))
        };
        if let Some((key, recorded)) = recorded {
            self.record(&key, ChildRunRecord { status: status(run).to_owned(), ..recorded }).await;
        }
        Ok(())
    }

    /// A client for every recorded run, in recording order: the client the run was last started
    /// or returned with in this process, or the default one (e.g. for a run recorded before a migration).
    pub(crate) async fn run_clients(&self) -> ApifyClientResult<Vec<ChildRunClient>> {
        // Nothing is recorded before `Actor::init`.
        if self.enabled().is_none() {
            return Ok(Vec::new());
        }
        self.assert_enabled("`Actor::child_runs()`")?;
        self.load().await?;
        let clients = self.clients.lock();
        let registry = self.registry.lock();
        Ok(registry
            .runs
            .iter()
            .map(|(key, record)| ChildRunClient {
                run_id: record.run_id.clone(),
                client: clients.get(key).unwrap_or(&self.default_client).run(record.run_id.clone()),
                run_name: key.strip_prefix(NAME_KEY_PREFIX).map(str::to_owned),
                abort_with_parent: record.abort_with_parent,
            })
            .collect())
    }

    /// Gracefully aborts each recorded run with `abort_with_parent` and an active recorded
    /// status, once, and makes any later start with `abort_with_parent` fail. The starts in flight
    /// are waited for, so the runs they start are aborted too. Returns after
    /// [`ABORT_WITH_PARENT_TIMEOUT`] at the latest, leaving the aborts still in progress to go on.
    pub(crate) async fn abort_runs_with_parent(self: &Arc<Self>) {
        if self.enabled() != Some(true) {
            return;
        }
        self.aborting.store(true, Ordering::Release);
        let mut aborted = self.aborted.lock().await;
        if *aborted {
            return;
        }
        let starts = self.starts_in_flight.borrow().clone();
        let tracker = self.clone();
        // Spawned, so that it goes on after the timeout, as in JS: a start in flight then is still
        // recorded, and its run aborted, while the process lives.
        let aborts = tokio::spawn(async move {
            tracker.wait_for_starts(starts).await;
            tracker.load().await?;
            let marked: Vec<(ApifyClient, String)> = {
                let clients = tracker.clients.lock();
                let registry = tracker.registry.lock();
                registry
                    .runs
                    .iter()
                    .filter(|(_, record)| record.abort_with_parent && is_active(&record.status))
                    .map(|(key, record)| {
                        (clients.get(key).unwrap_or(&tracker.default_client).clone(), record.run_id.clone())
                    })
                    .collect()
            };
            let aborts = marked.into_iter().map(|(client, run_id)| abort_child_run(client, run_id));
            futures_util::future::join_all(aborts).await;
            Ok::<_, ApifyClientError>(())
        });
        match tokio::time::timeout(ABORT_WITH_PARENT_TIMEOUT, aborts).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(err))) => tracing::warn!("{err}"),
            Ok(Err(err)) => tracing::warn!("Aborting the child runs with the parent failed: {err}"),
            Err(_) => tracing::warn!(
                "Aborting the child runs with the parent timed out after {}s",
                ABORT_WITH_PARENT_TIMEOUT.as_secs()
            ),
        }
        *aborted = true;
    }

    /// Lets runs with `abort_with_parent` start again, and makes the next exit abort them, after
    /// an `Actor::exit` that did not end the process.
    pub(crate) async fn reset_abort(&self) {
        let mut aborted = self.aborted.lock().await;
        self.aborting.store(false, Ordering::Release);
        *aborted = false;
    }

    /// Waits for the starts in flight to be recorded, for [`STARTS_IN_FLIGHT_TIMEOUT`] at most.
    pub(crate) async fn wait_for_starts_in_flight(&self) {
        let starts = self.starts_in_flight.borrow().clone();
        if starts.is_empty() {
            return;
        }
        if tokio::time::timeout(STARTS_IN_FLIGHT_TIMEOUT, self.wait_for_starts(starts)).await.is_err() {
            tracing::warn!(
                "Waiting for the child runs being started timed out after {}s",
                STARTS_IN_FLIGHT_TIMEOUT.as_secs()
            );
        }
    }

    async fn wait_for_starts(&self, starts: BTreeSet<u64>) {
        let mut receiver = self.starts_in_flight.subscribe();
        let _ = receiver.wait_for(|in_flight| starts.is_disjoint(in_flight)).await;
    }

    /// Loads the registry from the default key-value store, once.
    pub(crate) async fn load(&self) -> ApifyClientResult<()> {
        if self.enabled() != Some(true) {
            return Ok(());
        }
        let mut loaded = self.loaded.lock().await;
        if *loaded {
            return Ok(());
        }
        let store = self.services.open_key_value_store(&StorageIdentifier::Default).await.map_err(storage_error)?;
        let stored: Option<Value> = store.get_value(CHILD_RUNS_KVS_KEY).await.map_err(storage_error)?;
        let registry: Registry = serde_json::from_value(stored.unwrap_or_else(|| serde_json::json!({ "runs": {} })))
            .map_err(|err| {
                ApifyClientError::InvalidResponse(format!(
                    "The child runs stored under the \"{CHILD_RUNS_KVS_KEY}\" key in the default key-value store are \
                     malformed: {err}"
                ))
            })?;
        *self.registry.lock() = registry;
        *loaded = true;
        self.warn_if_excessive();
        Ok(())
    }

    /// Waits while the active runs and the pending start requests are at the concurrency limit.
    /// Fails instead of waiting once this run is being aborted or is exiting.
    async fn wait_for_slot(&self) -> ApifyClientResult<()> {
        let Some(max_runs) = *self.max_concurrent_runs.lock() else { return Ok(()) };
        let is_at_limit =
            |active_runs: usize| active_runs + self.pending_start_requests.load(Ordering::Acquire) >= max_runs;
        let recorded_active_runs =
            || self.registry.lock().runs.values().filter(|record| is_active(&record.status)).count();

        // The recorded active statuses are refreshed only when they would block, since a refresh
        // can only lower them.
        while is_at_limit(recorded_active_runs()) && is_at_limit(self.count_active_runs().await) {
            if self.aborting.load(Ordering::Acquire) {
                return Err(invalid("The child run was not started, because this run is being aborted or is exiting."));
            }
            tokio::time::sleep(CONCURRENCY_POLL_INTERVAL).await;
        }
        Ok(())
    }

    /// Counts the recorded runs with an active status. A status older than [`STATUS_MAX_AGE`], or
    /// recorded by an earlier process, is fetched from the API first.
    async fn count_active_runs(&self) -> usize {
        let records: Vec<(String, ChildRunRecord)> =
            self.registry.lock().runs.iter().map(|(key, record)| (key.clone(), record.clone())).collect();
        let active = futures_util::future::join_all(records.into_iter().map(|(key, recorded)| async move {
            if !is_active(&recorded.status) {
                return false;
            }
            let observed_at = self.observed_at.lock().get(&key).copied();
            if observed_at.is_some_and(|at| at.elapsed() <= STATUS_MAX_AGE) {
                return true;
            }
            let client = self.client_for(&key);
            match client.run(recorded.run_id.clone()).get().await {
                Ok(Some(run)) => {
                    let active = is_active(status(&run));
                    self.record(&key, ChildRunRecord { status: status(&run).to_owned(), ..recorded }).await;
                    active
                }
                Ok(None) => false,
                // E.g. a run started with another token in an earlier process, which would block
                // the limit forever.
                Err(err) if err.as_api_error().is_some_and(|err| [401, 403].contains(&err.status_code)) => false,
                Err(err) => {
                    tracing::warn!(
                        run_id = %recorded.run_id,
                        error = %err,
                        "Failed to refresh the status of a child run, counting it as active"
                    );
                    self.observed_at.lock().insert(key, Instant::now());
                    true
                }
            }
        }))
        .await;
        active.into_iter().filter(|active| *active).count()
    }

    fn client_for(&self, key: &str) -> ApifyClient {
        self.clients.lock().get(key).unwrap_or(&self.default_client).clone()
    }

    /// Records `record` under `key`. Its status must be one just returned by the API.
    async fn record(&self, key: &str, record: ChildRunRecord) {
        self.observed_at.lock().insert(key.to_owned(), Instant::now());
        {
            let mut registry = self.registry.lock();
            if registry.runs.get(key) == Some(&record) {
                return;
            }
            registry.runs.insert(key.to_owned(), record);
            self.version.fetch_add(1, Ordering::AcqRel);
        }
        self.warn_if_excessive();
        self.persist().await;
    }

    /// Writes the registry once the write in progress finishes; the changes made until then are
    /// written together. A failed write is logged, not returned, since the run is already
    /// started, and the next write saves the change too.
    async fn persist(&self) {
        let mut written = self.written.lock().await;
        let (version, registry) = {
            let registry = self.registry.lock();
            (self.version.load(Ordering::Acquire), registry.clone())
        };
        if *written >= version {
            return;
        }
        let write = async {
            let store = self.services.open_key_value_store(&StorageIdentifier::Default).await?;
            crawlee::core::with_direct_storage_access(store.set_value(CHILD_RUNS_KVS_KEY, &registry)).await
        };
        match write.await {
            Ok(()) => *written = version,
            Err(err) => tracing::error!("Failed to write the child run registry: {err}"),
        }
    }

    fn warn_if_excessive(&self) {
        if !self.warn_on_excessive_runs.load(Ordering::Acquire) || self.warned_excessive_runs.load(Ordering::Acquire) {
            return;
        }
        let count = self.registry.lock().runs.len();
        if count <= EXCESSIVE_CHILD_RUNS_THRESHOLD || self.warned_excessive_runs.swap(true, Ordering::AcqRel) {
            return;
        }
        tracing::warn!(
            "Too many child runs ({count}). Tracking them can cause performance issues and excessive key-value store \
             usage. Turn child run tracking off with `track_child_runs: false`, or mute this warning with \
             `disable_excessive_child_run_warning: true`."
        );
    }

    fn assert_enabled(&self, feature: &str) -> ApifyClientResult<()> {
        match self.enabled() {
            None => Err(invalid(format!("{feature} requires child run tracking, which starts in `Actor::init()`."))),
            Some(false) => Err(invalid(format!(
                "{feature} requires child run tracking, which is turned off with `track_child_runs: false`."
            ))),
            Some(true) => Ok(()),
        }
    }
}

/// Fetches a run recorded under a run name, again [`NOT_FOUND_RETRIES`] times at most while it is
/// not found.
async fn get_recorded_run(client: &ApifyClient, run_id: &str) -> ApifyClientResult<Option<ActorRun>> {
    let mut run = client.run(run_id.to_owned()).get().await?;
    for _ in 0..NOT_FOUND_RETRIES {
        if run.is_some() {
            break;
        }
        tokio::time::sleep(NOT_FOUND_RETRY_INTERVAL).await;
        run = client.run(run_id.to_owned()).get().await?;
    }
    Ok(run)
}

async fn abort_child_run(client: ApifyClient, run_id: String) {
    match client.run(run_id.clone()).abort(Some(true)).await {
        Ok(run) if ABORTED_STATUSES.contains(&status(&run)) => {
            tracing::info!(run_id = %run_id, "Aborted child run with the parent");
        }
        Ok(_) => {}
        Err(err) if err.as_api_error().is_some_and(|err| err.status_code == 404) => {
            tracing::warn!(run_id = %run_id, "Child run to abort with the parent was not found");
        }
        Err(err) => tracing::error!(run_id = %run_id, "Failed to abort child run: {err}"),
    }
}

/// The starts of [`CallOptions::wait_for_capacity`](crate::CallOptions::wait_for_capacity), as
/// `apify-orchestrator` schedules them: one at a time. A start refused for lack of memory or Actor
/// jobs on the account is tried again every second once [`CAPACITY_COOLDOWN`] has passed, in which
/// no other start goes either. Once this run is shutting down (aborting, migrating or exiting), no
/// start goes out.
#[derive(Default)]
pub(crate) struct CapacityQueue {
    lock: tokio::sync::Mutex<()>,
    cooldown_until: Mutex<Option<tokio::time::Instant>>,
    closed: AtomicBool,
}

impl CapacityQueue {
    /// Starts no more runs: the waiting starts fail.
    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Runs `start` until the account has capacity for the run it starts.
    pub(crate) async fn start<F, Fut>(&self, mut start: F) -> ApifyClientResult<ActorRun>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = ApifyClientResult<ActorRun>>,
    {
        loop {
            {
                let _exclusive = self.lock.lock().await;
                if self.closed.load(Ordering::Acquire) {
                    return Err(ApifyClientError::InvalidArgument(
                        "The run was not started, because this run is shutting down.".to_owned(),
                    ));
                }
                let cooling_down = self.cooldown_until.lock().is_some_and(|until| tokio::time::Instant::now() < until);
                if !cooling_down {
                    match start().await {
                        Err(err) if is_capacity_error(&err) => {
                            *self.cooldown_until.lock() = Some(tokio::time::Instant::now() + CAPACITY_COOLDOWN);
                            tracing::warn!(
                                "Not enough capacity to start a run, retrying in {}s: {err}",
                                CAPACITY_COOLDOWN.as_secs()
                            );
                        }
                        result => return result,
                    }
                }
            }
            tokio::time::sleep(CAPACITY_CHECK_INTERVAL).await;
        }
    }
}

fn is_capacity_error(err: &ApifyClientError) -> bool {
    err.as_api_error()
        .and_then(|err| err.error_type.as_deref())
        .is_some_and(|error_type| CAPACITY_ERROR_TYPES.contains(&error_type))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    fn refusal(error_type: &str) -> ApifyClientError {
        ApifyClientError::Api(Box::new(apify_client::ApiError {
            status_code: 402,
            error_type: Some(error_type.to_owned()),
            message: error_type.to_owned(),
            attempt: 1,
            http_method: Some("POST".to_owned()),
            path: Some("/v2/acts/user~a/runs".to_owned()),
            data: None,
        }))
    }

    /// The options of a start without a run name.
    fn plain(abort_with_parent: bool) -> ChildRunOptions<'static> {
        ChildRunOptions { abort_with_parent: Some(abort_with_parent), ..ChildRunOptions::default() }
    }

    fn run(id: &str) -> ActorRun {
        serde_json::from_value(serde_json::json!({ "id": id, "actId": "a", "status": "READY" })).unwrap()
    }

    fn client(url: &str) -> ApifyClient {
        ApifyClient::builder().base_url(url).token("t").max_retries(0).build()
    }

    fn tracker_with(client: ApifyClient, options: TrackingOptions) -> Arc<ChildRunTracker> {
        let tracker = ChildRunTracker::new(Services::new(Arc::new(crawlee::core::MemoryStorageBackend::new())), client);
        tracker.configure(options).unwrap();
        Arc::new(tracker)
    }

    const TRACKING: TrackingOptions = TrackingOptions {
        track_child_runs: true,
        disable_excessive_child_run_warning: false,
        max_concurrent_child_runs: None,
    };

    /// A tracker whose API refuses connections.
    fn tracker() -> Arc<ChildRunTracker> {
        tracker_with(client("http://127.0.0.1:9"), TRACKING)
    }

    async fn stored(tracker: &ChildRunTracker) -> Value {
        let store = tracker.services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        store.get_value(CHILD_RUNS_KVS_KEY).await.unwrap().unwrap()
    }

    /// A client of an API that never answers.
    async fn client_of_a_silent_api() -> ApifyClient {
        let app = axum::Router::new().fallback(|| async {
            tokio::time::sleep(Duration::from_secs(3600)).await;
            ""
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        ApifyClient::builder().base_url(url).token("t").build()
    }

    #[tokio::test]
    async fn every_start_is_recorded_in_order_and_unknown_members_are_kept() {
        let tracker = tracker();
        let store = tracker.services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let earlier = serde_json::json!({
            "runs": { "run:r0": { "runId": "r0", "status": "SUCCEEDED", "abortWithParent": false, "named": "x" } },
            "version": 2,
        });
        store.set_value(CHILD_RUNS_KVS_KEY, &earlier).await.unwrap();

        tracker.start_child_run(None, plain(true), || async { Ok(run("r1")) }).await.unwrap();
        let other = client("http://127.0.0.1:9");
        tracker.start_child_run(Some(&other), plain(false), || async { Ok(run("r2")) }).await.unwrap();
        let mut finished = run("r1");
        finished.status = Some("SUCCEEDED".to_owned());
        tracker.update(&finished).await.unwrap();

        assert_eq!(
            stored(&tracker).await,
            serde_json::json!({
                "runs": {
                    "run:r0": { "runId": "r0", "status": "SUCCEEDED", "abortWithParent": false, "named": "x" },
                    "run:r1": { "runId": "r1", "status": "SUCCEEDED", "abortWithParent": true },
                    "run:r2": { "runId": "r2", "status": "READY", "abortWithParent": false },
                },
                "version": 2,
            })
        );
        let clients = tracker.run_clients().await.unwrap();
        let listed: Vec<(String, bool)> =
            clients.iter().map(|client| (client.run_id.clone(), client.abort_with_parent)).collect();
        assert_eq!(listed, [("r0".to_owned(), false), ("r1".to_owned(), true), ("r2".to_owned(), false)]);
    }

    #[tokio::test]
    async fn abort_with_parent_needs_tracking_and_the_default_client() {
        let tracker = tracker();
        let other = client("http://127.0.0.1:9");
        let refused = tracker.start_child_run(Some(&other), plain(true), || async { Ok(run("r1")) }).await.unwrap_err();
        assert!(refused.to_string().contains("cannot be combined with `token`"), "{refused}");

        let off = TrackingOptions { track_child_runs: false, ..TRACKING };
        let untracked = tracker_with(client("http://127.0.0.1:9"), off);
        let refused = untracked.start_child_run(None, plain(true), || async { Ok(run("r1")) }).await.unwrap_err();
        assert!(refused.to_string().contains("turned off with `track_child_runs: false`"), "{refused}");
        untracked.start_child_run(None, plain(false), || async { Ok(run("r1")) }).await.unwrap();
        assert!(untracked.run_clients().await.is_err());

        let unconfigured =
            ChildRunTracker::new(Services::new(Arc::new(crawlee::core::MemoryStorageBackend::new())), other);
        let refused = unconfigured.start_child_run(None, plain(true), || async { Ok(run("r1")) }).await.unwrap_err();
        assert!(refused.to_string().contains("starts in `Actor::init()`"), "{refused}");
        assert!(unconfigured.run_clients().await.unwrap().is_empty());
    }

    #[test]
    fn the_concurrency_limit_is_validated() {
        let tracker = tracker();
        let zero = TrackingOptions { max_concurrent_child_runs: Some(0), ..TRACKING };
        assert!(tracker.configure(zero).unwrap_err().contains("positive integer"));
        let untracked = TrackingOptions { track_child_runs: false, max_concurrent_child_runs: Some(1), ..TRACKING };
        assert!(tracker.configure(untracked).unwrap_err().contains("requires child run tracking"));
    }

    #[tokio::test]
    async fn once_the_parent_is_aborting_only_runs_without_abort_with_parent_start() {
        let tracker = tracker();
        tracker.abort_runs_with_parent().await;

        let starts = AtomicUsize::new(0);
        let start = || async {
            starts.fetch_add(1, Ordering::SeqCst);
            Ok(run("r1"))
        };
        let refused = tracker.start_child_run(None, plain(true), start).await.unwrap_err();
        assert!(refused.to_string().contains("because this run is being aborted or is exiting"), "{refused}");
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert_eq!(tracker.start_child_run(None, plain(false), start).await.unwrap().id, "r1");
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        tracker.reset_abort().await;
        tracker.start_child_run(None, plain(true), start).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_at_the_concurrency_limit_waits_for_a_slot() {
        let limited = TrackingOptions { max_concurrent_child_runs: Some(1), ..TRACKING };
        let tracker = tracker_with(client("http://127.0.0.1:9"), limited);
        tracker.start_child_run(None, plain(false), || async { Ok(run("r1")) }).await.unwrap();

        let second = tracker.start_child_run(None, plain(false), || async { Ok(run("r2")) });
        let finish_first = async {
            tokio::time::sleep(Duration::from_secs(30)).await;
            let mut finished = run("r1");
            finished.status = Some("SUCCEEDED".to_owned());
            tracker.update(&finished).await.unwrap();
            tokio::time::Instant::now()
        };
        let started = tokio::time::Instant::now();
        let (second, finished_at) = tokio::join!(second, finish_first);
        assert_eq!(second.unwrap().id, "r2");
        assert!(tokio::time::Instant::now() >= finished_at, "waited for the first run: {:?}", started.elapsed());

        // Once the run is aborting, a start at the limit fails instead of waiting.
        tracker.abort_runs_with_parent().await;
        let refused = tracker.start_child_run(None, plain(false), || async { Ok(run("r3")) }).await.unwrap_err();
        assert!(refused.to_string().contains("because this run is being aborted or is exiting"), "{refused}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_metamorph_waits_for_the_starts_in_flight() {
        let tracker = tracker();
        let start = tracker.start_child_run(None, plain(false), || async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(run("r1"))
        });
        let wait = async {
            let _ = tracker.starts_in_flight.subscribe().wait_for(|starts| !starts.is_empty()).await;
            tracker.wait_for_starts_in_flight().await;
            tracker.registry.lock().runs.len()
        };
        let (_, recorded) = tokio::join!(start, wait);
        assert_eq!(recorded, 1);
    }

    /// Real time: the API of the run to abort never answers, and the abort gives up after
    /// `ABORT_WITH_PARENT_TIMEOUT` so that `Actor::exit` keeps time for the rest of its work.
    #[tokio::test]
    async fn aborting_the_child_runs_with_the_parent_gives_up_after_its_timeout() {
        let tracker = tracker_with(client_of_a_silent_api().await, TRACKING);
        tracker.start_child_run(None, plain(true), || async { Ok(run("r1")) }).await.unwrap();

        let started = std::time::Instant::now();
        tracker.abort_runs_with_parent().await;
        let took = started.elapsed();
        assert!(
            took >= ABORT_WITH_PARENT_TIMEOUT && took < ABORT_WITH_PARENT_TIMEOUT + Duration::from_secs(3),
            "{took:?}"
        );
    }

    /// Real time: a start still in flight when the abort gives up is recorded when it ends, and
    /// its run aborted then, as JS leaves the abort going on.
    #[tokio::test]
    async fn a_start_in_flight_at_the_abort_timeout_is_still_aborted() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tracker = tracker_with(client(&format!("http://{}", listener.local_addr().unwrap())), TRACKING);
        let starting = tokio::spawn({
            let tracker = tracker.clone();
            async move {
                let slow = || async {
                    tokio::time::sleep(ABORT_WITH_PARENT_TIMEOUT + Duration::from_secs(1)).await;
                    Ok(run("r1"))
                };
                tracker.start_child_run(None, plain(true), slow).await
            }
        });
        let _ = tracker.starts_in_flight.subscribe().wait_for(|starts| !starts.is_empty()).await;
        tracker.abort_runs_with_parent().await;
        assert!(tracker.registry.lock().runs.is_empty(), "not recorded yet");
        starting.await.unwrap().unwrap();
        let abort = tokio::time::timeout(Duration::from_secs(5), listener.accept()).await;
        assert!(abort.is_ok(), "the run is aborted once it is recorded");
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_refused_for_capacity_is_retried_after_the_cooldown() {
        let queue = CapacityQueue::default();
        let calls = AtomicUsize::new(0);
        let started = tokio::time::Instant::now();
        let result = queue
            .start(|| async {
                match calls.fetch_add(1, Ordering::SeqCst) {
                    0 => Err(refusal("actor-memory-limit-exceeded")),
                    1 => Err(refusal("concurrent-runs-limit-exceeded")),
                    _ => Ok(run("child-1")),
                }
            })
            .await;
        assert_eq!(result.unwrap().id, "child-1");
        assert_eq!(calls.load(Ordering::SeqCst), 3);
        assert!(started.elapsed() >= 2 * CAPACITY_COOLDOWN, "{:?}", started.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn starts_go_one_at_a_time_and_other_errors_are_not_retried() {
        let queue = CapacityQueue::default();
        let (in_flight, peak) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let start = || async {
            peak.fetch_max(in_flight.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_millis(100)).await;
            in_flight.fetch_sub(1, Ordering::SeqCst);
            Ok(run("child"))
        };
        let (a, b) = tokio::join!(queue.start(start), queue.start(start));
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(peak.load(Ordering::SeqCst), 1);

        let calls = AtomicUsize::new(0);
        let failed = queue
            .start(|| async {
                calls.fetch_add(1, Ordering::SeqCst);
                Err(refusal("actor-not-found"))
            })
            .await;
        assert!(failed.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn no_start_goes_out_once_the_run_shuts_down() {
        let queue = CapacityQueue::default();
        let calls = AtomicUsize::new(0);
        let waiting = queue.start(|| async {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(refusal("actor-memory-limit-exceeded"))
        });
        let close = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            queue.close();
        };
        let (result, ()) = tokio::join!(waiting, close);
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    mod run_name {
        use std::collections::HashMap;
        use std::sync::Arc;

        use serde_json::json;

        use super::*;

        const RUN_NAME: &str = "scrape-eu";
        const KEY: &str = "name:scrape-eu";

        /// A fake API of runs. A run is `READY` unless `statuses` says otherwise, and the next
        /// `misses` GETs answer 404.
        #[derive(Clone, Default)]
        struct Runs {
            statuses: Arc<parking_lot::Mutex<HashMap<String, String>>>,
            misses: Arc<AtomicUsize>,
            gets: Arc<AtomicUsize>,
        }

        impl Runs {
            async fn serve(&self) -> ApifyClient {
                use axum::response::IntoResponse;
                let runs = self.clone();
                let get = move |axum::extract::Path(id): axum::extract::Path<String>| {
                    let runs = runs.clone();
                    async move {
                        runs.gets.fetch_add(1, Ordering::SeqCst);
                        let missed = runs.misses.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
                        if missed.is_ok() {
                            let body = json!({ "error": { "type": "record-not-found", "message": "Not found" } });
                            return (axum::http::StatusCode::NOT_FOUND, axum::Json(body)).into_response();
                        }
                        let status = runs.statuses.lock().get(&id).cloned().unwrap_or_else(|| "READY".to_owned());
                        axum::Json(json!({ "data": { "id": id, "actId": "a", "status": status } })).into_response()
                    }
                };
                let app = axum::Router::new().route("/v2/actor-runs/{id}", axum::routing::get(get));
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}", listener.local_addr().unwrap());
                tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                client(&url)
            }

            fn set_status(&self, id: &str, status: &str) {
                self.statuses.lock().insert(id.to_owned(), status.to_owned());
            }
        }

        /// Starts that return the runs of `ids` in order, and count the calls.
        struct Starts {
            ids: Vec<&'static str>,
            calls: AtomicUsize,
        }

        impl Starts {
            fn new(ids: &[&'static str]) -> Self {
                Starts { ids: ids.to_vec(), calls: AtomicUsize::new(0) }
            }

            async fn start(&self) -> ApifyClientResult<ActorRun> {
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                Ok(run(self.ids[call.min(self.ids.len() - 1)]))
            }

            fn count(&self) -> usize {
                self.calls.load(Ordering::SeqCst)
            }
        }

        fn request(input: Value) -> ChildRunRequest<'static> {
            ChildRunRequest { kind: "actor", id: "some-act-id", input: Some(input), ..ChildRunRequest::default() }
        }

        fn named(abort_with_parent: Option<bool>) -> ChildRunOptions<'static> {
            ChildRunOptions { abort_with_parent, run_name: Some(RUN_NAME), request: request(json!({ "foo": "bar" })) }
        }

        fn named_with(request: ChildRunRequest<'static>) -> ChildRunOptions<'static> {
            ChildRunOptions { run_name: Some(RUN_NAME), request, ..ChildRunOptions::default() }
        }

        async fn tracked(runs: &Runs, options: TrackingOptions) -> Arc<ChildRunTracker> {
            tracker_with(runs.serve().await, options)
        }

        fn recorded(tracker: &ChildRunTracker) -> ChildRunRecord {
            tracker.registry.lock().runs[KEY].clone()
        }

        #[tokio::test]
        async fn calls_with_the_same_run_name_resolve_to_one_run_and_calls_without_one_start_new_runs() {
            let tracker = tracked(&Runs::default(), TRACKING).await;
            let starts = Starts::new(&["a", "b", "c"]);

            assert_eq!(tracker.start_child_run(None, plain(false), || starts.start()).await.unwrap().id, "a");
            assert_eq!(tracker.start_child_run(None, plain(false), || starts.start()).await.unwrap().id, "b");
            assert_eq!(tracker.start_child_run(None, named(None), || starts.start()).await.unwrap().id, "c");
            assert_eq!(tracker.start_child_run(None, named(None), || starts.start()).await.unwrap().id, "c");
            assert_eq!(starts.count(), 3);

            let stored = stored(&tracker).await;
            let record = &stored["runs"][KEY];
            let checksum = record["checksum"].as_str().unwrap();
            assert!(checksum.len() == 64 && checksum.bytes().all(|b| b.is_ascii_hexdigit()), "{checksum}");
            assert_eq!(
                *record,
                json!({ "runId": "c", "status": "READY", "abortWithParent": false, "checksum": checksum })
            );
        }

        #[test]
        fn the_checksum_is_the_sha256_digest_of_the_canonical_json_of_the_actor_input_and_run_options() {
            let input = json!({ "b": [1, "x"], "a": { "d": "1970-01-01T00:00:00.000Z", "c": null } });
            let checksum = checksum_request(&ChildRunRequest { build: Some("beta"), ..request(input) }, RUN_NAME);

            let canonical = r#"{"id":"some-act-id","input":{"a":{"c":null,"d":"1970-01-01T00:00:00.000Z"},"b":[1,"x"]},"options":{"build":"beta"},"type":"actor"}"#;
            let expected: String = Sha256::digest(canonical).iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(checksum, expected);
        }

        #[test]
        fn canonical_json_sorts_keys_by_utf16_and_writes_numbers_as_javascript() {
            let mut out = String::new();
            canonical_json(
                &json!({ "\u{e000}": 1, "\u{10000}": 2, "a": [1.0, -0.0, 0.5, 1e21, 1e-7, 0.000001, 123.456, -1.5e300] }),
                &mut out,
            );
            assert_eq!(out, "{\"a\":[1,0,0.5,1e+21,1e-7,0.000001,123.456,-1.5e+300],\"\u{10000}\":2,\"\u{e000}\":1}");
        }

        #[test]
        fn what_the_checksum_leaves_out() {
            let checksum = |request: ChildRunRequest<'static>| checksum_request(&request, RUN_NAME);
            let base = request(json!({ "q": 1 }));

            // An empty list of webhooks and the `null` fields of a webhook.
            let webhook = json!({ "eventTypes": ["ACTOR.RUN.SUCCEEDED"], "requestUrl": "https://example.com" });
            let with_null = json!({ "eventTypes": ["ACTOR.RUN.SUCCEEDED"], "requestUrl": "https://example.com", "payloadTemplate": null });
            let webhooks: &'static [Value] = Vec::leak(vec![webhook]);
            let with_nulls: &'static [Value] = Vec::leak(vec![with_null]);
            assert_eq!(checksum(ChildRunRequest { webhooks: Some(&[]), ..base.clone() }), checksum(base.clone()));
            assert_eq!(
                checksum(ChildRunRequest { webhooks: Some(webhooks), ..base.clone() }),
                checksum(ChildRunRequest { webhooks: Some(with_nulls), ..base.clone() })
            );

            // A `null` input, like no input.
            assert_eq!(checksum(request(Value::Null)), checksum(ChildRunRequest { input: None, ..base.clone() }));

            // An input under a content type that is not JSON; a JSON one with parameters counts.
            let text = |input: &str| ChildRunRequest { content_type: Some("text/plain"), ..request(json!(input)) };
            assert_eq!(checksum(text("a")), checksum(text("b")));
            let json_type = |q: i64| ChildRunRequest {
                content_type: Some("application/json; charset=utf-8"),
                ..request(json!({ "q": q }))
            };
            assert_eq!(checksum(json_type(1)), checksum(base.clone()));
            assert_ne!(checksum(json_type(2)), checksum(base));
        }

        #[tokio::test]
        async fn a_call_resolves_to_the_run_recorded_by_an_earlier_process_in_its_current_status() {
            let runs = Runs::default();
            let first = tracked(&runs, TRACKING).await;
            let starts = Starts::new(&["c"]);
            first.start_child_run(None, named(None), || starts.start()).await.unwrap();

            let later = ChildRunTracker::new(first.services.clone(), runs.serve().await);
            later.configure(TRACKING).unwrap();
            runs.set_status("c", "SUCCEEDED");
            let run = later.start_child_run(None, named(None), || starts.start()).await.unwrap();
            assert_eq!((run.id.as_str(), status(&run)), ("c", "SUCCEEDED"));
            assert_eq!(starts.count(), 1);
            assert_eq!(stored(&later).await["runs"][KEY]["status"], "SUCCEEDED");
        }

        #[tokio::test]
        async fn a_call_with_the_run_name_of_a_different_request_fails_and_nothing_starts() {
            let tracker = tracked(&Runs::default(), TRACKING).await;
            let starts = Starts::new(&["c"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();

            let original = named(None).request;
            let webhook: &'static [Value] = Vec::leak(vec![json!({ "eventTypes": ["ACTOR.RUN.SUCCEEDED"] })]);
            let different = [
                ChildRunRequest { id: "other-act-id", ..original.clone() },
                ChildRunRequest { kind: "task", ..original.clone() },
                ChildRunRequest { input: Some(json!({ "foo": "baz" })), ..original.clone() },
                ChildRunRequest { build: Some("beta"), ..original.clone() },
                ChildRunRequest { force_permission_level: Some("FULL_PERMISSIONS"), ..original.clone() },
                ChildRunRequest { webhooks: Some(webhook), ..original.clone() },
            ];
            for request in different {
                let failed = tracker.start_child_run(None, named_with(request), || starts.start()).await.unwrap_err();
                assert!(failed.to_string().contains("The run name \"scrape-eu\" was already used"), "{failed}");
            }
            assert_eq!(starts.count(), 1);
        }

        /// Real time: the retries take 3 seconds.
        #[tokio::test]
        async fn a_recorded_run_that_is_not_found_for_about_3_seconds_is_replaced_by_a_new_one() {
            let runs = Runs::default();
            let tracker = tracked(&runs, TRACKING).await;
            let starts = Starts::new(&["c", "new"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();

            runs.misses.store(usize::MAX, Ordering::SeqCst);
            let started = std::time::Instant::now();
            let run = tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();
            assert_eq!(run.id, "new");
            assert!(
                started.elapsed() >= NOT_FOUND_RETRY_INTERVAL * NOT_FOUND_RETRIES as u32,
                "{:?}",
                started.elapsed()
            );
            assert_eq!(runs.gets.load(Ordering::SeqCst), NOT_FOUND_RETRIES + 1);
            assert_eq!(recorded(&tracker).run_id, "new");
            assert!(recorded(&tracker).checksum.is_some());
        }

        #[tokio::test]
        async fn a_recorded_run_that_is_found_again_within_the_retries_is_resolved() {
            let runs = Runs::default();
            let tracker = tracked(&runs, TRACKING).await;
            let starts = Starts::new(&["c", "new"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();

            runs.misses.store(2, Ordering::SeqCst);
            assert_eq!(tracker.start_child_run(None, named(None), || starts.start()).await.unwrap().id, "c");
            assert_eq!(starts.count(), 1);
        }

        #[tokio::test]
        async fn concurrent_calls_with_the_same_run_name_start_one_run_and_drop_the_lock() {
            let tracker = tracked(&Runs::default(), TRACKING).await;
            let starts = Starts::new(&["c", "new"]);
            let slow = || async {
                tokio::time::sleep(Duration::from_millis(100)).await;
                starts.start().await
            };
            let (a, b) = tokio::join!(
                tracker.start_child_run(None, named(None), slow),
                tracker.start_child_run(None, named(None), slow)
            );
            assert_eq!((a.unwrap().id, b.unwrap().id), ("c".to_owned(), "c".to_owned()));
            assert_eq!(starts.count(), 1);
            assert!(tracker.name_locks.lock().is_empty());
        }

        #[tokio::test]
        async fn once_the_parent_is_aborting_a_call_that_marks_an_active_recorded_run_fails() {
            let runs = Runs::default();
            let tracker = tracked(&runs, TRACKING).await;
            let starts = Starts::new(&["c"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();
            tracker.abort_runs_with_parent().await;

            let refused = tracker.start_child_run(None, named(Some(true)), || starts.start()).await.unwrap_err();
            assert!(refused.to_string().contains("being aborted"), "{refused}");
            assert!(!recorded(&tracker).abort_with_parent);
            assert_eq!(tracker.start_child_run(None, named(None), || starts.start()).await.unwrap().id, "c");
            runs.set_status("c", "SUCCEEDED");
            let run = tracker.start_child_run(None, named(Some(true)), || starts.start()).await.unwrap();
            assert_eq!(status(&run), "SUCCEEDED");
            assert_eq!(starts.count(), 1);
        }

        #[tokio::test]
        async fn abort_with_parent_replaces_the_recorded_value_and_none_keeps_it() {
            let tracker = tracked(&Runs::default(), TRACKING).await;
            let starts = Starts::new(&["c"]);
            let mut recorded_values = Vec::new();
            for abort_with_parent in [None, Some(true), None, Some(false)] {
                tracker.start_child_run(None, named(abort_with_parent), || starts.start()).await.unwrap();
                recorded_values.push(recorded(&tracker).abort_with_parent);
            }
            assert_eq!(recorded_values, [false, true, true, false]);
        }

        #[tokio::test]
        async fn a_call_that_resolves_to_a_recorded_run_does_not_wait_for_a_concurrency_slot() {
            let limited = TrackingOptions { max_concurrent_child_runs: Some(1), ..TRACKING };
            let tracker = tracked(&Runs::default(), limited).await;
            let starts = Starts::new(&["c", "new"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();

            let again = tracker.start_child_run(None, named(None), || starts.start());
            assert_eq!(tokio::time::timeout(Duration::from_secs(5), again).await.unwrap().unwrap().id, "c");
            assert_eq!(starts.count(), 1);
        }

        #[tokio::test]
        async fn child_runs_lists_the_run_name_and_the_client_of_the_last_call_that_returned_the_run() {
            let runs = Runs::default();
            let tracker = tracked(&runs, TRACKING).await;
            let starts = Starts::new(&["named", "unnamed"]);
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();
            tracker.start_child_run(None, plain(false), || starts.start()).await.unwrap();

            let listed: Vec<(String, Option<String>)> =
                tracker.run_clients().await.unwrap().into_iter().map(|c| (c.run_id, c.run_name)).collect();
            assert_eq!(listed, [("named".to_owned(), Some(RUN_NAME.to_owned())), ("unnamed".to_owned(), None)]);

            let other = runs.serve().await;
            tracker.start_child_run(Some(&other), named(None), || starts.start()).await.unwrap();
            assert!(tracker.clients.lock().contains_key(KEY));
            tracker.start_child_run(None, named(None), || starts.start()).await.unwrap();
            assert!(!tracker.clients.lock().contains_key(KEY));
        }

        #[tokio::test]
        async fn invalid_run_names_fail_and_nothing_starts() {
            let tracker = tracked(&Runs::default(), TRACKING).await;
            let starts = Starts::new(&["c"]);
            let too_long = "a".repeat(64);
            for invalid_name in ["", "scrape.eu", "scrape eu", "scrape/eu", "scrape:eu", "scrape-éu", &too_long] {
                let options = ChildRunOptions { run_name: Some(invalid_name), ..named(None) };
                let refused = tracker.start_child_run(None, options, || starts.start()).await.unwrap_err();
                assert!(refused.to_string().contains("`run_name` must have 1 to 63 letters"), "{refused}");
            }
            assert_eq!(starts.count(), 0);
            let longest = "a".repeat(63);
            let options = ChildRunOptions { run_name: Some(&longest), ..named(None) };
            tracker.start_child_run(None, options, || starts.start()).await.unwrap();
        }

        #[tokio::test]
        async fn a_run_name_needs_tracking() {
            let starts = Starts::new(&["c"]);
            let untracked =
                tracker_with(client("http://127.0.0.1:9"), TrackingOptions { track_child_runs: false, ..TRACKING });
            let refused = untracked.start_child_run(None, named(None), || starts.start()).await.unwrap_err();
            assert!(
                refused.to_string().contains("`run_name` requires child run tracking, which is turned off"),
                "{refused}"
            );

            let unconfigured = ChildRunTracker::new(
                Services::new(Arc::new(crawlee::core::MemoryStorageBackend::new())),
                client("http://127.0.0.1:9"),
            );
            let refused = unconfigured.start_child_run(None, named(None), || starts.start()).await.unwrap_err();
            assert!(refused.to_string().contains("starts in `Actor::init()`"), "{refused}");
            assert_eq!(starts.count(), 0);
        }
    }
}
