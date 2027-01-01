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
use apify_client::{ApifyClient, ApifyClientError, ApifyClientResult, WaitForResources};
use crawlee::{Services, StorageIdentifier};
use indexmap::IndexMap;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::time::Instant;

/// The key of the child run registry in the default key-value store.
pub const CHILD_RUNS_KVS_KEY: &str = "APIFY_ACTOR_CHILD_RUNS";
const RUN_KEY_PREFIX: &str = "run:";
const NAME_KEY_PREFIX: &str = "name:";
const IMPLICIT_KEY_PREFIX: &str = "implicit:";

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
    /// Of the configuration.
    pub auto_memoize_child_runs: bool,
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
        if self.auto_memoize_child_runs && !self.track_child_runs {
            return Err("`auto_memoize_child_runs` requires child run tracking, which is turned off with \
                        `track_child_runs: false`."
                .to_owned());
        }
        Ok(())
    }
}

/// The input of a run, as a request sends it.
#[derive(Clone, Debug)]
pub(crate) enum RunInput {
    /// A value serialized as JSON.
    Json(bytes::Bytes),
    /// Bytes sent as they are.
    Raw(bytes::Bytes),
}

impl RunInput {
    /// `input` as JSON; one that serializes to `null` is no input, as in JS.
    pub(crate) fn json<T: Serialize>(input: Option<&T>) -> ApifyClientResult<Option<RunInput>> {
        let body = input.map(serde_json::to_vec).transpose()?;
        Ok(body.filter(|body| body != b"null").map(|body| RunInput::Json(body.into())))
    }

    pub(crate) fn raw(input: &[u8]) -> RunInput {
        RunInput::Raw(bytes::Bytes::copy_from_slice(input))
    }

    pub(crate) fn body(&self) -> &[u8] {
        match self {
            RunInput::Json(body) | RunInput::Raw(body) => body,
        }
    }

    /// The input of a task, whose client serializes it.
    pub(crate) fn to_raw_json(&self) -> ApifyClientResult<Box<serde_json::value::RawValue>> {
        Ok(serde_json::from_slice(self.body())?)
    }

    /// The content type to send `input` with: the one given, or JSON for a JSON input. Otherwise it
    /// is empty, which [`ReqwestBackend`](crate::client::ReqwestBackend) sends as none, as JS does
    /// (the API client would name one).
    pub(crate) fn content_type(input: Option<&RunInput>, given: Option<String>) -> String {
        match (given, input) {
            (Some(given), _) => given,
            (None, Some(RunInput::Json(_))) => "application/json".to_owned(),
            (None, _) => String::new(),
        }
    }

    /// The JSON document that the input holds, or why it is not sent as JSON (`toJsonInput` in JS).
    fn to_json(&self, content_type: Option<&str>) -> Result<Value, String> {
        if let Some(other_type) = content_type.filter(|name| !name.to_lowercase().contains("application/json")) {
            return Err(format!("the content type of the input is \"{other_type}\""));
        }
        if matches!(self, RunInput::Raw(_)) && content_type.is_none() {
            return Err("the input is binary data without a content type".to_owned());
        }
        serde_json::from_slice(self.body()).map_err(|err| format!("the input is not valid JSON ({err})"))
    }
}

/// What a child run is started with, for the checksum of a run name: the Actor or task, the input
/// as it is sent, and the run options that the checksum covers.
pub(crate) struct ChildRunRequest<'a> {
    /// `actor` or `task`.
    pub kind: &'static str,
    pub id: &'a str,
    pub input: Option<RunInput>,
    pub content_type: Option<&'a str>,
    pub build: Option<&'a str>,
    pub force_permission_level: Option<&'a str>,
    pub webhooks: Option<&'a [Value]>,
}

/// Whether `run_name` has 1 to 63 letters, digits, `_` or `-`.
fn is_valid_run_name(run_name: &str) -> bool {
    (1..=63).contains(&run_name.len())
        && run_name.bytes().all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
}

/// Serializes a JSON value as canonical JSON (RFC 8785), whose keys are sorted by their UTF-16 code
/// units, and whose numbers are written as JS writes them.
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
        Value::Number(number) => match number.as_f64() {
            Some(float) if number.is_f64() => out.push_str(&crate::js::number::js_number_to_string(float)),
            _ => out.push_str(&number.to_string()),
        },
        other => out.push_str(&other.to_string()),
    }
}

/// The object without its `null` members.
fn without_null_fields(value: &Value) -> Value {
    match value {
        Value::Object(members) => Value::Object(
            members.iter().filter(|(_, value)| !value.is_null()).map(|(k, v)| (k.clone(), v.clone())).collect(),
        ),
        other => other.clone(),
    }
}

/// Hashes the Actor or task, the input, and the `build`, `force_permission_level` and `webhooks`
/// options, as the API client sends them (`checksumRequest` in JS). An input that is not sent as
/// JSON is left out, or is an error without a `run_name`: an implicit one would map calls with
/// different inputs to one run.
fn checksum_request(request: &ChildRunRequest<'_>, run_name: Option<&str>) -> ApifyClientResult<String> {
    use sha2::Digest;

    let mut checked = Map::new();
    checked.insert("id".to_owned(), Value::from(request.id));
    checked.insert("type".to_owned(), Value::from(request.kind));
    if let Some(input) = &request.input {
        match (input.to_json(request.content_type), run_name) {
            (Ok(Value::Null), _) => {}
            (Ok(input), _) => {
                checked.insert("input".to_owned(), input);
            }
            (Err(reason), Some(run_name)) => tracing::warn!(
                "The input of child run \"{run_name}\" is not JSON ({reason}), so it could not be checked against \
                 the recorded run."
            ),
            (Err(reason), None) => {
                return Err(invalid(format!(
                    "An implicit run name needs a JSON input, but {reason}. Pass a `run_name`, or turn \
                     `auto_memoize_child_runs` off."
                )));
            }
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
        checked.insert("options".to_owned(), Value::Object(options));
    }
    let mut canonical = String::new();
    canonical_json(&Value::Object(checked), &mut canonical);
    Ok(sha2::Sha256::digest(canonical.as_bytes()).iter().map(|byte| format!("{byte:02x}")).collect())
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
    auto_memoize: AtomicBool,

    registry: Mutex<Registry>,
    /// Whether the registry was loaded; held while it is loaded, so that it is loaded once.
    loaded: tokio::sync::Mutex<bool>,
    /// Bumped on each change of the registry.
    version: AtomicU64,
    /// The version last written; held while writing, so that the writes go in order and the
    /// changes made during one are written together by the next.
    written: tokio::sync::Mutex<u64>,
    /// The client each run was started with in this process, if it is not the default one.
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
    /// Makes the calls with the same run name wait for each other. A lock is dropped once no call
    /// holds it or waits for it.
    name_locks: Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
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

/// The lock of a run name, dropped from the tracker once no call holds it or waits for it.
struct NameLock<'a> {
    locks: &'a Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    key: String,
    lock: Arc<tokio::sync::Mutex<()>>,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

impl Drop for NameLock<'_> {
    fn drop(&mut self) {
        let mut locks = self.locks.lock();
        // The map, this guard and the guard's own handle: no other call holds or waits for it.
        if Arc::strong_count(&self.lock) <= 3 {
            locks.remove(&self.key);
        }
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

impl ChildRunTracker {
    pub(crate) fn new(services: Services, default_client: ApifyClient) -> Self {
        ChildRunTracker {
            services,
            default_client,
            enabled: Mutex::new(None),
            warn_on_excessive_runs: AtomicBool::new(true),
            warned_excessive_runs: AtomicBool::new(false),
            max_concurrent_runs: Mutex::new(None),
            auto_memoize: AtomicBool::new(false),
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
        self.auto_memoize.store(options.auto_memoize_child_runs, Ordering::Release);
        Ok(())
    }

    /// Whether the starts without a run name get an implicit one.
    pub(crate) fn names_runs(&self) -> bool {
        self.auto_memoize.load(Ordering::Acquire)
    }

    /// Starts a child run with `start`, and records it before returning it. Waits for a slot
    /// first, if the concurrency limit is set. With `run_name`, returns the run recorded under the
    /// name instead, if there is one. With `auto_memoize_child_runs`, a call without `run_name` uses
    /// the checksum of its request as an implicit one. `client` is the client `start` uses, `None` for the default
    /// one. `abort_with_parent` left out is `false` for a new run, and keeps the recorded value of a
    /// returned one.
    pub(crate) async fn start_child_run<F, Fut>(
        &self,
        client: Option<&ApifyClient>,
        abort_with_parent: Option<bool>,
        run_name: Option<&str>,
        request: &ChildRunRequest<'_>,
        start: F,
    ) -> ApifyClientResult<ActorRun>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = ApifyClientResult<ActorRun>>,
    {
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
        if run_name.is_none() && !self.names_runs() {
            return self.start_and_record(client, abort_with_parent.unwrap_or(false), start, None).await;
        }

        let checksum = checksum_request(request, run_name)?;
        let (prefix, run_name) = match run_name {
            Some(run_name) => (NAME_KEY_PREFIX, run_name.to_owned()),
            // In the format of an explicit one, which allows 63 characters.
            None => (IMPLICIT_KEY_PREFIX, checksum[..63].to_owned()),
        };
        let key = format!("{prefix}{run_name}");
        let _name_lock = self.lock_name(&key).await;
        let Some(recorded) = self.registry.lock().runs.get(&key).cloned() else {
            let named = Some((key, checksum));
            return self.start_and_record(client, abort_with_parent.unwrap_or(false), start, named).await;
        };
        if recorded.checksum.as_deref() != Some(checksum.as_str()) {
            return Err(invalid(format!(
                "The run name \"{run_name}\" was already used for a different Actor, task, input or run options. Use \
                 a unique `run_name` for each child run."
            )));
        }
        let Some(run) = Self::get_recorded_run(client.unwrap_or(&self.default_client), &recorded.run_id).await? else {
            tracing::warn!(run_id = %recorded.run_id, "Child run \"{run_name}\" was not found, starting a new one");
            let named = Some((key, checksum));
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
        let abort_with_parent = abort_with_parent.unwrap_or(recorded.abort_with_parent);
        self.record(&key, ChildRunRecord { status: status(&run).to_owned(), abort_with_parent, ..recorded }).await;
        Ok(run)
    }

    /// Starts a child run with `start` once the concurrency limit admits it, and records it under
    /// the key of `named`, with its checksum, or under its run id.
    async fn start_and_record<F, Fut>(
        &self,
        client: Option<&ApifyClient>,
        abort_with_parent: bool,
        start: F,
        named: Option<(String, String)>,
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
            Some((key, checksum)) => (key, Some(checksum)),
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

    /// Fetches a run recorded under a run name, trying again [`NOT_FOUND_RETRIES`] times at most
    /// while it is not found.
    async fn get_recorded_run(client: &ApifyClient, run_id: &str) -> ApifyClientResult<Option<ActorRun>> {
        let mut run = client.run(run_id).get().await?;
        for _ in 0..NOT_FOUND_RETRIES {
            if run.is_some() {
                break;
            }
            tokio::time::sleep(NOT_FOUND_RETRY_INTERVAL).await;
            run = client.run(run_id).get().await?;
        }
        Ok(run)
    }

    /// Remembers the client a run was started or returned with, `None` for the default one.
    fn set_client(&self, key: &str, client: Option<&ApifyClient>) {
        let mut clients = self.clients.lock();
        match client {
            Some(client) => clients.insert(key.to_owned(), client.clone()),
            None => clients.remove(key),
        };
    }

    /// Holds the lock of the run name under `key` until the returned guard is dropped.
    async fn lock_name(&self, key: &str) -> NameLock<'_> {
        let lock = self.name_locks.lock().entry(key.to_owned()).or_default().clone();
        let guard = lock.clone().lock_owned().await;
        NameLock { locks: &self.name_locks, key: key.to_owned(), lock, _guard: guard }
    }

    /// Records the latest observed status of a child run.
    pub(crate) async fn update(&self, run: &ActorRun) -> ApifyClientResult<()> {
        if self.enabled() != Some(true) {
            return Ok(());
        }
        self.load().await?;
        let recorded = {
            let registry = self.registry.lock();
            registry
                .runs
                .iter()
                .find(|(_, record)| record.run_id == run.id)
                .map(|(key, record)| (key.clone(), record.clone()))
        };
        if let Some((key, recorded)) = recorded {
            self.record(&key, ChildRunRecord { status: status(run).to_owned(), ..recorded }).await;
        }
        Ok(())
    }

    /// A client for every recorded run, in recording order: the client the run was started with
    /// in this process, or the default one (e.g. for a run recorded before a migration).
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
        // A `null` record holds no runs, as in JS.
        let stored = stored.filter(|stored| !stored.is_null());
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

/// Starts a run with `start`, tried again every 10 s, as `wait` says, while the account lacks the
/// resources for it (`startWaitingForResources` of the JS client). The API client does the same, but
/// without logging it.
pub(crate) async fn start_waiting_for_resources<F, Fut>(
    wait: Option<WaitForResources>,
    start: F,
) -> ApifyClientResult<ActorRun>
where
    F: Fn() -> Fut,
    Fut: Future<Output = ApifyClientResult<ActorRun>>,
{
    let wait = match wait {
        None => return start().await,
        Some(WaitForResources::Forever) => None,
        Some(WaitForResources::ForSecs(secs)) if secs.is_nan() => {
            return Err(invalid("`wait_for_resources` must be a number of seconds, not NaN"));
        }
        // One too long to represent never ends.
        Some(WaitForResources::ForSecs(secs)) => Duration::try_from_secs_f64(secs.max(0.0)).ok(),
    };
    let started = Instant::now();
    loop {
        let err = match start().await {
            Err(err) if is_capacity_error(&err) => err,
            result => return result,
        };
        let remaining = wait.map_or(CAPACITY_COOLDOWN, |wait| wait.saturating_sub(started.elapsed()));
        if remaining.is_zero() {
            return Err(err);
        }
        let delay = remaining.min(CAPACITY_COOLDOWN);
        tracing::info!(
            "Not enough resources to start the run, retrying in {}s: {err}",
            three_digits(delay.as_secs_f64())
        );
        tokio::time::sleep(delay).await;
    }
}

/// A positive number rounded to three significant digits (`Number(x.toPrecision(3))` in JS).
fn three_digits(number: f64) -> f64 {
    format!("{number:.2e}").parse().unwrap_or(number)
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

    const REQUEST: ChildRunRequest<'static> = ChildRunRequest {
        kind: "actor",
        id: "user/a",
        input: None,
        content_type: None,
        build: None,
        force_permission_level: None,
        webhooks: None,
    };

    fn json_input(input: &Value) -> Option<RunInput> {
        RunInput::json(Some(input)).unwrap()
    }

    const TRACKING: TrackingOptions = TrackingOptions {
        track_child_runs: true,
        disable_excessive_child_run_warning: false,
        max_concurrent_child_runs: None,
        auto_memoize_child_runs: false,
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

        tracker.start_child_run(None, Some(true), None, &REQUEST, || async { Ok(run("r1")) }).await.unwrap();
        let other = client("http://127.0.0.1:9");
        tracker.start_child_run(Some(&other), Some(false), None, &REQUEST, || async { Ok(run("r2")) }).await.unwrap();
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
        let refused = tracker
            .start_child_run(Some(&other), Some(true), None, &REQUEST, || async { Ok(run("r1")) })
            .await
            .unwrap_err();
        assert!(refused.to_string().contains("cannot be combined with `token`"), "{refused}");

        let off = TrackingOptions { track_child_runs: false, ..TRACKING };
        let untracked = tracker_with(client("http://127.0.0.1:9"), off);
        let refused =
            untracked.start_child_run(None, Some(true), None, &REQUEST, || async { Ok(run("r1")) }).await.unwrap_err();
        assert!(refused.to_string().contains("turned off with `track_child_runs: false`"), "{refused}");
        untracked.start_child_run(None, Some(false), None, &REQUEST, || async { Ok(run("r1")) }).await.unwrap();
        assert!(untracked.run_clients().await.is_err());

        let unconfigured =
            ChildRunTracker::new(Services::new(Arc::new(crawlee::core::MemoryStorageBackend::new())), other);
        let refused = unconfigured
            .start_child_run(None, Some(true), None, &REQUEST, || async { Ok(run("r1")) })
            .await
            .unwrap_err();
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
        let untracked = TrackingOptions { track_child_runs: false, auto_memoize_child_runs: true, ..TRACKING };
        assert!(tracker.configure(untracked).unwrap_err().contains("`auto_memoize_child_runs` requires child run"));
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
        let refused = tracker.start_child_run(None, Some(true), None, &REQUEST, start).await.unwrap_err();
        assert!(refused.to_string().contains("because this run is being aborted or is exiting"), "{refused}");
        assert_eq!(starts.load(Ordering::SeqCst), 0);
        assert_eq!(tracker.start_child_run(None, Some(false), None, &REQUEST, start).await.unwrap().id, "r1");
        assert_eq!(starts.load(Ordering::SeqCst), 1);

        tracker.reset_abort().await;
        tracker.start_child_run(None, Some(true), None, &REQUEST, start).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_start_at_the_concurrency_limit_waits_for_a_slot() {
        let limited = TrackingOptions { max_concurrent_child_runs: Some(1), ..TRACKING };
        let tracker = tracker_with(client("http://127.0.0.1:9"), limited);
        tracker.start_child_run(None, Some(false), None, &REQUEST, || async { Ok(run("r1")) }).await.unwrap();

        let second = tracker.start_child_run(None, Some(false), None, &REQUEST, || async { Ok(run("r2")) });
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
        let refused =
            tracker.start_child_run(None, Some(false), None, &REQUEST, || async { Ok(run("r3")) }).await.unwrap_err();
        assert!(refused.to_string().contains("because this run is being aborted or is exiting"), "{refused}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_metamorph_waits_for_the_starts_in_flight() {
        let tracker = tracker();
        let start = tracker.start_child_run(None, Some(false), None, &REQUEST, || async {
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
        tracker.start_child_run(None, Some(true), None, &REQUEST, || async { Ok(run("r1")) }).await.unwrap();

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
                tracker.start_child_run(None, Some(true), None, &REQUEST, slow).await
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
    async fn a_start_waits_for_resources_as_long_as_it_is_told() {
        let calls = AtomicUsize::new(0);
        let start = || async {
            match calls.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => Err(refusal("concurrent-runs-limit-exceeded")),
                2 => Ok(run("child")),
                _ => Err(refusal("actor-memory-limit-exceeded")),
            }
        };
        let started = Instant::now();
        let run = start_waiting_for_resources(Some(WaitForResources::Forever), start).await;
        assert_eq!((run.unwrap().id.as_str(), started.elapsed().as_secs()), ("child", 20));

        let started = Instant::now();
        assert!(start_waiting_for_resources(Some(WaitForResources::ForSecs(15.0)), start).await.is_err());
        assert_eq!((calls.load(Ordering::SeqCst), started.elapsed().as_secs()), (6, 15));
        for wait in [None, Some(WaitForResources::ForSecs(0.0)), Some(WaitForResources::ForSecs(-1.0))] {
            assert!(start_waiting_for_resources(wait, start).await.is_err());
        }
        assert_eq!(calls.load(Ordering::SeqCst), 9, "a single attempt each");
        assert_eq!([0.29956, 1.4949, 10.0].map(|secs| three_digits(secs).to_string()), ["0.3", "1.49", "10"]);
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

    /// The checksum is the one JS computes for the same request (keys sorted by UTF-16 code units,
    /// numbers as JS writes them, `null` webhook fields left out).
    #[test]
    fn the_checksum_of_a_run_name_is_the_one_of_js() {
        let input = serde_json::json!({
            "b": 1.0, "a": [1, "x\n\"", null, 1e21, 0.5], "é": true, "Z": {}, "\u{1F600}": 1, "\u{FF61}": 2
        });
        let webhooks = [serde_json::json!({
            "eventTypes": ["ACTOR.RUN.SUCCEEDED"], "requestUrl": "https://e.com", "description": null
        })];
        let request = ChildRunRequest {
            input: json_input(&input),
            build: Some("1.2"),
            webhooks: Some(&webhooks),
            content_type: Some("application/json; charset=utf-8"),
            ..REQUEST
        };
        assert_eq!(
            checksum_request(&request, Some("n")).unwrap(),
            "84e58c277a8f1559771410f8f011c3d74485d3b8945b97bc0cb9cf0d3d2450db"
        );
        let task = ChildRunRequest { kind: "task", input: json_input(&Value::Null), webhooks: Some(&[]), ..REQUEST };
        assert_eq!(
            checksum_request(&task, Some("n")).unwrap(),
            "3c34f2fcbb528d242ca21c586f70d94591b4e0cb05a16e95378cd3eec33d8ade"
        );
        let not_json = ChildRunRequest {
            kind: "task",
            input: json_input(&serde_json::json!("<a/>")),
            content_type: Some("text/xml"),
            ..REQUEST
        };
        assert_eq!(
            checksum_request(&not_json, Some("n")).unwrap(),
            checksum_request(&task, Some("n")).unwrap(),
            "an input that is not JSON is not checked"
        );
    }

    /// An input sent as it is is checked as the JSON it holds under a JSON content type, and is not
    /// JSON otherwise.
    #[test]
    fn a_raw_input_is_checked_under_a_json_content_type_only() {
        let request =
            |input: &[u8], content_type| ChildRunRequest { input: Some(RunInput::raw(input)), content_type, ..REQUEST };
        let json = ChildRunRequest { input: json_input(&serde_json::json!({ "a": 1 })), ..REQUEST };
        let raw = request(br#"{ "a": 1 }"#, Some("application/json"));
        assert_eq!(checksum_request(&raw, None).unwrap(), checksum_request(&json, None).unwrap());
        for (input, content_type, reason) in [
            (&b"{}"[..], None, "the input is binary data without a content type"),
            (b"{}", Some("text/plain"), "the content type of the input is \"text/plain\""),
            (b"{", Some("application/json"), "the input is not valid JSON ("),
        ] {
            let request = request(input, content_type);
            assert_eq!(
                checksum_request(&request, Some("n")).unwrap(),
                checksum_request(&REQUEST, Some("n")).unwrap(),
                "left out"
            );
            let error = checksum_request(&request, None).unwrap_err().to_string();
            assert!(error.contains(&format!("An implicit run name needs a JSON input, but {reason}")), "{error}");
        }
    }

    /// An API that knows the runs in `runs` (by id, with their status) and answers 404 for others.
    async fn client_of_runs(runs: Arc<Mutex<HashMap<String, String>>>) -> ApifyClient {
        use axum::extract::Path;
        use axum::http::StatusCode;
        let app = axum::Router::new().route(
            "/v2/actor-runs/{id}",
            axum::routing::get(move |Path(id): Path<String>| {
                let runs = runs.clone();
                async move {
                    match runs.lock().get(&id) {
                        Some(status) => (
                            StatusCode::OK,
                            axum::Json(serde_json::json!({ "data": { "id": id, "actId": "a", "status": status } })),
                        ),
                        None => (
                            StatusCode::NOT_FOUND,
                            axum::Json(serde_json::json!({ "error": { "type": "record-not-found", "message": "no" } })),
                        ),
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        ApifyClient::builder().base_url(url).token("t").max_retries(0).build()
    }

    #[tokio::test]
    async fn a_run_name_returns_the_recorded_run() {
        let runs = Arc::new(Mutex::new(HashMap::from([("r1".to_owned(), "SUCCEEDED".to_owned())])));
        let tracker = tracker_with(client_of_runs(runs.clone()).await, TRACKING);
        let started = AtomicUsize::new(0);
        let start = |id: &'static str| {
            let started = &started;
            move || async move {
                started.fetch_add(1, Ordering::SeqCst);
                Ok(run(id))
            }
        };

        let first = tracker.start_child_run(None, None, Some("step-1"), &REQUEST, start("r1")).await.unwrap();
        assert_eq!(first.id, "r1");
        // Recorded in any status, so a finished run is returned and nothing is started.
        let again = tracker.start_child_run(None, Some(true), Some("step-1"), &REQUEST, start("r2")).await.unwrap();
        assert_eq!((again.id.as_str(), again.status.as_deref()), ("r1", Some("SUCCEEDED")));
        assert_eq!(started.load(Ordering::SeqCst), 1);
        let record = &stored(&tracker).await["runs"]["name:step-1"];
        assert_eq!(record["runId"], "r1");
        assert_eq!(record["status"], "SUCCEEDED");
        assert_eq!(record["abortWithParent"], true, "the option replaces the recorded value");
        assert_eq!(record["checksum"].as_str().unwrap().len(), 64);
        tracker.start_child_run(None, None, Some("step-1"), &REQUEST, start("r2")).await.unwrap();
        assert_eq!(stored(&tracker).await["runs"]["name:step-1"]["abortWithParent"], true, "left out, it is kept");

        let clients = tracker.run_clients().await.unwrap();
        assert_eq!(clients[0].run_name.as_deref(), Some("step-1"));

        let other = ChildRunRequest { id: "user/b", ..REQUEST };
        let error = tracker.start_child_run(None, None, Some("step-1"), &other, start("r2")).await.unwrap_err();
        assert!(error.to_string().contains("was already used for a different Actor"), "{error}");
        let error = tracker.start_child_run(None, None, Some("step 1"), &REQUEST, start("r2")).await.unwrap_err();
        assert!(error.to_string().contains("1 to 63 letters"), "{error}");

        // `update` finds the record by run id, whatever its key.
        let mut finished = run("r1");
        finished.status = Some("ABORTED".to_owned());
        tracker.update(&finished).await.unwrap();
        assert_eq!(stored(&tracker).await["runs"]["name:step-1"]["status"], "ABORTED");
    }

    #[tokio::test]
    async fn a_recorded_run_that_is_not_found_is_replaced() {
        let runs = Arc::new(Mutex::new(HashMap::new()));
        let tracker = tracker_with(client_of_runs(runs.clone()).await, TRACKING);
        let store = tracker.services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
        let checksum = checksum_request(&REQUEST, Some("n")).unwrap();
        let earlier = serde_json::json!({
            "runs": { "name:n": { "runId": "gone", "status": "RUNNING", "abortWithParent": true, "checksum": checksum } }
        });
        store.set_value(CHILD_RUNS_KVS_KEY, &earlier).await.unwrap();

        let started = Instant::now();
        let run = tracker.start_child_run(None, None, Some("n"), &REQUEST, || async { Ok(run("new")) }).await.unwrap();
        assert_eq!(run.id, "new");
        assert!(started.elapsed() >= NOT_FOUND_RETRY_INTERVAL * NOT_FOUND_RETRIES as u32, "fetched again first");
        let record = &stored(&tracker).await["runs"]["name:n"];
        assert_eq!((record["runId"].as_str(), record["abortWithParent"].as_bool()), (Some("new"), Some(false)));
    }

    #[tokio::test]
    async fn identical_calls_without_a_run_name_are_memoized_when_turned_on() {
        let finished = ["a", "b", "c", "d"].map(|id| (id.to_owned(), "SUCCEEDED".to_owned()));
        let client = client_of_runs(Arc::new(Mutex::new(HashMap::from(finished)))).await;
        let memoizing = TrackingOptions { auto_memoize_child_runs: true, ..TRACKING };
        let tracker = tracker_with(client.clone(), memoizing);
        let ids = Mutex::new(vec!["d", "c", "b", "a"]);
        let start = || async {
            tokio::task::yield_now().await;
            Ok(run(ids.lock().pop().unwrap()))
        };
        let with_input = |input: Value| ChildRunRequest { id: "some-act-id", input: json_input(&input), ..REQUEST };
        let request = with_input(serde_json::json!({ "foo": "bar" }));

        let (first, second) = tokio::join!(
            tracker.start_child_run(None, None, None, &request, start),
            tracker.start_child_run(None, None, None, &request, start)
        );
        assert_eq!((first.unwrap().id.as_str(), second.unwrap().id.as_str()), ("a", "a"), "concurrent calls too");
        let named = tracker.start_child_run(None, None, Some("second"), &request, start).await.unwrap();
        assert_eq!(named.id, "b");
        let other = with_input(serde_json::json!({ "foo": "baz" }));
        assert_eq!(tracker.start_child_run(None, None, None, &other, start).await.unwrap().id, "c");

        // The checksum of `{"id":"some-act-id","input":{"foo":"bar"},"type":"actor"}`, as in JS.
        let checksum = checksum_request(&request, None).unwrap();
        assert_eq!(checksum, "881d62b5632df1c5fede966825f6d09b0ec656273df7777e18e2b36f86780f51");
        let record = &stored(&tracker).await["runs"][format!("implicit:{}", &checksum[..63])];
        assert_eq!((record["runId"].as_str(), record["checksum"].as_str()), (Some("a"), Some(checksum.as_str())));
        let names: Vec<_> = tracker.run_clients().await.unwrap().into_iter().map(|run| run.run_name).collect();
        assert_eq!(names, [None, Some("second".to_owned()), None], "implicit names are not reported");

        // A later process finds the run, too.
        let later = ChildRunTracker::new(tracker.services.clone(), client);
        later.configure(memoizing).unwrap();
        assert_eq!(later.start_child_run(None, None, None, &request, start).await.unwrap().id, "a");

        // An input that is not JSON cannot be told apart from others; no input at all can.
        let not_json = ChildRunRequest { content_type: Some("text/plain"), ..with_input(Value::from("foo")) };
        let error = tracker.start_child_run(None, None, None, &not_json, start).await.unwrap_err();
        assert!(
            error.to_string().contains(
                "An implicit run name needs a JSON input, but the content type of the input is \"text/plain\". Pass a \
                 `run_name`, or turn `auto_memoize_child_runs` off."
            ),
            "{error}"
        );
        let no_input = ChildRunRequest { content_type: Some("text/plain"), ..REQUEST };
        for _ in 0..2 {
            assert_eq!(tracker.start_child_run(None, None, None, &no_input, start).await.unwrap().id, "d");
        }
    }

    #[tokio::test]
    async fn a_run_name_needs_tracking() {
        let untracked =
            tracker_with(client("http://127.0.0.1:9"), TrackingOptions { track_child_runs: false, ..TRACKING });
        let error =
            untracked.start_child_run(None, None, Some("n"), &REQUEST, || async { Ok(run("r1")) }).await.unwrap_err();
        assert!(error.to_string().contains("turned off with `track_child_runs: false`"), "{error}");
    }
}
