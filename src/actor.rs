//! [`Actor`]: the lifecycle of an Actor run, and access to its storages, input and platform.

use std::future::Future;
use std::io::Write as _;
use std::panic::AssertUnwindSafe;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use apify_client::ApifyClient;
use apify_client::models::ActorRun;
use crawlee::core::events::ListenerId;
use crawlee::core::storage::backend::DatasetItem;
use crawlee::core::storage::backend::StorageBackend;
use crawlee::core::storage::dataset::serialize_items;
use crawlee::core::{Event, EventKind, EventManager, StatusLevel};
use crawlee::{Dataset, KeyValueStore, RequestQueue, Services, StorageIdentifier};
use futures_util::FutureExt as _;
use parking_lot::Mutex;
use serde::de::DeserializeOwned;
use serde_json::Value;

use crate::charging::{
    ChargeOptions, ChargeResult, ChargingError, ChargingManager, ChargingStorageBackend, DEFAULT_DATASET_ITEM_EVENT,
};
use crate::child_runs::{ChildRunTracker, TrackingOptions};
use crate::client::{RateLimitCounter, new_client};
use crate::configuration::Configuration;
use crate::input::{ActorInputError, ActorInputErrorCode, GetInputError, Input, InputSchema};
use crate::push::{PushError, PushOptions, PushResult};
use crate::push_buffer::{BufferedPush, PushBuffer};
use crate::schema_validation::{Entry, Rejected, charge_of_stored, store_validated};
use crate::storage::{ApifyStorageBackend, RequestQueueAccess, SmartStorageBackend};

/// Exit codes of an Actor run (`EXIT_CODES` in `@apify/consts`).
pub mod exit_codes {
    pub const SUCCESS: i32 = 0;
    pub const ERROR_USER_FUNCTION_THREW: i32 = 91;
    pub const ERROR_UNKNOWN: i32 = 92;
}

/// How long `set_status_message` waits for the API.
const STATUS_MESSAGE_TIMEOUT: Duration = Duration::from_secs(1);

/// Options of [`Actor::init`].
#[derive(Clone)]
pub struct InitOptions {
    /// The configuration; [`Configuration::from_env`] when not set.
    pub configuration: Option<Configuration>,
    /// A storage backend used instead of the platform storages (on the platform) or the local
    /// files (elsewhere).
    pub storage: Option<Arc<dyn StorageBackend>>,
    /// How long [`Actor::push_data_buffered`] buffers items before it stores them, counted from
    /// the first item of a batch. 0.5 s by default.
    pub push_buffer_window: Duration,
    /// How many of the first buffered pushes of the run are stored at once, without waiting for
    /// the window, so that the first results (or all of a short run's) come without the delay.
    /// 20 by default.
    pub unbuffered_first_pushes: usize,
    /// How request queues on the platform are consumed.
    pub request_queue_access: RequestQueueAccess,
    /// Exit when the run is aborted, and reboot when it is migrated. Default `true`.
    pub graceful_shutdown: bool,
    /// How long to wait before the graceful exit or reboot.
    pub graceful_shutdown_delay: Duration,
    /// Records of the default key-value store to read in the background during `init`, on the
    /// platform, so that their first reads do not wait for the API (the input and the tracked
    /// child runs are always read ahead). The store's keys are listed once, and only the records
    /// it holds are read, once listed: in a fresh run, where most of these records (state saved
    /// by an earlier container of the run) do not exist yet, the first read of each is `None`
    /// without an API call. When the store cannot be listed, or holds over 1,000 keys (one page of the listing), each
    /// record is read. A record written or deleted before it is read is read again.
    pub prefetch_records: Vec<String>,
    /// On the platform, the run's default request queue is kept in memory for this long, and then
    /// moved to the platform with what it holds, so that a short run makes one request queue API
    /// call (a listing of one request, made during `init`, which finds whether the queue holds
    /// requests already, as in a resumed run), and its queue stays empty in the Apify console. It
    /// moves at once when the run migrates or is aborted. Requests left in memory when the run
    /// exits are not written. `None`: on the platform from the start. 30 s by default. See
    /// [`ApifyStorageBackend::spill_default_request_queue_after`].
    pub spill_request_queue_after: Option<Duration>,
    /// Record the child runs started by [`Actor::start`], [`Actor::call`], [`Actor::start_task`]
    /// and [`Actor::call_task`] in the default key-value store. [`Actor::child_runs`],
    /// [`CallOptions::abort_with_parent`](crate::CallOptions::abort_with_parent),
    /// [`CallOptions::run_name`](crate::CallOptions::run_name), `max_concurrent_child_runs` and
    /// [`Configuration::auto_memoize_child_runs`] need it. Tracking costs resources, so it may be worth turning
    /// off for a run that starts many child runs. Default `true`.
    pub track_child_runs: bool,
    /// Mute the warning logged once this run records more than 50 child runs.
    pub disable_excessive_child_run_warning: bool,
    /// Maximum number of child runs that can be active (`READY`, `RUNNING`, `ABORTING` or
    /// `TIMING-OUT`) at once. A start that would start one more waits until another one finishes,
    /// and fails instead once this run is being aborted or is exiting. A finished child run that
    /// is resurrected, e.g. with [`Actor::resurrect`], is not counted.
    pub max_concurrent_child_runs: Option<usize>,
}

impl Default for InitOptions {
    fn default() -> Self {
        InitOptions {
            configuration: None,
            storage: None,
            push_buffer_window: Duration::from_millis(500),
            unbuffered_first_pushes: 20,
            request_queue_access: RequestQueueAccess::default(),
            graceful_shutdown: true,
            graceful_shutdown_delay: Duration::ZERO,
            prefetch_records: Vec::new(),
            spill_request_queue_after: Some(crawlee::core::storage::spilling::DEFAULT_SPILL_AFTER),
            track_child_runs: true,
            disable_excessive_child_run_warning: false,
            max_concurrent_child_runs: None,
        }
    }
}

/// Options of [`Actor::exit`].
#[derive(Clone, Debug)]
pub struct ExitOptions {
    /// The last status message of the run.
    pub status_message: Option<String>,
    /// The exit code of the process. `None` is 0 for [`Actor::exit`] and 1 for [`Actor::fail`].
    pub exit_code: Option<i32>,
    /// End the process. With `false`, `exit` only tears the Actor down and returns.
    pub exit: bool,
    /// How long to wait for event listeners and storages before exiting anyway. Default 30 s.
    pub timeout: Duration,
}

/// Options of [`Actor::reboot_with`].
#[derive(Clone, Debug)]
pub struct RebootOptions {
    /// How long to wait for the `PersistState` and `Migrating` listeners before rebooting. Default 30 s.
    pub timeout: Duration,
    /// How long to wait for the container to stop after the reboot call. Default
    /// [`Configuration::metamorph_after_sleep`](crate::Configuration::metamorph_after_sleep).
    pub after_sleep: Option<Duration>,
}

impl Default for RebootOptions {
    fn default() -> Self {
        RebootOptions { timeout: Duration::from_secs(30), after_sleep: None }
    }
}

impl ExitOptions {
    /// The options as the payload of [`Event::Exit`], which crawlee-rs defines.
    fn to_event_options(&self) -> crawlee::core::ExitOptions {
        crawlee::core::ExitOptions {
            status_message: self.status_message.clone(),
            exit_code: self.code(),
            exit: self.exit,
            timeout: self.timeout,
        }
    }
}

impl Default for ExitOptions {
    fn default() -> Self {
        ExitOptions { status_message: None, exit_code: None, exit: true, timeout: Duration::from_secs(30) }
    }
}

impl ExitOptions {
    pub fn message(message: impl Into<String>) -> Self {
        ExitOptions { status_message: Some(message.into()), ..ExitOptions::default() }
    }

    /// The exit code `exit` ends the process with.
    fn code(&self) -> i32 {
        self.exit_code.unwrap_or(exit_codes::SUCCESS)
    }
}

/// Options of [`Actor::set_status_message`].
#[derive(Clone, Copy, Debug, Default)]
pub struct StatusMessageOptions {
    /// The last message of the run.
    pub is_terminal: bool,
    /// The level the message is logged at; info when not set.
    pub level: Option<StatusLevel>,
}

/// Where storages are opened (see [`Actor::open_dataset`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OpenOptions {
    /// Use the platform storage even when running locally (needs `APIFY_TOKEN`).
    pub force_cloud: bool,
}

#[derive(Default)]
struct Handlers {
    graceful: Vec<crawlee::core::events::ListenerId>,
    status_forwarder: Option<crawlee::core::events::ListenerId>,
}

struct Inner {
    configuration: Arc<Configuration>,
    client: ApifyClient,
    storage: Arc<dyn StorageBackend>,
    /// The SDK's own storage backend, which `force_cloud` storages are opened through even with a
    /// storage of the Actor's own.
    smart: Arc<SmartStorageBackend>,
    /// The platform storages, when the Actor uses them (not with a storage of its own).
    platform_storage: Option<Arc<ApifyStorageBackend>>,
    charging: Arc<ChargingManager>,
    services: Services,
    /// Whether an [`Actor::exit`] is in progress. A concurrent one waits for it to finish.
    exiting: tokio::sync::watch::Sender<bool>,
    rebooting: AtomicBool,
    handlers: Mutex<Handlers>,
    websocket: Mutex<Option<tokio::task::JoinHandle<()>>>,
    status_messages: StatusMessages,
    child_runs: Arc<ChildRunTracker>,
    push_buffer: Arc<PushBuffer>,
}

/// The status message updates of the run. Those in the background (the crawler's status and
/// [`Actor::set_status_message_in_background`]) are sent one at a time, in the order they were
/// made, so that one never overwrites a later one; an awaited one is sent right away.
#[derive(Default)]
struct StatusMessages {
    /// Held while an update in the background is sent: those go one at a time.
    sending: tokio::sync::Mutex<()>,
    /// The number of the last update made, and of the last one sent.
    made: AtomicU64,
    sent: tokio::sync::watch::Sender<u64>,
    /// The updates sent in the background, which `exit` waits for.
    in_background: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

/// The Actor run of this process, like the static `Actor` of the JS SDK: [`Actor::init`] once,
/// then its functions from anywhere, and [`Actor::exit`] at the end.
///
/// ```no_run
/// # use apify::{Actor, ExitOptions, InitOptions};
/// # async fn run() -> anyhow::Result<()> {
/// Actor::init(InitOptions::default()).await?;
/// let input: serde_json::Value = Actor::get_input().await?;
/// Actor::push_data(&input).await?;
/// Actor::exit(ExitOptions::default()).await;
/// # Ok(())
/// # }
/// ```
///
/// [`Actor::init`] installs the run's [`Services`] as the process-wide crawlee-rs services, so
/// crawlers built afterwards store their data where the Actor does: in the platform storages on
/// the platform, in `./storage` elsewhere.
///
/// # Panics
///
/// The functions that use the run's storages, events, services or charging panic when the Actor
/// was not initialized: that is a bug in the code, not a condition to handle (JS warns, and uses
/// the storages anyway). Those that JS lets run before `Actor.init()` without a warning
/// ([`configuration`](Actor::configuration), [`client`](Actor::client),
/// [`new_client`](Actor::new_client), [`is_at_home`](Actor::is_at_home), [`call`](Actor::call),
/// [`start`](Actor::start), [`call_task`](Actor::call_task), [`start_task`](Actor::start_task),
/// [`abort`](Actor::abort), [`metamorph`](Actor::metamorph), [`add_webhook`](Actor::add_webhook),
/// [`get_current_run`](Actor::get_current_run), [`create_proxy_configuration`](Actor::create_proxy_configuration)
/// and the like) use the configuration from the environment until then, and the runs they start
/// are not tracked.
pub enum Actor {}

static STATE: OnceLock<Inner> = OnceLock::new();

/// A listener added with [`Actor::on`], to remove with [`Actor::off`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ActorListenerId(u64);

/// Adds a listener to the run's events.
type PendingListener = Box<dyn FnOnce(&EventManager) -> ListenerId + Send>;

/// The listeners added with [`Actor::on`]: queued before [`Actor::init`], which attaches them.
#[derive(Default)]
struct Listeners {
    next_id: u64,
    pending: Vec<(ActorListenerId, PendingListener)>,
    attached: Vec<(ActorListenerId, ListenerId)>,
}

static LISTENERS: Mutex<Listeners> = Mutex::new(Listeners { next_id: 0, pending: Vec::new(), attached: Vec::new() });

/// What the functions that JS lets run before `init` use until then (the default Actor instance
/// of JS, which exists before `Actor.init()`): the configuration from the environment, its client,
/// and a child run tracker that tracks nothing.
struct PreInit {
    configuration: Arc<Configuration>,
    client: ApifyClient,
    charging: Arc<ChargingManager>,
    child_runs: Arc<ChildRunTracker>,
}

static PRE_INIT: OnceLock<PreInit> = OnceLock::new();

fn pre_init() -> &'static PreInit {
    PRE_INIT.get_or_init(|| {
        let configuration = Arc::new(
            Configuration::try_from_env().unwrap_or_else(|err| panic!("The Actor's configuration is invalid: {err}")),
        );
        let client = new_client(&configuration, None, RateLimitCounter::default());
        // Never opened: the tracker is not configured, so it records nothing. Separate parts, so
        // that nothing is installed as a process-wide service before `init`.
        let services = Services::from_parts(
            configuration.crawlee.clone(),
            Arc::new(crawlee::core::MemoryStorageBackend::new()),
            EventManager::new(configuration.crawlee.persist_state_interval),
        );
        PreInit {
            charging: Arc::new(ChargingManager::new(configuration.clone(), client.clone())),
            child_runs: Arc::new(ChildRunTracker::new(services, client.clone())),
            configuration,
            client,
        }
    })
}

/// The state of the initialized Actor.
fn state() -> &'static Inner {
    STATE.get().expect("Actor::init() must be called before the other functions of Actor")
}

/// Initialization failed.
#[derive(Debug, thiserror::Error)]
pub enum InitError {
    /// A crawlee-rs service was used before `init`, so the Actor's cannot be installed: e.g. a
    /// storage was opened or a crawler built before it, which read the configuration.
    #[error(transparent)]
    ServiceConflict(crawlee::core::services::ServiceConflictError),
    /// [`InitOptions::storage`] was given, and another storage was installed before `init`.
    #[error(
        "A storage backend is already registered with crawlee-rs, so the Actor cannot install its own. Pass it as \
         `InitOptions::storage` instead of calling `Services::set_global_storage()`."
    )]
    StorageAlreadySet(#[source] crawlee::core::services::ServiceConflictError),
    #[error(transparent)]
    Storage(#[from] crawlee::core::StorageError),
    #[error(transparent)]
    Charging(#[from] ChargingError),
    /// The platform events websocket could not be connected to.
    #[error("Error connecting to platform events websocket! {0}")]
    EventsConnection(String),
    /// The tracked child runs could not be loaded.
    #[error(transparent)]
    ChildRuns(apify_client::ApifyClientError),
    /// Invalid child run options.
    #[error("{0}")]
    ChildRunOptions(String),
    /// A setting of the environment or `crawlee.json` has an invalid value, which the JS SDK's
    /// `new Configuration()` throws for.
    #[error(transparent)]
    Configuration(#[from] crate::ConfigurationError),
}

fn flush_and_exit(code: i32) -> ! {
    let _ = std::io::stdout().flush();
    let _ = std::io::stderr().flush();
    std::process::exit(code)
}

impl Actor {
    /// Runs `user_function` as an Actor: [`Actor::init`], the function, then [`Actor::exit`].
    /// When the function fails or panics, the error is logged and the run exits with code 91.
    ///
    /// Returns the function's value, which is seen only when [`ExitOptions::exit`] is `false`
    /// (`None` when the function failed), or the error of `init`, as JS's `main` rejects with it.
    ///
    /// ```no_run
    /// # use apify::Actor;
    /// # async fn run() -> Result<(), apify::InitError> {
    /// Actor::main(|| async {
    ///     let input: serde_json::Value = Actor::get_input().await?;
    ///     Actor::push_data(&input).await?;
    ///     Ok(())
    /// })
    /// .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn main<T, F, Fut>(user_function: F) -> Result<Option<T>, InitError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        Self::main_with(InitOptions::default(), ExitOptions::default(), user_function).await
    }

    /// [`main`](Self::main) with options.
    pub async fn main_with<T, F, Fut>(
        init: InitOptions,
        exit: ExitOptions,
        user_function: F,
    ) -> Result<Option<T>, InitError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = anyhow::Result<T>>,
    {
        Self::init(init).await?;
        // A panic counts as a failure too, as anything thrown does in JS: the hook has reported it.
        match AssertUnwindSafe(user_function()).catch_unwind().await {
            Ok(Ok(value)) => {
                Self::exit(exit).await;
                Ok(Some(value))
            }
            Ok(Err(err)) => {
                tracing::error!("{err:?}");
                Self::exit(ExitOptions { exit_code: Some(exit_codes::ERROR_USER_FUNCTION_THREW), ..exit }).await;
                Ok(None)
            }
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .copied()
                    .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                    .unwrap_or("Box<dyn Any>");
                tracing::error!("The user function panicked: {message}");
                Self::exit(ExitOptions { exit_code: Some(exit_codes::ERROR_USER_FUNCTION_THREW), ..exit }).await;
                Ok(None)
            }
        }
    }

    /// Initializes the Actor: installs the storages and events of the run as the process-wide
    /// crawlee-rs services, connects to the platform events, and purges the local default
    /// storages. Later calls do nothing.
    pub async fn init(options: InitOptions) -> Result<(), InitError> {
        // One `init` at a time: a concurrent one waits for it, then does nothing.
        static INIT: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _init = INIT.lock().await;
        if STATE.get().is_some() {
            tracing::debug!("The Actor was already initialized");
            return Ok(());
        }
        let configuration = Arc::new(match options.configuration {
            Some(configuration) => configuration,
            None => Configuration::try_from_env()?,
        });
        let tracking = TrackingOptions {
            track_child_runs: options.track_child_runs,
            disable_excessive_child_run_warning: options.disable_excessive_child_run_warning,
            max_concurrent_child_runs: options.max_concurrent_child_runs,
            auto_memoize_child_runs: configuration.auto_memoize_child_runs,
        };
        tracking.validate().map_err(InitError::ChildRunOptions)?;
        // How much the runtime runs in parallel: the CPUs Rust sees (cgroup quotas included) and
        // the tokio worker threads.
        let runtime = tokio::runtime::Handle::current();
        tracing::info!(
            apify_version = env!("CARGO_PKG_VERSION"),
            apify_client_version = apify_client::CLIENT_VERSION,
            crawlee_version = crawlee::VERSION,
            os = std::env::consts::OS,
            available_parallelism = std::thread::available_parallelism().map_or(0, std::num::NonZero::get),
            tokio_flavor = ?runtime.runtime_flavor(),
            tokio_workers = runtime.metrics().num_workers(),
            "System info"
        );

        let client = new_client(&configuration, None, RateLimitCounter::default());
        let charging = Arc::new(ChargingManager::new(configuration.clone(), client.clone()));
        let cloud = ApifyStorageBackend::new(configuration.clone())
            .request_queue_access(options.request_queue_access)
            .spill_default_request_queue_after(options.spill_request_queue_after);
        // What every run reads first, read while the run connects to the platform: the default
        // storages' metadata (which opening them reads), the input, the child runs, the owners of the
        // crawlers' storages and the records asked for (those the store's listing finds), and whether the default request queue holds
        // requests already (a resumed run). Not with a storage of the Actor's own, which only
        // `force_cloud` storages bypass.
        // A storage installed before `init` is kept, so nothing is read ahead when any service was.
        if options.storage.is_none() && !Services::is_global_set() {
            if configuration.is_at_home && !configuration.default_key_value_store_id.is_empty() {
                let keys = [
                    configuration.input_key.as_str(),
                    crate::child_runs::CHILD_RUNS_KVS_KEY,
                    crawlee::core::storage::ordered_names::OWNERS_KEY,
                ];
                let keys = keys.into_iter().chain(options.prefetch_records.iter().map(String::as_str));
                cloud.prefetch_key_value_store(&configuration.default_key_value_store_id, keys);
            }
            cloud.check_default_request_queue();
            if configuration.is_at_home && !configuration.default_dataset_id.is_empty() {
                cloud.prefetch_dataset(&configuration.default_dataset_id);
            }
        }
        let platform_storage = Arc::new(cloud);
        let local = SmartStorageBackend::local_backend(&configuration);
        // The default datasets charge for their items under pay-per-event pricing.
        let charged = |inner| -> Arc<dyn StorageBackend> {
            Arc::new(ChargingStorageBackend {
                inner,
                charging: charging.clone(),
                default_dataset_id: configuration.default_dataset_id.clone(),
            })
        };
        let platform: Arc<dyn StorageBackend> = platform_storage.clone();
        let smart = Arc::new(SmartStorageBackend::new(configuration.clone(), charged(platform), charged(local)));
        // Installed one by one, as in JS: the configuration, the platform events on the platform,
        // and the storage, unless one was installed before (and no other is given).
        Services::set_global_configuration(configuration.crawlee.clone()).map_err(InitError::ServiceConflict)?;
        // On the platform, system info comes from the platform events; locally it is measured, by
        // the local event manager of the global services.
        if configuration.is_at_home {
            let events = EventManager::new(configuration.crawlee.persist_state_interval);
            // The platform sends them as soon as the connection opens, while a crawler listens only
            // once it runs.
            events.replay_to_late_listeners([EventKind::Migrating, EventKind::Aborting]);
            Services::set_global_event_manager(events).map_err(InitError::ServiceConflict)?;
        }
        let (storage, platform_storage): (Arc<dyn StorageBackend>, _) = match options.storage {
            Some(storage) => {
                Services::set_global_storage(storage.clone()).map_err(InitError::StorageAlreadySet)?;
                (storage, None)
            }
            None => match Services::set_global_storage(smart.clone()) {
                Ok(()) => (smart.clone(), Some(platform_storage)),
                Err(_) => {
                    tracing::debug!("Keeping the storage backend installed before Actor::init()");
                    (Services::global_storage(), None)
                }
            },
        };
        let services = Services::global().clone();
        let events = services.events.clone();

        let child_runs = Arc::new(ChildRunTracker::new(services.clone(), client.clone()));
        child_runs.configure(tracking).map_err(InitError::ChildRunOptions)?;
        let push_buffer = PushBuffer::new(
            options.push_buffer_window,
            options.unbuffered_first_pushes,
            services.clone(),
            charging.clone(),
        );
        let inner = Inner {
            configuration: configuration.clone(),
            client,
            storage,
            smart,
            platform_storage,
            charging,
            services,
            exiting: tokio::sync::watch::Sender::new(false),
            rebooting: AtomicBool::new(false),
            handlers: Mutex::default(),
            websocket: Mutex::default(),
            status_messages: StatusMessages::default(),
            child_runs,
            push_buffer,
        };
        if STATE.set(inner).is_err() {
            unreachable!("one init at a time, and none after one that set the state");
        }
        let state = state();

        events.init().await;
        if options.graceful_shutdown {
            Self::register_graceful_shutdown(options.graceful_shutdown_delay);
        }
        // Crawlers report their status as `StatusMessage` events.
        let forwarder = events.on(EventKind::StatusMessage, |event| {
            // Numbered when emitted, not when the listener runs, so that the update is ordered
            // with the status messages set after the event.
            let number = Self::next_status_message_number();
            async move {
                if let Event::StatusMessage(status) = event {
                    Self::send_status_message(number, &status.message, status.is_terminal).await;
                }
            }
        });
        state.handlers.lock().status_forwarder = Some(forwarder);
        // Buffered items are stored with the rest of the state: on a migration or an abort, after
        // the running requests.
        let push_buffer = state.push_buffer.clone();
        events.on(EventKind::PersistState, move |_| {
            let push_buffer = push_buffer.clone();
            async move { push_buffer.flush().await }
        });
        // The default request queue moves from memory to the platform before the run moves to another
        // server or ends, and once its time in memory is over, should nobody call it.
        if let Some(platform_storage) = &state.platform_storage {
            for kind in [EventKind::Migrating, EventKind::Aborting] {
                let platform_storage = platform_storage.clone();
                events.on(kind, move |_| {
                    let platform_storage = platform_storage.clone();
                    async move {
                        if let Err(err) = platform_storage.spill_request_queue().await {
                            tracing::error!("Failed to move the request queue from memory to the platform: {err}");
                        }
                    }
                });
            }
            let platform_storage = platform_storage.clone();
            events.on(EventKind::PersistState, move |_| {
                let platform_storage = platform_storage.clone();
                async move {
                    if let Err(err) = platform_storage.spill_request_queue_if_due().await {
                        tracing::warn!("Failed to move the request queue from memory to the platform: {err}");
                    }
                }
            });
        }
        // Child runs started with `abort_with_parent` are aborted with this run. Exit waits for it.
        events.on(EventKind::Aborting, |_| async { Self::child_run_tracker().abort_runs_with_parent().await });
        // No start waiting for capacity goes out once this run is shutting down.
        for kind in [EventKind::Aborting, EventKind::Migrating, EventKind::Exit] {
            events.on(kind, |_| async { Self::child_run_tracker().capacity.close() });
        }
        {
            let mut listeners = LISTENERS.lock();
            let pending = std::mem::take(&mut listeners.pending);
            if !pending.is_empty() {
                tracing::debug!("Attached {} listener(s) registered before Actor::init()", pending.len());
            }
            for (id, attach) in pending {
                let attached = attach(&events);
                listeners.attached.push((id, attached));
            }
        }

        // Connected once the listeners are in place, so that no early event is missed.
        let websocket = async {
            let url = match &configuration.actor_events_ws_url {
                Some(url) if configuration.is_at_home => url,
                Some(_) => return Ok(()),
                None => {
                    if configuration.is_at_home {
                        tracing::debug!(
                            "Environment variable ACTOR_EVENTS_WEBSOCKET_URL is not set, no events from Apify platform \
                             will be emitted."
                        );
                    }
                    return Ok(());
                }
            };
            let memory = configuration.crawlee.memory_mbytes.map(|mb| mb * 1024 * 1024);
            let started = Instant::now();
            let relaying = crate::events::connect(url, events.clone(), memory).await?;
            tracing::debug!("Connected to the platform events websocket in {} ms", started.elapsed().as_millis());
            *state.websocket.lock() = Some(relaying);
            Ok::<_, String>(())
        };
        // Independent of the websocket and of each other, so made at the same time (the JS SDK
        // makes them one after the other).
        let child_runs = async {
            let started = Instant::now();
            state.services.purge_on_start().await?;
            state.child_runs.load().await.map_err(InitError::ChildRuns)?;
            tracing::debug!("Loaded the tracked child runs in {} ms", started.elapsed().as_millis());
            Ok::<_, InitError>(())
        };
        let charging = async {
            let started = Instant::now();
            state.charging.init(&state.services).await?;
            tracing::debug!("Initialized charging in {} ms", started.elapsed().as_millis());
            Ok::<_, InitError>(())
        };
        let (websocket, child_runs, charging) = tokio::join!(websocket, child_runs, charging);
        if let Err(err) = websocket {
            events.close().await;
            return Err(InitError::EventsConnection(err));
        }
        child_runs?;
        charging?;
        if state.charging.is_pay_per_event() && !state.charging.is_multi_tenant() && state.platform_storage.is_none() {
            tracing::warn!(
                "Items pushed to the default dataset will not be charged for, because this run does not use Apify \
                 storage - the platform only counts items it stores itself."
            );
        }
        Ok(())
    }

    /// On `aborting`, exit; on `migrating`, reboot to move sooner. Both run outside the listener,
    /// which `exit` and `reboot` wait for.
    fn register_graceful_shutdown(delay: Duration) {
        let events = Self::events();
        let aborting = events.on(EventKind::Aborting, move |_| {
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                Self::exit(ExitOptions::default()).await;
            });
            async {}
        });
        let migrating = events.on(EventKind::Migrating, move |_| {
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if let Err(err) = Self::reboot().await {
                    tracing::error!("Failed to reboot on migration: {err}");
                }
            });
            async {}
        });
        state().handlers.lock().graceful = vec![aborting, migrating];
    }

    /// The configuration of the run. Before [`init`](Self::init), the one from the environment.
    pub fn configuration() -> &'static Arc<Configuration> {
        match STATE.get() {
            Some(state) => &state.configuration,
            None => &pre_init().configuration,
        }
    }

    /// The API client of the run, authenticated with `APIFY_TOKEN`.
    pub fn client() -> &'static ApifyClient {
        match STATE.get() {
            Some(state) => &state.client,
            None => &pre_init().client,
        }
    }

    /// A client authenticated with another token.
    pub fn new_client(token: &str) -> ApifyClient {
        new_client(Self::configuration(), Some(token), RateLimitCounter::default())
    }

    /// A builder of a client for the run's API, for other client options than the token
    /// (`newClient(options)` in JS): authenticated with `APIFY_TOKEN` until another `token` is
    /// set.
    ///
    /// ```no_run
    /// # use apify::Actor;
    /// let client = Actor::new_client_builder().max_retries(2).build();
    /// ```
    pub fn new_client_builder() -> apify_client::ApifyClientBuilder {
        crate::client::new_client_builder(Self::configuration(), RateLimitCounter::default())
    }

    /// The services of the run, which crawlers use by default.
    pub fn services() -> &'static Services {
        &state().services
    }

    /// Adds a listener to the run's events. Before [`init`](Self::init), the listener is queued
    /// and `init` adds it, before the platform events are connected.
    pub fn on<F, Fut>(kind: EventKind, listener: F) -> ActorListenerId
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut listeners = LISTENERS.lock();
        let id = ActorListenerId(listeners.next_id);
        listeners.next_id += 1;
        match STATE.get() {
            Some(state) => {
                let attached = state.services.events.on(kind, listener);
                listeners.attached.push((id, attached));
            }
            None => listeners.pending.push((id, Box::new(move |events: &EventManager| events.on(kind, listener)))),
        }
        id
    }

    /// Removes a listener added with [`on`](Self::on).
    pub fn off(id: ActorListenerId) {
        let mut listeners = LISTENERS.lock();
        listeners.pending.retain(|(pending, _)| *pending != id);
        if let Some(index) = listeners.attached.iter().position(|(attached, _)| *attached == id) {
            let (_, attached) = listeners.attached.remove(index);
            state().services.events.off(attached);
        }
    }

    /// The child run tracker; before [`init`](Self::init), one that tracks nothing.
    pub(crate) fn child_run_tracker() -> &'static Arc<ChildRunTracker> {
        match STATE.get() {
            Some(state) => &state.child_runs,
            None => &pre_init().child_runs,
        }
    }

    pub fn events() -> &'static EventManager {
        &state().services.events
    }

    pub fn is_at_home() -> bool {
        Self::configuration().is_at_home
    }

    /// Ends the run: stops the events (after a final `PersistState`), waits for their listeners,
    /// tears the storages down, sets the terminal status message and exits the process with
    /// [`ExitOptions::exit_code`]. If the listeners of the final `PersistState`, or then the rest,
    /// take longer than [`ExitOptions::timeout`], it goes on without them. Returns only with
    /// [`ExitOptions::exit`] set to `false`.
    ///
    /// A call while another exit is in progress does nothing but wait for it (JS skips it, and its
    /// process stays alive until the first exit ends it; here, returning could end `main` and drop
    /// the runtime mid-teardown).
    pub async fn exit(options: ExitOptions) {
        let mut first = false;
        state().exiting.send_if_modified(|exiting| {
            first = !std::mem::replace(exiting, true);
            first
        });
        if !first {
            tracing::debug!("Actor::exit() called while already exiting, waiting for it");
            let _ = state().exiting.subscribe().wait_for(|exiting| !exiting).await;
            return;
        }
        let events = Self::events().clone();
        for id in std::mem::take(&mut state().handlers.lock().graceful) {
            events.off(id);
        }

        Self::child_run_tracker().abort_runs_with_parent().await;

        // Saves the charged event counts one last time, so that a resurrected run continues from them.
        state().charging.teardown().await;
        let started = Instant::now();
        // Waits for the listeners of the final `PersistState`, which may never end. This has the
        // timeout to itself, so that slow saves take no time from the teardown below.
        let _ = tokio::time::timeout(options.timeout, events.close()).await;
        // No platform event is relayed past this point: an `aborting` or `migrating` arriving
        // mid-exit must not run their listeners (JS closes the socket with the events).
        if let Some(websocket) = state().websocket.lock().take() {
            websocket.abort();
        }
        tracing::debug!("Events closed in {} ms", started.elapsed().as_millis());
        events.emit(Event::Exit(options.to_event_options()));

        if options.exit {
            // A thread of its own: the tokio runtime may be too busy to run a timer.
            let (timeout, code) = (options.timeout, options.code());
            std::thread::spawn(move || {
                std::thread::sleep(timeout);
                tracing::error!("Exiting the Actor timed out after {} seconds", timeout.as_secs());
                flush_and_exit(code);
            });
        }

        let teardown = async {
            let started = Instant::now();
            events.wait_for_all_listeners_to_complete().await;
            tracing::debug!("Event listeners completed in {} ms", started.elapsed().as_millis());
            // Final status messages are forwarded by now; later ones must not overwrite the terminal one.
            if let Some(id) = state().handlers.lock().status_forwarder.take() {
                events.off(id);
            }
            // Items buffered by listeners.
            state().push_buffer.flush().await;
            let started = Instant::now();
            // The status messages still being set must not overwrite the terminal one.
            let (teardown, ()) = tokio::join!(Self::tear_down_storage(), Self::wait_for_status_messages());
            if let Err(err) = teardown {
                tracing::error!("Tearing down the storage failed: {err}");
            }
            tracing::debug!("Storage torn down and status messages set in {} ms", started.elapsed().as_millis());
            if let Some(message) = &options.status_message {
                let level = Some(if options.code() > 0 { StatusLevel::Error } else { StatusLevel::Info });
                Self::set_status_message(message, StatusMessageOptions { is_terminal: true, level }).await;
            }
        };
        if tokio::time::timeout(options.timeout, teardown).await.is_err() {
            tracing::error!(
                "Waiting for all event listeners to complete their execution timed out after {} seconds",
                options.timeout.as_secs()
            );
        }
        if options.exit {
            flush_and_exit(options.code());
        }
        state().exiting.send_replace(false);
        Self::child_run_tracker().reset_abort().await;
    }

    /// Tears the storage down, with a log line when that takes more than a second.
    async fn tear_down_storage() -> crawlee::core::StorageResult<()> {
        let teardown = state().storage.teardown();
        tokio::pin!(teardown);
        if let Ok(result) = tokio::time::timeout(Duration::from_secs(1), &mut teardown).await {
            return result;
        }
        tracing::info!("Waiting for the storage to write its state to file system.");
        teardown.await
    }

    /// [`exit`](Self::exit) with exit code 1, unless `options` set one.
    pub async fn fail(options: ExitOptions) {
        let exit_code = Some(options.exit_code.unwrap_or(1));
        Self::exit(ExitOptions { exit_code, ..options }).await;
    }

    /// Sets the status message of the run, and logs it. Returns the updated run, or `None` when no
    /// run was updated: off the platform, when the update failed or timed out (which is logged), or
    /// when a later status message was set meanwhile. An update that timed out goes on being retried
    /// in the background until a later one is set.
    pub async fn set_status_message(message: &str, options: StatusMessageOptions) -> Option<ActorRun> {
        Self::log_status_message(message, options.level);
        Self::update_run_status_message(message, options.is_terminal).await
    }

    /// [`set_status_message`](Self::set_status_message) without waiting for the API: the message
    /// is logged now and the run updated in the background, after the status messages set before
    /// it. [`exit`](Self::exit) waits for the update, so it is not lost when the process exits.
    pub fn set_status_message_in_background(message: &str, options: StatusMessageOptions) {
        Self::log_status_message(message, options.level);
        let number = Self::next_status_message_number();
        let message = message.to_owned();
        let update = tokio::spawn(async move {
            Self::send_status_message(number, &message, options.is_terminal).await;
        });
        let mut in_background = state().status_messages.in_background.lock();
        in_background.retain(|update| !update.is_finished());
        in_background.push(update);
    }

    fn log_status_message(message: &str, level: Option<StatusLevel>) {
        match level {
            Some(StatusLevel::Debug) => tracing::debug!("[Status message]: {message}"),
            Some(StatusLevel::Warning) => tracing::warn!("[Status message]: {message}"),
            Some(StatusLevel::Error) => tracing::error!("[Status message]: {message}"),
            Some(StatusLevel::Info) | None => tracing::info!("[Status message]: {message}"),
        }
    }

    /// Waits for the status messages being set in the background.
    async fn wait_for_status_messages() {
        let in_background = std::mem::take(&mut *state().status_messages.in_background.lock());
        for update in in_background {
            let _ = update.await;
        }
    }

    /// Sets the status message right away, with a timeout of its own, as JS does: not after the
    /// updates in the background, which it makes stale instead.
    async fn update_run_status_message(message: &str, is_terminal: bool) -> Option<ActorRun> {
        let number = Self::next_status_message_number();
        Self::put_status_message(number, message, is_terminal).await
    }

    /// The number of a new status message update, which orders it after those made before.
    fn next_status_message_number() -> u64 {
        state().status_messages.made.fetch_add(1, Ordering::AcqRel) + 1
    }

    /// Sends the `number`-th status message update in the background, after the background
    /// updates made before it, unless a later one was sent already.
    async fn send_status_message(number: u64, message: &str, is_terminal: bool) -> Option<ActorRun> {
        state().configuration.actor_run_id.as_ref()?;
        let _sending = state().status_messages.sending.lock().await;
        Self::put_status_message(number, message, is_terminal).await
    }

    /// Sends the `number`-th status message update, and waits for it for at most a second. After
    /// that, it goes on being retried in the background, as in JS, but only until a later update
    /// is sent, which a late retry must not overwrite. Best effort: a failure or a slow API is
    /// only logged.
    async fn put_status_message(number: u64, message: &str, is_terminal: bool) -> Option<ActorRun> {
        let run_id = state().configuration.actor_run_id.as_ref()?;
        let mut body = serde_json::json!({ "statusMessage": message });
        if is_terminal {
            body["isStatusMessageTerminal"] = Value::Bool(true);
        }
        let sent = &state().status_messages.sent;
        sent.send_modify(|sent| *sent = number.max(*sent));
        let (run, mut sent) = (state().client.run(run_id.clone()), sent.subscribe());
        let update = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = sent.wait_for(|sent| *sent > number) => None,
                run = run.update(&body) => Some(run),
            }
        });
        match tokio::time::timeout(STATUS_MESSAGE_TIMEOUT, update).await {
            Ok(Ok(Some(Ok(run)))) => Some(run),
            Ok(Ok(Some(Err(err)))) => {
                tracing::warn!("Setting the status message failed: {err}");
                None
            }
            Ok(Ok(None)) => {
                tracing::debug!("Not setting the status message \"{message}\": a later one was set");
                None
            }
            Ok(Err(err)) => {
                tracing::warn!("Setting the status message failed: {err}");
                None
            }
            Err(_) => {
                tracing::warn!("Setting status message timed out after 1s");
                None
            }
        }
    }

    /// Reboots the run on the platform (a new container, same run), after its state was saved.
    /// Does nothing off the platform. See [`Actor::reboot_with`].
    pub async fn reboot() -> Result<(), apify_client::ApifyClientError> {
        Self::reboot_with(RebootOptions::default()).await
    }

    /// Stores what the SDK holds in memory for the run: the buffered items and the default request
    /// queue. For what ends this process but not the run, whose storages go on being used.
    pub(crate) async fn store_held_in_memory() -> crawlee::core::StorageResult<()> {
        state().push_buffer.flush().await;
        match &state().platform_storage {
            Some(platform_storage) => platform_storage.spill_request_queue().await,
            None => Ok(()),
        }
    }

    /// Reboots the run on the platform (a new container, same run). Does nothing off the platform.
    ///
    /// First, it emits `PersistState` (with `is_migrating: true`) and `Migrating`, and waits for
    /// the listeners for at most [`RebootOptions::timeout`]. When the reboot call fails, a later
    /// call can try again.
    pub async fn reboot_with(options: RebootOptions) -> Result<(), apify_client::ApifyClientError> {
        let configuration = &state().configuration;
        if !configuration.is_at_home {
            tracing::warn!("Actor::reboot() is only supported when running on the Apify platform.");
            return Ok(());
        }
        if state().rebooting.swap(true, Ordering::AcqRel) {
            tracing::debug!("Actor is already rebooting, skipping the additional reboot call.");
            return Ok(());
        }
        // The container is killed: save the state and pause the crawlers first. The listeners are
        // called directly, and only these calls are waited for, not those of earlier events. A
        // listener that panics only ends its own task.
        let events = Self::events();
        let calls: Vec<_> = [Event::PersistState { is_migrating: true }, Event::Migrating]
            .into_iter()
            .flat_map(|event| events.listeners(event.kind()).into_iter().map(move |listener| listener(event.clone())))
            .map(|call| async move {
                if let Err(err) = tokio::spawn(call).await {
                    tracing::error!("A pre-reboot event listener failed: {err}");
                }
            })
            .collect();
        if tokio::time::timeout(options.timeout, futures_util::future::join_all(calls)).await.is_err() {
            tracing::warn!(
                "Pre-reboot event listeners did not finish within {} seconds, proceeding with the reboot",
                crate::js::number::js_number_to_string(options.timeout.as_secs_f64())
            );
        }
        // The items buffered since: by the requests that finished while the listeners ran.
        if tokio::time::timeout(options.timeout, state().push_buffer.flush()).await.is_err() {
            tracing::warn!("The buffered items were not stored in time, proceeding with the reboot");
        }

        let result = async {
            let run_id = configuration
                .actor_run_id
                .clone()
                .ok_or_else(|| apify_client::ApifyClientError::InvalidArgument("ACTOR_RUN_ID is not set".to_owned()))?;
            // The new container would not know about a child run whose start is not recorded yet.
            Self::child_run_tracker().wait_for_starts_in_flight().await;
            state().client.run(run_id).reboot().await
        }
        .await;
        if let Err(err) = result {
            // A failed reboot can be retried.
            state().rebooting.store(false, Ordering::Release);
            return Err(err);
        }
        tokio::time::sleep(options.after_sleep.unwrap_or(configuration.metamorph_after_sleep)).await;
        Ok(())
    }

    /// The services storages are opened through: those of the run, or, for `force_cloud`, the same
    /// over the cloud storage (also with a storage of the Actor's own, as in JS). Either way, a storage opened twice is one
    /// instance, shared with the crawlers (`StorageInstanceManager` in JS).
    fn services_for(options: OpenOptions) -> crawlee::core::StorageResult<std::borrow::Cow<'static, Services>> {
        let services = &state().services;
        // With the SDK's own storage on the platform, the run's services are already over the cloud.
        let own_cloud = state().platform_storage.is_some() && state().configuration.is_at_home;
        if !options.force_cloud || own_cloud {
            return Ok(std::borrow::Cow::Borrowed(services));
        }
        Ok(std::borrow::Cow::Owned(services.with_parts(None, Some(state().smart.suitable(true)?.clone()))))
    }

    /// The default storage for an empty id, name or alias, as in JS.
    fn or_default(id: &StorageIdentifier) -> &StorageIdentifier {
        match id {
            StorageIdentifier::Id(value) | StorageIdentifier::Name(value) | StorageIdentifier::Alias(value)
                if value.is_empty() =>
            {
                &StorageIdentifier::Default
            }
            id => id,
        }
    }

    /// Opens a dataset of the run, the default one with [`StorageIdentifier::Default`].
    pub async fn open_dataset(id: &StorageIdentifier, options: OpenOptions) -> crawlee::core::StorageResult<Dataset> {
        Self::services_for(options)?.open_dataset(Self::or_default(id)).await
    }

    /// Opens a key-value store of the run, the default one with [`StorageIdentifier::Default`].
    pub async fn open_key_value_store(
        id: &StorageIdentifier,
        options: OpenOptions,
    ) -> crawlee::core::StorageResult<KeyValueStore> {
        Self::services_for(options)?.open_key_value_store(Self::or_default(id)).await
    }

    /// Opens a request queue of the run, the default one with [`StorageIdentifier::Default`].
    pub async fn open_request_queue(
        id: &StorageIdentifier,
        options: OpenOptions,
    ) -> crawlee::core::StorageResult<RequestQueue> {
        Self::services_for(options)?.open_request_queue(Self::or_default(id)).await
    }

    /// The pay-per-event charges of the run.
    pub fn charging_manager() -> &'static Arc<ChargingManager> {
        &state().charging
    }

    /// Charges for `count` events of `event_name` (see [`ChargingManager::charge`]). In a
    /// multi-tenant Server Actor run, set [`ChargeOptions::request_id`] to the
    /// `X-Actor-Request-ID` header of the incoming request.
    pub async fn charge(options: ChargeOptions) -> Result<ChargeResult, ChargingError> {
        state().charging.charge(options).await
    }

    /// The current Actor run from the Apify API. It is fetched once and kept for the lifetime of
    /// the Actor, so use `Actor::client().run(id).get()` for fresh data such as the run status.
    /// `None` when not running on the Apify platform.
    pub async fn get_current_run() -> Result<Option<ActorRun>, apify_client::ApifyClientError> {
        match STATE.get() {
            Some(state) => state.charging.current_run().await,
            None => pre_init().charging.current_run().await,
        }
    }

    /// Pushes one item (an object) or several (an array) to the default dataset. Under
    /// pay-per-event pricing, only as many items are stored as the budget allows, each charged as
    /// an `apify-default-dataset-item` event.
    pub async fn push_data<T: serde::Serialize + ?Sized>(data: &T) -> Result<ChargeResult, ChargingError> {
        Self::push_items_charging(data, &[]).await
    }

    /// Pushes items to the default dataset and charges `event_name` for each, as many as the
    /// budget allows (`Actor.pushData(items, eventName)` in JS).
    /// Not supported in multi-tenant Server Actor runs, which charge per request with
    /// [`charge`](Self::charge).
    pub async fn push_data_and_charge<T: serde::Serialize + ?Sized>(
        data: &T,
        event_name: &str,
    ) -> Result<ChargeResult, ChargingError> {
        Self::push_data_and_charge_events(data, &[event_name]).await
    }

    /// Pushes items to the default dataset and charges each of `events` for each item, as many
    /// items as the budget allows for all of them. An event listed `n` times is charged `n` times
    /// for each item, with one call. `event_charge_limit_reached` is set when the budget allows no
    /// more of one of the events. Not supported in multi-tenant Server Actor runs, which charge per
    /// request with [`charge`](Self::charge).
    pub async fn push_data_and_charge_events<T: serde::Serialize + ?Sized>(
        data: &T,
        events: &[&str],
    ) -> Result<ChargeResult, ChargingError> {
        if let Some(event) = events.iter().find(|event| event.starts_with("apify-")) {
            return Err(ChargingError::SyntheticEvent((*event).to_owned()));
        }
        Self::push_items_charging(data, events).await
    }

    /// [`push_data`](Self::push_data), buffered: the items pushed within
    /// [`InitOptions::push_buffer_window`] (0.5 s) of each other are stored with one request, and
    /// charged with one charge call per event. The first pushes of the run
    /// ([`InitOptions::unbuffered_first_pushes`], 20) are stored at once. The budget is reserved at
    /// once ([`BufferedPush::charge_result`]); await the [`BufferedPush`] to know whether the items
    /// were stored. Items the dataset's schema rejects come back in
    /// [`PushResult::invalid_items`](crate::PushResult), uncharged, and the others are stored.
    /// Buffered items are stored on every `PersistState` event, before a reboot or a metamorph, and
    /// when the Actor exits; not awaiting the push risks losing them on a crash.
    ///
    /// They are not part of the storage transaction of a request handler: items pushed by a handler
    /// that then fails are stored (and charged) all the same, and again by its retry.
    pub fn push_data_buffered<T: serde::Serialize + ?Sized>(data: &T) -> Result<BufferedPush, ChargingError> {
        Self::push_data_buffered_with(data, &PushOptions::default())
    }

    /// [`push_data_and_charge`](Self::push_data_and_charge), buffered as
    /// [`push_data_buffered`](Self::push_data_buffered) is.
    /// Not supported in multi-tenant Server Actor runs, which charge per request with
    /// [`charge`](Self::charge).
    pub fn push_data_and_charge_buffered<T: serde::Serialize + ?Sized>(
        data: &T,
        event_name: &str,
    ) -> Result<BufferedPush, ChargingError> {
        let options = PushOptions { charge_events: vec![event_name.to_owned()], ..Default::default() };
        Self::push_data_buffered_with(data, &options)
    }

    /// [`push_data_buffered`](Self::push_data_buffered) with options: the events to charge for
    /// each item, and what happens to the items the dataset's schema rejects
    /// ([`OnInvalidItems`](crate::OnInvalidItems): given back, repaired or dropped).
    pub fn push_data_buffered_with<T: serde::Serialize + ?Sized>(
        data: &T,
        options: &PushOptions,
    ) -> Result<BufferedPush, ChargingError> {
        let (items, events, is_default_dataset, charge) = Self::reserve_push(data, options)?;
        if items.is_empty() {
            return Ok(BufferedPush::new(charge, None));
        }
        let stored =
            state().push_buffer.add(items, events, is_default_dataset, options.on_invalid_items, charge.clone());
        Ok(BufferedPush::new(charge, Some(stored)))
    }

    /// Pushes items to the default dataset as [`push_data_and_charge_events`](Self::push_data_and_charge_events)
    /// does, with the events of `options`, and with the items the dataset's schema rejects handled
    /// as `options` asks ([`OnInvalidItems`](crate::OnInvalidItems)): given back in
    /// [`PushResult::invalid_items`](crate::PushResult), repaired or dropped. The other items are
    /// stored and charged. [`push_data`](Self::push_data) fails then, as in JS, with none of the
    /// items stored.
    ///
    /// In a request handler (a storage transaction), the items are stored and charged when the
    /// handler succeeds, so this does what [`push_data`](Self::push_data) does: nothing is charged
    /// yet, and items the schema rejects fail the request. Call it in
    /// `crawlee::core::with_direct_storage_access` to store them at once.
    pub async fn push_data_with<T: serde::Serialize + ?Sized>(
        data: &T,
        options: &PushOptions,
    ) -> Result<PushResult, PushError> {
        if options.charge_events.is_empty() && crawlee::core::active_storage_transaction().is_some() {
            let pushed = Self::push_items_in_transaction(data).await;
            let charge = pushed.map_err(|err| match err {
                ChargingError::Storage(err) => PushError::Failed(Arc::new(err)),
                err => PushError::Charge(Arc::new(err)),
            })?;
            return Ok(PushResult { charge, invalid_items: Vec::new() });
        }
        let (items, events, is_default_dataset, charge) =
            Self::reserve_push(data, options).map_err(|err| PushError::Charge(Arc::new(err)))?;
        if items.is_empty() {
            return Ok(PushResult { charge, invalid_items: Vec::new() });
        }
        let charging = &state().charging;
        let events: Vec<&str> = events.iter().map(String::as_str).collect();
        let len = items.len();
        let entries = items.into_iter().enumerate().map(|(index, item)| Entry::new(0, index, item)).collect();
        let policies = [options.on_invalid_items];
        let (stored, rejected) = match state().services.open_dataset(&StorageIdentifier::Default).await {
            Ok(dataset) => store_validated(&dataset, entries, &policies).await,
            Err(err) => (Err(err), vec![Rejected::default()]),
        };
        let rejected = rejected.into_iter().next().unwrap_or_default();
        if let Err(err) = stored {
            charging.unreserve_items(&events, is_default_dataset, len);
            return Err(PushError::Failed(Arc::new(err)));
        }
        charging.unreserve_items(&events, is_default_dataset, rejected.count());
        charging
            .send_item_charges(&events, is_default_dataset, len - rejected.count())
            .await
            .map_err(|err| PushError::Charge(Arc::new(err)))?;
        Ok(PushResult {
            charge: charge_of_stored(&charge, rejected.count(), charging),
            invalid_items: rejected.invalid,
        })
    }

    /// Serializes the items of a push and reserves the charges of as many as the budget allows:
    /// the items to store, the events, whether the default dataset item event is charged too, and
    /// the charges reserved.
    fn reserve_push<T: serde::Serialize + ?Sized>(
        data: &T,
        options: &PushOptions,
    ) -> Result<(Vec<DatasetItem>, Vec<String>, bool, ChargeResult), ChargingError> {
        let events: Vec<&str> = options.charge_events.iter().map(String::as_str).collect();
        if let Some(event) = events.iter().find(|event| event.starts_with("apify-")) {
            return Err(ChargingError::SyntheticEvent((*event).to_owned()));
        }
        let charging = &state().charging;
        // A multi-tenant run charges per request, with `Actor::charge` and the request's ID.
        if !events.is_empty() && charging.is_multi_tenant() {
            return Err(ChargingError::PushInMultiTenantRun);
        }
        if !events.is_empty() {
            let names = events.iter().map(|event| format!("'{event}'")).collect::<Vec<_>>().join(", ");
            let plural = if events.len() > 1 { "s" } else { "" };
            crawlee::core::reject_operation_in_transaction(
                &format!("A push to the dataset charging the event{plural} {names}"),
                Some(
                    "the items are stored when the transaction commits, but the charge happens right away, so a \
                     rolled-back request would be billed for items that were never stored.",
                ),
            )?;
        }
        let mut items = serialize_items(data)?;
        let is_default_dataset = state().platform_storage.is_some();
        let limit = charging.reserve_items(items.len(), &events, is_default_dataset);
        // As JS: without events, whether the item event is out of budget; with events, whether
        // some items were but none could be stored, else whether one of the events is out of budget.
        let reached = if events.is_empty() {
            charging.is_event_charge_limit_reached(DEFAULT_DATASET_ITEM_EVENT)
        } else if limit == 0 {
            !items.is_empty()
        } else {
            events.iter().any(|event| charging.is_event_charge_limit_reached(event))
        };
        items.truncate(limit);
        let charge = ChargeResult {
            event_charge_limit_reached: charging.is_pay_per_event() && reached,
            charged_count: if !charging.is_pay_per_event()
                || charging.is_multi_tenant()
                || (events.is_empty() && !is_default_dataset)
            {
                0
            } else {
                limit as u64
            },
            chargeable_within_limit: charging.chargeable_within_limit(),
        };
        Ok((items, options.charge_events.clone(), is_default_dataset, charge))
    }

    /// Stores as many items as the budget allows for `events` (plus the default dataset item
    /// event), reserving their charges first and sending them after, so that concurrent pushes
    /// neither wait for each other nor spend more than the budget together.
    async fn push_items_charging<T: serde::Serialize + ?Sized>(
        data: &T,
        events: &[&str],
    ) -> Result<ChargeResult, ChargingError> {
        if events.is_empty() && crawlee::core::active_storage_transaction().is_some() {
            return Self::push_items_in_transaction(data).await;
        }
        // Opened first, so that a failure to open it leaves no charges reserved.
        let dataset = state().services.open_dataset(&StorageIdentifier::Default).await?;
        let options = PushOptions {
            charge_events: events.iter().map(|event| (*event).to_owned()).collect(),
            ..Default::default()
        };
        let (items, _, is_default_dataset, charge) = Self::reserve_push(data, &options)?;
        let charging = &state().charging;
        if !charging.is_pay_per_event() {
            let count = items.len() as u64;
            dataset.push_data(&items).await?;
            // Warns that the Actor is not pay-per-event.
            let mut result = None;
            for event in events {
                result = Some(charging.charge(ChargeOptions::new(*event, count)).await?);
            }
            return Ok(result.unwrap_or(charge));
        }
        if items.is_empty() {
            return Ok(charge);
        }
        let stored = items.len();
        if let Err(err) = ChargingManager::with_items_reserved(dataset.push_data(&items)).await {
            charging.unreserve_items(events, is_default_dataset, stored);
            return Err(err.into());
        }
        charging.send_item_charges(events, is_default_dataset, stored).await?;
        Ok(charge)
    }

    /// Adds items to the storage transaction of the task (a request handler's). Nothing is reserved:
    /// the dataset charges the items it stores when the transaction commits, and none when it is
    /// rolled back.
    async fn push_items_in_transaction<T: serde::Serialize + ?Sized>(data: &T) -> Result<ChargeResult, ChargingError> {
        state().services.open_dataset(&StorageIdentifier::Default).await?.push_data(data).await?;
        let charging = &state().charging;
        Ok(ChargeResult {
            event_charge_limit_reached: charging.is_pay_per_event()
                && charging.is_event_charge_limit_reached(DEFAULT_DATASET_ITEM_EVENT),
            charged_count: 0,
            chargeable_within_limit: charging.chargeable_within_limit(),
        })
    }

    /// A value of the default key-value store.
    pub async fn get_value<T: DeserializeOwned>(key: &str) -> crawlee::core::StorageResult<Option<T>> {
        state().services.open_key_value_store(&StorageIdentifier::Default).await?.get_value(key).await
    }

    /// A value of the default key-value store, or `default` when it has none.
    pub async fn get_value_or<T: DeserializeOwned>(key: &str, default: T) -> crawlee::core::StorageResult<T> {
        Ok(Self::get_value(key).await?.unwrap_or(default))
    }

    /// Stores a value in the default key-value store as JS does: a string as text, anything else
    /// as JSON. A value that serializes to `null` (`None`, `()`) deletes the record.
    pub async fn set_value<T: serde::Serialize + ?Sized>(key: &str, value: &T) -> crawlee::core::StorageResult<()> {
        state().services.open_key_value_store(&StorageIdentifier::Default).await?.set_value(key, value).await
    }

    /// Stores raw bytes in the default key-value store, of `content_type`
    /// (`application/octet-stream` by default): `setValue` with the `contentType` option in JS.
    pub async fn set_bytes(
        key: &str,
        value: impl Into<bytes::Bytes>,
        content_type: Option<&str>,
    ) -> crawlee::core::StorageResult<()> {
        let store = state().services.open_key_value_store(&StorageIdentifier::Default).await?;
        store.set_bytes(key, value.into(), content_type).await
    }

    /// The input of the run, as it was stored. Locally, the input may instead be an `INPUT` or
    /// `INPUT.json` file in the working directory; a storage backend that does not read the default
    /// key-value store's directory (in-memory) also gets the file `apify run` writes there. Input
    /// found in more than one place is an error. Google Sheets sharing links in `requestsFromUrl`
    /// entries are replaced with the links of their CSV exports.
    pub async fn get_input_raw() -> Result<Input, GetInputError> {
        let configuration = &state().configuration;
        let key = &configuration.input_key;
        let source = format!("the \"{key}\" record of the default key-value store");
        let store = state().services.open_key_value_store(&StorageIdentifier::Default).await?;
        let record = store.get_record(key).await?;
        let local = !configuration.is_at_home;
        // `null` is no input, as in JS.
        let is_input = |input: &Input| *input != Input::Json(Value::Null);
        let store_input = match record {
            Some(record) => Some(crate::input::parse_input(record.value, record.content_type.as_deref(), &source)?),
            None => None,
        };
        // Not a conflict check: under the file system backend, the record is the store directory's file.
        let store_input = match store_input.filter(is_input) {
            Some(input) => Some(input),
            // Where `apify run` writes the input, for a backend that does not read it (in-memory).
            None if local => {
                let directory = configuration
                    .crawlee
                    .storage_dir
                    .join("key_value_stores")
                    .join(&configuration.default_key_value_store_id);
                crate::input::read_input_file(&directory, "default key-value store directory", key).await?
            }
            None => None,
        }
        .filter(is_input);
        let working_directory_input = match local {
            true => crate::input::read_input_file(&working_directory(), "working directory", key).await?,
            false => None,
        }
        .filter(is_input);
        if store_input.is_some() && working_directory_input.is_some() {
            return Err(ActorInputError::new(
                ActorInputErrorCode::MultipleFiles,
                format!(
                    "Found the input both in the default key-value store and in a \"{key}\" or \"{key}.json\" file \
                     in the working directory. Keep only one of them."
                ),
            )
            .into());
        }
        let Some(input) = store_input.or(working_directory_input) else {
            let mut locations = vec![source];
            if local {
                locations.push(format!(
                    "a \"{key}\" or \"{key}.json\" file in the working or default key-value store directory"
                ));
            }
            return Err(ActorInputError::new(
                ActorInputErrorCode::NotFound,
                format!("Input does not exist. Expected {}.", locations.join(" or ")),
            )
            .into());
        };
        let input = Self::decrypt_secrets(input)?;
        Ok(Self::fix_google_sheets_urls(Self::with_schema_defaults(input)?))
    }

    /// Google Sheets sharing links in `requestsFromUrl` entries (from the "Link remote text file"
    /// option) are replaced with the links of their CSV exports.
    fn fix_google_sheets_urls(input: Input) -> Input {
        match input {
            Input::Json(Value::Object(object)) if !object.is_empty() => {
                Input::Json(Value::Object(crate::google_sheets::fix_google_sheets_urls(object)))
            }
            input => input,
        }
    }

    /// Decrypts the secret fields, when the platform passed the key.
    fn decrypt_secrets(input: Input) -> Result<Input, ActorInputError> {
        let configuration = &state().configuration;
        let (Some(key_file), Some(passphrase)) =
            (&configuration.input_secrets_private_key_file, &configuration.input_secrets_private_key_passphrase)
        else {
            return Ok(input);
        };
        let Input::Json(Value::Object(object)) = input else { return Ok(input) };
        if object.is_empty() {
            return Ok(Input::Json(Value::Object(object)));
        }
        let failed = |err: crate::input_secrets::SecretsError| {
            ActorInputError::new(
                ActorInputErrorCode::DecryptionFailed,
                "Failed to decrypt the secret fields of the input.",
            )
            .caused_by(err)
        };
        let key = crate::input_secrets::InputSecretsKey::from_base64_pem(key_file, passphrase).map_err(failed)?;
        let decrypted = crate::input_secrets::decrypt_input_secrets(object, &key).map_err(failed)?;
        Ok(Input::Json(Value::Object(decrypted)))
    }

    /// The input of the run as `T`, from JSON (see [`get_input_raw`](Self::get_input_raw)).
    /// Locally, missing top-level fields get their defaults from the Actor's input schema.
    pub async fn get_input<T: DeserializeOwned>() -> Result<T, GetInputError> {
        let input = Self::get_input_raw().await?;
        let json = input
            .into_json()
            .ok_or_else(|| ActorInputError::new(ActorInputErrorCode::ParseFailed, "The input is binary, not JSON."))?;
        let value = serde_json::from_value(json).map_err(|err| {
            ActorInputError::new(
                ActorInputErrorCode::ParseFailed,
                format!("The input does not match the expected type: {err}"),
            )
            .caused_by(err)
        })?;
        Ok(value)
    }

    /// The platform applies the defaults itself.
    /// Locally, a malformed `.actor/actor.json` or schema file fails, as in JS.
    fn with_schema_defaults(input: Input) -> Result<Input, ActorInputError> {
        let Input::Json(Value::Object(object)) = input else { return Ok(input) };
        if state().configuration.is_at_home || object.is_empty() {
            return Ok(Input::Json(Value::Object(object)));
        }
        Ok(match crate::input::read_input_schema(&working_directory())? {
            InputSchema::Found(schema) => Input::Json(Value::Object(crate::input::apply_defaults(object, &schema))),
            InputSchema::NotDefined => Input::Json(Value::Object(object)),
            InputSchema::Missing => {
                tracing::warn!(
                    "Failed to find the input schema for the local run of this Actor. Your input will be missing \
                     fields that have default values set if they are missing from the input you are using."
                );
                Input::Json(Value::Object(object))
            }
        })
    }
}

fn working_directory() -> PathBuf {
    std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
}
