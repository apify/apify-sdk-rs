//! Storages on the Apify platform, as a crawlee-rs [`StorageBackend`], and the backend an Actor
//! uses: platform storages on the platform, local files elsewhere.

mod dataset;
mod key_value_store;
mod prefetch;
mod request_queue;
mod request_queue_shared;

use std::collections::HashMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use apify_client::models::Extra;
use apify_client::{ApifyClient, ApifyClientError};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use crawlee::StorageIdentifier;
use crawlee::core::StorageResult;
use crawlee::core::errors::StorageError;
use crawlee::core::storage::backend::{
    DatasetBackend, KeyValueStoreBackend, RequestQueueBackend, StorageBackend, StorageKind,
};
use crawlee::core::{SpillingOptions, SpillingRequestQueueBackend};
use parking_lot::Mutex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::client::{RateLimitCounter, build_client};
use crate::configuration::Configuration;

pub use self::request_queue::RequestQueueAccess;

/// The alias Crawlee for JS opens the default storage under.
pub const DEFAULT_STORAGE_ALIAS: &str = "__default__";
/// The record of the default key-value store holding a run's alias → storage id mapping.
const ALIAS_MAPPING_RECORD_KEY: &str = "APIFY_STORAGE_ALIASES_MAPPING";
/// The longest client key the request queue API accepts.
const MAX_CLIENT_KEY_LENGTH: usize = 32;

/// The API's `record-not-found` (a storage deleted during the run, say) is [`StorageError::NotFound`],
/// as the local backends report it, with the API's error as its message.
pub(crate) fn backend_error(err: ApifyClientError) -> StorageError {
    match err.as_api_error() {
        Some(api) if api.error_type.as_deref() == Some("record-not-found") => StorageError::NotFound(err.to_string()),
        _ => StorageError::Backend(Box::new(err)),
    }
}

pub(crate) fn unsupported(message: &str) -> StorageError {
    StorageError::Backend(message.into())
}

/// The fields of a platform storage resource besides those of crawlee-rs's metadata (`named`), as
/// JS's backends return the whole resource (`hadMultipleClients`, `stats`, ...).
pub(crate) fn resource_extra<T: serde::Serialize>(resource: &T, named: &[&str]) -> Map<String, Value> {
    let Ok(Value::Object(mut fields)) = serde_json::to_value(resource) else { return Default::default() };
    for key in ["id", "name", "createdAt", "modifiedAt", "accessedAt"].iter().chain(named) {
        fields.remove(*key);
    }
    fields
}

/// A timestamp the API left out; storages always have them, so this is only a fallback.
pub(crate) fn date(value: Option<DateTime<Utc>>) -> DateTime<Utc> {
    value.unwrap_or_else(Utc::now)
}

pub(crate) fn extra_date(extra: &Extra, key: &str) -> DateTime<Utc> {
    extra.get(key).and_then(|value| serde_json::from_value(value.clone()).ok()).unwrap_or_else(Utc::now)
}

pub(crate) fn extra_u64(extra: &Extra, key: &str) -> u64 {
    extra.get(key).and_then(Value::as_u64).unwrap_or(0)
}

fn kind_name(kind: StorageKind) -> &'static str {
    match kind {
        StorageKind::Dataset => "Dataset",
        StorageKind::KeyValueStore => "KeyValueStore",
        StorageKind::RequestQueue => "RequestQueue",
    }
}

/// A random id of `length` alphanumeric characters (`cryptoRandomObjectId` in JS).
fn random_id(length: usize) -> String {
    use rand::Rng as _;
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut rng = rand::rng();
    (0..length).map(|_| ALPHABET[rng.random_range(0..ALPHABET.len())] as char).collect()
}

/// The backends opened in this process, so that a storage opened again is the same backend, with
/// one request queue head and cache per queue (the storage instance cache of Crawlee for JS).
#[derive(Default)]
struct OpenedStorages {
    /// The ids of named storages, by kind and name.
    names: HashMap<(StorageKind, String), String>,
    datasets: HashMap<String, Arc<dyn DatasetBackend>>,
    key_value_stores: HashMap<String, Arc<dyn KeyValueStoreBackend>>,
    request_queues: HashMap<String, Arc<dyn RequestQueueBackend>>,
}

/// Forgets a dropped storage, so that opening it again opens (or creates) it anew. Aliases keep
/// their storage, as in JS.
#[derive(Clone)]
pub(crate) struct DropHook {
    opened: Weak<Mutex<OpenedStorages>>,
    kind: StorageKind,
    id: String,
}

impl DropHook {
    pub(crate) fn dropped(&self) {
        let Some(opened) = self.opened.upgrade() else { return };
        let mut opened = opened.lock();
        let id = &self.id;
        match self.kind {
            StorageKind::Dataset => opened.datasets.remove(id).map(|_| ()),
            StorageKind::KeyValueStore => opened.key_value_stores.remove(id).map(|_| ()),
            StorageKind::RequestQueue => opened.request_queues.remove(id).map(|_| ()),
        };
        opened.names.retain(|(kind, _), id| (*kind, id.as_str()) != (self.kind, self.id.as_str()));
    }
}

/// Retries of a failed API call of the storage client (the default `storageClientOptions.maxRetries`
/// in JS).
const STORAGE_MAX_RETRIES: u32 = 3;

/// Storages on the Apify platform.
///
/// Storages are resolved as in the JS SDK:
/// - [`Id`](StorageIdentifier::Id) is used as it is, and [`Name`](StorageIdentifier::Name)
///   opens (or creates) the named storage;
/// - [`Default`](StorageIdentifier::Default) (and the alias `__default__`) is the run's default
///   storage, from [`Configuration`];
/// - an alias is the storage the Actor's schema declares for it (`ACTOR_STORAGES_JSON`), or else
///   an unnamed storage of its own. On the platform the aliases are remembered in the
///   `APIFY_STORAGE_ALIASES_MAPPING` record of the default key-value store, so a migrated run
///   reopens the same storages.
///
/// With [`spill_default_request_queue_after`](Self::spill_default_request_queue_after), the run's
/// default request queue starts in memory and moves to the platform later (see there).
pub struct ApifyStorageBackend {
    client: ApifyClient,
    configuration: Arc<Configuration>,
    request_queue_access: RequestQueueAccess,
    credentials_hash: String,
    rate_limits: RateLimitCounter,
    client_key: String,
    aliases: tokio::sync::Mutex<AliasCache>,
    opened: Arc<Mutex<OpenedStorages>>,
    prefetched_stores: Arc<key_value_store::PrefetchedStores>,
    prefetched_datasets: Arc<prefetch::Prefetched<String, crawlee::core::storage::backend::DatasetInfo>>,
    spill_default_request_queue_after: Option<Duration>,
    /// The default request queue, while it is (or was) in memory.
    spilling_queue: Mutex<Option<Arc<SpillingRequestQueueBackend>>>,
    /// Whether the default request queue holds a request already (see
    /// [`check_default_request_queue`](Self::check_default_request_queue)); `true` when that could
    /// not be read.
    default_queue_has_requests: Arc<tokio::sync::OnceCell<bool>>,
}

#[derive(Default)]
struct AliasCache {
    /// Storages resolved for aliases in this process.
    known: HashMap<String, String>,
    /// The mapping read from the default key-value store, once read.
    persisted: Option<Map<String, Value>>,
}

impl std::fmt::Debug for ApifyStorageBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ApifyStorageBackend").field("request_queue_access", &self.request_queue_access).finish()
    }
}

impl ApifyStorageBackend {
    /// Storages of the API and account `configuration` points to.
    pub fn new(configuration: Arc<Configuration>) -> Self {
        let token = configuration.token.clone();
        Self::with_token(configuration, token)
    }

    /// Storages accessed with `token` instead of [`Configuration::token`].
    pub fn with_token(configuration: Arc<Configuration>, token: Option<String>) -> Self {
        let rate_limits = RateLimitCounter::default();
        // Crawlers leave retries of failed API calls to the storage backend (JS #906).
        let max_retries = configuration.storage_client_options.max_retries.unwrap_or(STORAGE_MAX_RETRIES);
        let client = build_client(&configuration, token.as_deref(), rate_limits.clone(), Some(max_retries));
        // `publicBaseUrl` of the JS client: without the trailing slash, plus `/v2`.
        let public_base_url = format!("{}/v2", configuration.api_public_base_url.trim_end_matches('/'));
        // The platform issues a new run token on migration, reboot and resurrection, so the run's
        // own token is identified by its user: an alias then keeps its storage.
        let run_user_id = if token == configuration.token { configuration.user_id.as_deref() } else { None };
        let identity = run_user_id.filter(|id| !id.is_empty()).or(token.as_deref()).unwrap_or_default();
        let digest = Sha256::digest(format!("{public_base_url}{identity}"));
        let credentials_hash = digest.iter().take(4).map(|byte| format!("{byte:02x}")).collect();
        // A stable client key per run lets a migrated run take over its earlier locks.
        let client_key = configuration.actor_run_id.clone().unwrap_or_else(|| random_id(MAX_CLIENT_KEY_LENGTH));
        let client_key = client_key.chars().take(MAX_CLIENT_KEY_LENGTH).collect();
        ApifyStorageBackend {
            client,
            configuration,
            request_queue_access: RequestQueueAccess::default(),
            credentials_hash,
            rate_limits,
            client_key,
            aliases: tokio::sync::Mutex::default(),
            opened: Arc::default(),
            prefetched_stores: Arc::default(),
            prefetched_datasets: Arc::default(),
            spill_default_request_queue_after: None,
            spilling_queue: Mutex::new(None),
            default_queue_has_requests: Arc::default(),
        }
    }

    /// Starts reading the metadata of the key-value store `store_id` and its records `keys` in the
    /// background, so that the first reads of each take what was read instead of waiting for the
    /// API (opening a storage reads its metadata). The store's keys are listed once, and only the
    /// records listed are read (the input record of the default store is read at once, beside the
    /// listing): the first read of one that is not listed is `None`, without an API call. When the
    /// keys cannot be listed, or are too many (over 1,000, one page of the listing), each record is read. A record written
    /// or deleted before it is read is read again, and so is the metadata of a store written to.
    pub fn prefetch_key_value_store<'a>(&self, store_id: &str, keys: impl IntoIterator<Item = &'a str>) {
        let input_key = (store_id == self.configuration.default_key_value_store_id)
            .then_some(self.configuration.input_key.as_str());
        self.prefetched_stores.prefetch(&self.client.key_value_store(store_id), store_id, keys, input_key);
    }

    /// Starts reading the metadata of the dataset `dataset_id` in the background, like
    /// [`prefetch_key_value_store`](Self::prefetch_key_value_store). It is read again once items
    /// were pushed.
    pub fn prefetch_dataset(&self, dataset_id: &str) {
        let dataset = self.client.dataset(dataset_id);
        self.prefetched_datasets.start(dataset_id.to_owned(), async move { dataset::get_metadata(&dataset).await });
    }

    /// How request queues are consumed (see [`RequestQueueAccess`]).
    pub fn request_queue_access(mut self, access: RequestQueueAccess) -> Self {
        self.request_queue_access = access;
        self
    }

    /// Keeps the run's default request queue in memory for `after`, and then moves it to the
    /// platform (a crawlee-rs `SpillingRequestQueueBackend`), so that a short run makes no request
    /// queue API calls. `None` (the default here; [`InitOptions`](crate::InitOptions) sets 30 s):
    /// the platform queue from the start.
    ///
    /// Only on the platform, and only for the default queue consumed by one client
    /// ([`RequestQueueAccess::Single`]): named and aliased queues, and shared ones, which other
    /// clients read, are on the platform from the start. At the switch, the handled requests are
    /// added to the platform queue as handled, so a resumed run still deduplicates them, the
    /// pending ones in their order, and those in progress finish there.
    /// [`spill_request_queue`](Self::spill_request_queue) moves the queue at once.
    ///
    /// A run whose default queue holds a request already (handled or not), as after a migration
    /// or a resurrection of a run that moved it, opens the platform queue directly. That is read
    /// with a listing of one request (consistent, unlike the queue's counters) before the queue is
    /// opened; [`check_default_request_queue`](Self::check_default_request_queue) starts it
    /// ahead.
    pub fn spill_default_request_queue_after(mut self, after: Option<Duration>) -> Self {
        self.spill_default_request_queue_after = after;
        self
    }

    /// Whether the default request queue starts in memory, once it is checked to be empty.
    fn spills_default_request_queue(&self) -> bool {
        self.spill_default_request_queue_after.is_some()
            && self.configuration.is_at_home
            && self.request_queue_access == RequestQueueAccess::Single
            && !self.configuration.default_request_queue_id.is_empty()
    }

    /// Starts reading, in the background, whether the default request queue holds a request
    /// already, which decides whether it starts in memory (see
    /// [`spill_default_request_queue_after`](Self::spill_default_request_queue_after)), so that
    /// opening it does not wait for the API. Does nothing when the queue cannot start in memory.
    pub fn check_default_request_queue(&self) {
        if !self.spills_default_request_queue() {
            return;
        }
        let (cell, check) = (self.default_queue_has_requests.clone(), self.default_queue_check());
        tokio::spawn(async move {
            cell.get_or_init(|| check).await;
        });
    }

    /// Lists one request of the default queue. A failure counts as a request: the platform queue
    /// is the safe side.
    fn default_queue_check(&self) -> impl std::future::Future<Output = bool> + Send + 'static {
        let client = self.client.request_queue(self.configuration.default_request_queue_id.clone());
        async move {
            let options =
                apify_client::clients::request_queue::ListRequestsOptions { limit: Some(1), ..Default::default() };
            match client.list_requests(options).await {
                Ok(page) => !page.items.is_empty(),
                Err(err) => {
                    tracing::warn!(
                        "Failed to read whether the default request queue holds requests, opening it on the \
                         platform: {err}"
                    );
                    true
                }
            }
        }
    }

    /// Moves the default request queue from memory to the platform now, if it is in memory: before
    /// the run migrates or ends, so that no request is lost.
    pub async fn spill_request_queue(&self) -> StorageResult<()> {
        let queue = self.spilling_queue.lock().clone();
        match queue {
            Some(queue) => queue.spill().await,
            None => Ok(()),
        }
    }

    /// Moves the default request queue to the platform if its time in memory is over. A queue
    /// checks that on each call, this is for one that nobody calls.
    pub async fn spill_request_queue_if_due(&self) -> StorageResult<()> {
        let queue = self.spilling_queue.lock().clone();
        if let Some(queue) = queue {
            queue.spill_if_due().await?;
        }
        Ok(())
    }

    /// The requests of the default queue that are in memory and not handled: what would be lost
    /// if the process ended now.
    pub fn unhandled_requests_in_memory(&self) -> usize {
        self.spilling_queue.lock().as_ref().map_or(0, |queue| queue.unhandled_in_memory())
    }

    /// The platform queue `id`, as this backend opens it.
    fn platform_request_queue(&self, id: &str) -> Arc<dyn RequestQueueBackend> {
        let drop_hook = self.drop_hook(StorageKind::RequestQueue, id);
        let client = self.client.request_queue(id).with_client_key(self.client_key.clone());
        match self.request_queue_access {
            RequestQueueAccess::Single => Arc::new(request_queue::ApifySingleRequestQueue::new(client, drop_hook)),
            RequestQueueAccess::Shared => {
                Arc::new(request_queue_shared::ApifySharedRequestQueue::new(client, drop_hook))
            }
        }
    }

    /// The default queue `id` in memory, moving to the platform after `after`, unless it holds a
    /// request already (a resumed run), or whether it does cannot be read.
    async fn spilling_request_queue(&self, id: &str, after: Duration) -> Option<Arc<SpillingRequestQueueBackend>> {
        // Waits for the check started ahead, if any.
        if *self.default_queue_has_requests.get_or_init(|| self.default_queue_check()).await {
            tracing::debug!("The default request queue holds requests already, opening it on the platform");
            return None;
        }
        let target = self.platform_request_queue(id);
        let options = SpillingOptions { spill_after: Some(after), max_requests: None };
        let queue =
            SpillingRequestQueueBackend::new(move || std::future::ready(Ok(target.clone())), options).with_id(id);
        Some(Arc::new(queue))
    }

    pub fn client(&self) -> &ApifyClient {
        &self.client
    }

    /// The rate-limited calls of [`client`](Self::client) (`client.stats.rateLimitErrors` in JS),
    /// also reported to autoscaling as [`StorageBackend::rate_limit_errors`].
    pub fn rate_limits(&self) -> &RateLimitCounter {
        &self.rate_limits
    }

    async fn get_exists(&self, id: &str, kind: StorageKind) -> StorageResult<Option<String>> {
        let found = match kind {
            StorageKind::Dataset => self.client.dataset(id).get().await.map_err(backend_error)?.map(|s| s.id),
            StorageKind::KeyValueStore => {
                self.client.key_value_store(id).get().await.map_err(backend_error)?.map(|s| s.id)
            }
            StorageKind::RequestQueue => {
                self.client.request_queue(id).get().await.map_err(backend_error)?.map(|s| s.id)
            }
        };
        Ok(found)
    }

    async fn get_or_create(&self, name: Option<&str>, kind: StorageKind) -> StorageResult<String> {
        let id = match kind {
            StorageKind::Dataset => self.client.datasets().get_or_create(name).await.map_err(backend_error)?.id,
            StorageKind::KeyValueStore => {
                self.client.key_value_stores().get_or_create(name).await.map_err(backend_error)?.id
            }
            StorageKind::RequestQueue => {
                self.client.request_queues().get_or_create(name).await.map_err(backend_error)?.id
            }
        };
        Ok(id)
    }

    async fn resolve_id(&self, identifier: &StorageIdentifier, kind: StorageKind) -> StorageResult<String> {
        let alias = match identifier {
            StorageIdentifier::Id(id) => return Ok(id.clone()),
            StorageIdentifier::Name(name) => {
                let key = (kind, name.clone());
                if let Some(id) = self.opened.lock().names.get(&key) {
                    return Ok(id.clone());
                }
                let id = self.get_or_create(Some(name), kind).await?;
                self.opened.lock().names.insert(key, id.clone());
                return Ok(id);
            }
            StorageIdentifier::Default => DEFAULT_STORAGE_ALIAS,
            StorageIdentifier::Alias(alias) => alias.as_str(),
        };
        if alias == DEFAULT_STORAGE_ALIAS {
            let default_id = match kind {
                StorageKind::Dataset => &self.configuration.default_dataset_id,
                StorageKind::KeyValueStore => &self.configuration.default_key_value_store_id,
                StorageKind::RequestQueue => &self.configuration.default_request_queue_id,
            };
            if !default_id.is_empty() {
                return Ok(default_id.clone());
            }
        }
        self.resolve_alias_id(alias, kind).await
    }

    /// The storage the Actor's schema declares for `alias` (`ACTOR_STORAGES_JSON`).
    fn alias_from_actor_storages(&self, alias: &str, kind: StorageKind) -> StorageResult<Option<String>> {
        let Some(json) = &self.configuration.actor_storages_json else { return Ok(None) };
        let storages: Value = serde_json::from_str(json).map_err(|_| {
            StorageError::InvalidArgument(format!("Failed to parse ACTOR_STORAGES_JSON environment variable: {json}"))
        })?;
        let key = match kind {
            StorageKind::Dataset => "datasets",
            StorageKind::KeyValueStore => "keyValueStores",
            StorageKind::RequestQueue => "requestQueues",
        };
        Ok(storages.get(key).and_then(|by_alias| by_alias.get(alias)).and_then(Value::as_str).map(str::to_owned))
    }

    /// The unnamed storage of `alias`, created on first use. Serialized, so one alias is one
    /// storage and the read-modify-write of the mapping record drops no entries.
    async fn resolve_alias_id(&self, alias: &str, kind: StorageKind) -> StorageResult<String> {
        // The credentials are part of the key: the same alias opened with two tokens is two storages.
        let key = format!("{},{alias},{}", kind_name(kind), self.credentials_hash);
        let mut aliases = self.aliases.lock().await;

        let store = self.alias_mapping_store();
        if aliases.persisted.is_none() {
            aliases.persisted = Some(match &store {
                Some(store) => read_alias_mapping(store).await?,
                None => Map::new(),
            });
        }
        // A known id can point at a storage deleted since it was resolved. The persisted id wins over
        // the declared one, as it only exists if the declared storage was gone.
        let known_id = match aliases.known.get(&key) {
            Some(id) => Some(id.clone()),
            None => match aliases.persisted.as_ref().and_then(|mapping| mapping.get(&key)).and_then(Value::as_str) {
                Some(id) => Some(id.to_owned()),
                None => self.alias_from_actor_storages(alias, kind)?,
            },
        };
        if let Some(id) = known_id
            && self.get_exists(&id, kind).await?.is_some()
        {
            aliases.known.insert(key, id.clone());
            return Ok(id);
        }

        let id = self.get_or_create(None, kind).await?;
        aliases.known.insert(key.clone(), id.clone());
        if let Some(store) = store {
            // Only costs a new storage after a migration when it fails, so it is not an error.
            match persist_alias_id(&store, &key, &id).await {
                Ok(mapping) => aliases.persisted = Some(mapping),
                Err(err) => tracing::warn!("Failed to persist the storage alias mapping: {err}"),
            }
        }
        Ok(id)
    }

    fn drop_hook(&self, kind: StorageKind, id: &str) -> DropHook {
        DropHook { opened: Arc::downgrade(&self.opened), kind, id: id.to_owned() }
    }

    /// The run's default key-value store, which keeps the alias mapping; only on the platform.
    fn alias_mapping_store(&self) -> Option<apify_client::clients::key_value_store::KeyValueStoreClient> {
        self.configuration
            .is_at_home
            .then(|| self.client.key_value_store(self.configuration.default_key_value_store_id.clone()))
    }
}

async fn read_alias_mapping(
    store: &apify_client::clients::key_value_store::KeyValueStoreClient,
) -> StorageResult<Map<String, Value>> {
    let record = store.get_record(ALIAS_MAPPING_RECORD_KEY).await.map_err(backend_error)?;
    Ok(record.and_then(|record| serde_json::from_slice(&record.value).ok()).unwrap_or_default())
}

/// Reads the record again first, so entries written by another backend of this run are kept.
async fn persist_alias_id(
    store: &apify_client::clients::key_value_store::KeyValueStoreClient,
    key: &str,
    id: &str,
) -> StorageResult<Map<String, Value>> {
    let mut mapping = read_alias_mapping(store).await?;
    mapping.insert(key.to_owned(), Value::String(id.to_owned()));
    store.set_record_json(ALIAS_MAPPING_RECORD_KEY, &mapping).await.map_err(backend_error)?;
    Ok(mapping)
}

#[async_trait]
impl StorageBackend for ApifyStorageBackend {
    async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>> {
        let id = self.resolve_id(id, StorageKind::Dataset).await?;
        let mut opened = self.opened.lock();
        let backend = opened.datasets.entry(id.clone()).or_insert_with(|| {
            let drop_hook = self.drop_hook(StorageKind::Dataset, &id);
            Arc::new(dataset::ApifyDataset {
                client: self.client.dataset(id.clone()),
                id: id.clone(),
                drop_hook,
                prefetched: self.prefetched_datasets.clone(),
            })
        });
        Ok(backend.clone())
    }

    async fn create_key_value_store_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn KeyValueStoreBackend>> {
        let id = self.resolve_id(id, StorageKind::KeyValueStore).await?;
        let mut opened = self.opened.lock();
        let backend = opened.key_value_stores.entry(id.clone()).or_insert_with(|| {
            let drop_hook = self.drop_hook(StorageKind::KeyValueStore, &id);
            Arc::new(key_value_store::ApifyKeyValueStore {
                client: self.client.key_value_store(id.clone()),
                id: id.clone(),
                drop_hook,
                prefetched: self.prefetched_stores.clone(),
            })
        });
        Ok(backend.clone())
    }

    async fn create_request_queue_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn RequestQueueBackend>> {
        let id = self.resolve_id(id, StorageKind::RequestQueue).await?;
        if let Some(opened) = self.opened.lock().request_queues.get(&id) {
            return Ok(opened.clone());
        }
        let spilling = match self.spill_default_request_queue_after {
            Some(after) if self.spills_default_request_queue() && id == self.configuration.default_request_queue_id => {
                self.spilling_request_queue(&id, after).await
            }
            _ => None,
        };
        let mut opened = self.opened.lock();
        // Another call may have opened it meanwhile.
        let backend = opened.request_queues.entry(id.clone()).or_insert_with(|| match spilling {
            Some(spilling) => {
                *self.spilling_queue.lock() = Some(spilling.clone());
                spilling
            }
            None => self.platform_request_queue(&id),
        });
        Ok(backend.clone())
    }

    /// Whether a storage has the id or the fully qualified `username/name` `identifier`. The API
    /// never finds a storage by a plain name, which crawlee then opens as a name.
    async fn storage_exists(&self, identifier: &str, kind: StorageKind) -> StorageResult<bool> {
        Ok(self.get_exists(identifier, kind).await?.is_some())
    }

    // `purge` keeps the default no-op: the platform gives every run empty default storages.

    fn rate_limit_errors(&self) -> Vec<u64> {
        self.rate_limits.by_attempt()
    }
}

/// The storage backend of an Actor: [`ApifyStorageBackend`] on the platform, `local` elsewhere,
/// except for storages opened with `force_cloud`.
pub struct SmartStorageBackend {
    cloud: Arc<dyn StorageBackend>,
    local: Arc<dyn StorageBackend>,
    configuration: Arc<Configuration>,
}

impl SmartStorageBackend {
    pub fn new(
        configuration: Arc<Configuration>,
        cloud: Arc<dyn StorageBackend>,
        local: Arc<dyn StorageBackend>,
    ) -> Self {
        SmartStorageBackend { cloud, local, configuration }
    }

    /// The local backend of an Actor: files under the storage directory (see
    /// [`crawlee::Configuration::storage_dir`]) with the input adopted from `INPUT` or
    /// `INPUT.json` and kept on purge, or memory when storage is not persisted.
    pub fn local_backend(configuration: &Configuration) -> Arc<dyn StorageBackend> {
        if configuration.crawlee.persist_storage {
            Arc::new(
                crawlee::core::FileSystemStorageBackend::new(configuration.crawlee.storage_dir.clone())
                    .with_input_keys(["INPUT", configuration.input_key.as_str()]),
            )
        } else {
            Arc::new(crawlee::core::MemoryStorageBackend::new())
        }
    }

    /// The backend of an Actor configured by `configuration`.
    pub fn for_configuration(configuration: Arc<Configuration>) -> Self {
        let cloud = Arc::new(ApifyStorageBackend::new(configuration.clone()));
        let local = Self::local_backend(&configuration);
        SmartStorageBackend::new(configuration, cloud, local)
    }

    /// The backend storages are opened through: the cloud one on the platform or with
    /// `force_cloud` (which needs a token), the local one otherwise.
    pub fn suitable(&self, force_cloud: bool) -> StorageResult<&Arc<dyn StorageBackend>> {
        if self.configuration.is_at_home {
            return Ok(&self.cloud);
        }
        if !force_cloud {
            return Ok(&self.local);
        }
        if self.configuration.token.is_none() {
            return Err(StorageError::InvalidArgument(
                "In order to use the Apify cloud storage from your computer, you need to provide an Apify token \
                 using the APIFY_TOKEN environment variable."
                    .to_owned(),
            ));
        }
        Ok(&self.cloud)
    }

    fn current(&self) -> &dyn StorageBackend {
        if self.configuration.is_at_home { self.cloud.as_ref() } else { self.local.as_ref() }
    }
}

#[async_trait]
impl StorageBackend for SmartStorageBackend {
    async fn create_dataset_backend(&self, id: &StorageIdentifier) -> StorageResult<Arc<dyn DatasetBackend>> {
        self.current().create_dataset_backend(id).await
    }

    async fn create_key_value_store_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn KeyValueStoreBackend>> {
        self.current().create_key_value_store_backend(id).await
    }

    async fn create_request_queue_backend(
        &self,
        id: &StorageIdentifier,
    ) -> StorageResult<Arc<dyn RequestQueueBackend>> {
        self.current().create_request_queue_backend(id).await
    }

    async fn storage_exists(&self, id: &str, kind: StorageKind) -> StorageResult<bool> {
        self.current().storage_exists(id, kind).await
    }

    async fn purge(&self) -> StorageResult<()> {
        self.current().purge().await
    }

    async fn teardown(&self) -> StorageResult<()> {
        self.current().teardown().await
    }

    fn rate_limit_errors(&self) -> Vec<u64> {
        self.current().rate_limit_errors()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_hash_matches_the_js_sdk() {
        // createHash('sha256').update('https://api.apify.com/v2' + 'token').digest('hex').slice(0, 8)
        let configuration = Arc::new(Configuration { token: Some("token".to_owned()), ..Configuration::default() });
        let backend = ApifyStorageBackend::new(configuration);
        assert_eq!(backend.credentials_hash, "8659e64f");
        assert_eq!(backend.client_key.len(), MAX_CLIENT_KEY_LENGTH);
    }

    /// The run's own token is identified by its user, which a migration keeps; another token by
    /// itself.
    #[test]
    fn the_run_token_is_identified_by_its_user() {
        let hash = |token: &str| {
            let user = Some("user-1".to_owned());
            let configuration = Configuration { token: Some(token.to_owned()), user_id: user, ..Default::default() };
            ApifyStorageBackend::new(Arc::new(configuration)).credentials_hash
        };
        assert_eq!(hash("token"), hash("migrated-token"));
        // createHash('sha256').update('https://api.apify.com/v2' + 'user-1').digest('hex').slice(0, 8)
        let expected = Sha256::digest("https://api.apify.com/v2user-1");
        assert_eq!(hash("token"), expected.iter().take(4).map(|byte| format!("{byte:02x}")).collect::<String>());
        let configuration = Arc::new(Configuration {
            token: Some("token".to_owned()),
            user_id: Some("user-1".to_owned()),
            ..Configuration::default()
        });
        let other = ApifyStorageBackend::with_token(configuration, Some("token".to_owned() + "-other"));
        assert_ne!(other.credentials_hash, hash("token"));
    }
}
