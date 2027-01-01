//! The platform storages through the crawlee-rs frontends, against a fake Apify API.

mod common;

use std::sync::Arc;

use apify::{ApifyStorageBackend, Configuration, SmartStorageBackend};
use crawlee::core::RequestLoader as _;
use crawlee::core::request::unique_key_to_request_id;
use crawlee::core::storage::backend::StorageKind;
use crawlee::{RequestManager, Services, StorageIdentifier};
use serde_json::{Value, json};

use common::{DEFAULT_DATASET, DEFAULT_QUEUE, DEFAULT_STORE, FakeApi, TOKEN};

fn configuration(api: &FakeApi, is_at_home: bool) -> Arc<Configuration> {
    Arc::new(Configuration {
        is_at_home,
        token: Some(TOKEN.to_owned()),
        api_base_url: api.url.clone(),
        api_public_base_url: api.url.clone(),
        default_dataset_id: DEFAULT_DATASET.to_owned(),
        default_key_value_store_id: DEFAULT_STORE.to_owned(),
        default_request_queue_id: DEFAULT_QUEUE.to_owned(),
        actor_run_id: Some("run-1".to_owned()),
        ..Configuration::default()
    })
}

fn services(api: &FakeApi) -> Services {
    Services::new(Arc::new(ApifyStorageBackend::new(configuration(api, true))))
}

#[tokio::test]
async fn dataset_items_are_pushed_in_order() {
    let api = FakeApi::start().await;
    let dataset = services(&api).open_dataset(&StorageIdentifier::Default).await.unwrap();

    dataset.push_data(&json!({ "n": 0 })).await.unwrap();
    // Large enough to be sent compressed.
    let many: Vec<Value> = (1..=100).map(|n| json!({ "n": n, "text": "lorem ipsum ".repeat(10) })).collect();
    dataset.push_data(&many).await.unwrap();

    let stored = api.dataset_items(DEFAULT_DATASET);
    assert_eq!(stored.len(), 101);
    assert!(stored.iter().enumerate().all(|(n, item)| item["n"] == n));

    let items: Vec<Value> = dataset.export(&Default::default()).await.unwrap();
    assert_eq!(items, stored);
    let info = dataset.get_info().await.unwrap();
    assert_eq!((info.id.as_str(), info.item_count), (DEFAULT_DATASET, 101));
    assert!(dataset.backend().purge().await.is_err(), "purging is not supported on the platform");
}

#[tokio::test]
async fn a_page_of_items_reports_the_limit_and_order_of_the_api() {
    let api = FakeApi::start().await;
    let dataset = services(&api).open_dataset(&StorageIdentifier::Default).await.unwrap();
    dataset.push_data(&[json!({ "n": 0 }), json!({ "n": 1 })]).await.unwrap();
    let page = dataset.backend().get_data(Default::default()).await.unwrap();
    // No limit asked: the API's own, as JS reports it.
    assert_eq!((page.limit, page.desc, page.items.len()), (Some(u32::MAX as usize), false, 2));
}

#[tokio::test]
async fn storage_metadata_carries_the_whole_platform_resource() {
    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let info = queue.get_info().await.unwrap();
    assert_eq!((info.extra["userId"].as_str(), info.extra["stats"]["readCount"].as_u64()), (Some("user"), Some(1)));
    assert_eq!(info.extra["hadMultipleClients"], false);
    assert!(!info.extra.contains_key("totalRequestCount"), "the named fields are not repeated");
}

#[tokio::test]
async fn key_value_store_records_keep_their_bytes_and_content_type() {
    let api = FakeApi::start().await;
    let store = services(&api).open_key_value_store(&StorageIdentifier::Default).await.unwrap();

    store.set_value("OUTPUT", &json!({ "ok": true })).await.unwrap();
    store.set_text("notes", "hello").await.unwrap();
    let (bytes, content_type) = api.record(DEFAULT_STORE, "OUTPUT").unwrap();
    assert_eq!(serde_json::from_slice::<Value>(&bytes).unwrap(), json!({ "ok": true }));
    assert!(content_type.starts_with("application/json"), "{content_type}");

    assert_eq!(store.get_value::<Value>("OUTPUT").await.unwrap(), Some(json!({ "ok": true })));
    assert_eq!(store.get_text("notes").await.unwrap().as_deref(), Some("hello"));
    assert_eq!(store.get_value::<Value>("missing").await.unwrap(), None);
    let keys: Vec<String> = store.keys(None).await.unwrap();
    assert_eq!(keys, ["OUTPUT", "notes"]);

    store.delete_value("notes").await.unwrap();
    assert!(!store.record_exists("notes").await.unwrap());
    assert!(store.record_exists("OUTPUT").await.unwrap());
    let url = store.get_public_url("OUTPUT").await.unwrap().unwrap();
    assert_eq!(url, format!("{}/v2/key-value-stores/{DEFAULT_STORE}/records/OUTPUT", api.url));
}

/// Records an Actor may have saved in an earlier container of its run, read ahead.
const STATE_KEYS: [&str; 10] =
    ["STATE-0", "STATE-1", "STATE-2", "STATE-3", "STATE-4", "STATE-5", "STATE-6", "STATE-7", "STATE-8", "STATE-9"];

/// The default store, with the input and [`STATE_KEYS`] read ahead as `Actor::init` reads them.
async fn prefetched_store(api: &FakeApi) -> crawlee::KeyValueStore {
    let backend = ApifyStorageBackend::new(configuration(api, true));
    backend.prefetch_key_value_store(DEFAULT_STORE, std::iter::once("INPUT").chain(STATE_KEYS));
    Services::new(Arc::new(backend)).open_key_value_store(&StorageIdentifier::Default).await.unwrap()
}

/// The key-value store calls made so far, sorted.
fn store_calls(api: &FakeApi) -> Vec<String> {
    let mut calls: Vec<String> =
        api.calls().into_iter().filter(|call| call.contains("/v2/key-value-stores/")).collect();
    calls.sort();
    calls
}

const LISTING: &str = "GET /v2/key-value-stores/default-store/keys";

#[tokio::test]
async fn a_fresh_run_lists_the_store_once_instead_of_reading_each_missing_record() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "INPUT", br#"{"a":1}"#, "application/json");
    let store = prefetched_store(&api).await;

    assert_eq!(store.get_value::<Value>("INPUT").await.unwrap(), Some(json!({ "a": 1 })));
    for key in STATE_KEYS {
        assert_eq!(store.get_value::<Value>(key).await.unwrap(), None, "{key}");
    }
    let expected =
        ["GET /v2/key-value-stores/default-store", LISTING, "GET /v2/key-value-stores/default-store/records/INPUT"];
    assert_eq!(store_calls(&api), expected);
}

#[tokio::test]
async fn the_listed_records_are_read_at_once_after_the_listing_and_the_others_answered_locally() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "STATE-3", b"3", "text/plain");
    api.put_record(DEFAULT_STORE, "STATE-7", b"7", "text/plain");
    let slow = std::time::Duration::from_millis(300);
    api.delay(LISTING, slow);
    api.delay("GET /v2/key-value-stores/default-store/records/STATE", slow);
    let started = std::time::Instant::now();
    let store = prefetched_store(&api).await;

    for key in STATE_KEYS {
        let expected = ["STATE-3", "STATE-7"].contains(&key).then(|| key[6..].to_owned());
        assert_eq!(store.get_text(key).await.unwrap(), expected, "{key}");
    }
    // The listing, then both reads at the same time: 600 ms, where one after another takes 900.
    let elapsed = started.elapsed();
    assert!(elapsed < std::time::Duration::from_millis(850), "{elapsed:?}");
    let calls = api.calls();
    let listed_at = calls.iter().position(|call| call == LISTING).unwrap();
    let reads: Vec<usize> =
        calls.iter().enumerate().filter(|(_, call)| call.contains("/records/STATE")).map(|(at, _)| at).collect();
    assert_eq!(reads.len(), 2, "{calls:?}");
    assert!(reads.iter().all(|&at| at > listed_at), "{calls:?}");
    // The input, not in the store, was read too, and nothing else.
    assert_eq!(api.count_calls("GET /v2/key-value-stores/default-store/records/"), 3, "{calls:?}");
}

#[tokio::test]
async fn a_record_written_or_deleted_after_the_listing_is_read_from_the_api() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "STATE-1", b"1", "text/plain");
    let store = prefetched_store(&api).await;
    // Answered from the listing.
    assert_eq!(store.get_text("STATE-2").await.unwrap(), None);

    store.set_text("STATE-0", "0").await.unwrap();
    assert_eq!(store.get_text("STATE-0").await.unwrap().as_deref(), Some("0"));
    store.delete_value("STATE-1").await.unwrap();
    assert_eq!(store.get_text("STATE-1").await.unwrap(), None);
    assert_eq!(api.count_calls("GET /v2/key-value-stores/default-store/records/STATE-0"), 1);
    assert_eq!(api.count_calls(LISTING), 1);
}

#[tokio::test]
async fn a_failing_listing_falls_back_to_reading_each_record() {
    let api = FakeApi::start().await;
    api.put_record(DEFAULT_STORE, "STATE-3", b"3", "text/plain");
    api.fail_next(LISTING, 1, axum::http::StatusCode::FORBIDDEN);
    let store = prefetched_store(&api).await;

    for key in STATE_KEYS {
        let expected = (key == "STATE-3").then(|| "3".to_owned());
        assert_eq!(store.get_text(key).await.unwrap(), expected, "{key}");
        let read = format!("GET /v2/key-value-stores/default-store/records/{key}");
        assert_eq!(api.count_calls(&read), 1, "{key}");
    }
    assert_eq!(api.count_calls(LISTING), 1);
}

#[tokio::test]
async fn a_store_with_more_keys_than_the_listing_covers_falls_back_to_reading_each_record() {
    let api = FakeApi::start().await;
    // More than the one page of a thousand keys the listing reads.
    for n in 0..1_000 {
        api.put_record(DEFAULT_STORE, &format!("item-{n:05}"), b"x", "text/plain");
    }
    api.put_record(DEFAULT_STORE, "STATE-3", b"3", "text/plain");
    let store = prefetched_store(&api).await;

    for key in STATE_KEYS {
        let expected = (key == "STATE-3").then(|| "3".to_owned());
        assert_eq!(store.get_text(key).await.unwrap(), expected, "{key}");
        let read = format!("GET /v2/key-value-stores/default-store/records/{key}");
        assert_eq!(api.count_calls(&read), 1, "{key}");
    }
    assert_eq!(api.count_calls(LISTING), 1, "one page, not the next ones");
}

#[tokio::test]
async fn names_and_aliases_resolve_to_platform_storages() {
    let api = FakeApi::start().await;
    let backend = ApifyStorageBackend::new(configuration(&api, true));
    let services = Services::new(Arc::new(backend));

    let named = services.open_dataset(&StorageIdentifier::name("results")).await.unwrap();
    let again = services.open_dataset(&StorageIdentifier::name("results")).await.unwrap();
    assert_eq!(named.get_info().await.unwrap().id, again.get_info().await.unwrap().id);
    assert_eq!(named.get_info().await.unwrap().name.as_deref(), Some("results"));

    let scratch = services.open_dataset(&StorageIdentifier::alias("scratch")).await.unwrap();
    let scratch_id = scratch.get_info().await.unwrap().id;
    assert_eq!(scratch.get_info().await.unwrap().name, None, "aliased storages are unnamed");
    let calls = api.count_calls("POST /v2/datasets");
    let reopened = services.open_dataset(&StorageIdentifier::alias("scratch")).await.unwrap();
    assert_eq!(reopened.get_info().await.unwrap().id, scratch_id);
    assert_eq!(api.count_calls("POST /v2/datasets"), calls, "resolved once per process");

    // The mapping survives a migration: a new process reopens the same storage.
    let (mapping, _) = api.record(DEFAULT_STORE, "APIFY_STORAGE_ALIASES_MAPPING").unwrap();
    let mapping: Value = serde_json::from_slice(&mapping).unwrap();
    assert_eq!(mapping.as_object().unwrap().len(), 1);
    let migrated = Services::new(Arc::new(ApifyStorageBackend::new(configuration(&api, true))));
    let after = migrated.open_dataset(&StorageIdentifier::alias("scratch")).await.unwrap();
    assert_eq!(after.get_info().await.unwrap().id, scratch_id);

    // Unless the storage was deleted in the meantime.
    api.delete_dataset(&scratch_id);
    let fresh_backend = Arc::new(ApifyStorageBackend::new(configuration(&api, true)));
    let fresh = Services::new(fresh_backend.clone());
    let recreated = fresh.open_dataset(&StorageIdentifier::alias("scratch")).await.unwrap();
    assert_ne!(recreated.get_info().await.unwrap().id, scratch_id);

    // Also when it was deleted after this process resolved it. `Services` hands back the instance it
    // already opened, as `StorageInstanceManager` does in JS, so ask the backend.
    use crawlee::core::StorageBackend as _;
    let recreated_id = recreated.get_info().await.unwrap().id;
    api.delete_dataset(&recreated_id);
    let reopened = fresh_backend.create_dataset_backend(&StorageIdentifier::alias("scratch")).await.unwrap();
    assert_ne!(reopened.get_metadata().await.unwrap().id, recreated_id);

    // `__default__` is the default storage.
    let default = fresh.open_dataset(&StorageIdentifier::alias("__default__")).await.unwrap();
    assert_eq!(default.get_info().await.unwrap().id, DEFAULT_DATASET);
}

#[tokio::test]
async fn a_storage_opened_again_is_the_same_storage() {
    let api = FakeApi::start().await;
    api.set_head_lag(3);
    let services = services(&api);

    // Start URLs added through one handle are fetched through another, before the platform head shows them.
    let start = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    start.add_requests(vec!["https://a.test/start".into()], false).await.unwrap();
    let crawler = services.open_request_queue(&StorageIdentifier::id(DEFAULT_QUEUE)).await.unwrap();
    assert!(Arc::ptr_eq(start.backend(), crawler.backend()));
    assert_eq!(crawler.fetch_next_request().await.unwrap().unwrap().url, "https://a.test/start");

    // A named storage is looked up once.
    let named = services.open_dataset(&StorageIdentifier::name("results")).await.unwrap();
    let again = services.open_dataset(&StorageIdentifier::name("results")).await.unwrap();
    assert!(named.same_storage(&again));
    assert_eq!(api.count_calls("POST /v2/datasets"), 1);
    let id = named.get_info().await.unwrap().id;
    let by_id = services.open_dataset(&StorageIdentifier::id(id.clone())).await.unwrap();
    assert!(named.same_storage(&by_id));

    // Until it is dropped.
    named.drop_storage().await.unwrap();
    let recreated = services.open_dataset(&StorageIdentifier::name("results")).await.unwrap();
    assert!(!recreated.same_storage(&again));
    assert_eq!(api.count_calls("POST /v2/datasets"), 2);
    assert_ne!(recreated.get_info().await.unwrap().id, id);
}

#[tokio::test]
async fn aliases_declared_in_the_actor_schema_and_off_the_platform() {
    let api = FakeApi::start().await;
    let declared = Arc::new(Configuration {
        actor_storages_json: Some(format!(r#"{{"datasets": {{"products": "{DEFAULT_DATASET}"}}}}"#)),
        ..(*configuration(&api, true)).clone()
    });
    let services = Services::new(Arc::new(ApifyStorageBackend::new(declared)));
    let products = services.open_dataset(&StorageIdentifier::alias("products")).await.unwrap();
    assert_eq!(products.get_info().await.unwrap().id, DEFAULT_DATASET);

    // A declared storage that was deleted is replaced, and the replacement is remembered.
    api.delete_dataset(DEFAULT_DATASET);
    let replaced = Services::new(Arc::new(ApifyStorageBackend::new(Arc::new(Configuration {
        actor_storages_json: Some(format!(r#"{{"datasets": {{"products": "{DEFAULT_DATASET}"}}}}"#)),
        ..(*configuration(&api, true)).clone()
    }))));
    let replacement = replaced.open_dataset(&StorageIdentifier::alias("products")).await.unwrap();
    let replacement_id = replacement.get_info().await.unwrap().id;
    assert_ne!(replacement_id, DEFAULT_DATASET);

    // Off the platform (a `force_cloud` storage), aliases are not remembered.
    let mapping = api.record(DEFAULT_STORE, "APIFY_STORAGE_ALIASES_MAPPING");
    let local = Services::new(Arc::new(ApifyStorageBackend::new(configuration(&api, false))));
    local.open_dataset(&StorageIdentifier::alias("scratch")).await.unwrap();
    assert_eq!(api.record(DEFAULT_STORE, "APIFY_STORAGE_ALIASES_MAPPING"), mapping);

    let backend = ApifyStorageBackend::new(configuration(&api, false));
    use crawlee::core::StorageBackend as _;
    assert!(backend.storage_exists(&replacement_id, StorageKind::Dataset).await.unwrap());
    assert!(!backend.storage_exists(DEFAULT_DATASET, StorageKind::Dataset).await.unwrap());
}

/// A fully qualified `username/name` finds the storage, which is then opened by it, as in JS.
#[tokio::test]
async fn a_storage_is_opened_by_its_fully_qualified_name() {
    use crawlee::core::StorageBackend as _;
    let api = FakeApi::start().await;
    let services = Services::new(Arc::new(ApifyStorageBackend::new(configuration(&api, true))));
    let named = services.open_dataset(&StorageIdentifier::name("things")).await.unwrap();
    let named_id = named.get_info().await.unwrap().id;

    let backend = ApifyStorageBackend::new(configuration(&api, true));
    assert!(backend.storage_exists("someone/things", StorageKind::Dataset).await.unwrap());
    let qualified = services.open_dataset(&StorageIdentifier::id("someone/things")).await.unwrap();
    qualified.push_data(&serde_json::json!({ "n": 1 })).await.unwrap();
    assert_eq!(named.get_info().await.unwrap().item_count, 1, "{named_id} got the item");
}

#[tokio::test]
async fn request_queue_serves_its_own_requests_from_the_local_cache() {
    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();

    let urls = ["https://a.test/1", "https://a.test/2", "https://a.test/3"];
    queue.add_requests(urls.iter().map(|url| (*url).into()).collect(), false).await.unwrap();
    api.clear_calls();

    let mut fetched = Vec::new();
    while let Some(mut request) = queue.fetch_next_request().await.unwrap() {
        fetched.push(request.url.clone());
        queue.mark_request_as_handled(&mut request).await.unwrap();
    }
    assert_eq!(fetched, urls);
    assert!(queue.backend().is_finished().await.unwrap());
    assert_eq!(api.count_calls("GET /v2/request-queues/default-queue/requests/"), 0, "no request was fetched by id");
    assert_eq!(api.count_calls("PUT /v2/request-queues/default-queue/requests/"), 3);

    let stored = api.queue_request(DEFAULT_QUEUE, fetched_id(&queue, urls[0]).await.as_str()).unwrap();
    assert!(stored["handledAt"].is_string());
    let info = queue.get_info().await.unwrap();
    assert_eq!((info.total_request_count, info.handled_request_count, info.pending_request_count), (3, 3, 0));

    // Adding a handled request again costs no write. As in Crawlee for JS, the cache keeps what
    // the platform answered to the mark (whether it was handled before), so it says `false`.
    api.clear_calls();
    let again = queue.add_requests(vec!["https://a.test/1".into()], true).await.unwrap();
    assert!(again.processed_requests[0].was_already_present);
    assert!(!again.processed_requests[0].was_already_handled);
    assert_eq!(api.count_calls("POST"), 0);
}

async fn fetched_id(queue: &crawlee::RequestQueue, unique_key: &str) -> String {
    queue.get_request(unique_key).await.unwrap().unwrap().id.unwrap()
}

#[tokio::test]
async fn a_lagging_head_does_not_finish_the_queue_early() {
    let api = FakeApi::start().await;
    api.set_head_lag(3);
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();

    queue.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
    let mut first = queue.fetch_next_request().await.unwrap().unwrap();
    // The platform head does not show the requests yet, the local estimate does.
    assert!(!queue.backend().is_finished().await.unwrap());
    queue.mark_request_as_handled(&mut first).await.unwrap();

    // A reclaimed request goes back to the local head right away.
    let second = queue.fetch_next_request().await.unwrap().unwrap();
    queue.reclaim_request(&second, false).await.unwrap();
    assert!(!queue.backend().is_finished().await.unwrap());
    let mut second = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(second.url, "https://a.test/2");
    queue.mark_request_as_handled(&mut second).await.unwrap();
    assert!(queue.backend().is_finished().await.unwrap());
}

/// The readiness check of the crawler: `is_empty`, then `is_finished` of the backend.
async fn check_readiness(queue: &crawlee::RequestQueue) -> (bool, bool) {
    (queue.backend().is_empty().await.unwrap(), queue.backend().is_finished().await.unwrap())
}

const HEAD: &str = "GET /v2/request-queues/default-queue/head";

#[tokio::test]
async fn a_queue_this_client_filled_is_not_listed_until_nothing_is_left() {
    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let urls: Vec<String> = (0..300).map(|n| format!("https://a.test/{n}")).collect();
    queue.add_requests(urls.iter().map(|url| url.as_str().into()).collect(), false).await.unwrap();

    // Everything in progress, the local head empty: the queue had no other requests when this
    // client first added to it, so it knows there is nothing more to fetch.
    let mut in_progress = Vec::new();
    while let Some(request) = queue.fetch_next_request().await.unwrap() {
        in_progress.push(request);
        assert!(!check_readiness(&queue).await.1);
    }
    assert_eq!(in_progress.len(), 300);
    assert_eq!(check_readiness(&queue).await, (true, false));
    assert_eq!(api.count_calls(HEAD), 0, "no head listing while requests are in progress");

    for request in &mut in_progress {
        queue.mark_request_as_handled(request).await.unwrap();
    }
    assert_eq!(check_readiness(&queue).await, (true, true));
    assert_eq!(api.count_calls(HEAD), 0, "the end needs no head listing");
}

const LIST: &str = "GET /v2/request-queues/default-queue/requests";

fn count_exact(api: &FakeApi, call: &str) -> usize {
    api.calls().iter().filter(|made| *made == call).count()
}

#[tokio::test]
async fn requests_in_the_queue_before_the_run_are_listed_once() {
    let api = FakeApi::start().await;
    for n in 0..250 {
        api.add_request(DEFAULT_QUEUE, &format!("https://before.test/{n}"));
    }
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();

    let (mut fetched, mut readiness) = (0, (false, false));
    while let Some(mut request) = queue.fetch_next_request().await.unwrap() {
        fetched += 1;
        queue.mark_request_as_handled(&mut request).await.unwrap();
        readiness = check_readiness(&queue).await;
    }
    assert_eq!(fetched, 251);
    assert_eq!(readiness, (true, true));
    // The prefetch that deduplicates, then the pending requests.
    assert_eq!(count_exact(&api, LIST), 2);
    assert_eq!(api.count_calls(HEAD), 0, "the end needs no head listing");
}

/// A head listing returns at most 1,000 requests, the requests in progress included, so it could
/// never show the rest of a queue with 1,000 requests in progress.
#[tokio::test]
async fn a_resurrected_run_gets_every_pending_request_whatever_is_in_progress() {
    let api = FakeApi::start().await;
    let urls: Vec<String> = (0..1500).map(|n| format!("https://before.test/{n}")).collect();
    for url in &urls {
        api.add_request(DEFAULT_QUEUE, url);
    }
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    // The run adds its start requests again.
    queue.add_requests(urls[..10].iter().map(|url| url.as_str().into()).collect(), false).await.unwrap();

    let mut in_progress = Vec::new();
    while let Some(request) = queue.fetch_next_request().await.unwrap() {
        in_progress.push(request);
        assert!(!check_readiness(&queue).await.1);
    }
    assert_eq!(in_progress.len(), 1500, "all of them in progress at once");
    assert_eq!(api.count_calls(HEAD), 0);
    // The prefetch (1,000 of 1,500), then the pending requests in pages of 500.
    assert_eq!(count_exact(&api, LIST), 4);
    assert_eq!(api.count_calls("GET /v2/request-queues/default-queue/requests/"), 0, "listed with their data");

    for request in &mut in_progress {
        queue.mark_request_as_handled(request).await.unwrap();
    }
    assert_eq!(check_readiness(&queue).await, (true, true));
    assert_eq!(api.count_calls(HEAD), 0, "the end needs no head listing");
}

/// The first page is served as soon as it is listed; the next ones are listed in the background
/// while the local head still has requests. On more than one thread, as the crawler runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pending_requests_are_listed_ahead_in_the_background() {
    let api = FakeApi::start().await;
    for n in 0..1200 {
        api.add_request(DEFAULT_QUEUE, &format!("https://before.test/{n}"));
    }
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    api.delay(LIST, std::time::Duration::from_millis(500));

    let mut in_progress = vec![queue.fetch_next_request().await.unwrap().unwrap()];
    assert_eq!(count_exact(&api, LIST), 1, "one page before the first request");
    // The next page is listed in the background: these come from the local head right away.
    let started = std::time::Instant::now();
    for _ in 0..400 {
        in_progress.push(queue.fetch_next_request().await.unwrap().unwrap());
    }
    assert!(started.elapsed() < std::time::Duration::from_millis(250), "{:?}", started.elapsed());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(count_exact(&api, LIST), 2, "the next page is on its way");

    while let Some(request) = queue.fetch_next_request().await.unwrap() {
        in_progress.push(request);
    }
    assert_eq!(in_progress.len(), 1200);
    assert_eq!(count_exact(&api, LIST), 3, "three pages of 500");
    let mut urls: Vec<String> = in_progress.iter().map(|request| request.url.clone()).collect();
    urls.sort();
    urls.dedup();
    assert_eq!(urls.len(), 1200, "each request once");
}

/// This client owns the queue: requests other clients add once it knows every request are not
/// fetched; those already in the queue are, through the listing of the pending requests.
#[tokio::test]
async fn requests_others_add_are_fetched_only_until_this_client_knows_the_queue() {
    let api = FakeApi::start().await;
    api.add_request(DEFAULT_QUEUE, "https://other.test/before");
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let mut request = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(request.url, "https://other.test/before");
    assert_eq!(api.count_calls("GET /v2/request-queues/default-queue/requests/"), 0, "listed with its data");
    queue.mark_request_as_handled(&mut request).await.unwrap();
    assert!(queue.backend().is_finished().await.unwrap());

    api.add_request(DEFAULT_QUEUE, "https://other.test/after");
    assert_eq!(check_readiness(&queue).await, (true, true), "the queue is this client's");
    assert!(queue.fetch_next_request().await.unwrap().is_none());
    assert_eq!(api.count_calls(HEAD), 0);

    // Marking a request the queue does not have does not add it.
    let mut unknown = crawlee::Request::new("https://unknown.test");
    assert_eq!(queue.mark_request_as_handled(&mut unknown).await.unwrap(), None);
    assert!(
        api.queue_request(DEFAULT_QUEUE, &crawlee::core::request::unique_key_to_request_id("https://unknown.test"))
            .is_none()
    );
}

#[tokio::test]
async fn a_resurrected_run_deduplicates_from_the_prefetched_queue() {
    let api = FakeApi::start().await;
    {
        let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
        queue.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
        let mut first = queue.fetch_next_request().await.unwrap().unwrap();
        queue.mark_request_as_handled(&mut first).await.unwrap();
    }

    // The next run adds the same start URLs.
    api.clear_calls();
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let result = queue.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
    assert!(result.processed_requests.iter().all(|processed| processed.was_already_present));
    assert!(result.processed_requests[0].was_already_handled);
    assert_eq!(api.count_calls("POST"), 0, "deduplicated without writes");

    let mut request = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(request.url, "https://a.test/2");
    queue.mark_request_as_handled(&mut request).await.unwrap();
    assert!(queue.backend().is_finished().await.unwrap());
}

#[tokio::test]
async fn rate_limited_calls_are_retried_and_counted_by_attempt() {
    let api = FakeApi::start().await;
    let backend = Arc::new(ApifyStorageBackend::new(configuration(&api, true)));
    let services = Services::new(backend.clone());
    let dataset = services.open_dataset(&StorageIdentifier::Default).await.unwrap();

    api.rate_limit_next(2);
    dataset.push_data(&json!({ "a": 1 })).await.unwrap();
    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 1);
    assert_eq!(backend.rate_limits().by_attempt(), [1, 1]);
    // The storage load signal of autoscaling sees them (`stats` of the JS backend).
    use crawlee::core::StorageBackend as _;
    assert_eq!(backend.rate_limit_errors(), [1, 1]);
}

#[tokio::test]
async fn failing_calls_are_retried_three_times() {
    let api = FakeApi::start().await;
    let services = services(&api);
    let dataset = services.open_dataset(&StorageIdentifier::Default).await.unwrap();
    let push = format!("POST /v2/datasets/{DEFAULT_DATASET}/items");

    api.fail_next(&push, 3, axum::http::StatusCode::INTERNAL_SERVER_ERROR);
    dataset.push_data(&json!({ "a": 1 })).await.unwrap();
    assert_eq!(api.count_calls(&push), 4);

    api.fail_next(&push, 4, axum::http::StatusCode::INTERNAL_SERVER_ERROR);
    assert!(dataset.push_data(&json!({ "a": 2 })).await.is_err());
    assert_eq!(api.dataset_items(DEFAULT_DATASET).len(), 1);
}

#[tokio::test]
async fn requests_the_client_leaves_unprocessed_fail_the_add() {
    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();

    api.fail_next(
        &format!("POST /v2/request-queues/{DEFAULT_QUEUE}/requests/batch"),
        100,
        axum::http::StatusCode::BAD_REQUEST,
    );
    let error = queue.add_requests(vec!["https://a.test/1".into()], false).await.unwrap_err();
    assert!(error.to_string().contains("https://a.test/1"), "{error}");
}

#[tokio::test]
async fn a_shared_request_that_fails_to_load_goes_back_to_the_head() {
    let api = FakeApi::start().await;
    api.add_request(DEFAULT_QUEUE, "https://a.test/1");
    let queue = shared_services(&api, "run-a").open_request_queue(&StorageIdentifier::Default).await.unwrap();

    api.fail_next(&format!("GET /v2/request-queues/{DEFAULT_QUEUE}/requests/"), 1, axum::http::StatusCode::BAD_REQUEST);
    assert!(queue.fetch_next_request().await.is_err());
    assert_eq!(api.count_calls(&format!("GET /v2/request-queues/{DEFAULT_QUEUE}/requests/")), 1);
    let request = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(request.url, "https://a.test/1");
}

/// A stored request that cannot be read is marked as handled with the error, and the fetch returns
/// none, as `fetchNextRequest` of JS does: it would otherwise stay pending forever.
async fn check_unreadable_request(api: &FakeApi, services: &Services) {
    api.add_request_with(
        DEFAULT_QUEUE,
        "https://a.test/bad",
        json!({ "userData": "not an object", "errorMessages": ["earlier"] }),
    );
    api.add_request(DEFAULT_QUEUE, "https://a.test/good");
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();

    assert!(queue.fetch_next_request().await.unwrap().is_none());
    let stored = api.queue_request(DEFAULT_QUEUE, &unique_key_to_request_id("https://a.test/bad")).unwrap();
    assert!(stored["handledAt"].is_string(), "{stored}");
    assert_eq!(stored["userData"], "not an object", "the rest is kept");
    let errors = stored["errorMessages"].as_array().unwrap();
    assert_eq!((errors.len(), &errors[0]), (2, &json!("earlier")));
    assert!(errors[1].as_str().unwrap().contains("invalid type"), "{stored}");
    assert_eq!(check_readiness(&queue).await, (false, false), "the other request waits");

    let mut good = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(good.url, "https://a.test/good");
    queue.mark_request_as_handled(&mut good).await.unwrap();
    assert_eq!(check_readiness(&queue).await, (true, true));
    assert_eq!(queue.get_info().await.unwrap().handled_request_count, 2);
}

#[tokio::test]
async fn an_unreadable_request_is_marked_as_handled() {
    let api = FakeApi::start().await;
    check_unreadable_request(&api, &services(&api)).await;
}

#[tokio::test]
async fn an_unreadable_shared_request_is_marked_as_handled() {
    let api = FakeApi::start().await;
    check_unreadable_request(&api, &shared_services(&api, "run-a")).await;
}

/// One handled already is skipped, without an update.
#[tokio::test]
async fn an_unreadable_request_handled_elsewhere_is_left_alone() {
    let api = FakeApi::start().await;
    let queue = shared_services(&api, "run-a").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    for url in ["https://a.test/1", "https://a.test/2"] {
        api.add_request(DEFAULT_QUEUE, url);
    }
    // Lists both, then the second is handled by another client.
    queue.fetch_next_request().await.unwrap().unwrap();
    api.add_request_with(
        DEFAULT_QUEUE,
        "https://a.test/2",
        json!({ "userData": 1, "handledAt": "2026-01-01T00:00:00.000Z" }),
    );
    assert!(queue.fetch_next_request().await.unwrap().is_none());
    assert_eq!(api.count_calls(&format!("PUT /v2/request-queues/{DEFAULT_QUEUE}/requests/")), 0);
}

#[tokio::test]
async fn the_smart_backend_is_local_off_the_platform() {
    let api = FakeApi::start().await;
    let dir = tempfile::tempdir().unwrap();
    let default_store = dir.path().join("key_value_stores/default");
    std::fs::create_dir_all(&default_store).unwrap();
    std::fs::write(default_store.join("INPUT.json"), r#"{"a": 1}"#).unwrap();

    let mut local = (*configuration(&api, false)).clone();
    local.crawlee.storage_dir = dir.path().to_owned();
    let local = Arc::new(local);
    let smart = SmartStorageBackend::for_configuration(local.clone());
    let services = Services::new(Arc::new(smart));
    services.purge_on_start().await.unwrap();
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    assert_eq!(
        store.get_value::<Value>("INPUT").await.unwrap(),
        Some(json!({ "a": 1 })),
        "the input survives the purge"
    );
    store.set_value("OUTPUT", &json!(1)).await.unwrap();
    assert!(dir.path().join("key_value_stores/default/OUTPUT").exists());
    assert!(api.record(DEFAULT_STORE, "OUTPUT").is_none());

    let smart = SmartStorageBackend::for_configuration(local.clone());
    assert!(smart.suitable(true).is_ok());
    let no_token = Arc::new(Configuration { token: None, ..(*local).clone() });
    let smart = SmartStorageBackend::for_configuration(no_token);
    assert!(smart.suitable(true).err().unwrap().to_string().contains("APIFY_TOKEN"));

    let at_home = SmartStorageBackend::for_configuration(configuration(&api, true));
    let services = Services::new(Arc::new(at_home));
    let store = services.open_key_value_store(&StorageIdentifier::Default).await.unwrap();
    store.set_value("OUTPUT", &json!(2)).await.unwrap();
    assert!(api.record(DEFAULT_STORE, "OUTPUT").is_some());
}

fn shared_services(api: &FakeApi, run_id: &str) -> Services {
    let configuration =
        Arc::new(Configuration { actor_run_id: Some(run_id.to_owned()), ..(*configuration(api, true)).clone() });
    let backend = ApifyStorageBackend::new(configuration).request_queue_access(apify::RequestQueueAccess::Shared);
    Services::new(Arc::new(backend))
}

#[tokio::test]
async fn shared_queues_hand_each_request_to_one_consumer() {
    let api = FakeApi::start().await;
    let first = shared_services(&api, "run-a").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let second = shared_services(&api, "run-b").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let urls: Vec<crawlee::Request> = (0..60).map(|n| crawlee::Request::new(format!("https://a.test/{n}"))).collect();
    first.add_requests(urls, false).await.unwrap();

    let consume = |queue: crawlee::RequestQueue| async move {
        let mut handled = Vec::new();
        while !queue.backend().is_finished().await.unwrap() {
            let Some(mut request) = queue.fetch_next_request().await.unwrap() else {
                tokio::task::yield_now().await;
                continue;
            };
            handled.push(request.url.clone());
            queue.mark_request_as_handled(&mut request).await.unwrap();
        }
        handled
    };
    let (a, b) = tokio::join!(consume(first.clone()), consume(second.clone()));
    assert!(!a.is_empty() && !b.is_empty(), "both consumers got requests: {} + {}", a.len(), b.len());
    let mut all: Vec<String> = a.into_iter().chain(b).collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 60, "every request handled exactly once");
    assert_eq!(first.get_info().await.unwrap().handled_request_count, 60);
}

#[tokio::test]
async fn a_reclaimed_shared_request_is_unlocked_for_others() {
    let api = FakeApi::start().await;
    let first = shared_services(&api, "run-a").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let second = shared_services(&api, "run-b").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    first.add_requests(vec!["https://a.test/only".into()], false).await.unwrap();

    let request = first.fetch_next_request().await.unwrap().unwrap();
    assert!(second.fetch_next_request().await.unwrap().is_none(), "locked by the first consumer");
    assert!(!second.backend().is_finished().await.unwrap(), "another consumer holds a lock");
    let id = request.id.clone().unwrap();
    assert!(first.backend().extend_request_processing_time(&id, std::time::Duration::from_secs(60)).await.unwrap());

    first.reclaim_request(&request, false).await.unwrap();
    let mut again = second.fetch_next_request().await.unwrap().expect("unlocked by the reclaim");
    assert_eq!(again.url, "https://a.test/only");
    second.mark_request_as_handled(&mut again).await.unwrap();
    assert!(second.backend().is_finished().await.unwrap());
    assert!(first.backend().is_finished().await.unwrap());
}

#[tokio::test]
async fn a_shared_queue_leaves_forefront_ordering_to_the_platform() {
    let api = FakeApi::start().await;
    let queue = shared_services(&api, "run-a").open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let requests: Vec<crawlee::Request> = (0..3).map(|n| format!("https://a.test/{n}").into()).collect();
    queue.add_requests(requests, false).await.unwrap();

    let first = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(first.url, "https://a.test/0");
    queue.add_requests(vec!["https://a.test/front".into()], true).await.unwrap();

    // The locked head is drained before the forefront request is looked at: the SDK does not re-read the head.
    let next = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(next.url, "https://a.test/1");
}

// ─── The default queue in memory first ──────────────────────────────────────

fn spilling_backend(api: &FakeApi, after: std::time::Duration) -> Arc<ApifyStorageBackend> {
    Arc::new(ApifyStorageBackend::new(configuration(api, true)).spill_default_request_queue_after(Some(after)))
}

fn queue_calls(api: &FakeApi) -> Vec<String> {
    api.calls().into_iter().filter(|call| call.contains("/v2/request-queues")).collect()
}

fn platform_request(api: &FakeApi, url: &str) -> Option<Value> {
    api.queue_request(DEFAULT_QUEUE, &crawlee::core::request::unique_key_to_request_id(url))
}

/// The listing of one request that tells whether the default queue holds requests already.
const QUEUE_CHECK: &str = "GET /v2/request-queues/default-queue/requests";

#[tokio::test]
async fn a_short_run_keeps_its_default_queue_in_memory() {
    let api = FakeApi::start().await;
    let services = Services::new(spilling_backend(&api, std::time::Duration::from_secs(30)));
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
    while let Some(mut request) = queue.fetch_next_request().await.unwrap() {
        queue.mark_request_as_handled(&mut request).await.unwrap();
    }
    assert!(queue.backend().is_finished().await.unwrap());
    assert_eq!(queue.get_info().await.unwrap().id, DEFAULT_QUEUE);
    assert_eq!(queue.handled_count().await.unwrap(), 2);
    assert_eq!(queue_calls(&api), [QUEUE_CHECK], "only the check that the queue is empty");

    // Other queues are on the platform from the start.
    let named = services.open_request_queue(&StorageIdentifier::name("other")).await.unwrap();
    named.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
    assert!(queue_calls(&api).iter().any(|call| call.ends_with("/requests/batch")), "{:?}", queue_calls(&api));
}

#[tokio::test]
async fn a_run_past_the_switch_commits_its_queue_with_the_handled_requests_as_handled() {
    let api = FakeApi::start().await;
    let backend = spilling_backend(&api, std::time::Duration::from_millis(300));
    let services = Services::new(backend.clone());
    let queue = services.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let urls = ["https://a.test/1", "https://a.test/2", "https://a.test/3"];
    queue.add_requests(urls.iter().map(|&url| url.into()).collect(), false).await.unwrap();
    let mut first = queue.fetch_next_request().await.unwrap().unwrap();
    queue.mark_request_as_handled(&mut first).await.unwrap();
    let mut running = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(backend.unhandled_requests_in_memory(), 2);
    assert_eq!(queue_calls(&api), [QUEUE_CHECK]);

    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    // The next call moves the queue to the platform.
    queue.add_requests(vec!["https://a.test/4".into()], false).await.unwrap();
    assert_eq!(backend.unhandled_requests_in_memory(), 0);
    assert!(!platform_request(&api, urls[0]).unwrap()["handledAt"].is_null(), "committed as handled");
    for url in [urls[1], urls[2], "https://a.test/4"] {
        assert!(platform_request(&api, url).unwrap()["handledAt"].is_null(), "{url}");
    }

    // The request in progress at the switch is not handed out again, and finishes on the platform.
    let mut rest = Vec::new();
    while let Some(request) = queue.fetch_next_request().await.unwrap() {
        rest.push(request);
    }
    let rest_urls: Vec<&str> = rest.iter().map(|request| request.url.as_str()).collect();
    assert_eq!(rest_urls, ["https://a.test/3", "https://a.test/4"]);
    assert!(!queue.backend().is_finished().await.unwrap());
    queue.mark_request_as_handled(&mut running).await.unwrap().unwrap();
    for mut request in rest {
        queue.mark_request_as_handled(&mut request).await.unwrap();
    }
    assert!(queue.backend().is_finished().await.unwrap());
    assert!(!platform_request(&api, urls[1]).unwrap()["handledAt"].is_null());
    let info = queue.get_info().await.unwrap();
    assert_eq!((info.id.as_str(), info.total_request_count, info.handled_request_count), (DEFAULT_QUEUE, 4, 4));

    // A client that never saw the requests learns from the platform that they were handled.
    let fresh =
        crawlee::RequestQueue::from_backend(queue.id(), queue.name().map(str::to_owned), queue.backend().clone());
    let again = fresh.add_request("https://a.test/1", false).await.unwrap();
    assert!(again.was_already_present && again.was_already_handled);
}

#[tokio::test]
async fn a_resumed_run_whose_queue_holds_requests_uses_the_platform_queue() {
    let api = FakeApi::start().await;
    let backend = spilling_backend(&api, std::time::Duration::from_secs(30));
    let queue = Services::new(backend.clone()).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests(vec!["https://a.test/1".into(), "https://a.test/2".into()], false).await.unwrap();
    let mut first = queue.fetch_next_request().await.unwrap().unwrap();
    queue.mark_request_as_handled(&mut first).await.unwrap();
    // As on a migration.
    backend.spill_request_queue().await.unwrap();

    // The process after the migration finds the requests and opens the platform queue right away.
    let resumed = Services::new(spilling_backend(&api, std::time::Duration::from_secs(30)));
    let queue = resumed.open_request_queue(&StorageIdentifier::Default).await.unwrap();
    api.clear_calls();
    let again = queue.add_request("https://a.test/1", false).await.unwrap();
    assert!(again.was_already_handled);
    assert_eq!(queue.fetch_next_request().await.unwrap().unwrap().url, "https://a.test/2");
    assert!(!queue_calls(&api).is_empty(), "on the platform");
}

#[tokio::test]
async fn a_queue_holding_only_handled_requests_or_that_cannot_be_checked_is_on_the_platform() {
    use crawlee::core::StorageBackend as _;

    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_request("https://a.test/done", false).await.unwrap();
    let mut done = queue.fetch_next_request().await.unwrap().unwrap();
    queue.mark_request_as_handled(&mut done).await.unwrap();
    assert!(queue.backend().is_finished().await.unwrap());
    let resumed = spilling_backend(&api, std::time::Duration::from_secs(30));
    resumed.create_request_queue_backend(&StorageIdentifier::Default).await.unwrap();
    assert_eq!(resumed.unhandled_requests_in_memory(), 0);
    let queue = Services::new(resumed).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    api.clear_calls();
    queue.add_request("https://a.test/new", false).await.unwrap();
    assert!(!queue_calls(&api).is_empty(), "on the platform");

    // An empty queue whose check fails: the platform queue, the safe side.
    let api = FakeApi::start().await;
    api.fail_next(QUEUE_CHECK, 1, axum::http::StatusCode::FORBIDDEN);
    let queue = Services::new(spilling_backend(&api, std::time::Duration::from_secs(30)))
        .open_request_queue(&StorageIdentifier::Default)
        .await
        .unwrap();
    queue.add_request("https://a.test/new", false).await.unwrap();
    assert!(queue_calls(&api).iter().any(|call| call.ends_with("/requests/batch")), "{:?}", queue_calls(&api));
}

#[tokio::test]
async fn a_shared_default_queue_is_on_the_platform_from_the_start() {
    let api = FakeApi::start().await;
    let backend = ApifyStorageBackend::new(configuration(&api, true))
        .request_queue_access(apify::RequestQueueAccess::Shared)
        .spill_default_request_queue_after(Some(std::time::Duration::from_secs(30)));
    let queue = Services::new(Arc::new(backend)).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    queue.add_requests(vec!["https://a.test/1".into()], false).await.unwrap();
    assert!(!queue_calls(&api).is_empty());
}

#[tokio::test]
async fn requests_added_as_handled_are_not_fetched_and_count_as_handled() {
    let api = FakeApi::start().await;
    let queue = services(&api).open_request_queue(&StorageIdentifier::Default).await.unwrap();
    let mut handled = crawlee::Request::new("https://a.test/done");
    handled.handled_at = Some("2026-01-01T00:00:00.000Z".to_owned());
    queue.backend().add_batch_of_requests(vec![handled, "https://a.test/todo".into()], false).await.unwrap();
    assert!(!platform_request(&api, "https://a.test/done").unwrap()["handledAt"].is_null());
    let fetched = queue.fetch_next_request().await.unwrap().unwrap();
    assert_eq!(fetched.url, "https://a.test/todo");
    assert!(queue.fetch_next_request().await.unwrap().is_none());
    assert_eq!(queue.handled_count().await.unwrap(), 1);
    let again = queue.backend().add_batch_of_requests(vec!["https://a.test/done".into()], false).await.unwrap();
    assert!(again.processed_requests[0].was_already_handled);
}
