# Allowed differences from the JS SDK

Behavior that intentionally differs from the JS SDK (`apify` on npm). Everything else should match.

## Optimizations

These differences exist to make runs cheaper or faster.

### CPU and memory

- **The API clients share one HTTP client.** Every API client of the SDK (the Actor's, the
  storages', those of `Actor::new_client`) sends its requests through the same connection pool.
- **API request bodies are compressed with zstd at level 1.** Every API client of the SDK compresses
  its request bodies of at least 1 KiB with zstd at level 1, where the JS client uses brotli at
  quality 6. On dataset items, zstd 1 is about 2.5x faster than brotli 1, for bodies about 6%
  smaller. The API serves what it stores decoded to readers that don't accept zstd.
  `Configuration::api_zstd_level` sets another level (1 to 19).

### Fewer API calls

- **A single-consumer request queue lists its requests only until it knows all of them.** The
  platform bills one read per listed request. The JS SDK lists the queue head (at most 1,000
  requests, the ones in progress included) whenever its local head is nearly empty, twice per
  `isFinished`, which the crawler calls after every request and every 500 ms. So a run with 1,000
  requests in progress paid up to 2,000 reads per check, and once 1,000 were in progress the
  listing showed none of the others: a resurrected run could not run more than about 1,000
  requests at once.
  Here the queue knows every unhandled request from its first add to a queue without unhandled
  requests (the prefetch that deduplicates added requests shows that). Otherwise (a resurrected
  run, a queue filled before the run), it lists all pending requests once with the request
  listing's `pending` filter, in the queue's order and with their data (so no request is read
  again): 500 per page, the next page in the background while the current one is processed. It
  never lists the head, and once it knows every request (after that listing, when one is
  needed), `is_finished` makes no API call: it is true once nothing it knows of is left in its
  local head or in progress. The queue is the run's own: requests another client
  adds after that are not fetched (the JS SDK picks them up from the head).
- **The default request queue starts in memory.** On the platform, the run's default request
  queue (consumed by this run only, the default `RequestQueueAccess::Single`) is kept in memory for
  the first 30 s (`InitOptions::spill_request_queue_after`; `None` turns it off), then moved to
  the platform queue with what it holds: the handled requests added as handled (so a resumed run
  still deduplicates them), the pending ones in their order, those in progress last (they finish
  there). The queue moves at once on `migrating` and `aborting`. Requests left in memory when a
  run ends are not written: a run that succeeds left them on purpose (by stopping or aborting
  its crawl), and one that fails ends there. A short run makes one request queue API call, so unlike in JS its queue stays empty
  in the Apify console: during `Actor::init`, beside the reads of the input and the other records,
  it lists one request of the default queue (the listing is consistent, unlike the queue's
  counters, which can lag for seconds after the writes of a previous container). If the queue
  holds any request, handled or not, as after a migration or a resurrection of a run that moved
  it, it is used on the platform from the start; if the listing fails, too. Nothing else tells a
  restarted run apart. A short run that is resurrected starts its queue over, as nothing of it
  was stored. Named, aliased and shared queues are on the platform from the start.
- **Buffered pushes (extra).** `Actor::push_data_buffered`, `push_data_and_charge_buffered` and
  `push_data_buffered_with` store the items pushed within 0.5 s of each other
  (`InitOptions::push_buffer_window`) with one request, and charge them with one charge call per
  event; the JS SDK stores and charges every push on its own. The first 20 pushes of the run
  (`InitOptions::unbuffered_first_pushes`) are stored at once, so that the first results, and all
  of a short run's, come without the delay. The budget is reserved at once, and
  the returned `BufferedPush` can be awaited for what was stored. Buffered items are stored on
  every `PersistState` event and at the exit.

### Run time and latency

- **`init` makes its API calls at the same time.** The JS SDK connects to the platform events
  websocket, then loads the tracked child runs, then reads the run for its pricing, one after
  another. Here the three are made at once, and an error of the websocket is still reported first.
- **The default storages and some records are read ahead during `init`.** On the platform,
  `init` starts reading the metadata of the default dataset and key-value store (which opening
  them reads), the input record, the tracked child runs and the records of
  `InitOptions::prefetch_records` in the background, and the first read of each takes what was
  read. The records other than the input are read after one listing of the store's keys, and
  only when listed: the first read of one that is not is `None` without an API call (each is
  read when the store cannot be listed or holds over 1,000 keys, one page of the listing). What is written through the
  SDK before it is read (a record, items of the dataset) is read again; what another client
  changes in the meantime is not. The JS SDK reads each when asked.
- **Status messages can be set in the background.** `Actor::set_status_message_in_background` is
  `Actor.setStatusMessage(...)` without `await`: the message is logged at once and the run updated
  later. Updates are sent one at a time in the order they were made, and an update is dropped when
  a later one was sent already (in JS, concurrent updates can land in any order); `exit` waits for
  them before the terminal status message. The 1 s timeout of an update starts once it is its
  turn, not when it was made.
- **Charges are sent outside the charging lock.** A charge is counted against the budget in one
  short critical section and sent to the platform after, so concurrent pushes and charges do not
  wait for each other's API calls (JS holds its charge lock across the call). Charge calls can
  then reach the platform in another order than they were counted, and a charge in flight holds
  its share of the budget until it fails and is taken back.
- **A Server Actor run fetches its Actor while it reads the run.** In standby, the JS SDK starts
  fetching both in `init`, and its charging manager waits for the run before it asks for the
  Actor. Here charging fetches them at once. Both are kept: `Actor::get_current_run` returns the
  run that charging read, as `Actor.getCurrentRun()` does.

## Configuration

- **"At home" has one source.** The JS SDK reads `APIFY_IS_AT_HOME` both through `Configuration`
  (coerced like a boolean, so `0` and `false` are false) and directly with `!!process.env[...]` (so
  any non-empty value is true). Here it is always `Configuration::is_at_home`.
- **Invalid numbers and dates of the SDK's settings are ignored.** A value such as
  `APIFY_PROXY_PORT=abc` or `ACTOR_STARTED_AT=yesterday` falls back to the default with a warning,
  as does a port over 65535 (which JS takes, to fail when it listens). The JS SDK throws when the
  configuration is constructed. Dates are read as RFC 3339, which the platform sets. The settings
  crawlee-rs reads (the `CRAWLEE_*` variables and their aliases, such as `APIFY_MEMORY_MBYTES`)
  fail as in JS: `Configuration::from_env` panics on an invalid one.

## Storages

- **Listed keys have an empty content type.** The API does not report content types when it lists
  the keys of a key-value store. The JS SDK leaves the field undefined; crawlee-rs requires a
  string, so it is empty.

## Actor lifecycle

- **The final status message is awaited.** The JS SDK gives the request that sets the terminal
  status message 1 ms before exiting. Here it gets up to 1 s (the status message timeout), since
  a process exit in Rust cuts off requests in flight.
- **A second `exit` waits for the first.** In the JS SDK, an `exit` called while another is in
  progress returns at once, and the process lives on until the first one ends it. Here returning
  could end `main` and drop the tokio runtime mid-teardown, so the second call waits instead (for
  ever, when the first one exits the process).
- **`fail` cannot exit with code 0.** `ExitOptions::exit_code` has no "not set" value, so `fail`
  takes 0 (the default) as not set and exits with 1; the JS SDK's `fail({ exitCode: 0 })` exits
  with 0.
- **The Actor's functions panic before `Actor::init()`.** Calling them first is a bug in the code;
  the JS SDK warns and continues with an uninitialized Actor, and a later `init()` throws when the
  call opened a storage. `Actor::on` and `Actor::off` are the
  exception: as in JS, listeners added before `init` are queued and attached by it.
- **Pushes that handle the rejections of the dataset's schema (extra).** When a dataset's schema
  rejects items, the platform stores none of the request's items, and `pushData` fails (as
  `push_data` does). `Actor::push_data_with` and the buffered pushes handle the rejected items as
  the push asks (`OnInvalidItems`): given back in `PushResult::invalid_items` (with their index
  in the push and the platform's validation errors), repaired with the rules of
  `pushDataWithSchemaRepair` of `@apify/actor-utils` (logged; the items that cannot be repaired
  are given back), or dropped (logged). The other items are stored and charged; rejected items
  are not charged.
- **A charge count cannot be negative.** `ChargeOptions::count` is a `u64`. A count of 0 is
  ignored as JS ignores a non-positive one: nothing is sent or counted, and its idempotency key
  is not kept.
- **Shared request queues can prolong locks.** `extend_request_processing_time` prolongs the
  platform lock of a request in progress; the JS SDK never prolongs locks.

- **A redirected log chunk without a newline waits for the rest of its line.** The JS
  `StreamedLog` logs such a chunk without its last character, which looks like a bug; here the
  line is logged once it is complete (or when the stream ends).
- **`CallOptions::start` still has `max_items`.** JS v4 removed `maxItems` from the run options.
  Here the field belongs to the API client's `ActorStartOptions`, so it stays, and the docs point
  to `max_total_charge_usd`.

## Input

- **Encrypted PKCS#8 keys are not supported for input secrets.** The platform's key is a legacy
  encrypted PKCS#1 PEM (DES-EDE3-CBC), which is supported, as are AES-CBC encrypted and
  unencrypted keys. Node.js also reads `BEGIN ENCRYPTED PRIVATE KEY` PEMs.
- **Pseudo-URLs escape characters above U+00FF correctly.** `purlToRegExp` writes them as
  `\xHHHH`, which a JavaScript regex reads as `\xHH` followed by two literal characters, so such
  pseudo-URLs never match. Here they match the character.

## Probable JS bugs

- **An over-budget push that charges an event charges it for the item it stores.** When the
  budget allows no item, both SDKs store one, so that the overcharge makes the platform stop the
  run. In JS the dataset backend charges the item event first, which takes the run over the
  budget, and `charge(eventName)` then charges 0: the event is never charged for the stored
  item. Here every event of the push is charged for it.
- **`exit` reports teardown errors and still sets the terminal status message.** In JS, an error
  of the storage teardown, or the timeout, is swallowed by the `catch` around the teardown, and
  the process exits at once, without the terminal status message. Here the error is logged and
  the status message is set.
- **A malformed local `actor.json` or input schema is ignored.** JS's `getInput` throws the raw
  `SyntaxError` of `JSON.parse`, or a `TypeError` for a schema without `properties`. Here such a
  file counts as missing (when `actor.json` declares a schema that cannot be read, with JS's
  warning that the input will be missing its defaults), and a schema without `properties` has no
  defaults.
- **Removing listeners needs their id.** In JS, `Actor.off(event)` without a listener removes
  every listener of the event, the SDK's own included (the graceful `aborting`/`migrating`
  handlers and the status message forwarder). Here `Actor::off` takes the `ActorListenerId` that
  `Actor::on` returned, so only the Actor's listeners can be removed.

## The Rust API

These follow from Rust's types, or keep the API idiomatic where JS's shape would not be.

- **Storages are opened by `StorageIdentifier`.** JS takes a string that is tried as an id, then
  as a name. Here the caller says which it is (`StorageIdentifier::id`, `::name`, `::alias`,
  `Default`), so no lookup is made to find out.
- **Services set before `init` are an error.** JS fails `init` when a storage was opened before
  it (with default services) and keeps compatible services otherwise. Here `init` installs the
  Actor's services globally and fails with `InitError::ServicesAlreadySet` when any were set
  before; custom storage goes through `InitOptions::storage`.
- **`main` returns `()`, and exits with 92 when `init` fails.** JS's `main` returns the user
  function's value, and an `init` error rejects its promise (Node then exits with 1). Here the
  value stays with the user function, and an `init` error is logged and exits with
  `exit_codes::ERROR_UNKNOWN`.
- **`get_input` deserializes.** `Actor::get_input::<T>()` reads the input into `T` (a
  `serde_json::Value` for anything); `get_input_raw` returns the `Input` as stored (JSON, text or
  bytes), as JS's `getInput` returns any value.
- **Logging goes through `tracing`.** `log::init` installs a `tracing` subscriber at the level of
  `APIFY_LOG_LEVEL`; `RUST_LOG`, when set, wins. A line is the time, the level, the target and
  the fields, as `tracing` writes them; like JS, it leaves out the spans the event is in. There is
  no JSON log format (`APIFY_LOG_FORMAT=json`).
- **One `CallOptions` for `call`, `start`, `call_task` and `start_task`.** JS has a type of options
  for each. There is no custom logger for a redirected run log: it goes to the `tracing` log.
- **Arguments are checked by their types, not at run time.** JS validates the arguments of its
  functions with zod (`ow` before), and warns when the installed crawlee version differs from
  its own. Here the types reject what JS's validation would, and Cargo resolves one crawlee-rs
  version, re-exported as `apify::crawlee`.
- **No browser variables.** `APIFY_HEADLESS`, `APIFY_XVFB` and the other browser settings are not
  read until crawlee-rs has browser crawlers (their names are in `env_vars`).
- **The proxy API is crawlee-rs's.** Proxy infos are crawlee-rs `ProxyInfo`s, and custom URL
  functions are crawlee-rs's (`crawlee::ProxyConfiguration::with_new_url_function`), not a
  `newUrlFunction` option. `ProxyConfiguration::new` (and `Actor::create_proxy_configuration`)
  does what JS's constructor and `initialize` do, so there is no `initialize`.
- **`systemInfo` becomes a crawlee-rs `SystemInfo`.** When the platform's event leaves out the
  total memory, the run's memory limit stands in for it.
- **A start waiting for a child run slot has no timeout.** With `max_concurrent_child_runs`, a
  start waits while the active child runs (an `ABORTING` one included) fill the slots; it fails
  once this run aborts or exits, and is cancelled by dropping its future.
- **URL filters apply the five options of the input editors.** `method`, `payload`, `label`,
  `userData` and `headers` are typed; JS spreads whatever the item holds over the request. A
  `None` from the transform skips the request, and no transform (no patterns) leaves requests
  unchanged, JS's `'unchanged'`.
- **"No limit" is `None`.** Counts JS reports as `Infinity` (the events chargeable within the
  budget, a limit of none) are `Option<u64>` here, `None` for no limit. Storage metadata uses the
  crawlee-rs types, with the platform's other fields in their `extra` map.

## Extras

- **Several events per pushed item.** `Actor::push_data_and_charge_events` charges each item
  with each of several events, as many items as the budget allows for all of them; JS charges
  one event per push.
- **Requests added as handled stay handled.** A request added with `handled_at` set does not
  enter the local head, and counts as handled in the queue's counters, as the platform counts it.
- **More accessors.** `Actor::exit_options()` (the options of the exit in progress, for its
  listeners), `Actor::services()`, `Actor::events()`, `ProxyConfiguration::url_for_session` and
  debug logs of each API call have no JS counterpart.
