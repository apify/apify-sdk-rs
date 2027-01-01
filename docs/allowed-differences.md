# Allowed differences from the JS SDK

This file lists every difference between the Apify SDK for Rust and the JS SDK (`apify` on npm).
The Rust SDK follows the JS SDK exactly, unless one of these holds:

1. **It is a decided optimization**, which makes runs cheaper or faster. These are under
   [Optimizations](#optimizations), each with its reason.
2. **The JS behavior is very likely a bug**, especially when JS does not document it. These are
   under [Probable JS bugs](#probable-js-bugs), so that they can be reported and fixed there.
3. **The same thing in Rust would be extremely convoluted, and there is a much better idiomatic
   solution.** These should be rare. They are under [The Rust API](#the-rust-api).
4. **It is an explicit extra feature.** These are under [Extras](#extras).

Any other difference is a parity bug, to fix.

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
  readiness check of the crawler's pool, which runs after every request and every 500 ms. So a run with 1,000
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
  its crawl), and one that fails ends there. With the run option `restartOnError`, a run that fails
  in its first 30 s thus starts its queue over, and pushes its items again. A short run makes one
  request queue API call, so unlike in JS its queue stays empty in the Apify console: during
  `Actor::init`, beside the reads of the input and the other records, it lists one request of the
  default queue (the listing is consistent, unlike the queue's counters, which can lag for seconds
  after the writes of a previous container). If the queue holds any request, handled or not, as
  after a migration or a resurrection of a run that moved it, it is used on the platform from the
  start; if the listing fails, too. Nothing else tells a restarted run apart. A short run that is
  resurrected starts its queue over, as nothing of it was stored. Named, aliased and shared queues
  are on the platform from the start.
- **Buffered pushes.** `Actor::push_data_buffered`, `push_data_and_charge_buffered` and
  `push_data_buffered_with`, which an Actor uses instead of the pushes JS has, batch the items:
  a batch is stored 0.5 s after its first push (`InitOptions::push_buffer_window`), or as soon
  as it holds 9 MB of items, with one request, and charged with one charge call per event; the
  JS SDK stores and charges every push on its own. The first 20 pushes of the run
  (`InitOptions::unbuffered_first_pushes`) are stored at once, so that the first results, and all
  of a short run's, come without the delay. The budget is reserved at once, and
  the returned `BufferedPush` can be awaited for what was stored. Buffered items are stored on
  every `PersistState` event and at the exit. They are not part of a request handler's storage
  transaction: unlike those of `pushData`, the items a handler pushed before it failed are stored,
  and its retry pushes them again.

### Run time and latency

- **`init` makes its API calls at the same time.** The JS SDK connects to the platform events
  websocket, then loads the tracked child runs, then sets up charging (it reads the charged counts
  saved in the default key-value store, and the run when the environment has no pricing), one
  after another. Here the three are made at once, and an error of the websocket is still reported
  first.
- **The default storages and some records are read ahead during `init`.** On the platform,
  `init` starts reading the metadata of the default dataset and key-value store (which opening
  them reads), the input record, the tracked child runs, the record of which crawler owns which
  storage (`CRAWLEE_PERSISTENCE_OWNERS`) and the records of `InitOptions::prefetch_records` in the
  background, and the first read of each takes what was
  read. The records other than the input are read after one listing of the store's keys, and
  only when listed: the first read of one that is not is `None` without an API call (each is
  read when the store cannot be listed or holds over 1,000 keys, one page of the listing). What is written through the
  SDK before it is read (a record, items of the dataset) is read again; what another client
  changes in the meantime is not. The JS SDK reads each when asked.
- **Status messages can be set in the background.** `Actor::set_status_message_in_background` is
  `Actor.setStatusMessage(...)` without `await`: the message is logged at once and the run updated
  later. The updates in the background, these and the crawlers' status messages, are sent one at
  a time in the order they were made, and one is dropped when a later update was sent already (in
  JS, concurrent updates can land in any order); `exit` waits for them before the terminal status
  message. The 1 s timeout of such an update starts once it is its turn, not when it was made. An
  awaited `Actor::set_status_message` is sent at once with its own 1 s timeout, as in JS, and the
  background updates made before it are dropped.
- **Charges are sent outside the charging lock.** A charge is counted against the budget in one
  short critical section and sent to the platform after, so concurrent pushes and charges do not
  wait for each other's API calls (JS holds its charge lock across the call). Charge calls can
  then reach the platform in another order than they were counted, and a charge in flight holds
  its share of the budget until it fails and is taken back. It is also in the counts persisted
  meanwhile, so a container that dies before the charge lands leaves an event counted that was
  not charged. In JS, which counts after the call, it can leave one charged that is not counted.
- **A Server Actor run fetches the run and the Actor only when charging needs them.** In
  standby, the JS SDK's `init` starts fetching both, whatever the pricing. Here they are fetched,
  at the same time, only when the environment has no pricing or the run may be multi-tenant (an
  empty pricing). Both are kept: `Actor::get_current_run` returns the run that charging read, and
  fetches it on first use otherwise, as `Actor.getCurrentRun()` does.

## Probable JS bugs

- **An over-budget push that charges an event charges it for the item it stores.** When the
  budget allows no item, both SDKs store one, so that the overcharge makes the platform stop the
  run. In JS the dataset backend charges the item event first, which takes the run over the
  budget, and `charge(eventName)` then charges 0: the event is never charged for the stored
  item. Here every event of the push is charged for it.
- **`exit` reports a teardown error and still sets the terminal status message.** In JS, an
  error of the storage teardown is swallowed by the `catch` around the teardown, and the process
  exits at once, without the terminal status message. Here the error is logged and the status
  message is set. On the timeout, neither SDK sets it.
- **`exit` ends whatever it waits for.** JS starts the timeout after the listeners of the final
  `persistState`, so one that never ends keeps the process alive for ever. Here those listeners
  have the same timeout, and then the rest has it as in JS. Reaching it is logged as an error,
  where JS is silent.
- **A late retry of a status message does not replace a newer one.** In both SDKs, an update that
  takes over 1 s is not waited for, but goes on being retried. In JS it can then land after a
  later message. Here it is given up once a later message is set.
- **"At home" has one source.** The JS SDK reads `APIFY_IS_AT_HOME` both through `Configuration`
  (coerced like a boolean, so `0` and `false` are false) and directly with `!!process.env[...]` (so
  any non-empty value is true), so with `APIFY_IS_AT_HOME=0` parts of the SDK think the run is on
  the platform and others do not. Here it is always `Configuration::is_at_home`.
- **A port over 65535 is an invalid setting.** Invalid numbers fail as in JS:
  `Configuration::try_from_env` returns a `ConfigurationError`, `Actor::init` fails with it, and
  `Configuration::from_env` panics. A port such as `APIFY_CONTAINER_PORT=70000` is one of them,
  where JS takes it, though it rejects the other invalid numbers, and fails only when it listens.
- **A local input schema without `properties` has no defaults.** JS's `getInput` throws a
  `TypeError` for it (`Object.entries(undefined)`). A malformed `actor.json` or schema file fails
  on both sides, here with an `ActorInputError` and in JS with a `SyntaxError`.
- **Removing listeners needs their id.** In JS, `Actor.off(event)` without a listener removes
  every listener of the event, the SDK's own included (the graceful `aborting`/`migrating`
  handlers and the status message forwarder). Here `Actor::off` takes the `ActorListenerId` that
  `Actor::on` returned, so only the Actor's listeners can be removed.
- **Pseudo-URLs escape characters above U+00FF correctly.** `purlToRegExp` writes them as
  `\xHHHH`, which a JavaScript regex reads as `\xHH` followed by two literal characters, so such
  pseudo-URLs never match. Here they match the character.
- **Shared request queues can prolong locks.** `extend_request_processing_time` prolongs the
  platform lock of a request in progress; the JS SDK never prolongs locks, so a request that takes
  longer than the lock can be taken by another consumer.
- **Requests added as handled are left out of the local head.** Neither SDK processes them. In
  JS, such a request enters the local head of a queue, so `isEmpty()` and `isFinished()` report
  `false` until a fetch drains it from the head, and the queue's estimate of handled requests
  leaves it out. Here it does not enter the head, and counts as handled, as the platform counts
  it.

## The Rust API

These follow from Rust's types, or keep the API idiomatic where JS's shape would not be.

- **`Actor::open_*` take a `StorageIdentifier`.** JS takes `{ id }`, `{ name }` or `{ alias }`, or
  a bare string that is tried as an id or a fully qualified `username/name`, then as a name. The
  Actor's functions take no bare string: the caller says which it is (`StorageIdentifier::id`,
  `::name`, `::alias`, `Default`); a fully qualified name is an id
  (`StorageIdentifier::id("user/name")`).
  crawlee-rs's own bare strings (`StorageRef::IdOrName`, as `Dataset::open("...")` takes) are
  resolved as in JS.
- **The functions that JS warns about before `Actor.init()` panic.** Those that call
  `ensureActorInit` in JS (`push_data`, `open_dataset`, `get_value`, `set_value`, `get_input`,
  `open_key_value_store`, `open_request_queue`, `charge`, `get_charging_manager`, `use_state`,
  `set_status_message`, `reboot`, `exit`), and the others that use the run's
  storages, events or services: calling them first is a bug in the code. The JS SDK warns and
  continues with an uninitialized Actor, and a later `init()` throws after any call that warned.
  The functions JS lets run without a warning (`configuration`, `client`, `new_client`,
  `is_at_home`, `call`, `start`, `call_task`, `start_task`, `abort`, `metamorph`, `add_webhook`,
  `get_current_run`, `create_proxy_configuration`, …) work before `init`, on the configuration
  from the environment, as in JS, and the runs they start are not tracked. `child_runs` returns no
  runs, as JS's does after its warning. `Actor::on` and `Actor::off` work too: as in JS, listeners
  added before `init` are queued and attached by it.
- **Dates are read as RFC 3339.** The dates of the configuration (`ACTOR_STARTED_AT` and
  `ACTOR_TIMEOUT_AT`, or their `APIFY_` names) are `chrono` dates read as RFC 3339, which the
  platform sets; one that is not RFC 3339 fails as an invalid setting. JS takes anything its `Date` parses, a format of
  the JS runtime that a Rust parser would have to reproduce.
- **Listed keys have an empty content type.** The API does not report content types when it lists
  the keys of a key-value store. The JS SDK leaves the field undefined; crawlee-rs requires a
  string, so it is empty.
- **The final status message is awaited.** The JS SDK gives the request that sets the terminal
  status message 1 ms before exiting. Here it gets up to 1 s (the status message timeout), since
  a process exit in Rust cuts off requests in flight.
- **A second `exit` waits for the first.** In the JS SDK, an `exit` called while another is in
  progress returns at once, and the process lives on until the first one ends it. Here returning
  could end `main` and drop the tokio runtime mid-teardown, so the second call waits instead (for
  ever, when the first one exits the process).
- **A charge count cannot be negative.** `ChargeOptions::count` is a `u64`. A count of 0 is
  ignored as JS ignores a non-positive one: nothing is sent or counted, and its idempotency key
  is not kept.
- **A second `init` during the first waits for it.** JS's returns at once, while the Actor is
  still being initialized.
- **Logging goes through `tracing`.** `log::init` installs a `tracing` subscriber at the level of
  `APIFY_LOG_LEVEL`; `RUST_LOG`, when set, wins. A line is the time, the level, the target and
  the fields, as `tracing` writes them; like JS, it leaves out the spans the event is in. With
  `APIFY_LOG_FORMAT=json`, a line is the JSON object of JS, with the target where JS has the
  prefix. An error in a line is its message, without the stack that JS adds to some.
- **Arguments are checked by their types, not at run time.** JS validates the arguments of its
  functions with zod (`ow` before), and warns when the installed crawlee version differs from
  its own. Here the types reject what JS's validation would, and Cargo resolves one crawlee-rs
  version, re-exported as `apify::crawlee`.
- **Inputs sent as they are have functions of their own.** `Actor::start`, `call` and `metamorph`
  serialize the input as JSON, a string too, whatever its `content_type`. `Actor::start_raw`,
  `call_raw` and `metamorph_raw` send bytes as they are, as JS sends a string or a buffer. Streams
  are not taken.
- **No `timeoutSecs` and `signal` options.** In JS, `call`, `start`, `callTask`, `startTask` and
  others take both for their API requests. Here dropping the future of a call cancels it, and the
  timeouts are those of the API client.
- **Waiting for a run asks the API for whole seconds, rounded down.** The `apify-client` crate does
  so, where the JS client rounds to the nearest second. A call that waits up to 5 s asks the API to
  wait 4 s, then polls for the last one. The wait takes as long.
- **No browser variables.** `APIFY_HEADLESS`, `APIFY_XVFB` and the other browser settings are not
  read until crawlee-rs has browser crawlers (their names are in `env_vars`).
- **The proxy API is crawlee-rs's.** Proxy infos are crawlee-rs `ProxyInfo`s, and custom URL
  functions are crawlee-rs's (`crawlee::ProxyConfiguration::with_new_url_function`), not a
  `newUrlFunction` option. An option that is `null` in JSON counts as not set, where JS rejects
  it. `ProxyConfiguration::new` (and `Actor::create_proxy_configuration`)
  does what JS's constructor and `initialize` do, so there is no `initialize`.
- **`systemInfo` becomes a crawlee-rs `SystemInfo`.** When the platform's event leaves out the
  total memory, the run's memory limit stands in for it.
- **URL filters apply the five options of the input editors.** `method`, `payload`, `label`,
  `userData` and `headers` are typed; JS spreads whatever the item holds over the request. A
  `None` from the transform skips the request, and no transform (no patterns) leaves requests
  unchanged, JS's `'unchanged'`.
- **"No limit" is `None`.** Counts JS reports as `Infinity` (the events chargeable within the
  budget, a limit of none) are `Option<u64>` here, `None` for no limit. Storage metadata uses the
  crawlee-rs types, with the platform's other fields in their `extra` map.
- **The warning about a call that used half of its retries** counts with the configured
  `maxRetries`, or 8. A client does not tell its HTTP backend another `max_retries` set on
  `Actor::new_client_builder()`, which changes the retries but not when the warning is logged.

## Extras

- **Pushes that handle the rejections of the dataset's schema.** When a dataset's schema rejects
  items, the platform stores none of the request's items, and `pushData` fails (as `push_data`
  does). `Actor::push_data_with` and the buffered pushes handle the rejected items as the push
  asks (`OnInvalidItems`): given back in `PushResult::invalid_items` (with their index in the push
  and the platform's validation errors), repaired with the rules of `pushDataWithSchemaRepair`
  (logged; the items that cannot be repaired are given back), or dropped (logged). The other items
  are stored and charged; rejected items are not charged. In JS, this is the separate library
  `@apify/actor-utils`.
- **Several events per pushed item.** `Actor::push_data_and_charge_events` charges each pushed
  item with each of several events in one call, and stores as many items as the budget allows
  for all of their events together. JS charges one event per push; charging the others separately
  afterwards cannot keep the items and their charges within one budget.
- **Starts that wait for capacity.** With `wait_for_capacity` in the options of a start or a
  call, a start the platform refuses for lack of memory or Actor jobs on the account waits and is
  tried again, as `apify-orchestrator` does, instead of failing. The starts with this option go
  one at a time. After a refusal, none of them is tried for 10 s, then every second. Once the run
  is aborting, migrating or exiting, the waiting starts fail. A call that returns the run recorded
  under its `run_name` starts nothing, so it does not wait. It is off by default.
- **Debug logs of each API call** have no JS counterpart. `LogOptions::buffer_startup_debug` keeps
  the debug lines logged before the log level is set, and writes them if it turns out to be debug.
- **JavaScript semantics for ported code.** The `js` module and the `js_object!` macro format,
  parse and order values as JavaScript does.
- **CPU profiles.** With the `cpu-profile` feature, a run saves a sampling CPU profile of itself to
  the default key-value store.
- **The HTTP backend of the API clients is public.** `client::ReqwestBackend` and
  `RateLimitCounter` are for an `apify-client` client made without the SDK.
