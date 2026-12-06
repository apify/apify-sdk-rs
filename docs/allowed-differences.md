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
  never lists the head, and `is_finished` makes no API call: it is true once nothing it knows of
  is left in its local head or in progress. The queue is the run's own: requests another client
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
  them before the terminal status message.
- **A Server Actor run fetches its Actor while it reads the run.** In standby, the JS SDK starts
  fetching both in `init`, and its charging manager waits for the run before it asks for the
  Actor. Here charging fetches them at once. Both are kept: `Actor::get_current_run` returns the
  run that charging read, as `Actor.getCurrentRun()` does.

## Configuration

- **"At home" has one source.** The JS SDK reads `APIFY_IS_AT_HOME` both through `Configuration`
  (coerced like a boolean, so `0` and `false` are false) and directly with `!!process.env[...]` (so
  any non-empty value is true). Here it is always `Configuration::is_at_home`.
- **Invalid numbers and dates are ignored.** A value such as `APIFY_PROXY_PORT=abc` or
  `ACTOR_STARTED_AT=yesterday` falls back to the default with a warning. The JS SDK throws when the
  configuration is constructed. Dates are read as RFC 3339, which the platform sets.

## Proxies

- **A saved custom proxy gets its password back.** A session restored from saved state has a proxy
  without a password. For custom proxy URLs, `ProxyConfiguration` lets crawlee-rs take it from the
  matching entry of the list; the JS SDK returns the proxy unchanged, so the session pool drops the
  session, which looks like an oversight of its override (crawlee's own `ProxyConfiguration`
  restores the password).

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
  the JS SDK warns and continues with an uninitialized Actor. `Actor::on` and `Actor::off` are the
  exception: as in JS, listeners added before `init` are queued and attached by it.
- **`use_state` uses the Actor's services.** The JS SDK opens the store with the global
  configuration, whatever the Actor was configured with.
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
