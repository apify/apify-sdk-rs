# Apify SDK for Rust

Run [crawlee-rs](https://github.com/apify/crawlee-rs) crawlers as Actors on the
[Apify platform](https://apify.com). A port of the [JS SDK](https://github.com/apify/apify-sdk-js),
using the Rust [Apify API client](https://github.com/apify/apify-client-rust).

**Status: feature-complete port, running Actors on the platform; not yet published to crates.io.** See
[docs/plan.md](docs/plan.md) for the scope, and
[docs/allowed-differences.md](docs/allowed-differences.md) for deliberate differences from the JS
SDK.

## Install

The crate is not on crates.io yet. Depend on it by git:

```toml
[dependencies]
apify = { git = "https://github.com/apify-projects/apify-sdk-rs" }
```

Use crawlee-rs through `apify::crawlee`, so that the SDK and your crawler share one version of it.

## Usage

```rust
use apify::crawlee::{EnqueueLinksOptions, HtmlContext, HtmlCrawler};
use apify::{Actor, ExitOptions, InitOptions};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Logs at the level of `APIFY_LOG_LEVEL`, as a JS Actor does.
    apify::log::init(apify::log::LogOptions { crates: vec![env!("CARGO_CRATE_NAME").into()], ..Default::default() })?;
    Actor::init(InitOptions::default()).await?;
    match run().await {
        Ok(()) => Actor::exit(ExitOptions::default()).await,
        Err(err) => {
            tracing::error!("{err:?}");
            Actor::fail(ExitOptions::default()).await;
        }
    }
    Ok(())
}

async fn run() -> anyhow::Result<()> {
    // `Actor` is the run of this process, like the static `Actor` of the JS SDK.
    let input: serde_json::Value = Actor::get_input().await?;
    let start = input["startUrl"].as_str().unwrap_or("https://crawlee.dev").to_owned();

    // Crawlers store their data where the Actor does: in the platform storages on Apify,
    // in ./storage elsewhere.
    let crawler = HtmlCrawler::builder()
        .services(Actor::services().clone())
        .request_handler(|ctx: HtmlContext| async move {
            let title = ctx.with_html(|doc| doc.title()).await?;
            ctx.push_data(&serde_json::json!({ "url": ctx.url().as_str(), "title": title }))
                .await?;
            ctx.enqueue_links(EnqueueLinksOptions::new()).await?;
            Ok(())
        })
        .build()?;
    crawler.run([start]).await?;
    Ok(())
}
```

`Actor::main(|| async { ... })` does the same in one call, with exit code 91 when the function
fails. It returns the error of `init`.

[`templates/actor`](templates/actor) is a complete Actor: Dockerfile, `.actor/actor.json` and an
input schema. Copy it and `apify push`.

## Features

| | |
|---|---|
| **Lifecycle** | `Actor::init` / `exit` / `fail` / `reboot` / `main`, the Actor's functions callable from anywhere after `init` (as the static `Actor` of JS), exit codes (91 when the user function fails), a watchdog for hung exits |
| **Configuration** | The `ACTOR_*` / `APIFY_*` variables the JS SDK's `Configuration` reads, with their precedence and defaults (all memory on the platform), except the browser ones (`APIFY_HEADLESS`, `APIFY_XVFB`, ...) until crawlee-rs has browser crawlers; the names of all of them in `env_vars` |
| **Storages** | Platform datasets, key-value stores and request queues behind the crawlee-rs storage traits; names, aliases (`ACTOR_STORAGES_JSON`, remembered across migrations), `force_cloud`; local files with the input kept on purge |
| **Request queues** | Single-consumer mode (local head estimate, no locks) and shared mode (platform locks, prolonged for long requests). The default queue starts in memory and moves to the platform after 30 s (`InitOptions::spill_request_queue_after`, `None` to turn it off), and at once on `migrating` / `aborting` (requests left in memory when a run ends are not written): a short run makes one request queue API call (a listing of one request during `init`, to find a queue a previous container filled), so unlike in JS its queue stays empty in the Apify console. The handled requests are moved as handled, and a migrated or resurrected run whose queue holds requests uses it on the platform (see [docs/allowed-differences.md](docs/allowed-differences.md)) |
| **Events** | The platform websocket (reopened when it drops) relayed as crawlee-rs events: system info for autoscaling, `migrating` (state saved, run rebooted), `aborting` (graceful exit); the last `migrating` and `aborting` are replayed to listeners added later |
| **Input** | `get_input` from the store or `INPUT(.json)`, schema defaults applied locally, secret fields decrypted |
| **Platform API** | `call` (the run's log redirected into this one's), `start`, `call_task`, `start_task`, `resurrect`, `abort`, `metamorph`, `add_webhook`, `set_status_message` (crawler status forwarded), `use_state`; child run tracking (`child_runs`, `abort_with_parent`, `run_name`, `max_concurrent_child_runs`) that survives a migration, reboot or resurrection, and returns the same run for identical calls with `APIFY_AUTO_MEMOIZE_CHILD_RUNS`; starts that wait for memory and Actor jobs on the account (`wait_for_capacity`, as `apify-orchestrator`) |
| **Proxy** | Apify Proxy (groups, country, password from the account, access check) and custom proxies, for crawlers |
| **Charging** | Pay-per-event: budget limits, the `apify-default-dataset-item` event charged as items are stored, `push_data_and_charge`, the local charging log |
| **CPU profile** | With the `cpu-profile` feature (Linux): a sampling profile of every thread (`PROFILE_CPU=1`, or `cpu_profile::start`), saved as a flamegraph and a pprof file to the default key-value store, with the share of each group of crates in the log |
| **Log** | `log::init`: a `tracing` subscriber at the level of `APIFY_LOG_LEVEL` for the Actor, crawlee-rs and the SDK; `log::set_level` (`log.setLevel`); the debug lines of the start kept until the level is known |
| **URL filters** | Globs and pseudo-URLs with request options, as Actor inputs send them |
| **Autoscaling** | Platform system info drives the CPU and memory signals. Rate-limited API calls are counted by attempt as in the JS client (`ApifyStorageBackend::rate_limits`) but, as in the JS SDK, not reported to the storage load signal |

## JS semantics for ports of JS Actors

`apify::js` holds what a Rust port of a JS Actor needs to produce the same items as the JS Actor:
`undefined` as opposed to `null`, truthiness, `??` and `||`, `String(value)`, the key order of
objects, numbers as JS reads and writes them (`Number`, `parseFloat`, `toFixed`, `Math.round`),
`encodeURIComponent`, and typed reading of JSON with those semantics (`js_object!`, borrowing
strings from the response body). It is shared by the ports, so that they do not each copy it.

## Testing

| Layer | What runs | Needs |
|---|---|---|
| Unit and integration | Everything against a fake Apify API (lagging queue head, rate limits, locks); Actor scenarios in child processes | nothing |
| Golden | Outputs recorded from the JS SDK, replayed ([conformance/](conformance)) | nothing (regenerating needs Node 22) |
| Live | Storages and both queue modes against the real API ([tests/live.rs](tests/live.rs)) | `APIFY_TOKEN` |
| End to end | The template built and run as an Actor, rebooted mid-crawl ([tests/e2e.rs](tests/e2e.rs)) | `APIFY_TOKEN`, `APIFY_E2E=1` |

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
APIFY_TOKEN=... cargo test --test live -- --nocapture
APIFY_TOKEN=... APIFY_E2E=1 cargo test --test e2e -- --nocapture
```

Minimum supported Rust version: 1.88.
