//! The platform API of an Actor: running other Actors and tasks, metamorphing, webhooks, the run
//! environment and the persisted state.

use std::sync::Arc;
use std::time::Duration;

use apify_client::models::{ActorRun, Webhook};
use apify_client::{
    ActorStartOptions, ApifyClient, ApifyClientError, ApifyClientResult, RunResurrectOptions, TaskStartOptions,
    WaitForResources,
};
use chrono::Utc;
use crawlee::StorageIdentifier;
use crawlee::core::{AutoSavedValue, StorageError, StorageResult};
use serde::Serialize;
use serde::de::DeserializeOwned;

use crate::actor::Actor;
use crate::child_runs::{ChildRunClient, ChildRunRequest, RunInput, start_waiting_for_resources};
use crate::run_log::StreamedLog;

/// The shortest run timeout `RunTimeout::Inherit` gives, as in JS.
const MINIMUM_API_TIMEOUT_SECS: i64 = 1;
/// The key of [`Actor::use_state`] when none is given.
const DEFAULT_STATE_KEY: &str = "APIFY_GLOBAL_STATE";

/// The timeout of a run started by this one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RunTimeout {
    Duration(Duration),
    /// What remains of this run's timeout (`timeout: 'inherit'` in JS).
    Inherit,
}

/// Options of [`Actor::call`]. The run options of the API are those of JS v4, which has no
/// `maxItems` (use `max_total_charge_usd`) and sets `runTimeoutSecs` through `timeout`.
#[derive(Clone, Debug, Default)]
pub struct CallOptions {
    /// Run with another token than the Actor's.
    pub token: Option<String>,
    /// The timeout of the run.
    pub timeout: Option<RunTimeout>,
    /// The tag or number of the build to run.
    pub build: Option<String>,
    /// The memory of the run, in megabytes.
    pub memory_mbytes: Option<i64>,
    /// Ad-hoc webhooks of the run.
    pub webhooks: Option<Vec<serde_json::Value>>,
    /// The most the run may cost, in USD.
    pub max_total_charge_usd: Option<f64>,
    /// Restart the run when it fails.
    pub restart_on_error: Option<bool>,
    /// Retry the start while the account lacks memory or Actor jobs for it (`waitForResources` of
    /// the API client).
    pub wait_for_resources: Option<WaitForResources>,
    /// The content type of the input: `application/json` by default for [`Actor::call`], none for
    /// [`Actor::call_raw`].
    pub content_type: Option<String>,
    /// The permission level of the run, instead of the Actor's.
    pub force_permission_level: Option<String>,
    /// How long to wait for the run to finish; `None` waits until it does.
    pub wait: Option<Duration>,
    /// Where the log of the run goes while it is waited for.
    pub log: RunLog,
    /// Gracefully abort the child run when this run is gracefully aborted, or when it exits through
    /// [`Actor::exit`], [`Actor::fail`] or [`Actor::main`], whatever the exit code. A hard abort,
    /// timeout or crash of this run leaves the child run running, and so does ending this run
    /// without `Actor::exit`.
    ///
    /// Once this run is being aborted or is exiting, a call with this option fails instead of
    /// starting a run. A finished child run that is resurrected, e.g. with [`Actor::resurrect`],
    /// keeps its finished status in the record and is not aborted. It cannot be combined with
    /// `token`, since the token is not stored. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// On a call that returns the run recorded under its `run_name`, the option replaces the
    /// recorded value, and leaving it out (`None`) keeps it. `None` is `false` otherwise.
    pub abort_with_parent: Option<bool>,
    /// Name of the call site, made of 1 to 63 letters, digits, `_` and `-`. All calls with the same
    /// run name return the same child run, also after a migration, reboot or resurrection of this
    /// run.
    ///
    /// A call returns the run recorded under its run name in whatever status it is in, and starts
    /// a new one only when nothing is recorded under the name, or the recorded run is not found.
    /// Reusing the name for a different Actor, task, input, `build`, `force_permission_level` or
    /// `webhooks` fails. An input under a `content_type` other than JSON is not checked, and a
    /// warning is logged. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// With [`Configuration::auto_memoize_child_runs`](crate::Configuration::auto_memoize_child_runs),
    /// a call without a run name gets an implicit one.
    pub run_name: Option<String>,
    /// Wait for memory and Actor jobs on the account, as `apify-orchestrator` does, instead of
    /// failing when the platform refuses the start for lack of them. The starts with this option
    /// go one at a time. A refused one is tried again every second once 10 seconds have passed,
    /// during which none of them goes. Once this run is aborting, migrating or exiting, they fail
    /// instead.
    pub wait_for_capacity: bool,
}

/// Options of [`Actor::start`]: those of [`CallOptions`] without the wait.
#[derive(Clone, Debug, Default)]
pub struct StartOptions {
    /// Run with another token than the Actor's.
    pub token: Option<String>,
    /// The timeout of the run.
    pub timeout: Option<RunTimeout>,
    /// The tag or number of the build to run.
    pub build: Option<String>,
    /// The memory of the run, in megabytes.
    pub memory_mbytes: Option<i64>,
    /// Ad-hoc webhooks of the run.
    pub webhooks: Option<Vec<serde_json::Value>>,
    /// The most the run may cost, in USD.
    pub max_total_charge_usd: Option<f64>,
    /// Restart the run when it fails.
    pub restart_on_error: Option<bool>,
    /// Retry the start while the account lacks memory or Actor jobs for it (`waitForResources` of
    /// the API client).
    pub wait_for_resources: Option<WaitForResources>,
    /// The content type of the input: `application/json` by default for [`Actor::start`], none for
    /// [`Actor::start_raw`].
    pub content_type: Option<String>,
    /// The permission level of the run, instead of the Actor's.
    pub force_permission_level: Option<String>,
    /// Gracefully abort the child run when this run is gracefully aborted, or when it exits through
    /// [`Actor::exit`], [`Actor::fail`] or [`Actor::main`], whatever the exit code. A hard abort,
    /// timeout or crash of this run leaves the child run running, and so does ending this run
    /// without `Actor::exit`.
    ///
    /// Once this run is being aborted or is exiting, a call with this option fails instead of
    /// starting a run. A finished child run that is resurrected, e.g. with [`Actor::resurrect`],
    /// keeps its finished status in the record and is not aborted. It cannot be combined with
    /// `token`, since the token is not stored. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// On a call that returns the run recorded under its `run_name`, the option replaces the
    /// recorded value, and leaving it out (`None`) keeps it. `None` is `false` otherwise.
    pub abort_with_parent: Option<bool>,
    /// Name of the call site, made of 1 to 63 letters, digits, `_` and `-`. All calls with the same
    /// run name return the same child run, also after a migration, reboot or resurrection of this
    /// run.
    ///
    /// A call returns the run recorded under its run name in whatever status it is in, and starts
    /// a new one only when nothing is recorded under the name, or the recorded run is not found.
    /// Reusing the name for a different Actor, task, input, `build`, `force_permission_level` or
    /// `webhooks` fails. An input under a `content_type` other than JSON is not checked, and a
    /// warning is logged. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// With [`Configuration::auto_memoize_child_runs`](crate::Configuration::auto_memoize_child_runs),
    /// a call without a run name gets an implicit one.
    pub run_name: Option<String>,
    /// Wait for memory and Actor jobs on the account, as `apify-orchestrator` does, instead of
    /// failing when the platform refuses the start for lack of them. The starts with this option
    /// go one at a time. A refused one is tried again every second once 10 seconds have passed,
    /// during which none of them goes. Once this run is aborting, migrating or exiting, they fail
    /// instead.
    pub wait_for_capacity: bool,
}

/// Options of [`Actor::call_task`]: those of [`CallOptions`] without the ones of the input, which
/// the task has.
#[derive(Clone, Debug, Default)]
pub struct CallTaskOptions {
    /// Run with another token than the Actor's.
    pub token: Option<String>,
    /// The timeout of the run.
    pub timeout: Option<RunTimeout>,
    /// The tag or number of the build to run.
    pub build: Option<String>,
    /// The memory of the run, in megabytes.
    pub memory_mbytes: Option<i64>,
    /// Ad-hoc webhooks of the run.
    pub webhooks: Option<Vec<serde_json::Value>>,
    /// The most the run may cost, in USD.
    pub max_total_charge_usd: Option<f64>,
    /// Restart the run when it fails.
    pub restart_on_error: Option<bool>,
    /// Retry the start while the account lacks memory or Actor jobs for it (`waitForResources` of
    /// the API client).
    pub wait_for_resources: Option<WaitForResources>,
    /// How long to wait for the run to finish; `None` waits until it does.
    pub wait: Option<Duration>,
    /// Where the log of the run goes while it is waited for.
    pub log: RunLog,
    /// Gracefully abort the child run when this run is gracefully aborted, or when it exits through
    /// [`Actor::exit`], [`Actor::fail`] or [`Actor::main`], whatever the exit code. A hard abort,
    /// timeout or crash of this run leaves the child run running, and so does ending this run
    /// without `Actor::exit`.
    ///
    /// Once this run is being aborted or is exiting, a call with this option fails instead of
    /// starting a run. A finished child run that is resurrected, e.g. with [`Actor::resurrect`],
    /// keeps its finished status in the record and is not aborted. It cannot be combined with
    /// `token`, since the token is not stored. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// On a call that returns the run recorded under its `run_name`, the option replaces the
    /// recorded value, and leaving it out (`None`) keeps it. `None` is `false` otherwise.
    pub abort_with_parent: Option<bool>,
    /// Name of the call site, made of 1 to 63 letters, digits, `_` and `-`. All calls with the same
    /// run name return the same child run, also after a migration, reboot or resurrection of this
    /// run.
    ///
    /// A call returns the run recorded under its run name in whatever status it is in, and starts
    /// a new one only when nothing is recorded under the name, or the recorded run is not found.
    /// Reusing the name for a different Actor, task, input, `build`, `force_permission_level` or
    /// `webhooks` fails. An input under a `content_type` other than JSON is not checked, and a
    /// warning is logged. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// With [`Configuration::auto_memoize_child_runs`](crate::Configuration::auto_memoize_child_runs),
    /// a call without a run name gets an implicit one.
    pub run_name: Option<String>,
    /// Wait for memory and Actor jobs on the account, as `apify-orchestrator` does, instead of
    /// failing when the platform refuses the start for lack of them. The starts with this option
    /// go one at a time. A refused one is tried again every second once 10 seconds have passed,
    /// during which none of them goes. Once this run is aborting, migrating or exiting, they fail
    /// instead.
    pub wait_for_capacity: bool,
}

/// Options of [`Actor::start_task`]: those of [`CallTaskOptions`] without the wait.
#[derive(Clone, Debug, Default)]
pub struct StartTaskOptions {
    /// Run with another token than the Actor's.
    pub token: Option<String>,
    /// The timeout of the run.
    pub timeout: Option<RunTimeout>,
    /// The tag or number of the build to run.
    pub build: Option<String>,
    /// The memory of the run, in megabytes.
    pub memory_mbytes: Option<i64>,
    /// Ad-hoc webhooks of the run.
    pub webhooks: Option<Vec<serde_json::Value>>,
    /// The most the run may cost, in USD.
    pub max_total_charge_usd: Option<f64>,
    /// Restart the run when it fails.
    pub restart_on_error: Option<bool>,
    /// Retry the start while the account lacks memory or Actor jobs for it (`waitForResources` of
    /// the API client).
    pub wait_for_resources: Option<WaitForResources>,
    /// Gracefully abort the child run when this run is gracefully aborted, or when it exits through
    /// [`Actor::exit`], [`Actor::fail`] or [`Actor::main`], whatever the exit code. A hard abort,
    /// timeout or crash of this run leaves the child run running, and so does ending this run
    /// without `Actor::exit`.
    ///
    /// Once this run is being aborted or is exiting, a call with this option fails instead of
    /// starting a run. A finished child run that is resurrected, e.g. with [`Actor::resurrect`],
    /// keeps its finished status in the record and is not aborted. It cannot be combined with
    /// `token`, since the token is not stored. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// On a call that returns the run recorded under its `run_name`, the option replaces the
    /// recorded value, and leaving it out (`None`) keeps it. `None` is `false` otherwise.
    pub abort_with_parent: Option<bool>,
    /// Name of the call site, made of 1 to 63 letters, digits, `_` and `-`. All calls with the same
    /// run name return the same child run, also after a migration, reboot or resurrection of this
    /// run.
    ///
    /// A call returns the run recorded under its run name in whatever status it is in, and starts
    /// a new one only when nothing is recorded under the name, or the recorded run is not found.
    /// Reusing the name for a different Actor, task, input, `build`, `force_permission_level` or
    /// `webhooks` fails. An input under a `content_type` other than JSON is not checked, and a
    /// warning is logged. Needs [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    ///
    /// With [`Configuration::auto_memoize_child_runs`](crate::Configuration::auto_memoize_child_runs),
    /// a call without a run name gets an implicit one.
    pub run_name: Option<String>,
    /// Wait for memory and Actor jobs on the account, as `apify-orchestrator` does, instead of
    /// failing when the platform refuses the start for lack of them. The starts with this option
    /// go one at a time. A refused one is tried again every second once 10 seconds have passed,
    /// during which none of them goes. Once this run is aborting, migrating or exiting, they fail
    /// instead.
    pub wait_for_capacity: bool,
}

/// Where [`Actor::call`] and [`Actor::call_task`] put the log of the run they started.
#[derive(Clone, Default)]
pub enum RunLog {
    /// Into this run's log while the run is waited for, each message prefixed with the name of the
    /// Actor and the run id.
    #[default]
    Redirect,
    /// To a function, which takes each message as it is (a custom `Log` in JS).
    Custom(Arc<dyn Fn(&str) + Send + Sync>),
    /// Nowhere (`log: null` in JS).
    Off,
}

impl std::fmt::Debug for RunLog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RunLog::Redirect => f.write_str("Redirect"),
            RunLog::Custom(_) => f.write_str("Custom(..)"),
            RunLog::Off => f.write_str("Off"),
        }
    }
}

/// Options of [`Actor::resurrect`]. Options left out keep the values of the original run.
#[derive(Clone, Debug, Default)]
pub struct ResurrectOptions {
    /// Resurrect with another token than the Actor's.
    pub token: Option<String>,
    /// The timeout of the run.
    pub timeout: Option<RunTimeout>,
    /// The tag or number of the build to run.
    pub build: Option<String>,
    /// The memory of the run, in megabytes.
    pub memory_mbytes: Option<i64>,
    /// The most the run may cost, in USD.
    pub max_total_charge_usd: Option<f64>,
    /// Restart the run when it fails.
    pub restart_on_error: Option<bool>,
}

/// What a start of a run takes, from any of the options of a start or a call.
struct RunStart {
    token: Option<String>,
    timeout: Option<RunTimeout>,
    start: ActorStartOptions,
    abort_with_parent: Option<bool>,
    run_name: Option<String>,
    wait_for_capacity: bool,
}

/// What a call waits with.
struct RunWait {
    wait: Option<Duration>,
    log: RunLog,
}

macro_rules! run_start {
    ($options:expr, $content_type:expr, $force_permission_level:expr) => {
        RunStart {
            token: $options.token,
            timeout: $options.timeout,
            start: ActorStartOptions {
                build: $options.build,
                memory_mbytes: $options.memory_mbytes,
                webhooks: $options.webhooks,
                max_total_charge_usd: $options.max_total_charge_usd,
                restart_on_error: $options.restart_on_error,
                wait_for_resources: $options.wait_for_resources,
                content_type: $content_type,
                force_permission_level: $force_permission_level,
                ..ActorStartOptions::default()
            },
            abort_with_parent: $options.abort_with_parent,
            run_name: $options.run_name,
            wait_for_capacity: $options.wait_for_capacity,
        }
    };
}

impl From<CallOptions> for (RunStart, RunWait) {
    fn from(options: CallOptions) -> Self {
        let wait = RunWait { wait: options.wait, log: options.log.clone() };
        (run_start!(options, options.content_type, options.force_permission_level), wait)
    }
}

impl From<StartOptions> for RunStart {
    fn from(options: StartOptions) -> Self {
        run_start!(options, options.content_type, options.force_permission_level)
    }
}

impl From<CallTaskOptions> for (RunStart, RunWait) {
    fn from(options: CallTaskOptions) -> Self {
        let wait = RunWait { wait: options.wait, log: options.log.clone() };
        (run_start!(options, None, None), wait)
    }
}

impl From<StartTaskOptions> for RunStart {
    fn from(options: StartTaskOptions) -> Self {
        run_start!(options, None, None)
    }
}

#[derive(Clone, Debug, Default)]
pub struct AbortOptions {
    pub token: Option<String>,
    /// The terminal status message of the aborted run.
    pub status_message: Option<String>,
    /// Let the run save its state before it ends.
    pub gracefully: Option<bool>,
}

#[derive(Clone, Debug, Default)]
pub struct MetamorphOptions {
    /// The build of the target Actor.
    pub build: Option<String>,
    /// The content type of the input: `application/json` by default for
    /// [`Actor::metamorph`], none for [`Actor::metamorph_raw`].
    pub content_type: Option<String>,
    /// How long to wait for the platform to stop the container; default
    /// [`Configuration::metamorph_after_sleep`](crate::Configuration::metamorph_after_sleep).
    pub after_sleep: Option<Duration>,
}

/// An ad-hoc webhook of the current run (see [`Actor::add_webhook`]).
#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WebhookOptions {
    pub event_types: Vec<String>,
    pub request_url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload_template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub headers_template: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ignore_ssl_errors: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub do_not_retry: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub should_interpolate_strings: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_apify_integration: Option<bool>,
}

impl Actor {
    fn client_for(token: Option<&str>) -> ApifyClient {
        match token {
            Some(token) => Self::new_client(token),
            None => Self::client().clone(),
        }
    }

    /// What remains of this run's timeout, on the platform.
    fn remaining_time_secs() -> Option<i64> {
        let timeout_at = Self::configuration().timeout_at.filter(|_| Self::is_at_home());
        let Some(timeout_at) = timeout_at else {
            tracing::warn!(
                "Using `inherit` argument is only possible when the Actor is running on the Apify platform and when \
                 the timeout for the Actor run is set."
            );
            return None;
        };
        let remaining_millis = (timeout_at - Utc::now()).num_milliseconds();
        Some(((remaining_millis + 999).div_euclid(1000)).max(MINIMUM_API_TIMEOUT_SECS))
    }

    fn timeout_secs(timeout: Option<RunTimeout>) -> Option<Option<i64>> {
        match timeout {
            Some(RunTimeout::Duration(timeout)) => Some(Some(whole_secs(timeout))),
            Some(RunTimeout::Inherit) => Some(Self::remaining_time_secs()),
            None => None,
        }
    }

    fn start_options(options: &RunStart) -> ActorStartOptions {
        let mut start = options.start.clone();
        if let Some(timeout_secs) = Self::timeout_secs(options.timeout) {
            start.run_timeout_secs = timeout_secs;
        }
        start
    }

    /// Starts an Actor or a task (`kind`) and records its run. `request_timeout` replaces the client's timeout of the start request.
    async fn start_run(
        kind: &'static str,
        id: &str,
        input: Option<RunInput>,
        options: &RunStart,
        request_timeout: Option<apify_client::Timeout>,
    ) -> ApifyClientResult<ActorRun> {
        let custom_client = options.token.as_deref().map(Self::new_client);
        let client = custom_client.as_ref().unwrap_or(Self::client());
        let mut start = Self::start_options(options);
        // Waited for here, where the waits are logged.
        let wait_for_resources = start.wait_for_resources.take();
        let tracker = Self::child_run_tracker();
        let request = ChildRunRequest {
            kind,
            id,
            input: input.clone(),
            content_type: options.start.content_type.as_deref(),
            build: options.start.build.as_deref(),
            force_permission_level: options.start.force_permission_level.as_deref(),
            webhooks: options.start.webhooks.as_deref(),
        };
        let input = input.as_ref();
        let start_once = |mut start: ActorStartOptions| async move {
            if kind == "task" {
                let client = match request_timeout {
                    Some(timeout) => client.task(id).with_timeout(timeout),
                    None => client.task(id),
                };
                let input = input.map(RunInput::to_raw_json).transpose()?;
                return client.start(input.as_ref(), task_start_options(start)).await;
            }
            let client = match request_timeout {
                Some(timeout) => client.actor(id).with_timeout(timeout),
                None => client.actor(id),
            };
            start.content_type = Some(RunInput::content_type(input, start.content_type));
            match input {
                Some(input) => client.start_raw(input.body(), start).await,
                None => client.start(None::<&()>, start).await,
            }
        };
        let start_once = move |start: ActorStartOptions| {
            start_waiting_for_resources(wait_for_resources, move || start_once(start.clone()))
        };
        let start_new = || async move {
            if options.wait_for_capacity {
                Self::child_run_tracker().capacity.start(|| start_once(start.clone())).await
            } else {
                start_once(start).await
            }
        };
        let run_name = options.run_name.as_deref();
        tracker.start_child_run(custom_client.as_ref(), options.abort_with_parent, run_name, &request, start_new).await
    }

    /// Starts an Actor or a task and waits for its run to finish. Like the client's `call`, but
    /// the run is recorded before it is waited for.
    async fn call_run(
        kind: &'static str,
        id: &str,
        input: Option<RunInput>,
        (options, run_wait): (RunStart, RunWait),
    ) -> ApifyClientResult<ActorRun> {
        let client = Self::client_for(options.token.as_deref());
        let wait = run_wait.wait.map(whole_secs);
        // As JS's `timeoutSecs: 'noTimeout'`: a start that takes long is waited for.
        let run = Self::start_run(kind, id, input, &options, Some(apify_client::Timeout::NoTimeout)).await?;
        let to = match run_wait.log {
            RunLog::Redirect => Some(None),
            RunLog::Custom(to) => Some(Some(to)),
            RunLog::Off => None,
        };
        let streamed_log = match to {
            Some(to) => {
                let token = options.token.as_deref().or(Self::configuration().client_token());
                match StreamedLog::start(&client, token, &run.id, None, to).await {
                    Ok(streamed_log) => Some(streamed_log),
                    Err(err) => {
                        tracing::warn!(
                            "Waiting for run {} without log redirection, which could not be set up: {err}",
                            run.id
                        );
                        None
                    }
                }
            }
            None => None,
        };
        let finished = client.run(run.id).wait_for_finish(wait).await;
        if let Some(streamed_log) = streamed_log {
            streamed_log.stop().await;
        }
        let finished = finished?;
        Self::child_run_tracker().update(&finished).await?;
        Ok(finished)
    }

    /// Starts an Actor (`username/actor-name` or its id) and waits for its run to finish.
    pub async fn call<T: Serialize>(
        actor_id: &str,
        input: Option<&T>,
        options: CallOptions,
    ) -> ApifyClientResult<ActorRun> {
        Self::call_run("actor", actor_id, RunInput::json(input)?, options.into()).await
    }

    /// [`call`](Self::call) with an input sent as it is, of [`CallOptions::content_type`] (a string
    /// or `Buffer` input in JS).
    pub async fn call_raw(actor_id: &str, input: &[u8], options: CallOptions) -> ApifyClientResult<ActorRun> {
        Self::call_run("actor", actor_id, Some(RunInput::raw(input)), options.into()).await
    }

    /// Starts an Actor without waiting for its run to finish.
    pub async fn start<T: Serialize>(
        actor_id: &str,
        input: Option<&T>,
        options: StartOptions,
    ) -> ApifyClientResult<ActorRun> {
        Self::start_run("actor", actor_id, RunInput::json(input)?, &options.into(), None).await
    }

    /// [`start`](Self::start) with an input sent as it is, of [`StartOptions::content_type`] (a
    /// string or `Buffer` input in JS).
    pub async fn start_raw(actor_id: &str, input: &[u8], options: StartOptions) -> ApifyClientResult<ActorRun> {
        Self::start_run("actor", actor_id, Some(RunInput::raw(input)), &options.into(), None).await
    }

    /// Runs a task, with `input` overriding the task's input, and waits for the run to finish.
    pub async fn call_task<T: Serialize>(
        task_id: &str,
        input: Option<&T>,
        options: CallTaskOptions,
    ) -> ApifyClientResult<ActorRun> {
        Self::call_run("task", task_id, RunInput::json(input)?, options.into()).await
    }

    /// Starts a task, with `input` overriding the task's input, without waiting for the run to
    /// finish.
    pub async fn start_task<T: Serialize>(
        task_id: &str,
        input: Option<&T>,
        options: StartTaskOptions,
    ) -> ApifyClientResult<ActorRun> {
        Self::start_run("task", task_id, RunInput::json(input)?, &options.into(), None).await
    }

    /// Resurrects a finished run (`SUCCEEDED`, `FAILED`, `ABORTED` or `TIMED-OUT`): it goes back
    /// to `RUNNING` and keeps its default storages.
    pub async fn resurrect(run_id: &str, options: ResurrectOptions) -> ApifyClientResult<ActorRun> {
        let client = Self::client_for(options.token.as_deref());
        let mut resurrect = RunResurrectOptions {
            build: options.build,
            memory_mbytes: options.memory_mbytes,
            max_total_charge_usd: options.max_total_charge_usd,
            restart_on_error: options.restart_on_error,
            ..RunResurrectOptions::default()
        };
        if let Some(timeout_secs) = Self::timeout_secs(options.timeout) {
            resurrect.run_timeout_secs = timeout_secs;
        }
        client.run(run_id).resurrect(resurrect).await
    }

    /// A client for each child run started by [`Actor::start`], [`Actor::call`],
    /// [`Actor::start_task`] or [`Actor::call_task`] after [`Actor::init`], in the order they were
    /// recorded, including the runs started before a migration, reboot or resurrection of this
    /// run.
    ///
    /// The child runs are recorded in the default key-value store under the
    /// `APIFY_ACTOR_CHILD_RUNS` key. A run started with a custom `token` uses that token, except
    /// for a run started before a migration, reboot or resurrection of this run, which uses the
    /// default client. Fails when [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs)
    /// is off.
    pub async fn child_runs() -> ApifyClientResult<Vec<ChildRunClient>> {
        Self::child_run_tracker().run_clients().await
    }

    /// Aborts a run. The status message goes to the aborted run.
    pub async fn abort(run_id: &str, options: AbortOptions) -> ApifyClientResult<ActorRun> {
        let client = Self::client_for(options.token.as_deref());
        if let Some(message) = options.status_message.as_ref().filter(|message| !message.is_empty()) {
            let body = serde_json::json!({ "statusMessage": message, "isStatusMessageTerminal": true });
            client.run(run_id).update(&body).await?;
        }
        client.run(run_id).abort(options.gracefully).await
    }

    /// Replaces this run's Actor with `target_actor_id`, keeping the run (and its storages). The
    /// input is sent as JSON. On the platform the process is then stopped; this waits for it.
    /// Does nothing off the platform.
    ///
    /// First, it stores the buffered items and the requests of the default queue still in memory,
    /// which the target Actor goes on with, and fails if the requests cannot be stored.
    pub async fn metamorph<T: Serialize>(
        target_actor_id: &str,
        input: Option<&T>,
        options: MetamorphOptions,
    ) -> ApifyClientResult<()> {
        Self::metamorph_with(target_actor_id, RunInput::json(input)?, options).await
    }

    /// [`metamorph`](Self::metamorph) with an input sent as it is, of
    /// [`MetamorphOptions::content_type`] (a `Buffer` input in JS).
    pub async fn metamorph_raw(
        target_actor_id: &str,
        input: &[u8],
        options: MetamorphOptions,
    ) -> ApifyClientResult<()> {
        Self::metamorph_with(target_actor_id, Some(RunInput::raw(input)), options).await
    }

    async fn metamorph_with(
        target_actor_id: &str,
        input: Option<RunInput>,
        options: MetamorphOptions,
    ) -> ApifyClientResult<()> {
        if !Self::is_at_home() {
            tracing::warn!("Actor::metamorph() is only supported when running on the Apify platform.");
            return Ok(());
        }
        let run_id = Self::run_id()?;
        // The target Actor would not know about a child run whose start is not recorded yet.
        Self::child_run_tracker().wait_for_starts_in_flight().await;
        // Nor about the items and requests still in memory.
        Self::store_held_in_memory().await.map_err(|err| match err {
            StorageError::Backend(err) => match err.downcast::<ApifyClientError>() {
                Ok(err) => *err,
                Err(err) => ApifyClientError::Http(err.to_string()),
            },
            err => ApifyClientError::Http(err.to_string()),
        })?;
        let content_type = RunInput::content_type(input.as_ref(), options.content_type);
        let metamorph = apify_client::RunMetamorphOptions { build: options.build, content_type: Some(content_type) };
        let run = Self::client().run(run_id);
        match input {
            Some(input) => run.metamorph_raw(target_actor_id, input.body(), metamorph).await?,
            None => run.metamorph(target_actor_id, None::<&()>, metamorph).await?,
        };
        tokio::time::sleep(options.after_sleep.unwrap_or(Self::configuration().metamorph_after_sleep)).await;
        Ok(())
    }

    /// Adds a webhook for events of the current run. Off the platform, it is not created and
    /// `None` is returned.
    pub async fn add_webhook(options: WebhookOptions) -> ApifyClientResult<Option<Webhook>> {
        if !Self::is_at_home() {
            tracing::warn!(
                "Actor::add_webhook() is only supported when running on the Apify platform. The webhook will not be \
                 invoked."
            );
            return Ok(None);
        }
        let run_id = Self::run_id()?;
        let mut webhook = serde_json::to_value(&options)?;
        webhook["isAdHoc"] = serde_json::Value::Bool(true);
        webhook["condition"] = serde_json::json!({ "actorRunId": run_id });
        Ok(Some(Self::client().webhooks().create(&webhook).await?))
    }

    /// A state saved in the default key-value store on every `PersistState` event and restored
    /// when the run restarts (after a migration, for example). `key` defaults to
    /// `APIFY_GLOBAL_STATE`, also when empty. Calls with the same key share the state.
    pub async fn use_state<T>(
        key: Option<&str>,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        Self::use_state_in(key, &StorageIdentifier::Default, default).await
    }

    /// [`use_state`](Self::use_state) in another key-value store (`keyValueStoreName` in JS).
    pub async fn use_state_in<T>(
        key: Option<&str>,
        store: &StorageIdentifier,
        default: impl Fn() -> T + Send + Sync + 'static,
    ) -> StorageResult<Arc<AutoSavedValue<T>>>
    where
        T: Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        let key = key.filter(|key| !key.is_empty()).unwrap_or(DEFAULT_STATE_KEY);
        Self::open_key_value_store(store, Default::default()).await?.get_auto_saved_value(key, default).await
    }

    fn run_id() -> ApifyClientResult<String> {
        Self::configuration().actor_run_id.clone().ok_or_else(|| {
            ApifyClientError::InvalidArgument("Environment variable ACTOR_RUN_ID is not set!".to_owned())
        })
    }
}

/// The seconds of `duration`, which the API takes as a whole number, a part of one rounded up: 0 has
/// a meaning of its own.
fn whole_secs(duration: Duration) -> i64 {
    (duration.as_secs() + u64::from(duration.subsec_nanos() > 0)) as i64
}

/// The options of a task's run from those of an Actor's. A task has no `content_type` (its input
/// is JSON) nor `force_permission_level`, so those are left out.
fn task_start_options(start: ActorStartOptions) -> TaskStartOptions {
    TaskStartOptions {
        build: start.build,
        memory_mbytes: start.memory_mbytes,
        run_timeout_secs: start.run_timeout_secs,
        wait_for_finish: None,
        max_items: None,
        max_total_charge_usd: start.max_total_charge_usd,
        restart_on_error: start.restart_on_error,
        webhooks: start.webhooks,
        wait_for_resources: start.wait_for_resources,
    }
}
