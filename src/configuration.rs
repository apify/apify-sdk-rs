//! [`Configuration`]: the settings of an Actor, from the environment variables the Apify platform
//! and the Apify CLI set, with the precedence and defaults of the JS SDK.
//!
//! Every value is resolved in this order: the first set environment variable of the field
//! (`ACTOR_*` before `APIFY_*` before `CRAWLEE_*`), then `./crawlee.json` (camelCase keys), then
//! the default. Empty variables count as unset. Values set in code go on top: the fields are public.

use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

pub use crawlee::core::ConfigurationError;

use crate::js::number::js_string_to_number;

/// Settings of an Actor run. [`crawlee`](Self::crawlee) holds the crawlee-rs settings, resolved
/// with the SDK's aliases of the `CRAWLEE_*` variables.
#[derive(Clone, Debug, PartialEq)]
pub struct Configuration {
    pub crawlee: crawlee::Configuration,
    /// `APIFY_IS_AT_HOME`: running on the Apify platform. The one source of truth for it in this
    /// SDK (the JS SDK also reads the variable directly in places).
    pub is_at_home: bool,
    /// `APIFY_TOKEN`.
    pub token: Option<String>,
    /// `APIFY_API_BASE_URL`, default `https://api.apify.com/`.
    pub api_base_url: String,
    /// `APIFY_API_PUBLIC_BASE_URL`, default `https://api.apify.com`.
    pub api_public_base_url: String,
    /// The zstd level (1 to 19) at which the API clients compress the bodies of their requests
    /// (those of at least 1 KiB). 1 by default, where the JS client uses brotli at quality 6: on
    /// dataset items, zstd 1 is about 2.5x faster than brotli 1, for bodies about 6% smaller. An
    /// invalid level keeps the API client's own compression. Set in code only, with no variable
    /// (no JS counterpart).
    pub api_zstd_level: u32,
    /// `ACTOR_DEFAULT_DATASET_ID`, `APIFY_DEFAULT_DATASET_ID`, default `default`.
    pub default_dataset_id: String,
    /// `ACTOR_DEFAULT_KEY_VALUE_STORE_ID`, `APIFY_DEFAULT_KEY_VALUE_STORE_ID`, default `default`.
    pub default_key_value_store_id: String,
    /// `ACTOR_DEFAULT_REQUEST_QUEUE_ID`, `APIFY_DEFAULT_REQUEST_QUEUE_ID`, default `default`.
    pub default_request_queue_id: String,
    /// `ACTOR_INPUT_KEY`, `APIFY_INPUT_KEY`, `CRAWLEE_INPUT_KEY`, default `INPUT`.
    pub input_key: String,
    /// `APIFY_METAMORPH_AFTER_SLEEP_MILLIS`, default 5 minutes: how long `metamorph` and `reboot`
    /// wait for the platform to stop the container.
    pub metamorph_after_sleep: Duration,
    /// `ACTOR_EVENTS_WEBSOCKET_URL`, `APIFY_ACTOR_EVENTS_WS_URL`.
    pub actor_events_ws_url: Option<String>,
    /// `ACTOR_ID`, `APIFY_ACTOR_ID`.
    pub actor_id: Option<String>,
    /// `ACTOR_RUN_ID`, `APIFY_ACTOR_RUN_ID`.
    pub actor_run_id: Option<String>,
    /// `ACTOR_TASK_ID`, `APIFY_ACTOR_TASK_ID`.
    pub actor_task_id: Option<String>,
    /// `ACTOR_BUILD_ID`, `APIFY_ACTOR_BUILD_ID`.
    pub actor_build_id: Option<String>,
    /// `ACTOR_BUILD_NUMBER`, `APIFY_ACTOR_BUILD_NUMBER`.
    pub actor_build_number: Option<String>,
    /// `ACTOR_BUILD_TAGS`, comma-separated.
    pub actor_build_tags: Option<Vec<String>>,
    /// `ACTOR_FULL_NAME`: `username/actor-name`.
    pub actor_full_name: Option<String>,
    /// `APIFY_WORKFLOW_KEY`.
    pub workflow_key: Option<String>,
    /// `ACTOR_STARTED_AT`, `APIFY_STARTED_AT`: when the run started.
    pub started_at: Option<DateTime<Utc>>,
    /// `ACTOR_TIMEOUT_AT`, `APIFY_TIMEOUT_AT`: when the run times out.
    pub timeout_at: Option<DateTime<Utc>>,
    /// `ACTOR_MAX_PAID_DATASET_ITEMS`.
    pub max_paid_dataset_items: Option<u64>,
    /// `APIFY_DEDICATED_CPUS`.
    pub dedicated_cpus: Option<f64>,
    /// `ACTOR_WEB_SERVER_PORT`, `APIFY_CONTAINER_PORT`, default 4321.
    pub container_port: u16,
    /// `ACTOR_WEB_SERVER_URL`, `APIFY_CONTAINER_URL`, default `http://localhost:4321`.
    pub container_url: String,
    /// `ACTOR_STANDBY_PORT`, default 4321. Deprecated in the JS SDK in favor of `container_port`.
    pub standby_port: u16,
    /// `ACTOR_STANDBY_URL`.
    pub standby_url: Option<String>,
    /// `APIFY_PROXY_HOSTNAME`, default `proxy.apify.com`.
    pub proxy_hostname: String,
    /// `APIFY_PROXY_PASSWORD`.
    pub proxy_password: Option<String>,
    /// `APIFY_PROXY_PORT`, default 8000.
    pub proxy_port: u16,
    /// `APIFY_PROXY_STATUS_URL`, default `http://proxy.apify.com`.
    pub proxy_status_url: String,
    /// `APIFY_USER_ID`.
    pub user_id: Option<String>,
    /// `APIFY_USER_IS_PAYING`: whether the user who started the run is paying.
    pub user_is_paying: bool,
    /// `ACTOR_PERMISSION_LEVEL`.
    pub actor_permission_level: Option<String>,
    /// `APIFY_INPUT_SECRETS_PRIVATE_KEY_PASSPHRASE`.
    pub input_secrets_private_key_passphrase: Option<String>,
    /// `APIFY_INPUT_SECRETS_PRIVATE_KEY_FILE`: the base64-encoded PEM of the key (not a path).
    pub input_secrets_private_key_file: Option<String>,
    /// `ACTOR_MAX_TOTAL_CHARGE_USD`. 0 and unset mean no limit (infinity).
    pub max_total_charge_usd: f64,
    /// `APIFY_META_ORIGIN`.
    pub meta_origin: Option<String>,
    /// `ACTOR_TEST_PAY_PER_EVENT`: simulate pay-per-event charging locally.
    pub test_pay_per_event: bool,
    /// `APIFY_ACTOR_PRICING_INFO`: JSON set by the platform.
    pub actor_pricing_info: Option<String>,
    /// `APIFY_CHARGED_ACTOR_EVENT_COUNTS`: JSON set by the platform.
    pub charged_event_counts: Option<String>,
    /// `ACTOR_STORAGES_JSON`: the storages of the Actor's schema, by alias.
    pub actor_storages_json: Option<String>,
    /// `APIFY_AUTO_MEMOIZE_CHILD_RUNS`: gives each start or call of a child run without a
    /// [`run_name`](crate::CallOptions::run_name) an implicit one, derived from the Actor or task, the
    /// input, and the `build`, `force_permission_level` and `webhooks` options. Identical calls then
    /// return the same child run, a failed one too; other options, such as the memory, make no
    /// difference. An input under a `content_type` other than JSON fails the call. Needs
    /// [`InitOptions::track_child_runs`](crate::InitOptions::track_child_runs).
    pub auto_memoize_child_runs: bool,
    /// `storageClientOptions` of `crawlee.json` (no variable, as in JS): options of the API clients
    /// the SDK makes.
    pub storage_client_options: StorageClientOptions,
}

/// Options of the API clients the SDK makes (`storageClientOptions` in JS, whose options the
/// clients of `newClient` take). Unset options keep the client's defaults, except `max_retries`
/// of the storages' client, which is 3.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StorageClientOptions {
    /// `maxRetries`.
    pub max_retries: Option<u32>,
    /// `minDelayBetweenRetriesMillis`.
    pub min_delay_between_retries: Option<Duration>,
    /// `timeoutShortSecs`.
    pub timeout_short: Option<Duration>,
    /// `timeoutMediumSecs`.
    pub timeout_medium: Option<Duration>,
    /// `timeoutLongSecs`.
    pub timeout_long: Option<Duration>,
    /// `timeoutMaxSecs`.
    pub timeout_max: Option<Duration>,
    /// `headers`: sent with every request.
    pub headers: Vec<(String, String)>,
}

impl StorageClientOptions {
    /// The options of the JSON object of `crawlee.json`. Other keys are left out.
    fn from_json(options: &Map<String, Value>) -> Result<Self, ConfigurationError> {
        let invalid = |key: &str, expected| ConfigurationError {
            name: format!("storageClientOptions.{key}"),
            value: options.get(key).map(Value::to_string).unwrap_or_default(),
            expected,
        };
        let number = |key: &str| -> Result<Option<f64>, ConfigurationError> {
            match options.get(key) {
                None | Some(Value::Null) => Ok(None),
                Some(value) => match value.as_f64().filter(|number| *number >= 0.0) {
                    Some(number) => Ok(Some(number)),
                    None => Err(invalid(key, "a number, not negative")),
                },
            }
        };
        let seconds = |key: &str| Ok::<_, ConfigurationError>(number(key)?.map(Duration::from_secs_f64));
        let headers = match options.get("headers") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Object(headers)) => headers
                .iter()
                .map(|(name, value)| match value {
                    Value::String(value) => Ok((name.clone(), value.clone())),
                    _ => Err(invalid("headers", "an object of strings")),
                })
                .collect::<Result<_, _>>()?,
            Some(_) => return Err(invalid("headers", "an object of strings")),
        };
        Ok(StorageClientOptions {
            max_retries: number("maxRetries")?.map(|number| number as u32),
            min_delay_between_retries: number("minDelayBetweenRetriesMillis")?
                .map(|millis| Duration::from_secs_f64(millis / 1000.0)),
            timeout_short: seconds("timeoutShortSecs")?,
            timeout_medium: seconds("timeoutMediumSecs")?,
            timeout_long: seconds("timeoutLongSecs")?,
            timeout_max: seconds("timeoutMaxSecs")?,
            headers,
        })
    }
}

impl Default for Configuration {
    /// The configuration of an empty environment.
    fn default() -> Self {
        Configuration::from_sources(|_| None, None)
    }
}

/// `'0'` and `'false'` (any case) are false; any other value is true (`coerceBoolean` in JS).
pub(crate) fn parse_bool(value: &str) -> bool {
    !matches!(value.to_ascii_lowercase().as_str(), "0" | "false")
}

/// Aliases of crawlee-rs's variables: the SDK reads these first, in this order.
fn crawlee_aliases(name: &str) -> &'static [&'static str] {
    match name {
        "CRAWLEE_MEMORY_MBYTES" => &["ACTOR_MEMORY_MBYTES", "APIFY_MEMORY_MBYTES"],
        "CRAWLEE_AVAILABLE_MEMORY_RATIO" => &["APIFY_AVAILABLE_MEMORY_RATIO"],
        "CRAWLEE_PERSIST_STATE_INTERVAL_MILLIS" => {
            &["APIFY_PERSIST_STATE_INTERVAL_MILLIS", "APIFY_TEST_PERSIST_INTERVAL_MILLIS"]
        }
        "CRAWLEE_PURGE_ON_START" => &["APIFY_PURGE_ON_START"],
        _ => &[],
    }
}

/// Where values come from: environment variables and the parsed `crawlee.json`.
struct Sources<E> {
    env: E,
    file: Map<String, Value>,
}

impl<E: Fn(&str) -> Option<String>> Sources<E> {
    fn var(&self, names: &[&str]) -> Option<String> {
        names.iter().find_map(|name| (self.env)(name).filter(|value| !value.is_empty()))
    }

    fn file_string(&self, key: &str) -> Option<String> {
        match self.file.get(key)? {
            Value::String(value) => Some(value.clone()),
            Value::Number(value) => Some(value.to_string()),
            Value::Bool(value) => Some(value.to_string()),
            _ => None,
        }
    }

    fn string(&self, names: &[&str], key: &str) -> Option<String> {
        self.named(names, key).map(|(_, value)| value)
    }

    /// The value with where it came from: the first variable set, else the file's key.
    fn named(&self, names: &[&str], key: &str) -> Option<(String, String)> {
        names
            .iter()
            .find_map(|name| {
                (self.env)(name).filter(|value| !value.is_empty()).map(|value| ((*name).to_owned(), value))
            })
            .or_else(|| self.file_string(key).map(|value| (key.to_owned(), value)))
    }

    fn string_or(&self, names: &[&str], key: &str, default: &str) -> String {
        self.string(names, key).unwrap_or_else(|| default.to_owned())
    }

    /// A date, as RFC 3339; one that does not parse is an error, as the JS SDK throws.
    fn date(&self, names: &[&str], key: &str) -> Result<Option<DateTime<Utc>>, ConfigurationError> {
        let Some((name, value)) = self.named(names, key) else { return Ok(None) };
        match DateTime::parse_from_rfc3339(value.trim()) {
            Ok(date) => Ok(Some(date.with_timezone(&Utc))),
            Err(_) => Err(ConfigurationError { name, value: format!("{value:?}"), expected: "an RFC 3339 date" }),
        }
    }

    /// A comma-separated list, without empty items.
    fn list(&self, names: &[&str], key: &str) -> Option<Vec<String>> {
        let value = self.string(names, key)?;
        Some(value.split(',').map(str::trim).filter(|item| !item.is_empty()).map(str::to_owned).collect())
    }

    fn bool_or(&self, names: &[&str], key: &str, default: bool) -> bool {
        self.string(names, key).map_or(default, |value| parse_bool(&value))
    }

    /// A number as JS's `Number(text)` reads it (`1.5`, `3e5`, `0x10`). One that does not parse
    /// is an error, as the JS SDK throws; so is one out of the range of the setting (a port over
    /// 65535).
    fn number<T: FromJsNumber>(&self, names: &[&str], key: &str) -> Result<Option<T>, ConfigurationError> {
        let Some((name, value)) = self.named(names, key) else { return Ok(None) };
        match T::from_js_number(js_string_to_number(&value)) {
            Some(number) => Ok(Some(number)),
            None => Err(ConfigurationError { name, value: format!("{value:?}"), expected: T::EXPECTED }),
        }
    }
}

/// A setting's type, from the number JS reads.
trait FromJsNumber: Sized {
    /// What the error of a value that is not one says is expected.
    const EXPECTED: &'static str = "a number";
    fn from_js_number(number: f64) -> Option<Self>;
}

impl FromJsNumber for f64 {
    fn from_js_number(number: f64) -> Option<Self> {
        number.is_finite().then_some(number)
    }
}

/// Counts and milliseconds: rounded, and a negative one is 0, as in crawlee-rs.
impl FromJsNumber for u64 {
    fn from_js_number(number: f64) -> Option<Self> {
        number.is_finite().then(|| number.max(0.0).round() as u64)
    }
}

/// Ports.
impl FromJsNumber for u16 {
    const EXPECTED: &'static str = "a port number, from 0 to 65535";
    fn from_js_number(number: f64) -> Option<Self> {
        let number = number.round();
        (0.0..=f64::from(u16::MAX)).contains(&number).then_some(number as u16)
    }
}

impl Configuration {
    /// The configuration of this process: its environment variables and `./crawlee.json`.
    ///
    /// # Panics
    ///
    /// On a value the JS SDK rejects, as its `new Configuration()` throws. See
    /// [`try_from_env`](Self::try_from_env).
    pub fn from_env() -> Self {
        Self::try_from_env().unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`from_env`](Self::from_env), returning an invalid value as an error.
    pub fn try_from_env() -> Result<Self, ConfigurationError> {
        Self::try_from_sources(|name| std::env::var(name).ok(), std::fs::read_to_string("crawlee.json").ok())
    }

    /// The configuration from the variables `env` returns and `file`, the text of a `crawlee.json`.
    ///
    /// # Panics
    ///
    /// On a value the JS SDK rejects. See [`try_from_sources`](Self::try_from_sources).
    pub fn from_sources(env: impl Fn(&str) -> Option<String>, file: Option<String>) -> Self {
        Self::try_from_sources(env, file).unwrap_or_else(|err| panic!("{err}"))
    }

    /// [`from_sources`](Self::from_sources), returning an invalid value as an error: a number or
    /// a date that does not parse, here or in the settings crawlee-rs reads.
    pub fn try_from_sources(
        env: impl Fn(&str) -> Option<String>,
        file: Option<String>,
    ) -> Result<Self, ConfigurationError> {
        // JSON5, with a leading byte order mark allowed, as crawlee-rs reads it (which warns when it
        // does not parse).
        let file_map = file
            .as_deref()
            .map(|text| text.strip_prefix('\u{feff}').unwrap_or(text))
            .and_then(|text| {
                serde_json::from_str::<Map<String, Value>>(text).ok().or_else(|| json5::from_str(text).ok())
            })
            .unwrap_or_default();
        let sources = Sources { env: &env, file: file_map };

        let aliased_env = |name: &str| {
            let mut names = crawlee_aliases(name).to_vec();
            names.push(name);
            sources.var(&names)
        };
        let mut crawlee = crawlee::Configuration::try_from_sources(aliased_env, file)?;

        let is_at_home = sources.bool_or(&["APIFY_IS_AT_HOME"], "isAtHome", false);
        // The whole machine belongs to the Actor on the platform.
        let memory_ratio_set = sources
            .string(&["APIFY_AVAILABLE_MEMORY_RATIO", "CRAWLEE_AVAILABLE_MEMORY_RATIO"], "availableMemoryRatio")
            .is_some();
        if is_at_home && !memory_ratio_set {
            crawlee.available_memory_ratio = 1.0;
        }

        let max_total_charge_usd = match sources.number::<f64>(&["ACTOR_MAX_TOTAL_CHARGE_USD"], "maxTotalChargeUsd")? {
            Some(value) if value != 0.0 => value,
            _ => f64::INFINITY,
        };

        Ok(Configuration {
            crawlee,
            is_at_home,
            token: sources.string(&["APIFY_TOKEN"], "token"),
            api_base_url: sources.string_or(&["APIFY_API_BASE_URL"], "apiBaseUrl", "https://api.apify.com/"),
            api_public_base_url: sources.string_or(
                &["APIFY_API_PUBLIC_BASE_URL"],
                "apiPublicBaseUrl",
                "https://api.apify.com",
            ),
            api_zstd_level: 1,
            default_dataset_id: sources.string_or(
                &["ACTOR_DEFAULT_DATASET_ID", "APIFY_DEFAULT_DATASET_ID"],
                "defaultDatasetId",
                "default",
            ),
            default_key_value_store_id: sources.string_or(
                &["ACTOR_DEFAULT_KEY_VALUE_STORE_ID", "APIFY_DEFAULT_KEY_VALUE_STORE_ID"],
                "defaultKeyValueStoreId",
                "default",
            ),
            default_request_queue_id: sources.string_or(
                &["ACTOR_DEFAULT_REQUEST_QUEUE_ID", "APIFY_DEFAULT_REQUEST_QUEUE_ID"],
                "defaultRequestQueueId",
                "default",
            ),
            input_key: sources.string_or(
                &["ACTOR_INPUT_KEY", "APIFY_INPUT_KEY", "CRAWLEE_INPUT_KEY"],
                "inputKey",
                "INPUT",
            ),
            metamorph_after_sleep: Duration::from_millis(
                sources
                    .number(&["APIFY_METAMORPH_AFTER_SLEEP_MILLIS"], "metamorphAfterSleepMillis")?
                    .unwrap_or(300_000),
            ),
            actor_events_ws_url: sources
                .string(&["ACTOR_EVENTS_WEBSOCKET_URL", "APIFY_ACTOR_EVENTS_WS_URL"], "actorEventsWsUrl"),
            actor_id: sources.string(&["ACTOR_ID", "APIFY_ACTOR_ID"], "actorId"),
            actor_run_id: sources.string(&["ACTOR_RUN_ID", "APIFY_ACTOR_RUN_ID"], "actorRunId"),
            actor_task_id: sources.string(&["ACTOR_TASK_ID", "APIFY_ACTOR_TASK_ID"], "actorTaskId"),
            actor_build_id: sources.string(&["ACTOR_BUILD_ID", "APIFY_ACTOR_BUILD_ID"], "actorBuildId"),
            actor_build_number: sources.string(&["ACTOR_BUILD_NUMBER", "APIFY_ACTOR_BUILD_NUMBER"], "actorBuildNumber"),
            actor_build_tags: sources.list(&["ACTOR_BUILD_TAGS"], "actorBuildTags"),
            actor_full_name: sources.string(&["ACTOR_FULL_NAME"], "actorFullName"),
            workflow_key: sources.string(&["APIFY_WORKFLOW_KEY"], "workflowKey"),
            started_at: sources.date(&["ACTOR_STARTED_AT", "APIFY_STARTED_AT"], "startedAt")?,
            timeout_at: sources.date(&["ACTOR_TIMEOUT_AT", "APIFY_TIMEOUT_AT"], "timeoutAt")?,
            max_paid_dataset_items: sources.number(&["ACTOR_MAX_PAID_DATASET_ITEMS"], "maxPaidDatasetItems")?,
            dedicated_cpus: sources.number(&["APIFY_DEDICATED_CPUS"], "dedicatedCpus")?,
            container_port: sources
                .number(&["ACTOR_WEB_SERVER_PORT", "APIFY_CONTAINER_PORT"], "containerPort")?
                .unwrap_or(4321),
            container_url: sources.string_or(
                &["ACTOR_WEB_SERVER_URL", "APIFY_CONTAINER_URL"],
                "containerUrl",
                "http://localhost:4321",
            ),
            standby_port: sources.number(&["ACTOR_STANDBY_PORT"], "standbyPort")?.unwrap_or(4321),
            standby_url: sources.string(&["ACTOR_STANDBY_URL"], "standbyUrl"),
            proxy_hostname: sources.string_or(&["APIFY_PROXY_HOSTNAME"], "proxyHostname", "proxy.apify.com"),
            proxy_password: sources.string(&["APIFY_PROXY_PASSWORD"], "proxyPassword"),
            proxy_port: sources.number(&["APIFY_PROXY_PORT"], "proxyPort")?.unwrap_or(8000),
            proxy_status_url: sources.string_or(
                &["APIFY_PROXY_STATUS_URL"],
                "proxyStatusUrl",
                "http://proxy.apify.com",
            ),
            user_id: sources.string(&["APIFY_USER_ID"], "userId"),
            user_is_paying: sources.bool_or(&["APIFY_USER_IS_PAYING"], "userIsPaying", false),
            actor_permission_level: sources.string(&["ACTOR_PERMISSION_LEVEL"], "actorPermissionLevel"),
            input_secrets_private_key_passphrase: sources
                .string(&["APIFY_INPUT_SECRETS_PRIVATE_KEY_PASSPHRASE"], "inputSecretsPrivateKeyPassphrase"),
            input_secrets_private_key_file: sources
                .string(&["APIFY_INPUT_SECRETS_PRIVATE_KEY_FILE"], "inputSecretsPrivateKeyFile"),
            max_total_charge_usd,
            meta_origin: sources.string(&["APIFY_META_ORIGIN"], "metaOrigin"),
            test_pay_per_event: sources.bool_or(&["ACTOR_TEST_PAY_PER_EVENT"], "testPayPerEvent", false),
            actor_pricing_info: sources.string(&["APIFY_ACTOR_PRICING_INFO"], "actorPricingInfo"),
            charged_event_counts: sources.string(&["APIFY_CHARGED_ACTOR_EVENT_COUNTS"], "chargedEventCounts"),
            actor_storages_json: sources.string(&["ACTOR_STORAGES_JSON"], "actorStoragesJson"),
            auto_memoize_child_runs: sources.bool_or(&["APIFY_AUTO_MEMOIZE_CHILD_RUNS"], "autoMemoizeChildRuns", false),
            storage_client_options: match sources.file.get("storageClientOptions") {
                None | Some(Value::Null) => StorageClientOptions::default(),
                Some(Value::Object(options)) => StorageClientOptions::from_json(options)?,
                Some(value) => {
                    return Err(ConfigurationError {
                        name: "storageClientOptions".to_owned(),
                        value: value.to_string(),
                        expected: "an object",
                    });
                }
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::path::PathBuf;

    use super::*;

    fn configuration(vars: &[(&str, &str)], file: Option<&str>) -> Configuration {
        try_configuration(vars, file).unwrap()
    }

    fn try_configuration(vars: &[(&str, &str)], file: Option<&str>) -> Result<Configuration, ConfigurationError> {
        let vars: HashMap<String, String> = vars.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect();
        Configuration::try_from_sources(|name| vars.get(name).cloned(), file.map(str::to_owned))
    }

    #[test]
    fn defaults() {
        let config = Configuration::default();
        assert!(!config.is_at_home);
        assert!(!config.auto_memoize_child_runs);
        assert_eq!(config.api_base_url, "https://api.apify.com/");
        assert_eq!(config.api_public_base_url, "https://api.apify.com");
        assert_eq!(config.default_dataset_id, "default");
        assert_eq!(config.input_key, "INPUT");
        assert_eq!(config.metamorph_after_sleep, Duration::from_secs(300));
        assert_eq!((config.proxy_hostname.as_str(), config.proxy_port), ("proxy.apify.com", 8000));
        assert_eq!(config.container_url, "http://localhost:4321");
        assert_eq!(config.max_total_charge_usd, f64::INFINITY);
        assert_eq!(config.crawlee, crawlee::Configuration::default());
    }

    /// `storageClientOptions` of `crawlee.json`, the options of the SDK's API clients.
    #[test]
    fn storage_client_options_come_from_the_file() {
        assert_eq!(configuration(&[], None).storage_client_options, StorageClientOptions::default());
        let file = r#"{"storageClientOptions": {"maxRetries": 5, "minDelayBetweenRetriesMillis": 250,
            "timeoutMaxSecs": 60, "headers": {"x-integration": "test"}, "other": true}}"#;
        let options = configuration(&[], Some(file)).storage_client_options;
        assert_eq!(options.max_retries, Some(5));
        assert_eq!(options.min_delay_between_retries, Some(Duration::from_millis(250)));
        assert_eq!(options.timeout_max, Some(Duration::from_secs(60)));
        assert_eq!(options.timeout_short, None);
        assert_eq!(options.headers, [("x-integration".to_owned(), "test".to_owned())]);
        let invalid = try_configuration(&[], Some(r#"{"storageClientOptions": {"maxRetries": "many"}}"#));
        assert_eq!(invalid.unwrap_err().name, "storageClientOptions.maxRetries");
        assert!(try_configuration(&[], Some(r#"{"storageClientOptions": 3}"#)).is_err());
    }

    #[test]
    fn actor_variables_win_over_apify_and_crawlee_ones() {
        let config = configuration(
            &[
                ("ACTOR_DEFAULT_DATASET_ID", "actor-ds"),
                ("APIFY_DEFAULT_DATASET_ID", "apify-ds"),
                ("ACTOR_INPUT_KEY", ""),
                ("APIFY_INPUT_KEY", "APIFY_INPUT"),
                ("CRAWLEE_INPUT_KEY", "CRAWLEE_INPUT"),
                ("APIFY_MEMORY_MBYTES", "2048"),
                ("CRAWLEE_MEMORY_MBYTES", "1024"),
                ("APIFY_PURGE_ON_START", "0"),
                ("CRAWLEE_STORAGE_DIR", "/tmp/storage"),
            ],
            None,
        );
        assert_eq!(config.default_dataset_id, "actor-ds");
        assert_eq!(config.input_key, "APIFY_INPUT", "empty variables are skipped");
        assert_eq!(config.crawlee.memory_mbytes, Some(2048));
        assert!(!config.crawlee.purge_on_start);
        assert_eq!(config.crawlee.storage_dir, PathBuf::from("/tmp/storage"));
    }

    #[test]
    fn the_platform_gets_all_memory_unless_configured() {
        let at_home = configuration(&[("APIFY_IS_AT_HOME", "1")], None);
        assert!(at_home.is_at_home);
        assert_eq!(at_home.crawlee.available_memory_ratio, 1.0);

        let configured = configuration(&[("APIFY_IS_AT_HOME", "1"), ("CRAWLEE_AVAILABLE_MEMORY_RATIO", "0.5")], None);
        assert_eq!(configured.crawlee.available_memory_ratio, 0.5);

        let from_file = configuration(&[("APIFY_IS_AT_HOME", "true")], Some(r#"{"availableMemoryRatio": 0.3}"#));
        assert_eq!(from_file.crawlee.available_memory_ratio, 0.3);

        let not_at_home = configuration(&[("APIFY_IS_AT_HOME", "false")], None);
        assert!(!not_at_home.is_at_home, "coerced like a boolean, not by presence");
        assert_eq!(not_at_home.crawlee.available_memory_ratio, 0.25);
    }

    #[test]
    fn crawlee_json_is_below_the_environment() {
        let file = r#"{ "token": "from-file", "proxyPort": 9000, "testPayPerEvent": true, "inputKey": "FILE_INPUT" }"#;
        let config = configuration(&[("APIFY_TOKEN", "from-env")], Some(file));
        assert_eq!(config.token.as_deref(), Some("from-env"));
        assert_eq!(config.proxy_port, 9000);
        assert!(config.test_pay_per_event);
        assert_eq!(config.input_key, "FILE_INPUT");
    }

    #[test]
    fn crawlee_json_is_json5_with_a_byte_order_mark_as_in_crawlee() {
        let file = "\u{feff}{ token: 'from-file', proxyPort: 9000, // a comment\n }";
        let config = configuration(&[], Some(file));
        assert_eq!((config.token.as_deref(), config.proxy_port), (Some("from-file"), 9000));
    }

    #[test]
    fn numbers_are_read_as_js_number_reads_them() {
        let config = configuration(
            &[
                ("APIFY_METAMORPH_AFTER_SLEEP_MILLIS", "3e5"),
                ("APIFY_DEDICATED_CPUS", "1.5"),
                ("APIFY_PROXY_PORT", "0x1F90"),
                ("ACTOR_STANDBY_PORT", " 4322.0 "),
                ("ACTOR_MAX_PAID_DATASET_ITEMS", "-1"),
            ],
            None,
        );
        assert_eq!(config.metamorph_after_sleep, Duration::from_millis(300_000));
        assert_eq!(config.dedicated_cpus, Some(1.5));
        assert_eq!((config.proxy_port, config.standby_port), (8080, 4322));
        assert_eq!(config.max_paid_dataset_items, Some(0));
    }

    /// As the JS SDK's `new Configuration()` throws, an invalid number or date is an error, here
    /// and in the settings crawlee-rs reads.
    #[test]
    fn invalid_values_are_errors() {
        let error = |vars: &[(&str, &str)], file: Option<&str>| try_configuration(vars, file).unwrap_err().to_string();
        assert_eq!(
            error(&[("ACTOR_STANDBY_PORT", "1_000")], None),
            "Invalid value of ACTOR_STANDBY_PORT: \"1_000\" (expected a port number, from 0 to 65535)"
        );
        assert!(
            error(&[("APIFY_PROXY_PORT", "70000")], None).contains("APIFY_PROXY_PORT"),
            "out of the range of a port"
        );
        assert_eq!(
            error(&[("ACTOR_STARTED_AT", "yesterday")], None),
            "Invalid value of ACTOR_STARTED_AT: \"yesterday\" (expected an RFC 3339 date)"
        );
        assert!(error(&[("ACTOR_MAX_TOTAL_CHARGE_USD", "lots")], None).contains("ACTOR_MAX_TOTAL_CHARGE_USD"));
        assert!(error(&[], Some(r#"{"proxyPort": "abc"}"#)).contains("proxyPort"), "named by the file's key");
        assert!(error(&[("APIFY_MEMORY_MBYTES", "lots")], None).contains("CRAWLEE_MEMORY_MBYTES"), "crawlee-rs's too");
    }

    #[test]
    fn zero_max_total_charge_means_no_limit() {
        assert_eq!(configuration(&[("ACTOR_MAX_TOTAL_CHARGE_USD", "0")], None).max_total_charge_usd, f64::INFINITY);
        assert_eq!(configuration(&[("ACTOR_MAX_TOTAL_CHARGE_USD", "1.5")], None).max_total_charge_usd, 1.5);
    }

    #[test]
    fn run_metadata() {
        let unset = Configuration::default();
        assert_eq!((unset.actor_build_id, unset.actor_build_tags, unset.started_at), (None, None, None));
        assert_eq!((unset.max_paid_dataset_items, unset.dedicated_cpus), (None, None));

        let config = configuration(
            &[
                ("ACTOR_BUILD_ID", "build-id"),
                ("APIFY_ACTOR_BUILD_ID", "apify-build"),
                ("APIFY_ACTOR_BUILD_NUMBER", "0.1.23"),
                ("ACTOR_BUILD_TAGS", " latest, ,beta "),
                ("ACTOR_FULL_NAME", "user/actor"),
                ("APIFY_WORKFLOW_KEY", "workflow-key"),
                ("APIFY_STARTED_AT", "2017-01-01T00:00:00.000Z"),
                ("ACTOR_TIMEOUT_AT", "2017-01-01T01:00:00.000Z"),
                ("APIFY_TIMEOUT_AT", "2018-01-01T01:00:00.000Z"),
                ("ACTOR_MAX_PAID_DATASET_ITEMS", "1000"),
                ("APIFY_DEDICATED_CPUS", "2.5"),
                ("APIFY_AUTO_MEMOIZE_CHILD_RUNS", "true"),
            ],
            None,
        );
        assert_eq!(config.actor_build_id.as_deref(), Some("build-id"), "ACTOR_* before APIFY_*");
        assert_eq!(config.actor_build_number.as_deref(), Some("0.1.23"), "APIFY_* as the fallback");
        assert_eq!(config.actor_build_tags, Some(vec!["latest".to_owned(), "beta".to_owned()]));
        assert_eq!(config.actor_full_name.as_deref(), Some("user/actor"));
        assert_eq!(config.workflow_key.as_deref(), Some("workflow-key"));
        assert_eq!(config.started_at.unwrap().to_rfc3339(), "2017-01-01T00:00:00+00:00");
        assert_eq!(config.timeout_at.unwrap().to_rfc3339(), "2017-01-01T01:00:00+00:00");
        assert_eq!(config.max_paid_dataset_items, Some(1000));
        assert_eq!(config.dedicated_cpus, Some(2.5));
        assert!(config.auto_memoize_child_runs);
    }
}
