//! Apify SDK for Rust: run [crawlee-rs](https://github.com/apify/crawlee-rs) crawlers as
//! Actors on the [Apify platform](https://apify.com), a port of the JS SDK (`apify` on npm).
//!
//! See `docs/plan.md` for the scope and the milestones.

pub mod actor;
pub mod charging;
pub mod child_runs;
pub mod client;
pub mod configuration;
#[cfg(feature = "cpu-profile")]
pub mod cpu_profile;
pub mod env_vars;
pub mod events;
pub mod google_sheets;
pub mod input;
pub mod input_secrets;
pub mod js;
pub mod log;
#[doc(hidden)]
pub mod lru;
pub mod platform;
pub mod proxy;
pub mod push;
pub mod push_buffer;
mod run_log;
mod schema_repair;
pub mod schema_validation;
pub mod storage;
pub mod url_filters;

pub use crate::actor::{
    Actor, ActorListenerId, ExitOptions, InitError, InitOptions, OpenOptions, RebootOptions, StatusMessageOptions,
    exit_codes,
};
pub use crate::child_runs::ChildRunClient;
pub use crate::client::{RateLimitCounter, new_client, new_client_builder};
pub use crate::configuration::{Configuration, ConfigurationError, StorageClientOptions};
pub use crate::input::{ActorInputError, ActorInputErrorCode, GetInputError, Input};
pub use crate::platform::{
    AbortOptions, CallOptions, CallTaskOptions, MetamorphOptions, ResurrectOptions, RunLog, RunTimeout, StartOptions,
    StartTaskOptions, WebhookOptions,
};
pub use crate::proxy::{ProxyConfiguration, ProxyConfigurationOptions};
pub use crate::push::{InvalidItem, OnInvalidItems, PushError, PushOptions, PushResult};
pub use crate::push_buffer::BufferedPush;
pub use crate::storage::{ApifyStorageBackend, RequestQueueAccess, SmartStorageBackend};

/// The API client crate this SDK is built on, for the types of its options and results
/// (`ActorStartOptions`, `ActorRun`, `Webhook`, ...), so that they need no dependency of their own.
pub use apify_client;
pub use apify_client::{ApiError, ApifyClient, ApifyClientError, ApifyClientResult};

/// The crawlee-rs version this SDK is built on. Use it through this re-export, so that the
/// crawler and the SDK share one version of crawlee-rs.
pub use crawlee;
