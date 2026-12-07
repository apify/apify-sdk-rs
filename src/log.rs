//! The log of the Actor (`log` of `@apify/log` in JS): a `tracing` subscriber writing to stdout,
//! at the level of `APIFY_LOG_LEVEL` (or `CRAWLEE_LOG_LEVEL`), which [`set_level`] changes later
//! (`log.setLevel`).
//!
//! The level applies to the Actor's own crates, crawlee-rs and this SDK, the crates that log
//! through `log` in JS. The crates underneath (the HTTP stack) log at `info` at most. `RUST_LOG`,
//! when set, replaces all of that until [`set_level`].
//!
//! An Actor that reads its log level from its input knows it only after [`Actor::init`](crate::Actor::init)
//! (crate::Actor::init), whose debug lines (its API calls, for one) would be lost.
//! [`LogOptions::buffer_startup_debug`] keeps them until the level is set: [`set_level`] at debug
//! logs them, with the time they were made, and any other level, or
//! [`discard_startup_debug`], drops them.
//!
//! A line is the time, the level, the target and the fields of the event, as `tracing`'s default
//! format writes them, without the spans the event is in: the log of JS shows none, and
//! crawlee-rs's spans carry their OpenTelemetry attributes, which would make a line of a request
//! handler some 700 characters long, more than the platform shows of a line. With
//! `APIFY_LOG_FORMAT=json`, a line is a JSON object, as `LoggerJson` of JS writes it: the time,
//! the level, the message after the target (the prefix in JS) and the other fields. Errors and
//! warnings go to stderr, the rest to stdout, as JS logs them with `console.error`, `console.warn`
//! and `console.log`.

use std::fmt::Write as _;
use std::io::{IsTerminal as _, Write as _};
use std::str::FromStr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use parking_lot::Mutex;
use tracing::field::{Field, Visit};
use tracing::{Event, Level, Subscriber};
use tracing_log::NormalizeEvent as _;
use tracing_subscriber::filter::{EnvFilter, FilterExt as _, FilterFn, Targets};
use tracing_subscriber::fmt::FmtContext;
use tracing_subscriber::fmt::format::{FormatEvent, FormatFields, Writer};
use tracing_subscriber::fmt::time::{FormatTime as _, SystemTime};
use tracing_subscriber::fmt::writer::MakeWriterExt as _;
use tracing_subscriber::layer::{Context, SubscriberExt as _};
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt as _;
use tracing_subscriber::{Layer, Registry, reload};

/// The crates that log through `log` in JS, besides the Actor's own.
const LOG_CRATES: [&str; 2] = ["crawlee", "apify"];

/// A level of the log (`log.LEVELS` in JS).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LogLevel {
    Off,
    Error,
    Warning,
    Info,
    Debug,
}

impl LogLevel {
    fn directive(self) -> &'static str {
        match self {
            LogLevel::Off => "off",
            LogLevel::Error => "error",
            LogLevel::Warning => "warn",
            LogLevel::Info => "info",
            LogLevel::Debug => "debug",
        }
    }
}

/// A level by its name or number in JS (`OFF`/`0` to `PERF`/`6`). `SOFT_FAIL` logs the errors,
/// and `PERF` the debug lines: tracing has neither.
impl FromStr for LogLevel {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Ok(match value.trim().to_ascii_uppercase().as_str() {
            "OFF" | "0" => LogLevel::Off,
            "ERROR" | "1" | "SOFT_FAIL" | "2" => LogLevel::Error,
            "WARNING" | "3" => LogLevel::Warning,
            "INFO" | "4" => LogLevel::Info,
            "DEBUG" | "5" | "PERF" | "6" => LogLevel::Debug,
            _ => return Err(format!("unknown log level '{value}'")),
        })
    }
}

/// How [`init`] sets up the log.
#[derive(Debug, Clone, Default)]
pub struct LogOptions {
    /// The crates the level applies to, besides crawlee-rs and the SDK: the Actor's own, by the
    /// names their logs have (`my_actor`).
    pub crates: Vec<String>,
    /// Keep the debug lines of those crates until [`set_level`] (or [`discard_startup_debug`]),
    /// when the environment does not set the level.
    pub buffer_startup_debug: bool,
}

struct Log {
    filter: reload::Handle<EnvFilter, Registry>,
    crates: Vec<String>,
}

static LOG: OnceLock<Log> = OnceLock::new();

/// Installs the log as the global subscriber. Fails if a global subscriber is installed already.
pub fn init(options: LogOptions) -> anyhow::Result<()> {
    let crates: Vec<String> = LOG_CRATES.iter().map(|name| (*name).to_owned()).chain(options.crates).collect();
    let env_level = ["APIFY_LOG_LEVEL", "CRAWLEE_LOG_LEVEL"]
        .into_iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()));
    let filter = match (EnvFilter::try_from_default_env(), env_level) {
        (Ok(filter), _) => filter,
        (Err(_), Some(level)) => EnvFilter::new(directives(level.parse().map_err(anyhow::Error::msg)?, &crates)),
        (Err(_), None) => {
            if options.buffer_startup_debug {
                BUFFERING.store(true, Ordering::Relaxed);
            }
            EnvFilter::new(directives(LogLevel::Info, &crates))
        }
    };
    let json = json_format_from_env();
    let (filter, handle) = reload::Layer::new(filter);
    tracing_subscriber::registry()
        .with(
            tracing_subscriber::fmt::layer()
                .event_format(LineFormat { json })
                .with_writer(std::io::stderr.with_max_level(Level::WARN).or_else(std::io::stdout))
                .with_ansi(!json && std::io::stdout().is_terminal())
                .with_filter(filter),
        )
        .with(startup_debug(&crates, json)?)
        .try_init()?;
    let _ = LOG.set(Log { filter: handle, crates });
    Ok(())
}

/// Sets the level of the log (`log.setLevel`). The debug lines kept since the start
/// ([`LogOptions::buffer_startup_debug`]) are logged first at debug level, and dropped at any
/// other.
pub fn set_level(level: LogLevel) {
    if level == LogLevel::Debug {
        flush_startup_debug();
    } else {
        discard_startup_debug();
    }
    if let Some(log) = LOG.get() {
        let _ = log.filter.modify(|filter| *filter = EnvFilter::new(directives(level, &log.crates)));
    }
}

/// Drops the debug lines kept since the start, and keeps no more, leaving the level as it is.
pub fn discard_startup_debug() {
    BUFFERING.store(false, Ordering::Relaxed);
    STARTUP_LINES.lock().clear();
}

/// The filter directives of `level` for `crates`; the other crates log at `info` at most.
fn directives(level: LogLevel, crates: &[String]) -> String {
    let others = level.min(LogLevel::Info).directive();
    std::iter::once(others.to_owned())
        .chain(crates.iter().map(|name| format!("{name}={}", level.directive())))
        .collect::<Vec<_>>()
        .join(",")
}

/// Whether `APIFY_LOG_FORMAT` asks for JSON lines (`getFormatFromEnv` of `@apify/log`): `json`
/// or `text` in any case, text when unset, and text with a warning for anything else.
fn json_format_from_env() -> bool {
    let format = std::env::var("APIFY_LOG_FORMAT").ok().filter(|value| !value.is_empty());
    match format.as_deref().map(str::to_ascii_lowercase).as_deref() {
        Some("json") => true,
        None | Some("text") => false,
        Some(_) => {
            eprintln!("Unknown value for environment variable APIFY_LOG_FORMAT: {}", format.unwrap_or_default());
            false
        }
    }
}

/// The format of a line: [`tracing_subscriber`]'s default one without the spans, or JSON.
struct LineFormat {
    json: bool,
}

impl<S, N> FormatEvent<S, N> for LineFormat
where
    S: Subscriber + for<'span> LookupSpan<'span>,
    N: for<'writer> FormatFields<'writer> + 'static,
{
    fn format_event(&self, ctx: &FmtContext<'_, S, N>, mut writer: Writer<'_>, event: &Event<'_>) -> std::fmt::Result {
        // The events of the `log` crate, by the target and level they were logged with.
        let normalized = event.normalized_metadata();
        let metadata = normalized.as_ref().unwrap_or_else(|| event.metadata());
        let level = *metadata.level();
        if self.json {
            return writeln!(writer, "{}", json_line(level, metadata.target(), event));
        }
        let (dimmed, color, reset) = if writer.has_ansi_escapes() {
            let color = match level {
                Level::TRACE => "\x1b[35m",
                Level::DEBUG => "\x1b[34m",
                Level::INFO => "\x1b[32m",
                Level::WARN => "\x1b[33m",
                Level::ERROR => "\x1b[31m",
            };
            ("\x1b[2m", color, "\x1b[0m")
        } else {
            ("", "", "")
        };
        write!(writer, "{dimmed}")?;
        SystemTime.format_time(&mut writer)?;
        write!(writer, "{reset} {color}{level:>5}{reset} {dimmed}{}:{reset} ", metadata.target())?;
        ctx.format_fields(writer.by_ref(), event)?;
        writeln!(writer)
    }
}

/// A line of `LoggerJson` in JS: `{time, level, msg, ...data}`, where the data are the fields of
/// the event, which replace those of the same name.
fn json_line(level: Level, target: &str, event: &Event<'_>) -> String {
    let mut visitor = JsonVisitor::default();
    event.record(&mut visitor);
    let level = match level {
        Level::ERROR => "ERROR",
        Level::WARN => "WARNING",
        Level::INFO => "INFO",
        Level::DEBUG | Level::TRACE => "DEBUG",
    };
    let mut record = serde_json::Map::new();
    let time = chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
    record.insert("time".to_owned(), time.into());
    record.insert("level".to_owned(), level.into());
    record.insert("msg".to_owned(), format!("{target}: {}", visitor.message).into());
    record.extend(visitor.fields);
    serde_json::Value::Object(record).to_string()
}

/// The message and the other fields of an event, as JSON values.
#[derive(Default)]
struct JsonVisitor {
    message: String,
    fields: serde_json::Map<String, serde_json::Value>,
}

impl JsonVisitor {
    fn record(&mut self, field: &Field, value: serde_json::Value) {
        // The metadata of the `log` crate's events, which the line has already.
        if field.name().starts_with("log.") {
            return;
        }
        match (field.name(), value) {
            ("message", serde_json::Value::String(message)) => self.message = message,
            (name, value) => {
                self.fields.insert(name.to_owned(), value);
            }
        }
    }
}

impl Visit for JsonVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.record(field, format!("{value:?}").into());
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.record(field, value.into());
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.record(field, value.into());
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.record(field, value.into());
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.record(field, value.into());
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.record(field, value.into());
    }
}

/// Whether debug lines are still kept.
static BUFFERING: AtomicBool = AtomicBool::new(false);
static STARTUP_LINES: Mutex<Vec<String>> = Mutex::new(Vec::new());

fn flush_startup_debug() {
    BUFFERING.store(false, Ordering::Relaxed);
    let lines = std::mem::take(&mut *STARTUP_LINES.lock());
    let mut stdout = std::io::stdout().lock();
    for line in lines {
        let _ = writeln!(stdout, "{line}");
    }
}

/// The layer that keeps the debug lines of `crates` while [`BUFFERING`].
fn startup_debug<S>(crates: &[String], json: bool) -> anyhow::Result<impl Layer<S>>
where
    S: Subscriber + for<'span> LookupSpan<'span>,
{
    let targets: Targets = directives(LogLevel::Debug, crates).parse()?;
    let buffering = FilterFn::new(|metadata| *metadata.level() == Level::DEBUG && BUFFERING.load(Ordering::Relaxed));
    Ok(StartupDebug { json }.with_filter(targets.and(buffering)))
}

/// Keeps the debug lines, as the log would write them.
struct StartupDebug {
    json: bool,
}

impl<S: Subscriber + for<'span> LookupSpan<'span>> Layer<S> for StartupDebug {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        let line = if self.json {
            json_line(Level::DEBUG, event.metadata().target(), event)
        } else {
            let mut line = format!(
                "{} DEBUG {}: ",
                chrono::Utc::now().format("%Y-%m-%dT%H:%M:%S%.6fZ"),
                event.metadata().target()
            );
            event.record(&mut LineVisitor(&mut line));
            line
        };
        // Lines made while the level is being set are dropped with the rest.
        if BUFFERING.load(Ordering::Relaxed) {
            STARTUP_LINES.lock().push(line);
        }
    }
}

/// Writes the message, then the other fields as `name=value`.
struct LineVisitor<'a>(&'a mut String);

impl Visit for LineVisitor<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            let _ = write!(self.0, "{value:?}");
        } else {
            let _ = write!(self.0, " {}={value:?}", field.name());
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "message" {
            self.0.push_str(value);
        } else {
            let _ = write!(self.0, " {}={value}", field.name());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_are_read_by_their_js_names_and_numbers() {
        assert_eq!("DEBUG".parse(), Ok(LogLevel::Debug));
        assert_eq!("warning".parse(), Ok(LogLevel::Warning));
        assert_eq!("4".parse(), Ok(LogLevel::Info));
        assert_eq!("SOFT_FAIL".parse(), Ok(LogLevel::Error));
        assert_eq!("PERF".parse(), Ok(LogLevel::Debug));
        assert!("verbose".parse::<LogLevel>().is_err());
    }

    #[test]
    fn the_level_applies_to_the_actor_crawlee_and_the_sdk() {
        let crates = ["crawlee".to_owned(), "apify".to_owned(), "my_actor".to_owned()];
        assert_eq!(directives(LogLevel::Debug, &crates), "info,crawlee=debug,apify=debug,my_actor=debug");
        assert_eq!(directives(LogLevel::Warning, &crates), "warn,crawlee=warn,apify=warn,my_actor=warn");
        assert!(EnvFilter::try_new(directives(LogLevel::Off, &crates)).is_ok());
    }

    /// The line `LineFormat` writes of a warning in a span.
    fn formatted(json: bool) -> String {
        #[derive(Clone, Default)]
        struct Output(std::sync::Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Output {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let output = Output::default();
        let writer = output.clone();
        let layer = tracing_subscriber::fmt::layer()
            .event_format(LineFormat { json })
            .with_ansi(false)
            .with_writer(move || writer.clone());
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            let span = tracing::info_span!("crawlee.crawler.runRequestHandler", url.full = "https://example.com");
            let _entered = span.enter();
            tracing::warn!(target: "my_actor", count = 3, url = "https://a.com", "Scraped {} results", 10);
        });
        String::from_utf8(output.0.lock().clone()).unwrap()
    }

    #[test]
    fn lines_leave_out_the_spans() {
        let line = formatted(false);
        assert!(line.ends_with("  WARN my_actor: Scraped 10 results count=3 url=\"https://a.com\"\n"), "{line}");
        assert!(!line.contains("crawlee.crawler") && !line.contains("example.com"), "{line}");
        let time = line.split(' ').next().unwrap();
        assert!(chrono::DateTime::parse_from_rfc3339(time).is_ok(), "{line}");
    }

    /// As `LoggerJson` of JS: the time, the level, the message after its prefix, then the data.
    #[test]
    fn json_lines_are_those_of_js() {
        let line = formatted(true);
        let record: serde_json::Value = serde_json::from_str(&line).unwrap();
        let keys: Vec<&String> = record.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["time", "level", "msg", "count", "url"], "{line}");
        assert_eq!(record["level"], "WARNING");
        assert_eq!(record["msg"], "my_actor: Scraped 10 results");
        assert_eq!(record["count"], 3);
        assert_eq!(record["url"], "https://a.com");
        assert!(chrono::DateTime::parse_from_rfc3339(record["time"].as_str().unwrap()).is_ok(), "{line}");
        assert!(!line.contains("crawlee.crawler"), "{line}");
    }

    #[test]
    fn keeps_the_debug_lines_of_the_crates_until_the_level_is_set() {
        let layer = startup_debug(&["kept".to_owned()], false).unwrap();
        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            BUFFERING.store(true, Ordering::Relaxed);
            tracing::debug!(target: "kept", count = 3, "API call");
            tracing::info!(target: "kept", "an info line is logged as usual");
            tracing::debug!(target: "other", "not a crate of the level");
            let lines = STARTUP_LINES.lock().clone();
            assert_eq!(lines.len(), 1, "{lines:?}");
            assert!(lines[0].ends_with(" DEBUG kept: API call count=3"), "{}", lines[0]);
            set_level(LogLevel::Debug);
            assert!(STARTUP_LINES.lock().is_empty());
            tracing::debug!(target: "kept", "after the level is set");
            assert!(STARTUP_LINES.lock().is_empty());
        });
    }
}
