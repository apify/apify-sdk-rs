//! The log of a run started by this one, redirected into this run's log while it runs, as
//! `StreamedLog` of the JS client does for `Actor.call`.
//!
//! The log is read on the SDK's reqwest, as the API client's own log stream has no TLS in this
//! build (its transport is replaced by [`crate::client::ReqwestBackend`]).

use std::sync::LazyLock;
use std::time::Duration;

use apify_client::{ApifyClient, ApifyClientResult};
use chrono::{DateTime, Utc};
use regex::Regex;
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// The first pause before reopening a log stream that ended empty (the run has not logged yet).
const EMPTY_LOG_STREAM_RETRY: Duration = Duration::from_millis(500);
const EMPTY_LOG_STREAM_MAX_RETRY: Duration = Duration::from_secs(5);
/// The pause before reopening a log stream that broke off before its end. A stream that carried
/// no data for several minutes is cut off though the run goes on.
const BROKEN_LOG_STREAM_REOPEN: Duration = Duration::from_secs(1);
/// How long [`StreamedLog::stop`] waits for lines in flight before cutting the stream.
const STOP_GRACE: Duration = Duration::from_secs(1);
/// The retries of a log request that failed in transport, with a rate limit or a server error,
/// and the pause before the first one, doubled for each next one: the API client's defaults.
const MAX_RETRIES: u32 = 8;
const FIRST_RETRY_DELAY: Duration = Duration::from_millis(500);

/// The timestamp each message of a log starts with.
static MESSAGE_MARKER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?:\n|^)(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}Z)").expect("a regex"));

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Running,
    /// Read what is in flight, then end.
    Stopping,
    /// The grace period ended: cut the stream.
    Aborted,
}

/// A function that takes each redirected message instead of this run's log.
pub(crate) type LogFn = std::sync::Arc<dyn Fn(&str) + Send + Sync>;

/// Turns log text into messages, each logged with a prefix naming the run, or handed to a
/// function.
struct Redirect {
    prefix: String,
    to: Option<LogFn>,
    /// Older messages are skipped (a resumed run's log was redirected before).
    since: Option<DateTime<Utc>>,
    /// The timestamp of the last redirected message, and how many redirected messages carry it.
    last_redirected: Option<(DateTime<Utc>, usize)>,
    /// A reopened stream replays the log from its start: the messages before this timestamp, and
    /// the given number of messages at it, were redirected already.
    replayed_until: Option<(DateTime<Utc>, usize)>,
    /// Whether any stream delivered data.
    received_data: bool,
    /// The messages logged, for the tests.
    #[cfg(test)]
    logged: Vec<String>,
}

impl Redirect {
    fn new(prefix: String, since: Option<DateTime<Utc>>) -> Self {
        Redirect {
            prefix,
            to: None,
            since,
            last_redirected: None,
            replayed_until: None,
            received_data: false,
            #[cfg(test)]
            logged: Vec::new(),
        }
    }

    /// The messages of complete log lines: each starts with a timestamp, and runs until the next
    /// one. Text before the first timestamp is dropped, as in JS.
    fn messages(&self, text: &str) -> Vec<String> {
        let markers: Vec<_> = MESSAGE_MARKER.captures_iter(text).collect();
        let mut messages = Vec::new();
        for (index, captures) in markers.iter().enumerate() {
            let marker = captures.get(1).expect("a marker");
            let end = markers.get(index + 1).map_or(text.len(), |next| next.get(0).expect("a match").start());
            if let Some(since) = self.since
                && timestamp(marker.as_str()).is_some_and(|time| time < since)
            {
                continue;
            }
            messages.push(text[marker.start()..end].trim().to_owned());
        }
        messages
    }

    fn log(&mut self, text: &str) {
        for message in self.messages(text) {
            let time = message.get(..24).and_then(timestamp);
            if time.is_some_and(|time| self.is_replayed(time)) {
                continue;
            }
            // The original level is unknown: all messages are logged at info, as in JS.
            match &self.to {
                Some(to) => to(&message),
                None => tracing::info!("{}{message}", self.prefix),
            }
            #[cfg(test)]
            self.logged.push(message.clone());
            if let Some(time) = time {
                self.remember_redirected(time);
            }
        }
    }

    /// Whether a message of a reopened stream was redirected before the stream was reopened.
    fn is_replayed(&mut self, time: DateTime<Utc>) -> bool {
        let Some((until, skip)) = &mut self.replayed_until else { return false };
        if time < *until {
            return true;
        }
        if time == *until && *skip > 0 {
            *skip -= 1;
            return true;
        }
        self.replayed_until = None;
        false
    }

    fn remember_redirected(&mut self, time: DateTime<Utc>) {
        match &mut self.last_redirected {
            Some((last, count)) if *last == time => *count += 1,
            last => *last = Some((time, 1)),
        }
    }

    /// Makes the reopened stream redirect only the messages after the last redirected one: the
    /// API cannot continue a log stream from a given point.
    fn prepare_reopen(&mut self) {
        self.replayed_until = self.last_redirected;
    }

    /// Whether the current stream got at least as far as the stream before it.
    fn replay_caught_up(&self) -> bool {
        self.replayed_until.is_none_or(|(_, skip)| skip == 0)
    }

    /// Logs the complete lines of `remainder` and `chunk`, and returns the incomplete rest.
    fn chunk(&mut self, mut remainder: Vec<u8>, chunk: &[u8]) -> Vec<u8> {
        remainder.extend_from_slice(chunk);
        match remainder.iter().rposition(|&byte| byte == b'\n') {
            Some(end) => {
                let rest = remainder.split_off(end);
                self.log(&String::from_utf8_lossy(&remainder));
                rest
            }
            None => remainder,
        }
    }

    /// Logs what is left when a stream ends: maybe the last message, without an end of line.
    fn flush(&mut self, remainder: &[u8]) {
        self.log(&String::from_utf8_lossy(remainder));
    }
}

fn timestamp(text: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(text).ok().map(|time| time.with_timezone(&Utc))
}

/// Where the log is read.
struct Source {
    http: reqwest::Client,
    url: String,
    token: Option<String>,
    user_agent: String,
}

impl Source {
    /// The log, streamed or whole; `None` when the API does not have it. Transport errors, rate
    /// limits and server errors are retried, as the API client retries them.
    async fn get(&self, stream: bool) -> Result<Option<reqwest::Response>, String> {
        let query = if stream { "?stream=1&raw=1" } else { "?raw=1" };
        let mut delay = FIRST_RETRY_DELAY;
        for attempt in 0..=MAX_RETRIES {
            let mut request = self.http.get(format!("{}{query}", self.url)).header("User-Agent", &self.user_agent);
            if let Some(token) = &self.token {
                request = request.header("Authorization", format!("Bearer {token}"));
            }
            let (error, retryable) = match request.send().await {
                Ok(response) if response.status() == reqwest::StatusCode::NOT_FOUND => return Ok(None),
                Ok(response) => match response.error_for_status() {
                    Ok(response) => return Ok(Some(response)),
                    Err(err) => {
                        let status = err.status().expect("an error status");
                        let retryable = status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS;
                        (err.to_string(), retryable)
                    }
                },
                Err(err) => (err.to_string(), !err.is_builder()),
            };
            if !retryable || attempt == MAX_RETRIES {
                return Err(error);
            }
            tokio::time::sleep(delay).await;
            delay *= 2;
        }
        unreachable!("the last attempt returns")
    }
}

/// Returns once `phase` reaches `target`, or the [`StreamedLog`] is gone.
async fn reached(phase: &mut watch::Receiver<Phase>, target: Phase) {
    let _ = phase.wait_for(|phase| *phase == target).await;
}

fn is(phase: &watch::Receiver<Phase>, target: Phase) -> bool {
    *phase.borrow() == target || (target == Phase::Aborted && phase.has_changed().is_err())
}

fn stopping(phase: &watch::Receiver<Phase>) -> bool {
    !is(phase, Phase::Running) || phase.has_changed().is_err()
}

/// How reading a stream ended.
#[derive(Debug, PartialEq, Eq)]
enum Read {
    Ended,
    /// It broke off, and has to be opened again.
    BrokeOff,
}

/// Redirects an open log stream until it ends, breaks off, or is stopped or cut.
async fn read(
    redirect: &mut Redirect,
    mut response: reqwest::Response,
    phase: &mut watch::Receiver<Phase>,
) -> Result<Read, String> {
    // A chunk may end in the middle of a line. The incomplete rest waits here for the next chunk.
    let mut remainder = Vec::new();
    loop {
        let chunk = tokio::select! {
            chunk = response.chunk() => chunk,
            // A cut stream still hands back its unterminated last line, to flush.
            () = reached(phase, Phase::Aborted) => break,
        };
        match chunk {
            Ok(Some(chunk)) => {
                redirect.received_data |= !chunk.is_empty();
                remainder = redirect.chunk(remainder, &chunk);
            }
            Ok(None) => break,
            Err(_) if is(phase, Phase::Aborted) => break,
            // A stream that carried data and broke off is reopened. reqwest reports a body cut
            // off in transport as a decoding error, so every error of a body read counts.
            Err(err) if redirect.received_data && !stopping(phase) => {
                if redirect.replay_caught_up() {
                    tracing::debug!("Log stream broke off, reopening it: {err}");
                    redirect.prepare_reopen();
                    return Ok(Read::BrokeOff);
                }
                tracing::warn!(
                    "Log redirection stopped: the reopened log stream broke off again before it reached the last \
                     redirected line: {err}"
                );
                break;
            }
            Err(err) => return Err(err.to_string()),
        }
        if stopping(phase) {
            break;
        }
    }
    // Maybe it is incomplete, maybe it is the last message without an end of line.
    redirect.flush(&remainder);
    Ok(Read::Ended)
}

/// The API serves the log of a run that has not logged yet as a stream that ends at once, so it is
/// reopened until the first bytes arrive. A stream that broke off after it delivered data is
/// reopened too. A stream that ends without an error after delivering data carried the whole log
/// of a finished run. Stopped before any data arrived, the log is read in one request.
async fn redirect_log(
    source: Source,
    redirect: &mut Redirect,
    mut phase: watch::Receiver<Phase>,
) -> Result<(), String> {
    let mut retry = EMPTY_LOG_STREAM_RETRY;
    while !stopping(&phase) {
        let response = tokio::select! {
            response = source.get(true) => match response {
                Ok(Some(response)) => response,
                Ok(None) => return Ok(()),
                // Stopped while connecting.
                Err(_) if stopping(&phase) => break,
                Err(err) => return Err(err),
            },
            () = reached(&mut phase, Phase::Aborted) => break,
        };
        // A stream opened during the stop would be cut after its first chunk.
        if stopping(&phase) {
            break;
        }
        let read = read(redirect, response, &mut phase).await?;
        if redirect.received_data && read == Read::Ended {
            return Ok(());
        }
        let pause = if redirect.received_data {
            BROKEN_LOG_STREAM_REOPEN
        } else {
            let pause = retry;
            retry = (retry * 2).min(EMPTY_LOG_STREAM_MAX_RETRY);
            pause
        };
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = reached(&mut phase, Phase::Stopping) => {}
        }
    }
    if !redirect.received_data
        && let Some(response) = source.get(false).await?
    {
        let log = response.bytes().await.map_err(|err| err.to_string())?;
        let rest = redirect.chunk(Vec::new(), &log);
        redirect.flush(&rest);
    }
    Ok(())
}

/// The redirection of a run's log, from [`StreamedLog::start`] to [`StreamedLog::stop`].
pub(crate) struct StreamedLog {
    phase: watch::Sender<Phase>,
    task: JoinHandle<()>,
}

impl StreamedLog {
    /// Starts redirecting the log of `run_id`, prefixed with the name of its Actor and the run id,
    /// or into `to` (a custom `toLog` in JS), which takes the messages as they are. With `since`,
    /// the messages logged before it are skipped (`since` of `getStreamedLog` in JS).
    pub(crate) async fn start(
        client: &ApifyClient,
        token: Option<&str>,
        run_id: &str,
        since: Option<DateTime<Utc>>,
        to: Option<LogFn>,
    ) -> ApifyClientResult<StreamedLog> {
        let mut redirect = match to {
            Some(to) => Redirect { to: Some(to), ..Redirect::new(String::new(), since) },
            None => {
                let run = client.run(run_id).get().await?;
                let actor_name = match run.as_ref().and_then(|run| run.act_id.clone()) {
                    Some(actor_id) => client.actor(actor_id).get().await?.and_then(|actor| actor.name),
                    None => None,
                };
                let run_id_part = format!("runId:{}", run.as_ref().map_or("", |run| run.id.as_str()));
                let name = [actor_name.unwrap_or_default(), run_id_part]
                    .into_iter()
                    .filter(|part| !part.is_empty())
                    .collect::<Vec<_>>()
                    .join(" ");
                Redirect::new(format!("{name} -> "), since)
            }
        };
        let source = Source {
            http: reqwest::Client::new(),
            url: format!("{}/actor-runs/{run_id}/log", client.api_base_url()),
            token: token.map(str::to_owned),
            user_agent: client.user_agent().to_owned(),
        };
        let (phase, receiver) = watch::channel(Phase::Running);
        let task = tokio::spawn(async move {
            let aborted = receiver.clone();
            if let Err(err) = redirect_log(source, &mut redirect, receiver).await
                && !is(&aborted, Phase::Aborted)
            {
                tracing::warn!("Log redirection stopped due to error: {err}");
            }
        });
        Ok(StreamedLog { phase, task })
    }

    /// Stops the redirection: waits up to a second for the lines in flight, then cuts the stream.
    /// When nothing was read yet, the whole log is read in one request.
    pub(crate) async fn stop(mut self) {
        let _ = self.phase.send(Phase::Stopping);
        if tokio::time::timeout(STOP_GRACE, &mut self.task).await.is_err() {
            let _ = self.phase.send(Phase::Aborted);
            let _ = (&mut self.task).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn messages_start_at_timestamps_and_skip_older_ones() {
        let log = "partial line\n2026-01-01T00:00:00.000Z first\n  continued\n2026-01-01T00:00:02.000Z second\n";
        let redirect = Redirect::new(String::new(), None);
        assert_eq!(
            redirect.messages(log),
            ["2026-01-01T00:00:00.000Z first\n  continued", "2026-01-01T00:00:02.000Z second"]
        );
        let since = DateTime::parse_from_rfc3339("2026-01-01T00:00:01Z").unwrap().with_timezone(&Utc);
        let redirect = Redirect::new(String::new(), Some(since));
        assert_eq!(redirect.messages(log), ["2026-01-01T00:00:02.000Z second"]);
    }

    /// A custom destination takes each message as it is, as JS's custom `toLog` does.
    #[test]
    fn a_custom_destination_takes_the_messages() {
        let taken = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink = taken.clone();
        let to: LogFn = std::sync::Arc::new(move |message: &str| sink.lock().unwrap().push(message.to_owned()));
        let mut redirect = Redirect { to: Some(to), ..Redirect::new("ignored -> ".to_owned(), None) };
        redirect.flush(b"2026-01-01T00:00:00.000Z first\n2026-01-01T00:00:01.000Z second\n");
        assert_eq!(*taken.lock().unwrap(), ["2026-01-01T00:00:00.000Z first", "2026-01-01T00:00:01.000Z second"]);
    }

    /// The messages `redirect_log` logs, from a server that answers the requests in turn.
    async fn redirected(answers: Vec<&'static [u8]>) -> Vec<String> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/log", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            for answer in answers {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await.unwrap();
                socket.write_all(answer).await.unwrap();
                // Dropping the socket cuts a stream whose last chunk was not sent.
            }
        });
        let source = Source { http: reqwest::Client::new(), url, token: None, user_agent: "test".into() };
        let mut redirect = Redirect::new(String::new(), None);
        let (_phase, receiver) = watch::channel(Phase::Running);
        redirect_log(source, &mut redirect, receiver).await.unwrap();
        server.await.unwrap();
        redirect.logged
    }

    /// As `StreamedLog` of apify-client 3: a failed request is retried, and a stream that broke
    /// off is reopened, without repeating the messages it redirected.
    #[tokio::test]
    async fn a_broken_stream_is_reopened_without_repeating_lines() {
        let unavailable: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\ncontent-length: 0\r\nconnection: close\r\n\r\n";
        let broken: &[u8] = b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n\
            36\r\n2026-01-01T00:00:00.000Z a\n2026-01-01T00:00:00.000Z b\n\r\n";
        let whole: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 80\r\nconnection: close\r\n\r\n\
            2026-01-01T00:00:00.000Z a\n2026-01-01T00:00:00.000Z b\n2026-01-01T00:00:01.000Z c";
        assert_eq!(
            redirected(vec![unavailable, broken, whole]).await,
            ["2026-01-01T00:00:00.000Z a", "2026-01-01T00:00:00.000Z b", "2026-01-01T00:00:01.000Z c"]
        );
    }

    #[test]
    fn chunks_keep_the_incomplete_last_line() {
        let mut redirect = Redirect::new(String::new(), None);
        let rest = redirect.chunk(Vec::new(), b"2026-01-01T00:00:00.000Z one\n2026-01-01T00:00:01.000Z tw");
        assert_eq!(rest, b"\n2026-01-01T00:00:01.000Z tw");
        let rest = redirect.chunk(rest, b"o");
        assert_eq!(rest, b"\n2026-01-01T00:00:01.000Z two");
    }
}
