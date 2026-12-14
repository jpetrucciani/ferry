use std::collections::{BTreeSet, HashMap, VecDeque};
use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::process::Stdio;
use std::sync::{Arc, MutexGuard, PoisonError, Weak};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::extract::{Query, State};
use axum::http::header::{AUTHORIZATION, ORIGIN};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Json, Response};
use axum::routing::{get, post};
use axum::{body::Body, Router};
use reqwest::Url;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::process::{Child, ChildStdin, Command};
use tokio::sync::{mpsc, oneshot, Mutex, RwLock};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tracing::{error, info, warn};

use crate::cli::{ServeBackendCli, ServeCli, ServeRelayCli, ServeStdioCli};
use crate::config::{Config, LogLevel, LoggingConfig, RetryConfig, TransportMode};
use crate::error::{Error, Result};
use crate::protocol::{
    constant_time_eq, extract_protocol_version, DEFAULT_RETRY_COUNT, DEFAULT_RETRY_DELAY_MS,
    DEFAULT_TIMEOUT_SECONDS, HEADER_LAST_EVENT_ID, HEADER_MCP_PROTOCOL_VERSION,
    HEADER_MCP_SESSION_ID,
};
use crate::stdio::{read_message_from, write_message_to};
use crate::transport::{build_transport, TransportEvent, TransportHandle};

const DEFAULT_IDLE_TIMEOUT_SECONDS: u64 = 1_800;
const DEFAULT_MAX_SESSIONS: usize = 128;
const GET_STREAM_CAPACITY: usize = 256;
const SSE_REPLAY_HISTORY_LIMIT: usize = 256;
const QUEUED_MESSAGE_LIMIT: usize = 1_024;
const RELAY_EVENT_CHANNEL_CAPACITY: usize = 256;
const IDLE_REAPER_MAX_INTERVAL: Duration = Duration::from_secs(60);
const LEGACY_SESSION_RECONNECT_GRACE: Duration = Duration::from_secs(30);
const SESSION_SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

#[derive(Clone, Debug)]
pub struct ServeConfig {
    pub listen: SocketAddr,
    pub mcp_path: String,
    pub legacy_sse_path: String,
    pub legacy_messages_path: String,
    pub health_path: String,
    pub auth: ServeAuthConfig,
    pub allow_origins: Vec<HeaderValue>,
    pub idle_timeout: Duration,
    pub max_sessions: usize,
    pub logging: LoggingConfig,
    pub backend: ServeBackendConfig,
}

#[derive(Clone, Debug, Default)]
pub struct ServeAuthConfig {
    pub bearer_token: Option<String>,
    expected_authorization: Option<Vec<u8>>,
    pub required_headers: Vec<(HeaderName, HeaderValue)>,
}

#[derive(Clone, Debug)]
pub enum ServeBackendConfig {
    Stdio(ServeStdioConfig),
    Relay(ServeRelayConfig),
}

#[derive(Clone, Debug)]
pub struct ServeStdioConfig {
    pub command: String,
    pub args: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct ServeRelayConfig {
    pub url: Url,
    pub transport: TransportMode,
    pub headers: Vec<(HeaderName, HeaderValue)>,
    pub timeout_seconds: u64,
    pub retry_count: usize,
    pub retry_delay_ms: u64,
}

#[derive(Clone)]
struct AppState {
    config: Arc<ServeConfig>,
    sessions: SessionRegistry,
}

#[derive(Clone)]
struct SessionRegistry {
    inner: Arc<SessionRegistryInner>,
}

struct SessionRegistryInner {
    backend: ServeBackendConfig,
    max_sessions: usize,
    sessions: RwLock<HashMap<String, Arc<SessionState>>>,
}

struct PendingState {
    closed: bool,
    requests: HashMap<String, PendingRequestTarget>,
}

struct SseDeliveryState {
    next_event_sequence: u64,
    next_get_stream_id: u64,
    active_get_stream: Option<ActiveGetStream>,
    replay_history: VecDeque<SseMessage>,
    queued_messages: VecDeque<SseMessage>,
}

impl SseDeliveryState {
    fn new() -> Self {
        Self {
            next_event_sequence: 1,
            next_get_stream_id: 1,
            active_get_stream: None,
            replay_history: VecDeque::new(),
            queued_messages: VecDeque::new(),
        }
    }

    fn has_live_stream(&self) -> bool {
        self.active_get_stream
            .as_ref()
            .is_some_and(|stream| !stream.sender.is_closed())
    }
}

/// Session state for one MCP client connection.
///
/// Lock ordering when acquiring multiple synchronous mutexes:
/// `pending_state` -> `delivery` -> `last_activity`.
/// None of these synchronous mutexes are ever held across `.await`.
struct SessionState {
    id: String,
    registry: SessionRegistry,
    backend: SessionBackend,
    protocol_version: RwLock<Option<String>>,
    initialize_request_id: RwLock<Option<Value>>,
    pending_state: std::sync::Mutex<PendingState>,
    delivery: std::sync::Mutex<SseDeliveryState>,
    last_activity: std::sync::Mutex<Instant>,
    legacy_cleanup_task: Mutex<Option<JoinHandle<()>>>,
    relay_tasks: Mutex<JoinSet<()>>,
    legacy_session: bool,
}

struct StdioSessionBackend {
    writer: Mutex<BufWriter<ChildStdin>>,
    child: Mutex<Child>,
}

struct RelaySessionBackend {
    transport: TransportHandle,
}

enum SessionBackend {
    Stdio(Box<StdioSessionBackend>),
    Relay(RelaySessionBackend),
}

#[derive(Clone)]
struct ActiveGetStream {
    stream_id: u64,
    sender: mpsc::Sender<SseMessage>,
}

#[derive(Clone)]
struct SseMessage {
    event_id: String,
    event_sequence: u64,
    event: Option<String>,
    data: String,
}

struct SseEventStream {
    prefix: VecDeque<SseMessage>,
    inner: ReceiverStream<SseMessage>,
    drop_action: Option<SseDropAction>,
}

struct SseDropAction {
    sessions: SessionRegistry,
    session_id: String,
    stream_id: u64,
}

struct ParsedSseEventId {
    session_id: String,
    sequence: u64,
}

enum PendingRequestTarget {
    Http(oneshot::Sender<Result<Value>>),
    Sse,
}

/// Owns the response channel for an HTTP request routed to the backend. Dropping it (the
/// response arrived, the send failed, or the HTTP client disconnected) releases the request id
/// so a later request can reuse it, and updates `last_activity`.
struct PendingHttpRequest<'a> {
    session: &'a SessionState,
    id_key: String,
    receiver: Option<oneshot::Receiver<Result<Value>>>,
}

impl Drop for PendingHttpRequest<'_> {
    fn drop(&mut self) {
        drop(self.receiver.take());
        {
            let mut pending = self.session.pending_state();
            // Only remove our own entry; a closed sender means its receiver (ours) is gone.
            if matches!(
                pending.requests.get(&self.id_key),
                Some(PendingRequestTarget::Http(sender)) if sender.is_closed()
            ) {
                pending.requests.remove(&self.id_key);
            }
        }
        self.session.touch();
    }
}

/// RAII cleanup guard for an in-flight legacy SSE request sent over a relay backend.
struct PendingSseRequest {
    session: Arc<SessionState>,
    id_key: String,
    armed: bool,
}

impl PendingSseRequest {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingSseRequest {
    fn drop(&mut self) {
        if self.armed {
            let mut pending = self.session.pending_state();
            if matches!(
                pending.requests.get(&self.id_key),
                Some(PendingRequestTarget::Sse)
            ) {
                pending.requests.remove(&self.id_key);
            }
        }
        self.session.touch();
    }
}

enum InitializeOutcome {
    Ready { session_id: String, response: Value },
    Rejected(Value),
}

#[derive(Debug)]
struct HttpError {
    status: StatusCode,
    message: String,
}

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    backend: &'static str,
    mcp_path: String,
    legacy_sse_path: String,
    legacy_messages_path: String,
}

#[derive(Debug)]
enum JsonRpcMessageKind {
    Request { method: String },
    Notification,
    Response,
}

#[derive(Debug, Deserialize)]
struct LegacySessionQuery {
    session_id: String,
}

impl ServeConfig {
    pub fn from_cli(cli: ServeCli) -> Result<Self> {
        let mcp_path = validate_path(cli.path.as_deref().unwrap_or("/mcp"), "mcp path")?;
        let legacy_sse_path = validate_path(
            cli.legacy_sse_path.as_deref().unwrap_or("/sse"),
            "legacy SSE path",
        )?;
        let legacy_messages_path = validate_path(
            cli.legacy_messages_path.as_deref().unwrap_or("/messages"),
            "legacy messages path",
        )?;
        let health_path = validate_path(
            cli.health_path.as_deref().unwrap_or("/health"),
            "health path",
        )?;
        validate_unique_paths([
            mcp_path.as_str(),
            legacy_sse_path.as_str(),
            legacy_messages_path.as_str(),
            health_path.as_str(),
        ])?;

        let allow_origins = parse_header_values(&cli.allow_origins, "allow-origin")?;
        let expected_authorization = cli
            .auth_bearer_token
            .as_ref()
            .map(|token| format!("Bearer {token}").into_bytes());
        let auth = ServeAuthConfig {
            bearer_token: cli.auth_bearer_token,
            expected_authorization,
            required_headers: parse_header_pairs(&cli.auth_headers)?,
        };

        let logging = LoggingConfig {
            level: cli.log_level.map(LogLevel::from).unwrap_or(LogLevel::Warn),
            file: cli.log_file,
        };

        let idle_timeout_seconds = cli.idle_timeout.unwrap_or(DEFAULT_IDLE_TIMEOUT_SECONDS);
        if idle_timeout_seconds == 0 {
            return Err(Error::Message(
                "serve idle timeout must be at least 1 second".to_string(),
            ));
        }

        let max_sessions = cli.max_sessions.unwrap_or(DEFAULT_MAX_SESSIONS);
        if max_sessions == 0 {
            return Err(Error::Message(
                "serve max sessions must be at least 1".to_string(),
            ));
        }

        let backend = match cli.backend {
            Some(ServeBackendCli::Stdio(stdio)) => {
                ServeBackendConfig::Stdio(parse_stdio_backend(stdio)?)
            }
            Some(ServeBackendCli::Relay(relay)) => {
                ServeBackendConfig::Relay(parse_relay_backend(relay)?)
            }
            None => {
                return Err(Error::Message(
                    "missing serve backend, expected `stdio` or `relay`".to_string(),
                ))
            }
        };

        Ok(Self {
            listen: cli
                .listen
                .unwrap_or_else(|| SocketAddr::from(([127, 0, 0, 1], 0))),
            mcp_path,
            legacy_sse_path,
            legacy_messages_path,
            health_path,
            auth,
            allow_origins,
            idle_timeout: Duration::from_secs(idle_timeout_seconds),
            max_sessions,
            logging,
            backend,
        })
    }

    pub fn warns_on_unprotected_non_loopback(&self) -> bool {
        !self.listen.ip().is_loopback() && !self.auth.is_configured()
    }
}

impl ServeAuthConfig {
    fn is_configured(&self) -> bool {
        self.bearer_token.is_some() || !self.required_headers.is_empty()
    }
}

impl ServeBackendConfig {
    fn name(&self) -> &'static str {
        match self {
            Self::Stdio(_) => "stdio",
            Self::Relay(_) => "relay",
        }
    }
}

impl SseEventStream {
    fn new(
        prefix: VecDeque<SseMessage>,
        receiver: mpsc::Receiver<SseMessage>,
        drop_action: Option<SseDropAction>,
    ) -> Self {
        Self {
            prefix,
            inner: ReceiverStream::new(receiver),
            drop_action,
        }
    }
}

impl tokio_stream::Stream for SseEventStream {
    type Item = std::result::Result<Event, Infallible>;

    fn poll_next(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(message) = this.prefix.pop_front() {
            return Poll::Ready(Some(Ok(sse_message_to_event(message))));
        }

        match Pin::new(&mut this.inner).poll_next(context) {
            Poll::Ready(Some(message)) => Poll::Ready(Some(Ok(sse_message_to_event(message)))),
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

fn sse_message_to_event(message: SseMessage) -> Event {
    let mut event = Event::default().id(message.event_id);
    if let Some(name) = message.event {
        event = event.event(name);
    }
    event.data(message.data)
}

impl Drop for SseEventStream {
    fn drop(&mut self) {
        let Some(action) = self.drop_action.take() else {
            return;
        };

        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };

        handle.spawn(async move {
            if let Some(session) = action.sessions.get(&action.session_id).await {
                session.on_stream_dropped(action.stream_id).await;
            }
        });
    }
}

impl IntoResponse for HttpError {
    fn into_response(self) -> Response {
        (self.status, self.message).into_response()
    }
}

impl HttpError {
    fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            message: message.into(),
        }
    }

    fn unauthorized(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            message: message.into(),
        }
    }

    fn forbidden(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            message: message.into(),
        }
    }

    fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            message: message.into(),
        }
    }

    fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            message: message.into(),
        }
    }

    fn bad_gateway(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_GATEWAY,
            message: message.into(),
        }
    }

    fn service_unavailable(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::SERVICE_UNAVAILABLE,
            message: message.into(),
        }
    }
}

impl SessionRegistry {
    fn new(backend: ServeBackendConfig, max_sessions: usize) -> Self {
        Self {
            inner: Arc::new(SessionRegistryInner {
                backend,
                max_sessions,
                sessions: RwLock::new(HashMap::new()),
            }),
        }
    }

    /// Session ids double as the legacy `/messages` capability, so they must be unguessable.
    fn next_session_id(&self) -> Result<String> {
        let mut bytes = [0_u8; 16];
        getrandom::getrandom(&mut bytes)
            .map_err(|error| Error::Message(format!("failed to generate session id: {error}")))?;
        let hex = bytes
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(format!("ferry-{hex}"))
    }

    async fn check_capacity(&self) -> std::result::Result<(), HttpError> {
        if self.inner.sessions.read().await.len() >= self.inner.max_sessions {
            return Err(HttpError::service_unavailable(
                "maximum concurrent serve sessions reached",
            ));
        }
        Ok(())
    }

    async fn spawn_session(
        &self,
        session_id: String,
        legacy_session: bool,
    ) -> Result<Arc<SessionState>> {
        match &self.inner.backend {
            ServeBackendConfig::Stdio(config) => {
                SessionState::spawn_stdio(session_id, self.clone(), config.clone(), legacy_session)
                    .await
            }
            ServeBackendConfig::Relay(config) => {
                SessionState::spawn_relay(session_id, self.clone(), config.clone(), legacy_session)
                    .await
            }
        }
    }

    async fn create_legacy_session(
        &self,
        endpoint_path: &str,
    ) -> std::result::Result<(String, Arc<SessionState>), HttpError> {
        self.check_capacity().await?;
        let session_id = self.next_session_id().map_err(as_backend_error)?;
        let session = self
            .spawn_session(session_id.clone(), true)
            .await
            .map_err(as_backend_error)?;

        // Queue the endpoint event before registering the session and opening the SSE stream
        // so it is guaranteed to be delivered before any subsequent messages.
        let endpoint = format!("{endpoint_path}?session_id={session_id}");
        session
            .queue_endpoint_message(endpoint)
            .map_err(as_backend_error)?;

        let mut sessions = self.inner.sessions.write().await;
        if sessions.len() >= self.inner.max_sessions {
            drop(sessions);
            let _ = session.shutdown().await;
            return Err(HttpError::service_unavailable(
                "maximum concurrent serve sessions reached",
            ));
        }
        sessions.insert(session_id.clone(), Arc::clone(&session));
        Ok((session_id, session))
    }

    async fn initialize_session(
        &self,
        message: Value,
    ) -> std::result::Result<InitializeOutcome, HttpError> {
        self.check_capacity().await?;
        let initialize_id = request_id(&message)
            .ok_or_else(|| HttpError::bad_request("initialize request was missing an id"))?;
        let session_id = self.next_session_id().map_err(as_backend_error)?;
        let session = self
            .spawn_session(session_id.clone(), false)
            .await
            .map_err(as_backend_error)?;
        *session.initialize_request_id.write().await = Some(initialize_id.clone());

        let response = match session.send_request(message).await {
            Ok(response) => response,
            Err(error) => {
                let _ = session.shutdown().await;
                return Err(as_backend_error(error));
            }
        };

        let Some(protocol_version) = extract_protocol_version(&response, Some(&initialize_id))
        else {
            let _ = session.shutdown().await;
            // A JSON-RPC error (for example an unsupported protocol version) belongs to the
            // client; anything else is a broken backend.
            if response.get("error").is_some() {
                return Ok(InitializeOutcome::Rejected(response));
            }
            return Err(as_backend_error(Error::InvalidResponse(
                "initialize response missing result.protocolVersion".to_string(),
            )));
        };
        *session.protocol_version.write().await = Some(protocol_version);

        let mut sessions = self.inner.sessions.write().await;
        if sessions.len() >= self.inner.max_sessions {
            drop(sessions);
            let _ = session.shutdown().await;
            return Err(HttpError::service_unavailable(
                "maximum concurrent serve sessions reached",
            ));
        }
        sessions.insert(session_id.clone(), session);

        Ok(InitializeOutcome::Ready {
            session_id,
            response,
        })
    }

    async fn get(&self, session_id: &str) -> Option<Arc<SessionState>> {
        self.inner.sessions.read().await.get(session_id).cloned()
    }

    async fn remove(&self, session_id: &str) -> Option<Arc<SessionState>> {
        self.inner.sessions.write().await.remove(session_id)
    }

    async fn shutdown_all(&self) {
        let sessions = {
            let mut map = self.inner.sessions.write().await;
            map.drain().map(|(_, session)| session).collect::<Vec<_>>()
        };

        for session in sessions {
            if let Err(error) = session.shutdown().await {
                warn!(session_id = %session.id, error = %error, "failed to shut down session during server stop");
            }
        }
    }

    /// Shuts down sessions that clients abandoned without a DELETE.
    fn spawn_idle_reaper(&self, idle_timeout: Duration) {
        let registry = Arc::downgrade(&self.inner);
        let interval = (idle_timeout / 4).clamp(Duration::from_secs(1), IDLE_REAPER_MAX_INTERVAL);
        tokio::spawn(async move {
            loop {
                sleep(interval).await;
                let Some(inner) = registry.upgrade() else {
                    break;
                };
                let registry = SessionRegistry { inner };

                let sessions = registry
                    .inner
                    .sessions
                    .read()
                    .await
                    .values()
                    .cloned()
                    .collect::<Vec<_>>();
                for session in sessions {
                    if !session.try_close_if_idle(idle_timeout) {
                        continue;
                    }
                    registry.remove(&session.id).await;
                    info!(session_id = %session.id, "shutting down idle session");
                    if let Err(error) = session.finalize_shutdown(true).await {
                        warn!(session_id = %session.id, error = %error, "failed to shut down idle session");
                    }
                }
            }
        });
    }
}

impl SessionState {
    async fn spawn_stdio(
        session_id: String,
        registry: SessionRegistry,
        config: ServeStdioConfig,
        legacy_session: bool,
    ) -> Result<Arc<Self>> {
        let mut command = Command::new(&config.command);
        command
            .args(&config.args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = command.spawn().map_err(|error| {
            Error::Message(format!(
                "failed to spawn stdio backend '{}': {error}",
                config.command
            ))
        })?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| Error::Message("stdio backend did not expose stdin".to_string()))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| Error::Message("stdio backend did not expose stdout".to_string()))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| Error::Message("stdio backend did not expose stderr".to_string()))?;

        let session = Arc::new(Self {
            id: session_id,
            registry,
            backend: SessionBackend::Stdio(Box::new(StdioSessionBackend {
                writer: Mutex::new(BufWriter::new(stdin)),
                child: Mutex::new(child),
            })),
            protocol_version: RwLock::new(None),
            initialize_request_id: RwLock::new(None),
            pending_state: std::sync::Mutex::new(PendingState {
                closed: false,
                requests: HashMap::new(),
            }),
            delivery: std::sync::Mutex::new(SseDeliveryState::new()),
            last_activity: std::sync::Mutex::new(Instant::now()),
            legacy_cleanup_task: Mutex::new(None),
            relay_tasks: Mutex::new(JoinSet::new()),
            legacy_session,
        });

        session.start_stdio_tasks(stdout, stderr);
        Ok(session)
    }

    async fn spawn_relay(
        session_id: String,
        registry: SessionRegistry,
        config: ServeRelayConfig,
        legacy_session: bool,
    ) -> Result<Arc<Self>> {
        let (sender, receiver) = mpsc::channel(RELAY_EVENT_CHANNEL_CAPACITY);
        let transport = build_transport(build_relay_transport_config(&config)?, sender)?;
        transport.connect().await?;

        let session = Arc::new(Self {
            id: session_id,
            registry,
            backend: SessionBackend::Relay(RelaySessionBackend { transport }),
            protocol_version: RwLock::new(None),
            initialize_request_id: RwLock::new(None),
            pending_state: std::sync::Mutex::new(PendingState {
                closed: false,
                requests: HashMap::new(),
            }),
            delivery: std::sync::Mutex::new(SseDeliveryState::new()),
            last_activity: std::sync::Mutex::new(Instant::now()),
            legacy_cleanup_task: Mutex::new(None),
            relay_tasks: Mutex::new(JoinSet::new()),
            legacy_session,
        });

        session.start_relay_tasks(receiver);
        Ok(session)
    }

    fn start_stdio_tasks(
        self: &Arc<Self>,
        stdout: tokio::process::ChildStdout,
        stderr: tokio::process::ChildStderr,
    ) {
        // Use a Weak reference so dropping the registry never leaks a child process cycle.
        let session = Arc::downgrade(self);
        tokio::spawn(async move {
            let mut reader = BufReader::new(stdout);
            loop {
                match read_message_from(&mut reader).await {
                    Ok(Some(message)) => {
                        let Some(session) = Weak::upgrade(&session) else {
                            break;
                        };
                        if let Err(error) = session.handle_backend_message(message).await {
                            error!(session_id = %session.id, error = %error, "failed to route backend message");
                            session.fail(error).await;
                            break;
                        }
                    }
                    Ok(None) => {
                        if let Some(session) = Weak::upgrade(&session) {
                            session
                                .fail(Error::Message(
                                    "stdio backend closed stdout unexpectedly".to_string(),
                                ))
                                .await;
                        }
                        break;
                    }
                    Err(error) => {
                        if let Some(session) = Weak::upgrade(&session) {
                            session.fail(error).await;
                        }
                        break;
                    }
                }
            }
        });

        let session_id = self.id.clone();
        tokio::spawn(async move {
            let mut lines = BufReader::new(stderr).lines();
            loop {
                match lines.next_line().await {
                    Ok(Some(line)) => {
                        warn!(session_id = %session_id, stderr = %line, "stdio backend stderr");
                    }
                    Ok(None) => break,
                    Err(error) => {
                        warn!(session_id = %session_id, error = %error, "failed reading stdio backend stderr");
                        break;
                    }
                }
            }
        });
    }

    fn start_relay_tasks(self: &Arc<Self>, mut receiver: mpsc::Receiver<TransportEvent>) {
        let session = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(event) = receiver.recv().await {
                let Some(session) = Weak::upgrade(&session) else {
                    break;
                };

                match event {
                    TransportEvent::Message(message) => {
                        if let Err(error) = session.handle_backend_message(message).await {
                            error!(session_id = %session.id, error = %error, "failed to route relay backend message");
                            session.fail(error).await;
                            break;
                        }
                    }
                    TransportEvent::Fatal(error) => {
                        session.fail(error).await;
                        break;
                    }
                }
            }
        });
    }

    fn pending_state(&self) -> MutexGuard<'_, PendingState> {
        self.pending_state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn delivery(&self) -> MutexGuard<'_, SseDeliveryState> {
        self.delivery.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn is_closed(&self) -> bool {
        self.pending_state().closed
    }

    fn touch(&self) {
        *self
            .last_activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Instant::now();
    }

    /// Atomically checks idle conditions under `pending_state -> delivery -> last_activity`
    /// and marks the session closed if idle, eliminating any TOCTOU window with new requests
    /// or newly opened SSE streams.
    fn try_close_if_idle(&self, idle_timeout: Duration) -> bool {
        let mut pending = self.pending_state();
        if pending.closed || !pending.requests.is_empty() {
            return false;
        }
        let delivery = self.delivery();
        if delivery.has_live_stream() {
            return false;
        }
        let last_activity = *self
            .last_activity
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if last_activity.elapsed() < idle_timeout {
            return false;
        }

        pending.closed = true;
        true
    }

    /// Atomically marks a legacy session closed if it still has no live SSE stream.
    fn try_close_if_no_active_stream(&self) -> bool {
        let mut pending = self.pending_state();
        if pending.closed {
            return false;
        }
        let delivery = self.delivery();
        if delivery.has_live_stream() {
            return false;
        }
        pending.closed = true;
        true
    }

    fn insert_pending_request(&self, id_key: String, target: PendingRequestTarget) -> Result<()> {
        let mut pending = self.pending_state();
        if pending.closed {
            return Err(Error::Shutdown);
        }
        if pending.requests.contains_key(&id_key) {
            return Err(Error::DuplicateRequestId(id_key));
        }
        pending.requests.insert(id_key, target);
        Ok(())
    }

    async fn send_request(&self, message: Value) -> Result<Value> {
        let id = request_id(&message)
            .ok_or_else(|| Error::Message("request is missing a JSON-RPC id".to_string()))?;
        let id_key = jsonrpc_id_key(&id)?;
        let (sender, receiver) = oneshot::channel();

        self.insert_pending_request(id_key.clone(), PendingRequestTarget::Http(sender))?;
        let mut pending = PendingHttpRequest {
            session: self,
            id_key,
            receiver: Some(receiver),
        };

        if let Some(response) = self.backend.send(&message).await? {
            self.record_protocol_version_from_message(&response).await;
            return Ok(response);
        }

        let Some(receiver) = pending.receiver.as_mut() else {
            return Err(Error::Message(
                "pending request lost its receiver".to_string(),
            ));
        };
        match receiver.await {
            Ok(result) => result,
            Err(_) => Err(Error::Message(
                "request was cancelled before a backend response arrived".to_string(),
            )),
        }
    }

    async fn send_request_to_stream(self: &Arc<Self>, message: Value) -> Result<()> {
        let id = request_id(&message)
            .ok_or_else(|| Error::Message("request is missing a JSON-RPC id".to_string()))?;
        let id_key = jsonrpc_id_key(&id)?;
        self.insert_pending_request(id_key.clone(), PendingRequestTarget::Sse)?;

        match &self.backend {
            SessionBackend::Stdio(stdio) => {
                let mut guard = PendingSseRequest {
                    session: Arc::clone(self),
                    id_key,
                    armed: true,
                };
                stdio.send(&message).await?;
                // Request successfully written to child stdin; response will arrive on stdout.
                guard.disarm();
                Ok(())
            }
            SessionBackend::Relay(_) => {
                // Spawn relay requests asynchronously so legacy `POST /messages` returns
                // `202 Accepted` immediately without timing out on slow upstream tool calls.
                let session = Arc::clone(self);
                let mut tasks = self.relay_tasks.lock().await;
                while tasks.try_join_next().is_some() {}
                tasks.spawn(async move {
                    let mut guard = PendingSseRequest {
                        session: Arc::clone(&session),
                        id_key: id_key.clone(),
                        armed: true,
                    };
                    match session.backend.send(&message).await {
                        Ok(Some(response)) => {
                            {
                                let mut pending = session.pending_state();
                                pending.requests.remove(&id_key);
                            }
                            guard.disarm();
                            session.record_protocol_version_from_message(&response).await;
                            if let Err(error) = session.queue_backend_message(response) {
                                warn!(session_id = %session.id, error = %error, "failed to queue relay response");
                            }
                        }
                        Ok(None) => {
                            // Response will arrive via relay's async event channel.
                            guard.disarm();
                        }
                        Err(error) => {
                            warn!(session_id = %session.id, error = %error, "legacy relay request failed");
                            let error_response = serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {
                                    "code": -32603,
                                    "message": format!("ferry: {error}"),
                                }
                            });
                            let _ = session.queue_backend_message(error_response);
                        }
                    }
                });
                Ok(())
            }
        }
    }

    async fn send_oneway(&self, message: Value) -> Result<()> {
        if self.is_closed() {
            return Err(Error::Shutdown);
        }
        let result = self.backend.send(&message).await.map(|_| ());
        self.touch();
        result
    }

    /// Atomically snapshots replay/queued messages into a prefix buffer and installs a fresh
    /// live SSE channel, preventing deadlocks, duplicate delivery, and out-of-order events.
    async fn open_get_stream(
        &self,
        replay_after_sequence: Option<u64>,
    ) -> Result<(u64, VecDeque<SseMessage>, mpsc::Receiver<SseMessage>, bool)> {
        self.cancel_legacy_cleanup().await;

        let pending = self.pending_state();
        if pending.closed {
            return Err(Error::Shutdown);
        }
        let mut delivery = self.delivery();

        let stream_id = delivery.next_get_stream_id;
        delivery.next_get_stream_id = delivery.next_get_stream_id.wrapping_add(1);

        let prefix = if let Some(after_sequence) = replay_after_sequence {
            let replay_messages = delivery
                .replay_history
                .iter()
                .filter(|message| message.event_sequence > after_sequence)
                .cloned()
                .collect::<VecDeque<_>>();
            if !replay_messages.is_empty() {
                let replayed_sequences = replay_messages
                    .iter()
                    .map(|message| message.event_sequence)
                    .collect::<BTreeSet<_>>();
                delivery
                    .queued_messages
                    .retain(|message| !replayed_sequences.contains(&message.event_sequence));
            }
            replay_messages
        } else {
            delivery.queued_messages.drain(..).collect::<VecDeque<_>>()
        };

        let (sender, receiver) = mpsc::channel(GET_STREAM_CAPACITY);
        let replaced = delivery
            .active_get_stream
            .replace(ActiveGetStream { stream_id, sender })
            .is_some();
        drop(delivery);
        drop(pending);

        Ok((stream_id, prefix, receiver, replaced))
    }

    fn queue_backend_message(&self, message: Value) -> Result<()> {
        self.queue_sse_message(None, serde_json::to_string(&message)?)
    }

    fn queue_endpoint_message(&self, endpoint: String) -> Result<()> {
        self.queue_sse_message(Some("endpoint"), endpoint)
    }

    fn queue_sse_message(&self, event: Option<&str>, data: String) -> Result<()> {
        let mut delivery = self.delivery();
        let event_sequence = delivery.next_event_sequence;
        delivery.next_event_sequence = delivery.next_event_sequence.wrapping_add(1);

        let queued = SseMessage {
            event_id: format_sse_event_id(&self.id, event_sequence),
            event_sequence,
            event: event.map(ToString::to_string),
            data,
        };

        delivery.replay_history.push_back(queued.clone());
        while delivery.replay_history.len() > SSE_REPLAY_HISTORY_LIMIT {
            delivery.replay_history.pop_front();
        }

        if let Some(active) = delivery.active_get_stream.as_ref() {
            match active.sender.try_send(queued.clone()) {
                Ok(()) => return Ok(()),
                Err(mpsc::error::TrySendError::Closed(_)) => {
                    delivery.active_get_stream.take();
                }
                Err(mpsc::error::TrySendError::Full(_)) => {
                    warn!(
                        session_id = %self.id,
                        "client SSE stream buffer full, disconnecting slow consumer for Last-Event-ID resume"
                    );
                    delivery.active_get_stream.take();
                }
            }
        }

        if delivery.queued_messages.len() >= QUEUED_MESSAGE_LIMIT {
            delivery.queued_messages.pop_front();
            warn!(
                session_id = %self.id,
                limit = QUEUED_MESSAGE_LIMIT,
                "no client stream is open, dropping the oldest queued server message"
            );
        }
        delivery.queued_messages.push_back(queued);
        Ok(())
    }

    async fn handle_backend_message(&self, message: Value) -> Result<()> {
        self.record_protocol_version_from_message(&message).await;

        if let Some(id) = response_id(&message) {
            let key = jsonrpc_id_key(&id)?;
            let pending = self.pending_state().requests.remove(&key);
            if let Some(target) = pending {
                self.touch();
                match target {
                    PendingRequestTarget::Http(sender) => {
                        let _ = sender.send(Ok(message));
                    }
                    PendingRequestTarget::Sse => {
                        self.queue_backend_message(message)?;
                    }
                }
                return Ok(());
            }
        }

        self.queue_backend_message(message)
    }

    async fn record_protocol_version_from_message(&self, message: &Value) {
        let expected_id = self.initialize_request_id.read().await.clone();
        let Some(expected_id) = expected_id else {
            return;
        };
        if let Some(protocol_version) = extract_protocol_version(message, Some(&expected_id)) {
            *self.protocol_version.write().await = Some(protocol_version);
            *self.initialize_request_id.write().await = None;
        } else if response_id(message).as_ref() == Some(&expected_id)
            && message.get("error").is_some()
        {
            // Allow a legacy client to retry `initialize` after a rejected attempt.
            *self.initialize_request_id.write().await = None;
        }
    }

    async fn cancel_legacy_cleanup(&self) {
        if let Some(task) = self.legacy_cleanup_task.lock().await.take() {
            task.abort();
        }
    }

    /// Invoked when an `SseEventStream` is dropped. Only clears `active_get_stream` and
    /// schedules legacy cleanup if this exact `stream_id` was the active stream (never when
    /// a newer stream has already replaced it).
    async fn on_stream_dropped(&self, dropped_stream_id: u64) {
        self.touch();

        let should_schedule_legacy_cleanup = {
            let pending = self.pending_state();
            let mut delivery = self.delivery();
            if delivery
                .active_get_stream
                .as_ref()
                .is_some_and(|active| active.stream_id == dropped_stream_id)
            {
                delivery.active_get_stream.take();
            }
            self.legacy_session && !pending.closed && !delivery.has_live_stream()
        };

        if !should_schedule_legacy_cleanup {
            return;
        }

        let mut cleanup_task = self.legacy_cleanup_task.lock().await;
        if cleanup_task.is_some() {
            return;
        }

        let registry = self.registry.clone();
        let session_id = self.id.clone();
        *cleanup_task = Some(tokio::spawn(async move {
            sleep(LEGACY_SESSION_RECONNECT_GRACE).await;
            let Some(session) = registry.get(&session_id).await else {
                return;
            };
            if !session.try_close_if_no_active_stream() {
                return;
            }
            registry.remove(&session_id).await;
            if let Err(error) = session.finalize_shutdown(false).await {
                warn!(session_id = %session_id, error = %error, "failed to shut down expired legacy SSE session");
            }
        }));
    }

    async fn fail(&self, error: Error) {
        let pending = {
            let mut state = self.pending_state();
            if state.closed {
                return;
            }
            state.closed = true;
            state.requests.drain().collect::<Vec<_>>()
        };

        error!(session_id = %self.id, error = %error, "session backend failed");

        self.registry.remove(&self.id).await;
        self.cancel_legacy_cleanup().await;
        self.relay_tasks.lock().await.abort_all();
        self.delivery().active_get_stream.take();

        for (_, target) in pending {
            if let PendingRequestTarget::Http(sender) = target {
                let _ = sender.send(Err(Error::Message(format!(
                    "session {} failed: {error}",
                    self.id
                ))));
            }
        }

        if let Err(shutdown_error) = self.backend.shutdown().await {
            warn!(session_id = %self.id, error = %shutdown_error, "failed to shut down backend after session failure");
        }
    }

    async fn shutdown(&self) -> Result<()> {
        let already_closed = {
            let mut state = self.pending_state();
            if state.closed {
                true
            } else {
                state.closed = true;
                false
            }
        };
        if already_closed {
            return Ok(());
        }

        self.finalize_shutdown(true).await
    }

    async fn finalize_shutdown(&self, cancel_cleanup_task: bool) -> Result<()> {
        if cancel_cleanup_task {
            self.cancel_legacy_cleanup().await;
        } else {
            self.legacy_cleanup_task.lock().await.take();
        }
        self.relay_tasks.lock().await.abort_all();
        self.delivery().active_get_stream.take();

        let pending = self.pending_state().requests.drain().collect::<Vec<_>>();
        for (_, target) in pending {
            if let PendingRequestTarget::Http(sender) = target {
                let _ = sender.send(Err(Error::Shutdown));
            }
        }

        self.backend.shutdown().await
    }
}

impl StdioSessionBackend {
    async fn send(&self, message: &Value) -> Result<()> {
        let mut writer = self.writer.lock().await;
        write_message_to(&mut *writer, message).await
    }

    async fn shutdown(&self) -> Result<()> {
        {
            let mut writer = self.writer.lock().await;
            let _ = writer.shutdown().await;
        }

        let mut child = self.child.lock().await;
        match timeout(SESSION_SHUTDOWN_GRACE, child.wait()).await {
            Ok(Ok(_status)) => Ok(()),
            Ok(Err(error)) => Err(Error::Io(error)),
            Err(_) => {
                child.start_kill().map_err(|error| {
                    Error::Message(format!("failed to kill stdio backend: {error}"))
                })?;
                match timeout(SESSION_SHUTDOWN_GRACE, child.wait()).await {
                    Ok(Ok(_status)) => Ok(()),
                    Ok(Err(error)) => Err(Error::Io(error)),
                    Err(_) => Err(Error::Message(
                        "timed out waiting for stdio backend to exit".to_string(),
                    )),
                }
            }
        }
    }
}

impl RelaySessionBackend {
    async fn send(&self, message: &Value) -> Result<Option<Value>> {
        self.transport.send(message.clone()).await
    }

    async fn shutdown(&self) -> Result<()> {
        self.transport.shutdown().await
    }
}

impl SessionBackend {
    async fn send(&self, message: &Value) -> Result<Option<Value>> {
        match self {
            Self::Stdio(backend) => {
                backend.send(message).await?;
                Ok(None)
            }
            Self::Relay(backend) => backend.send(message).await,
        }
    }

    async fn shutdown(&self) -> Result<()> {
        match self {
            Self::Stdio(backend) => backend.shutdown().await,
            Self::Relay(backend) => backend.shutdown().await,
        }
    }
}

pub async fn run<F>(config: ServeConfig, shutdown: F) -> Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind(config.listen).await?;
    let local_addr = listener.local_addr()?;

    if !local_addr.ip().is_loopback() && config.warns_on_unprotected_non_loopback() {
        warn!(
            listen = %local_addr,
            "serve mode is bound to a non-loopback address without auth"
        );
    }

    info!(
        listen = %local_addr,
        backend = config.backend.name(),
        mcp_path = %config.mcp_path,
        health_path = %config.health_path,
        legacy_sse_path = %config.legacy_sse_path,
        legacy_messages_path = %config.legacy_messages_path,
        "serve mode listening"
    );

    let (app, sessions) = build_app_with_registry(config);
    let graceful = async move {
        shutdown.await;
        // Close all active SSE streams and shut down backends so axum's graceful shutdown
        // does not hang waiting for open GET streams.
        sessions.shutdown_all().await;
    };

    axum::serve(listener, app.into_make_service())
        .with_graceful_shutdown(graceful)
        .await
        .map_err(|error| Error::Message(format!("serve mode failed: {error}")))
}

#[cfg(test)]
fn build_app(config: ServeConfig) -> Router {
    build_app_with_registry(config).0
}

fn build_app_with_registry(config: ServeConfig) -> (Router, SessionRegistry) {
    let sessions = SessionRegistry::new(config.backend.clone(), config.max_sessions);
    sessions.spawn_idle_reaper(config.idle_timeout);
    let state = AppState {
        sessions: sessions.clone(),
        config: Arc::new(config),
    };

    let protected_state = state.clone();
    let protected_routes = Router::new()
        .route(
            &state.config.mcp_path,
            post(post_mcp_handler)
                .get(get_mcp_handler)
                .delete(delete_mcp_handler),
        )
        .route(&state.config.legacy_sse_path, get(get_legacy_sse_handler))
        .route(
            &state.config.legacy_messages_path,
            post(post_legacy_messages_handler),
        )
        .with_state(protected_state.clone())
        .route_layer(middleware::from_fn_with_state(
            protected_state,
            enforce_access,
        ));

    let router = Router::new()
        .merge(protected_routes)
        .route(&state.config.health_path, get(health_handler))
        .with_state(state);

    (router, sessions)
}

async fn health_handler(State(state): State<AppState>) -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        backend: state.config.backend.name(),
        mcp_path: state.config.mcp_path.clone(),
        legacy_sse_path: state.config.legacy_sse_path.clone(),
        legacy_messages_path: state.config.legacy_messages_path.clone(),
    })
}

async fn post_mcp_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(message): Json<Value>,
) -> std::result::Result<Response, HttpError> {
    if message.is_array() {
        return Err(HttpError::bad_request(
            "batch JSON-RPC messages are not supported in ferry serve mode",
        ));
    }

    let message_kind = classify_message(&message)?;
    let session_id = header_value(&headers, HEADER_MCP_SESSION_ID);

    match session_id {
        Some(session_id) => {
            let session = state
                .sessions
                .get(&session_id)
                .await
                .filter(|session| !session.legacy_session)
                .ok_or_else(|| HttpError::not_found("unknown MCP session"))?;
            validate_protocol_version_header(&session, &headers).await?;
            session.touch();

            if matches!(
                message_kind,
                JsonRpcMessageKind::Request { ref method, .. } if method == "initialize"
            ) {
                return Err(HttpError::bad_request(
                    "initialize cannot be sent on an existing session",
                ));
            }

            match message_kind {
                JsonRpcMessageKind::Request { .. } => {
                    let response = session
                        .send_request(message)
                        .await
                        .map_err(as_backend_error)?;
                    let mut response = Json(response).into_response();
                    response.headers_mut().insert(
                        HeaderName::from_static("content-type"),
                        HeaderValue::from_static("application/json"),
                    );
                    Ok(response)
                }
                JsonRpcMessageKind::Notification | JsonRpcMessageKind::Response => {
                    session
                        .send_oneway(message)
                        .await
                        .map_err(as_backend_error)?;
                    Ok(StatusCode::ACCEPTED.into_response())
                }
            }
        }
        None => match message_kind {
            JsonRpcMessageKind::Request { method, .. } if method == "initialize" => {
                let outcome = state.sessions.initialize_session(message).await?;
                let (session_id, response) = match outcome {
                    InitializeOutcome::Ready {
                        session_id,
                        response,
                    } => (session_id, response),
                    InitializeOutcome::Rejected(response) => {
                        return Ok(Json(response).into_response());
                    }
                };
                let mut response = Json(response).into_response();
                response.headers_mut().insert(
                    HeaderName::from_static("content-type"),
                    HeaderValue::from_static("application/json"),
                );
                response.headers_mut().insert(
                    HeaderName::from_static("mcp-session-id"),
                    HeaderValue::from_str(&session_id).map_err(|error| {
                        HttpError::bad_gateway(format!("invalid generated session id: {error}"))
                    })?,
                );
                Ok(response)
            }
            _ => Err(HttpError::bad_request(
                "new sessions must start with an initialize request",
            )),
        },
    }
}

async fn get_mcp_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> std::result::Result<
    Sse<impl tokio_stream::Stream<Item = std::result::Result<Event, Infallible>>>,
    HttpError,
> {
    let session_id = header_value(&headers, HEADER_MCP_SESSION_ID)
        .ok_or_else(|| HttpError::bad_request("GET /mcp requires MCP-Session-Id"))?;
    let session = state
        .sessions
        .get(&session_id)
        .await
        .filter(|session| !session.legacy_session)
        .ok_or_else(|| HttpError::not_found("unknown MCP session"))?;
    validate_protocol_version_header(&session, &headers).await?;
    session.touch();
    let replay_after_sequence = match header_value(&headers, HEADER_LAST_EVENT_ID) {
        Some(last_event_id) => {
            let parsed = parse_sse_event_id(&last_event_id)
                .ok_or_else(|| HttpError::bad_request("invalid Last-Event-ID header"))?;
            if parsed.session_id != session_id {
                return Err(HttpError::bad_request(
                    "Last-Event-ID does not belong to the requested MCP session",
                ));
            }
            Some(parsed.sequence)
        }
        None => None,
    };

    let (stream_id, prefix, receiver, replaced) = session
        .open_get_stream(replay_after_sequence)
        .await
        .map_err(as_backend_error)?;
    if replaced {
        info!(
            session_id = %session.id,
            "replaced existing GET stream for session"
        );
    }

    Ok(sse_response(
        prefix,
        receiver,
        Some(SseDropAction {
            sessions: state.sessions.clone(),
            session_id,
            stream_id,
        }),
    ))
}

async fn delete_mcp_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> std::result::Result<StatusCode, HttpError> {
    let session_id = header_value(&headers, HEADER_MCP_SESSION_ID)
        .ok_or_else(|| HttpError::bad_request("DELETE /mcp requires MCP-Session-Id"))?;
    let session = state
        .sessions
        .get(&session_id)
        .await
        .filter(|session| !session.legacy_session)
        .ok_or_else(|| HttpError::not_found("unknown MCP session"))?;
    validate_protocol_version_header(&session, &headers).await?;

    if let Some(session) = state.sessions.remove(&session_id).await {
        session.shutdown().await.map_err(as_backend_error)?;
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn get_legacy_sse_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> std::result::Result<
    Sse<impl tokio_stream::Stream<Item = std::result::Result<Event, Infallible>>>,
    HttpError,
> {
    let last_event_id = header_value(&headers, HEADER_LAST_EVENT_ID);
    let (session_id, session, replay_after_sequence) = match last_event_id.as_deref() {
        Some(last_event_id) => {
            let parsed = parse_sse_event_id(last_event_id)
                .ok_or_else(|| HttpError::bad_request("invalid Last-Event-ID header"))?;
            let session = state
                .sessions
                .get(&parsed.session_id)
                .await
                .filter(|session| session.legacy_session)
                .ok_or_else(|| HttpError::not_found("unknown legacy session for Last-Event-ID"))?;
            (parsed.session_id, session, Some(parsed.sequence))
        }
        None => {
            let (session_id, session) = state
                .sessions
                .create_legacy_session(&state.config.legacy_messages_path)
                .await?;
            (session_id, session, None)
        }
    };

    session.touch();
    let (stream_id, prefix, receiver, replaced) = session
        .open_get_stream(replay_after_sequence)
        .await
        .map_err(as_backend_error)?;
    if replaced {
        info!(
            session_id = %session.id,
            "replaced existing legacy SSE stream for session"
        );
    }

    Ok(sse_response(
        prefix,
        receiver,
        Some(SseDropAction {
            sessions: state.sessions.clone(),
            session_id,
            stream_id,
        }),
    ))
}

async fn post_legacy_messages_handler(
    State(state): State<AppState>,
    Query(query): Query<LegacySessionQuery>,
    Json(message): Json<Value>,
) -> std::result::Result<StatusCode, HttpError> {
    if message.is_array() {
        return Err(HttpError::bad_request(
            "batch JSON-RPC messages are not supported in ferry serve mode",
        ));
    }

    let session = state
        .sessions
        .get(&query.session_id)
        .await
        .filter(|session| session.legacy_session)
        .ok_or_else(|| HttpError::not_found("unknown MCP session"))?;
    session.touch();
    let initialized = session.protocol_version.read().await.is_some();
    let message_kind = classify_message(&message)?;

    match message_kind {
        JsonRpcMessageKind::Request { method, .. } => {
            if method == "initialize" {
                if initialized {
                    return Err(HttpError::bad_request(
                        "initialize cannot be sent on an existing session",
                    ));
                }
                let init_id = request_id(&message).ok_or_else(|| {
                    HttpError::bad_request("initialize request was missing an id")
                })?;
                let mut guard = session.initialize_request_id.write().await;
                if guard.is_some() {
                    return Err(HttpError::conflict(
                        "initialize request is already in progress for this session",
                    ));
                }
                *guard = Some(init_id);
                drop(guard);

                if let Err(error) = session.send_request_to_stream(message).await {
                    *session.initialize_request_id.write().await = None;
                    return Err(as_backend_error(error));
                }
                return Ok(StatusCode::ACCEPTED);
            }

            if !initialized {
                return Err(HttpError::bad_request(
                    "legacy sessions must start with an initialize request",
                ));
            }

            session
                .send_request_to_stream(message)
                .await
                .map_err(as_backend_error)?;
            Ok(StatusCode::ACCEPTED)
        }
        JsonRpcMessageKind::Notification | JsonRpcMessageKind::Response => {
            if !initialized {
                return Err(HttpError::bad_request(
                    "legacy sessions must start with an initialize request",
                ));
            }
            session
                .send_oneway(message)
                .await
                .map_err(as_backend_error)?;
            Ok(StatusCode::ACCEPTED)
        }
    }
}

fn sse_response(
    prefix: VecDeque<SseMessage>,
    receiver: mpsc::Receiver<SseMessage>,
    drop_action: Option<SseDropAction>,
) -> Sse<impl tokio_stream::Stream<Item = std::result::Result<Event, Infallible>>> {
    Sse::new(SseEventStream::new(prefix, receiver, drop_action)).keep_alive(KeepAlive::default())
}

async fn enforce_access(
    State(state): State<AppState>,
    request: Request<Body>,
    next: Next,
) -> Response {
    if origin_rejected(request.headers(), &state.config.allow_origins) {
        return HttpError::forbidden("request origin is not allowed for serve mode")
            .into_response();
    }

    if !authorized(request.headers(), &state.config.auth) {
        return HttpError::unauthorized("request is missing required serve mode authentication")
            .into_response();
    }

    next.run(request).await
}

fn authorized(headers: &HeaderMap, auth: &ServeAuthConfig) -> bool {
    if let Some(expected) = &auth.expected_authorization {
        let mut values = headers.get_all(AUTHORIZATION).iter();
        let Some(actual) = values.next() else {
            return false;
        };
        if values.next().is_some() || !constant_time_eq(actual.as_bytes(), expected) {
            return false;
        }
    }

    for (name, expected) in &auth.required_headers {
        let mut values = headers.get_all(name).iter();
        let Some(actual) = values.next() else {
            return false;
        };
        if values.next().is_some() || !constant_time_eq(actual.as_bytes(), expected.as_bytes()) {
            return false;
        }
    }

    true
}

fn origin_rejected(headers: &HeaderMap, allow_origins: &[HeaderValue]) -> bool {
    let Some(origin) = headers.get(ORIGIN) else {
        return false;
    };

    !allow_origins.iter().any(|allowed| allowed == origin)
}

fn parse_stdio_backend(cli: ServeStdioCli) -> Result<ServeStdioConfig> {
    let mut command = cli.command.into_iter();
    let executable = command
        .next()
        .ok_or_else(|| Error::Message("stdio backend requires a command".to_string()))?;

    Ok(ServeStdioConfig {
        command: executable,
        args: command.collect(),
    })
}

fn parse_relay_backend(cli: ServeRelayCli) -> Result<ServeRelayConfig> {
    let url =
        Url::parse(&cli.url).map_err(|error| Error::Message(format!("invalid URL: {error}")))?;
    if !matches!(url.scheme(), "http" | "https") {
        return Err(Error::Message(format!(
            "unsupported relay URL scheme '{}', expected http or https",
            url.scheme()
        )));
    }
    let timeout_seconds = cli.timeout.unwrap_or(DEFAULT_TIMEOUT_SECONDS);
    if timeout_seconds == 0 {
        return Err(Error::InvalidTimeout(timeout_seconds));
    }
    let retry_count = cli.retry.unwrap_or(DEFAULT_RETRY_COUNT);
    if retry_count > 1_000 {
        return Err(Error::InvalidRetryCount(retry_count));
    }
    let retry_delay_ms = cli.retry_delay.unwrap_or(DEFAULT_RETRY_DELAY_MS);
    if retry_delay_ms == 0 {
        return Err(Error::InvalidRetryDelay(retry_delay_ms));
    }

    Ok(ServeRelayConfig {
        url,
        transport: cli
            .transport
            .map(TransportMode::from)
            .unwrap_or(TransportMode::Auto),
        headers: parse_header_pairs(&cli.headers)?,
        timeout_seconds,
        retry_count,
        retry_delay_ms,
    })
}

fn build_relay_transport_config(config: &ServeRelayConfig) -> Result<Config> {
    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in &config.headers {
        headers.insert(name.clone(), value.clone());
    }

    Ok(Config {
        url: config.url.clone(),
        transport: config.transport,
        headers,
        timeout: Duration::from_secs(config.timeout_seconds),
        socks5: None,
        retry: RetryConfig {
            count: config.retry_count,
            base_delay: Duration::from_millis(config.retry_delay_ms),
        },
        logging: LoggingConfig {
            level: LogLevel::Warn,
            file: None,
        },
    })
}

fn validate_path(path: &str, label: &str) -> Result<String> {
    if !path.starts_with('/') || path.contains('?') || path.contains('#') {
        return Err(Error::Message(format!(
            "{label} must start with '/' and must not contain '?' or '#'"
        )));
    }

    Ok(path.to_string())
}

fn validate_unique_paths<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for path in paths {
        if !seen.insert(path) {
            return Err(Error::Message(format!(
                "serve mode paths must be unique, duplicate path: {path}"
            )));
        }
    }
    Ok(())
}

fn parse_header_pairs(values: &[String]) -> Result<Vec<(HeaderName, HeaderValue)>> {
    let mut headers = Vec::new();
    for value in values {
        let (name, value) = value
            .split_once('=')
            .ok_or_else(|| Error::InvalidHeader("expected NAME=VALUE".to_string()))?;
        if name.trim().is_empty() {
            return Err(Error::InvalidHeader(
                "header name cannot be empty".to_string(),
            ));
        }

        let canonical_name = name.trim().to_ascii_lowercase();
        headers.push((
            HeaderName::from_bytes(canonical_name.as_bytes())?,
            HeaderValue::from_str(value)?,
        ));
    }
    Ok(headers)
}

fn parse_header_values(values: &[String], label: &str) -> Result<Vec<HeaderValue>> {
    values
        .iter()
        .map(|value| {
            HeaderValue::from_str(value)
                .map_err(|error| Error::Message(format!("invalid {label} value: {error}")))
        })
        .collect()
}

fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|value| value.to_str().ok())
        .map(ToString::to_string)
}

fn format_sse_event_id(session_id: &str, sequence: u64) -> String {
    format!("{session_id}:{sequence}")
}

fn parse_sse_event_id(value: &str) -> Option<ParsedSseEventId> {
    let (session_id, sequence) = value.rsplit_once(':')?;
    let sequence = sequence.parse::<u64>().ok()?;
    if session_id.is_empty() {
        return None;
    }

    Some(ParsedSseEventId {
        session_id: session_id.to_string(),
        sequence,
    })
}

async fn validate_protocol_version_header(
    session: &SessionState,
    headers: &HeaderMap,
) -> std::result::Result<(), HttpError> {
    let expected = session
        .protocol_version
        .read()
        .await
        .clone()
        .ok_or_else(|| {
            HttpError::bad_gateway("session is missing a negotiated protocol version")
        })?;
    // Clients on 2025-03-26 predate the header; the version negotiated at initialize applies.
    let Some(actual) = header_value(headers, HEADER_MCP_PROTOCOL_VERSION) else {
        return Ok(());
    };
    if actual != expected {
        return Err(HttpError::bad_request(format!(
            "MCP-Protocol-Version must be {expected}"
        )));
    }
    Ok(())
}

fn classify_message(message: &Value) -> std::result::Result<JsonRpcMessageKind, HttpError> {
    let object = message
        .as_object()
        .ok_or_else(|| HttpError::bad_request("JSON-RPC message must be an object"))?;

    match object.get("method").and_then(Value::as_str) {
        Some(method) => match object.get("id") {
            Some(id) => {
                let _ = jsonrpc_id_key(id)
                    .map_err(|error| HttpError::bad_request(error.to_string()))?;
                Ok(JsonRpcMessageKind::Request {
                    method: method.to_string(),
                })
            }
            None => Ok(JsonRpcMessageKind::Notification),
        },
        None => match object.get("id") {
            Some(id) => {
                let _ = jsonrpc_id_key(id)
                    .map_err(|error| HttpError::bad_request(error.to_string()))?;
                Ok(JsonRpcMessageKind::Response)
            }
            None => Err(HttpError::bad_request(
                "JSON-RPC object must contain either a method or an id",
            )),
        },
    }
}

fn request_id(message: &Value) -> Option<Value> {
    message
        .as_object()
        .and_then(|object| object.get("method"))
        .and_then(Value::as_str)
        .and_then(|_| {
            message
                .as_object()
                .and_then(|object| object.get("id").cloned())
        })
}

fn response_id(message: &Value) -> Option<Value> {
    message.as_object().and_then(|object| {
        if object.get("method").is_some() {
            None
        } else {
            object.get("id").cloned()
        }
    })
}

fn jsonrpc_id_key(id: &Value) -> Result<String> {
    serde_json::to_string(id).map_err(Into::into)
}

fn as_backend_error(error: Error) -> HttpError {
    match error {
        Error::DuplicateRequestId(id) => HttpError::conflict(format!(
            "request id {id} is already outstanding for this session"
        )),
        other => HttpError::bad_gateway(format!("backend error: {other}")),
    }
}

#[cfg(test)]
mod tests {
    use std::future;

    use reqwest::StatusCode;
    use serde_json::json;

    use crate::cli::{ServeBackendCli, ServeCli, ServeRelayCli, ServeStdioCli};
    use crate::server::{build_app, run, ServeConfig, GET_STREAM_CAPACITY};

    fn stdio_cli() -> ServeCli {
        ServeCli {
            listen: Some("127.0.0.1:0".parse().expect("listen")),
            path: Some("/mcp".to_string()),
            legacy_sse_path: Some("/sse".to_string()),
            legacy_messages_path: Some("/messages".to_string()),
            health_path: Some("/health".to_string()),
            auth_bearer_token: None,
            auth_headers: Vec::new(),
            allow_origins: Vec::new(),
            idle_timeout: None,
            max_sessions: None,
            log_level: Some(crate::cli::LogLevelArg::Warn),
            log_file: None,
            config: None,
            backend: Some(ServeBackendCli::Stdio(ServeStdioCli {
                command: vec!["example-server".to_string(), "--stdio".to_string()],
            })),
        }
    }

    async fn spawn_server(
        config: ServeConfig,
    ) -> (String, tokio::task::JoinHandle<crate::error::Result<()>>) {
        let listen = config.listen;
        let listener = tokio::net::TcpListener::bind(listen)
            .await
            .expect("bind listener");
        let addr = listener.local_addr().expect("local addr");
        let handle = tokio::spawn(async move {
            axum::serve(listener, build_app(config).into_make_service())
                .with_graceful_shutdown(future::pending::<()>())
                .await
                .map_err(|error| crate::error::Error::Message(format!("serve failed: {error}")))
        });
        (format!("http://{addr}"), handle)
    }

    #[test]
    fn rejects_duplicate_paths() {
        let mut cli = stdio_cli();
        cli.health_path = Some("/mcp".to_string());

        let error = ServeConfig::from_cli(cli).expect_err("duplicate path should fail");
        assert!(
            error
                .to_string()
                .contains("serve mode paths must be unique"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn detects_non_loopback_without_auth() {
        let mut cli = stdio_cli();
        cli.listen = Some("0.0.0.0:9000".parse().expect("listen"));

        let config = ServeConfig::from_cli(cli).expect("config");
        assert!(config.warns_on_unprotected_non_loopback());
    }

    #[tokio::test]
    async fn serves_health_endpoint() {
        let config = ServeConfig::from_cli(stdio_cli()).expect("config");
        let (base_url, handle) = spawn_server(config).await;

        let response = reqwest::get(format!("{base_url}/health"))
            .await
            .expect("health request");
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.text().await.expect("body");
        assert!(body.contains("\"status\":\"ok\""));
        assert!(body.contains("\"backend\":\"stdio\""));

        handle.abort();
    }

    #[tokio::test]
    async fn protects_mcp_route_with_bearer_token() {
        let mut cli = stdio_cli();
        cli.auth_bearer_token = Some("secret".to_string());
        let config = ServeConfig::from_cli(cli).expect("config");
        let (base_url, handle) = spawn_server(config).await;

        let unauthenticated = reqwest::Client::new()
            .post(format!("{base_url}/mcp"))
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-11-25" }
            }))
            .send()
            .await
            .expect("unauthenticated request");
        assert_eq!(unauthenticated.status(), StatusCode::UNAUTHORIZED);

        let authenticated = reqwest::Client::new()
            .post(format!("{base_url}/mcp"))
            .header("authorization", "Bearer secret")
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-11-25" }
            }))
            .send()
            .await
            .expect("authenticated request");
        assert_eq!(authenticated.status(), StatusCode::BAD_GATEWAY);

        handle.abort();
    }

    #[tokio::test]
    async fn rejects_disallowed_origin_on_legacy_route() {
        let mut cli = stdio_cli();
        cli.allow_origins = vec!["https://allowed.example.com".to_string()];
        let config = ServeConfig::from_cli(cli).expect("config");
        let (base_url, handle) = spawn_server(config).await;

        let response = reqwest::Client::new()
            .get(format!("{base_url}/sse"))
            .header("origin", "https://blocked.example.com")
            .send()
            .await
            .expect("legacy request");
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        handle.abort();
    }

    #[tokio::test]
    async fn parses_relay_backend_defaults() {
        let cli = ServeCli {
            listen: Some("127.0.0.1:0".parse().expect("listen")),
            path: Some("/mcp".to_string()),
            legacy_sse_path: Some("/sse".to_string()),
            legacy_messages_path: Some("/messages".to_string()),
            health_path: Some("/health".to_string()),
            auth_bearer_token: None,
            auth_headers: Vec::new(),
            allow_origins: Vec::new(),
            idle_timeout: None,
            max_sessions: None,
            log_level: Some(crate::cli::LogLevelArg::Warn),
            log_file: None,
            config: None,
            backend: Some(ServeBackendCli::Relay(ServeRelayCli {
                url: "https://example.com/mcp".to_string(),
                transport: None,
                headers: Vec::new(),
                timeout: None,
                retry: None,
                retry_delay: None,
            })),
        };

        let config = ServeConfig::from_cli(cli).expect("config");
        match config.backend {
            crate::server::ServeBackendConfig::Relay(relay) => {
                assert_eq!(relay.url.as_str(), "https://example.com/mcp");
                assert_eq!(relay.timeout_seconds, 30);
                assert_eq!(relay.retry_count, 3);
                assert_eq!(relay.retry_delay_ms, 1_000);
            }
            crate::server::ServeBackendConfig::Stdio(_) => panic!("expected relay backend"),
        }
    }

    #[tokio::test]
    async fn run_returns_on_ready_shutdown() {
        let config = ServeConfig::from_cli(stdio_cli()).expect("config");
        run(config, async {})
            .await
            .expect("run should stop cleanly");
    }

    #[tokio::test]
    async fn open_get_stream_does_not_deadlock_above_channel_capacity() {
        use std::sync::Arc;
        use tokio::sync::mpsc;

        // Exercise SessionState::open_get_stream directly with > GET_STREAM_CAPACITY queued events.
        let config = ServeConfig::from_cli(stdio_cli()).expect("config");
        let registry = super::SessionRegistry::new(config.backend.clone(), config.max_sessions);
        let (tx, _rx) = mpsc::channel(4);
        let transport = crate::transport::build_transport(
            crate::config::Config {
                url: "http://127.0.0.1:1/mcp".parse().expect("url"),
                transport: crate::config::TransportMode::Auto,
                headers: reqwest::header::HeaderMap::new(),
                timeout: std::time::Duration::from_secs(1),
                socks5: None,
                retry: crate::config::RetryConfig {
                    count: 0,
                    base_delay: std::time::Duration::from_millis(10),
                },
                logging: crate::config::LoggingConfig {
                    level: crate::config::LogLevel::Warn,
                    file: None,
                },
            },
            tx,
        )
        .expect("transport");

        let session = Arc::new(super::SessionState {
            id: "ferry-test".to_string(),
            registry,
            backend: super::SessionBackend::Relay(super::RelaySessionBackend { transport }),
            protocol_version: tokio::sync::RwLock::new(Some("2025-11-25".to_string())),
            initialize_request_id: tokio::sync::RwLock::new(None),
            pending_state: std::sync::Mutex::new(super::PendingState {
                closed: false,
                requests: std::collections::HashMap::new(),
            }),
            delivery: std::sync::Mutex::new(super::SseDeliveryState::new()),
            last_activity: std::sync::Mutex::new(std::time::Instant::now()),
            legacy_cleanup_task: tokio::sync::Mutex::new(None),
            relay_tasks: tokio::sync::Mutex::new(tokio::task::JoinSet::new()),
            legacy_session: false,
        });

        let total = GET_STREAM_CAPACITY + 50;
        for index in 0..total {
            session
                .queue_backend_message(json!({"jsonrpc": "2.0", "method": "n", "params": index}))
                .expect("queue");
        }

        let (_stream_id, prefix, _receiver, replaced) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            session.open_get_stream(None),
        )
        .await
        .expect("open_get_stream must not deadlock")
        .expect("open_get_stream succeeded");
        assert!(!replaced);
        assert_eq!(prefix.len(), total);
    }

    #[tokio::test]
    async fn replaced_legacy_stream_drop_does_not_arm_cleanup() {
        use std::sync::Arc;
        use tokio::sync::mpsc;

        let config = ServeConfig::from_cli(stdio_cli()).expect("config");
        let registry = super::SessionRegistry::new(config.backend.clone(), config.max_sessions);
        let (tx, _rx) = mpsc::channel(4);
        let transport = crate::transport::build_transport(
            crate::config::Config {
                url: "http://127.0.0.1:1/mcp".parse().expect("url"),
                transport: crate::config::TransportMode::Auto,
                headers: reqwest::header::HeaderMap::new(),
                timeout: std::time::Duration::from_secs(1),
                socks5: None,
                retry: crate::config::RetryConfig {
                    count: 0,
                    base_delay: std::time::Duration::from_millis(10),
                },
                logging: crate::config::LoggingConfig {
                    level: crate::config::LogLevel::Warn,
                    file: None,
                },
            },
            tx,
        )
        .expect("transport");

        let session = Arc::new(super::SessionState {
            id: "ferry-legacy-test".to_string(),
            registry,
            backend: super::SessionBackend::Relay(super::RelaySessionBackend { transport }),
            protocol_version: tokio::sync::RwLock::new(Some("2025-11-25".to_string())),
            initialize_request_id: tokio::sync::RwLock::new(None),
            pending_state: std::sync::Mutex::new(super::PendingState {
                closed: false,
                requests: std::collections::HashMap::new(),
            }),
            delivery: std::sync::Mutex::new(super::SseDeliveryState::new()),
            last_activity: std::sync::Mutex::new(std::time::Instant::now()),
            legacy_cleanup_task: tokio::sync::Mutex::new(None),
            relay_tasks: tokio::sync::Mutex::new(tokio::task::JoinSet::new()),
            legacy_session: true,
        });

        let (stream_1, _, _rx1, _) = session.open_get_stream(None).await.expect("stream 1");
        let (_stream_2, _, _rx2, replaced) = session.open_get_stream(None).await.expect("stream 2");
        assert!(replaced);

        // Dropping the old replaced stream must NOT arm legacy cleanup while stream 2 is live.
        session.on_stream_dropped(stream_1).await;
        assert!(
            session.legacy_cleanup_task.lock().await.is_none(),
            "old replaced stream drop must not schedule cleanup for a live reconnected session"
        );
    }
}
