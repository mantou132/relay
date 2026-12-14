//! Reliable WebSocket client for the durable relay server.
//!
//! The client owns the parts of the delivery contract the server cannot: an
//! outbox that retries until the relay returns `stored`, a cumulative receive
//! cursor with duplicate suppression, reconnection with exponential backoff,
//! and session preemption handling.
//!
//! Ephemeral messages ([`Client::send_ephemeral`], [`Client::send_binary`])
//! bypass all of that: they are written straight to the live socket, never
//! stored or acknowledged, and fail while disconnected.
//!
//! Transports and storage are injected:
//!
//! - [`store::OutboxStore`] persists outbound messages and the receive
//!   cursor. Use [`memory::MemoryStore`] for tests, or a database- or
//!   file-backed store in production.
//! - [`ClientHandler`] receives inbound payloads and connection events.
//!
//! The WebSocket transport lives in [`transport`]; [`Client::run`] drives it
//! until stopped.

pub mod store;
pub mod transport;

pub use relay_frame::{ClientFrame, Endpoint, ServerFrame};

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use serde_json::Value;
use store::OutboxStore;
use transport::{Inbound, TransportSender};

/// Delay before the first reconnection attempt.
pub const MIN_RECONNECT_DELAY: Duration = Duration::from_secs(1);
/// Ceiling for the exponential reconnection backoff.
pub const MAX_RECONNECT_DELAY: Duration = Duration::from_secs(30);
/// Default maximum time to wait for the WebSocket handshake and initial `ready` frame.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Default inbound silence deadline before treating a live connection as half-open.
pub const DEFAULT_IDLE_TIMEOUT: Duration = transport::DEFAULT_IDLE_TIMEOUT;

/// One outbound message awaiting `stored` from the relay.
#[derive(Clone, Debug, PartialEq)]
pub struct OutboundMessage {
    pub message_id: String,
    pub payload: Value,
    pub target_device_id: Option<String>,
}

/// Callbacks invoked as the connection progresses.
pub trait ClientHandler: Send + Sync + 'static {
    /// Called for each accepted, in-order payload, before the ack is sent,
    /// and for each ephemeral text payload.
    fn on_payload(&self, payload: Value);
    /// Called for each ephemeral binary message.
    fn on_binary(&self, _message_id: &str, _body: Bytes) {}
    /// Called when an ephemeral message reached no device of the peer endpoint.
    fn on_undeliverable(&self, _message_id: &str, _reason: &str) {}
    /// Called when the relay accepts the connection.
    fn on_connected(&self) {}
    /// Called after every disconnect.
    fn on_disconnected(&self, _error: Option<String>) {}
    /// Called when another connection with the same device_id preempts this connection.
    fn on_preempted(&self) {}
    /// Called when a message was rejected by the server (e.g. invalid format, queue full, conflict).
    fn on_message_rejected(&self, _message_id: &str, _reason: &str) {}
    /// Called when a device of the opposite endpoint comes online, including
    /// once per device already online on each connect, right before
    /// [`ClientHandler::on_connected`]. Also called again,
    /// without a disconnect in between, when an online peer replaces its
    /// connection, since its session may have restarted. Requires
    /// [`Client::with_presence`].
    fn on_peer_connected(&self, _device_id: &str) {}
    /// Called when a device of the opposite endpoint goes offline. When this
    /// client itself disconnects, it is called for every peer first, since
    /// their state is unknown until the next connect. Requires
    /// [`Client::with_presence`].
    fn on_peer_disconnected(&self, _device_id: &str) {}
}

pub struct Client<S, H> {
    url: Arc<String>,
    ack_head: Arc<std::sync::atomic::AtomicBool>,
    connect_timeout: Duration,
    idle_timeout: Duration,
    store: Arc<S>,
    handler: Arc<H>,
    notify_send: Arc<tokio::sync::Notify>,
    shutdown: Arc<tokio::sync::Notify>,
    reconnect_wake: Arc<tokio::sync::Notify>,
    force_reconnect: Arc<tokio::sync::Notify>,
    reconnect_requested: Arc<std::sync::atomic::AtomicBool>,
    is_closed: Arc<std::sync::atomic::AtomicBool>,
    /// Set while a connection is ready, for ephemeral sends.
    live: Arc<std::sync::Mutex<Option<TransportSender>>>,
}

impl<S, H> Clone for Client<S, H> {
    fn clone(&self) -> Self {
        Self {
            url: self.url.clone(),
            ack_head: self.ack_head.clone(),
            connect_timeout: self.connect_timeout,
            idle_timeout: self.idle_timeout,
            store: self.store.clone(),
            handler: self.handler.clone(),
            notify_send: self.notify_send.clone(),
            shutdown: self.shutdown.clone(),
            reconnect_wake: self.reconnect_wake.clone(),
            force_reconnect: self.force_reconnect.clone(),
            reconnect_requested: self.reconnect_requested.clone(),
            is_closed: self.is_closed.clone(),
            live: self.live.clone(),
        }
    }
}

impl<S, H> Client<S, H>
where
    S: OutboxStore,
    H: ClientHandler,
{
    pub fn new(
        url: String,
        store: Arc<S>,
        handler: Arc<H>,
    ) -> Self {
        Self::new_with_ack_head(url, false, store, handler)
    }

    pub fn new_with_ack_head(
        url: String,
        ack_head: bool,
        store: Arc<S>,
        handler: Arc<H>,
    ) -> Self {
        Self {
            url: Arc::new(url),
            ack_head: Arc::new(std::sync::atomic::AtomicBool::new(ack_head)),
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
            idle_timeout: DEFAULT_IDLE_TIMEOUT,
            store,
            handler,
            notify_send: Arc::new(tokio::sync::Notify::new()),
            shutdown: Arc::new(tokio::sync::Notify::new()),
            reconnect_wake: Arc::new(tokio::sync::Notify::new()),
            force_reconnect: Arc::new(tokio::sync::Notify::new()),
            reconnect_requested: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            is_closed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            live: Arc::default(),
        }
    }

    /// Sets the maximum time to wait for the WebSocket handshake and initial
    /// `ready` frame before timing out and reconnecting.
    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = timeout;
        self
    }

    /// Sets the maximum inbound silence (no frames, pings, or pongs) before
    /// treating the connection as half-open and reconnecting.
    pub fn with_idle_timeout(mut self, timeout: Duration) -> Self {
        self.idle_timeout = timeout;
        self
    }

    /// Subscribes to presence of the opposite endpoint's devices, reported
    /// through [`ClientHandler::on_peer_connected`] and
    /// [`ClientHandler::on_peer_disconnected`].
    pub fn with_presence(mut self) -> Self {
        self.url = Arc::new(transport::append_query(&self.url, "presence=true"));
        self
    }

    /// Immediately retries connecting without waiting for the backoff timer.
    /// When `force` is true, tears down any active connection and reconnects right away.
    pub fn reconnect(&self, force: bool) {
        if self.is_closed.load(std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        self.reconnect_requested
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.reconnect_wake.notify_waiters();
        if force {
            self.force_reconnect.notify_waiters();
        }
    }

    /// Signals the client to stop running and disconnect cleanly.
    pub fn close(&self) {
        self.is_closed.store(true, std::sync::atomic::Ordering::SeqCst);
        self.shutdown.notify_waiters();
    }

    /// Enqueues a message into the store and notifies the connection loop to
    /// flush outbound frames immediately. Returns the generated message id.
    pub async fn send(&self, payload: Value) -> anyhow::Result<String> {
        self.send_targeted(payload, None).await
    }

    /// Enqueues a message with an optional target device id into the store and
    /// notifies the connection loop to flush outbound frames immediately.
    pub async fn send_targeted(
        &self,
        payload: Value,
        target_device_id: Option<String>,
    ) -> anyhow::Result<String> {
        let message_id = self.store.enqueue_targeted(payload, target_device_id).await?;
        self.notify_send.notify_one();
        Ok(message_id)
    }

    /// Sends a payload over the live connection without storage or
    /// acknowledgement. Fails while disconnected; delivery failures are
    /// reported through [`ClientHandler::on_undeliverable`]. Pass `message_id`
    /// to correlate that callback with an id of your own (non-empty, at most
    /// 256 bytes); otherwise a random one is generated. Pass `replace_key`
    /// (non-empty, at most 256 bytes) to coalesce unsent frames with the same
    /// key. Returns the message id.
    pub async fn send_ephemeral(
        &self,
        payload: Value,
        target_device_id: Option<String>,
        message_id: Option<String>,
        replace_key: Option<String>,
    ) -> anyhow::Result<String> {
        let message_id = message_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        self.live_sender()?
            .send_frame(&relay_frame::ClientFrame::Message {
                message_id: message_id.clone(),
                payload,
                target_device_id,
                ephemeral: true,
                replace_key,
            })
            .await?;
        Ok(message_id)
    }

    /// Sends bytes as an ephemeral binary frame; see [`Client::send_ephemeral`].
    pub async fn send_binary(
        &self,
        body: &[u8],
        target_device_id: Option<String>,
        message_id: Option<String>,
        replace_key: Option<String>,
    ) -> anyhow::Result<String> {
        let message_id = message_id.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let header = relay_frame::BinaryHeader {
            message_id: message_id.clone(),
            target_device_id,
            replace_key,
        };
        self.live_sender()?.send_binary(&header, body).await?;
        Ok(message_id)
    }

    fn live_sender(&self) -> anyhow::Result<TransportSender> {
        self.live
            .lock()
            .expect("live sender lock poisoned")
            .clone()
            .ok_or_else(|| anyhow::anyhow!("relay is not connected"))
    }

    /// Notify the client that new messages have been enqueued into the store
    /// externally.
    pub fn notify_outbox(&self) {
        self.notify_send.notify_one();
    }

    /// Consuming variant of [`Client::run`] that can be `tokio::spawn`ed
    /// directly.
    pub async fn into_task(self) -> anyhow::Result<()> {
        self.run_inner().await
    }

    /// Runs connect/reconnect cycles: resends un-stored outbox messages on
    /// every connect, processes inbound frames in sequence order, and backs
    /// off exponentially.
    pub async fn run(&self) -> anyhow::Result<()> {
        self.run_inner().await
    }

    async fn run_inner(&self) -> anyhow::Result<()> {
        let mut delay = MIN_RECONNECT_DELAY;
        loop {
            if self.is_closed.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(());
            }
            self.reconnect_requested
                .store(false, std::sync::atomic::Ordering::SeqCst);

            enum LoopOutcome {
                Shutdown,
                Forced,
                Ended(anyhow::Result<()>),
            }

            let mut was_connected = false;
            let mut peers = std::collections::HashSet::new();
            let outcome = tokio::select! {
                _ = self.shutdown.notified() => LoopOutcome::Shutdown,
                _ = self.force_reconnect.notified() => LoopOutcome::Forced,
                result = self.run_connection(&mut was_connected, &mut peers) => LoopOutcome::Ended(result),
            };
            *self.live.lock().expect("live sender lock poisoned") = None;
            // Peer state is unknown once this connection ends.
            for device_id in peers {
                self.handler.on_peer_disconnected(&device_id);
            }
            let mut forced = false;
            match outcome {
                LoopOutcome::Shutdown => return Ok(()),
                LoopOutcome::Forced => {
                    forced = true;
                    self.handler.on_disconnected(None);
                }
                LoopOutcome::Ended(Ok(())) => self.handler.on_disconnected(None),
                LoopOutcome::Ended(Err(error)) => {
                    let err_str = error.to_string();
                    if err_str.contains("connection_replaced") {
                        self.handler.on_preempted();
                        self.handler.on_disconnected(Some(err_str));
                        return Ok(());
                    }
                    self.handler.on_disconnected(Some(err_str));
                }
            }

            if self.is_closed.load(std::sync::atomic::Ordering::SeqCst) {
                return Ok(());
            }

            if forced
                || self
                    .reconnect_requested
                    .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                delay = MIN_RECONNECT_DELAY;
                continue;
            }

            delay = if was_connected {
                MIN_RECONNECT_DELAY
            } else {
                delay.mul_f64(2.0).min(MAX_RECONNECT_DELAY)
            };

            tokio::select! {
                _ = self.shutdown.notified() => {
                    return Ok(());
                }
                _ = self.reconnect_wake.notified() => {
                    self.reconnect_requested
                        .store(false, std::sync::atomic::Ordering::SeqCst);
                    delay = MIN_RECONNECT_DELAY;
                }
                _ = tokio::time::sleep(delay) => {}
            }
        }
    }

    async fn run_connection(
        &self,
        was_connected: &mut bool,
        peers: &mut std::collections::HashSet<String>,
    ) -> anyhow::Result<()> {
        let should_ack_head = self.ack_head.load(std::sync::atomic::Ordering::Relaxed);
        let connect_url = if should_ack_head {
            transport::append_ack_head(&self.url)
        } else {
            self.url.as_str().to_string()
        };
        let deadline = tokio::time::Instant::now() + self.connect_timeout;
        let mut transport =
            tokio::time::timeout_at(deadline, transport::connect(&connect_url, self.idle_timeout))
                .await
                .map_err(|_| anyhow::anyhow!("relay connection timed out"))??;

        let mut sent = std::collections::HashSet::new();
        let mut ready = false;

        loop {
            let ready_timeout = async {
                if ready {
                    std::future::pending::<()>().await;
                } else {
                    tokio::time::sleep_until(deadline).await;
                }
            };
            tokio::select! {
                _ = self.shutdown.notified() => {
                    return Ok(());
                }
                _ = ready_timeout => {
                    anyhow::bail!("relay connection timed out");
                }
                _ = self.notify_send.notified() => {
                    if ready {
                        self.flush_outbox(&mut transport, &mut sent).await?;
                    }
                }
                frame = transport.next_frame() => {
                    let Some(frame) = frame? else {
                        return Ok(());
                    };
                    let frame = match frame {
                        Inbound::Frame(frame) => frame,
                        Inbound::Binary { message_id, body } => {
                            self.handler.on_binary(&message_id, body);
                            continue;
                        }
                    };
                    match frame {
                        relay_frame::ServerFrame::Ready { peers: snapshot, .. } => {
                            ready = true;
                            self.ack_head.store(false, std::sync::atomic::Ordering::Relaxed);
                            *self.live.lock().expect("live sender lock poisoned") =
                                Some(transport.sender());
                            // Before `on_connected`, so the handler already knows
                            // which peers are online when it is told about the connection.
                            for device_id in snapshot.into_iter().flatten() {
                                if peers.insert(device_id.clone()) {
                                    self.handler.on_peer_connected(&device_id);
                                }
                            }
                            self.handler.on_connected();
                            *was_connected = true;
                            // Resend everything un-stored once server confirms ready.
                            self.flush_outbox(&mut transport, &mut sent).await?;
                        }
                        relay_frame::ServerFrame::Stored { message_id } => {
                            self.store.remove_from_outbox(&message_id).await;
                            sent.remove(&message_id);
                        }
                        relay_frame::ServerFrame::Rejected { message_id, reason } => {
                            self.store.remove_from_outbox(&message_id).await;
                            sent.remove(&message_id);
                            self.handler.on_message_rejected(&message_id, &reason);
                        }
                        relay_frame::ServerFrame::Message {
                            sequence, payload, ..
                        } => {
                            if store::is_new_sequence(self.store.last_received().await, sequence) {
                                self.handler.on_payload(payload);
                                self.store.mark_received(sequence).await?;
                            }
                            // Ack every received sequence, duplicates included: the
                            // relay deletes cumulative pending rows on each ack.
                            transport
                                .send_frame(&relay_frame::ClientFrame::Ack { sequence })
                                .await?;
                        }
                        relay_frame::ServerFrame::Ephemeral { payload, .. } => {
                            self.handler.on_payload(payload);
                        }
                        relay_frame::ServerFrame::Undeliverable { message_id, reason } => {
                            self.handler.on_undeliverable(&message_id, &reason);
                        }
                        // Reported again on a replacement, since the peer's
                        // session may have restarted.
                        relay_frame::ServerFrame::PeerConnected { device_id, .. } => {
                            peers.insert(device_id.clone());
                            self.handler.on_peer_connected(&device_id);
                        }
                        relay_frame::ServerFrame::PeerDisconnected { device_id } => {
                            if peers.remove(&device_id) {
                                self.handler.on_peer_disconnected(&device_id);
                            }
                        }
                        relay_frame::ServerFrame::Unknown => {}
                        relay_frame::ServerFrame::Error { message } => {
                            if message.starts_with("connection_replaced:") {
                                anyhow::bail!("connection_replaced: {message}");
                            }
                            anyhow::bail!("relay rejected a frame: {message}");
                        }
                    }
                }
            }
        }
    }

    async fn flush_outbox(
        &self,
        transport: &mut transport::Transport,
        sent: &mut std::collections::HashSet<String>,
    ) -> anyhow::Result<()> {
        for message in self.store.outbox().await {
            if sent.insert(message.message_id.clone()) {
                transport
                    .send_frame(&relay_frame::ClientFrame::Message {
                        message_id: message.message_id,
                        payload: message.payload,
                        target_device_id: message.target_device_id,
                        ephemeral: false,
                        replace_key: None,
                    })
                    .await?;
            }
        }
        Ok(())
    }
}

/// Wire frames shared with the relay server (`relay/src/lib.rs`). Inlined so
/// the client crate publishes independently of the server; keep in sync.
pub mod relay_frame {
    use serde::{Deserialize, Serialize};
    use serde_json::Value;

    #[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
    pub enum Endpoint {
        #[serde(rename = "1")]
        One,
        #[serde(rename = "2")]
        Two,
    }

    impl Endpoint {
        /// Query-string value used by the relay URL.
        pub fn as_str(self) -> &'static str {
            match self {
                Self::One => "1",
                Self::Two => "2",
            }
        }
    }

    #[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub enum ClientFrame {
        Message {
            message_id: String,
            payload: Value,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            target_device_id: Option<String>,
            #[serde(default, skip_serializing_if = "std::ops::Not::not")]
            ephemeral: bool,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            replace_key: Option<String>,
        },
        /// Cumulative acknowledgement for all received sequences up to this one.
        Ack {
            sequence: u64,
        },
    }

    #[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    pub enum ServerFrame {
        Ready {
            endpoint: Endpoint,
            #[serde(default, skip_serializing_if = "Option::is_none")]
            peers: Option<Vec<String>>,
        },
        Stored {
            message_id: String,
        },
        Rejected {
            message_id: String,
            reason: String,
        },
        Message {
            message_id: String,
            sequence: u64,
            payload: Value,
        },
        Ephemeral {
            message_id: String,
            payload: Value,
        },
        Undeliverable {
            message_id: String,
            reason: String,
        },
        Error {
            message: String,
        },
        PeerConnected {
            device_id: String,
            #[serde(default, skip_serializing_if = "std::ops::Not::not")]
            replaced: bool,
        },
        PeerDisconnected {
            device_id: String,
        },
        /// A frame type this client does not know, sent by a newer relay.
        /// Ignored, so new frame types do not disconnect older clients.
        #[serde(other)]
        Unknown,
    }

    /// Binary frame layout: `[u16 big-endian header length][header JSON][body]`.
    #[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
    pub struct BinaryHeader {
        pub message_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub target_device_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub replace_key: Option<String>,
    }

    pub fn encode_binary_frame(header: &BinaryHeader, body: &[u8]) -> Vec<u8> {
        let header = serde_json::to_vec(header).expect("binary header serializes");
        let header_len = u16::try_from(header.len()).expect("binary header fits in u16");
        let mut frame = Vec::with_capacity(2 + header.len() + body.len());
        frame.extend_from_slice(&header_len.to_be_bytes());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(body);
        frame
    }

    /// Returns the header and the byte offset at which the body starts.
    pub fn decode_binary_frame(frame: &[u8]) -> Result<(BinaryHeader, usize), String> {
        let len_bytes: [u8; 2] = frame
            .get(..2)
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or("binary frame is missing its header length")?;
        let body_start = 2 + usize::from(u16::from_be_bytes(len_bytes));
        let header = frame
            .get(2..body_start)
            .ok_or("binary frame header is truncated")?;
        let header = serde_json::from_slice(header)
            .map_err(|error| format!("invalid binary header: {error}"))?;
        Ok((header, body_start))
    }
}

pub mod memory {
    use anyhow::{Result, anyhow};
    use serde_json::Value;
    use tokio::sync::Mutex;
    use uuid::Uuid;

    use super::OutboundMessage;
    use crate::store::OutboxStore;

    #[derive(Default)]
    struct State {
        outbox: Vec<OutboundMessage>,
        last_received: Option<u64>,
    }

    /// Non-durable in-memory store. Payloads queued while offline survive
    /// reconnects but not process restarts; prefer a durable store in
    /// production.
    #[derive(Default)]
    pub struct MemoryStore {
        state: Mutex<State>,
    }

    impl MemoryStore {
        pub fn new() -> Self {
            Self::default()
        }
    }

    #[async_trait::async_trait]
    impl OutboxStore for MemoryStore {
        async fn enqueue(&self, payload: Value) -> Result<String> {
            self.enqueue_targeted(payload, None).await
        }

        async fn enqueue_targeted(
            &self,
            payload: Value,
            target_device_id: Option<String>,
        ) -> Result<String> {
            let message_id = Uuid::new_v4().to_string();
            self.state.lock().await.outbox.push(OutboundMessage {
                message_id: message_id.clone(),
                payload,
                target_device_id,
            });
            Ok(message_id)
        }

        async fn outbox(&self) -> Vec<OutboundMessage> {
            self.state.lock().await.outbox.clone()
        }

        async fn remove_from_outbox(&self, message_id: &str) {
            self.state
                .lock()
                .await
                .outbox
                .retain(|message| message.message_id != message_id);
        }

        async fn last_received(&self) -> Option<u64> {
            self.state.lock().await.last_received
        }

        async fn mark_received(&self, sequence: u64) -> Result<()> {
            let mut state = self.state.lock().await;
            if state.last_received.is_some_and(|last| sequence <= last) {
                return Err(anyhow!("receive cursor moved backwards"));
            }
            state.last_received = Some(sequence);
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;

    struct DummyHandler;
    impl ClientHandler for DummyHandler {
        fn on_payload(&self, _payload: serde_json::Value) {}
    }

    #[tokio::test]
    async fn client_close_exits_run_loop() {
        let store = Arc::new(MemoryStore::new());
        let handler = Arc::new(DummyHandler);
        let client = Client::new("ws://127.0.0.1:9".to_string(), store, handler);

        let c = client.clone();
        let handle = tokio::spawn(async move {
            c.run().await
        });

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        client.close();

        let res = tokio::time::timeout(std::time::Duration::from_millis(500), handle).await;
        assert!(res.is_ok(), "client.run() should exit promptly after close()");
        assert!(res.unwrap().unwrap().is_ok());
    }

    #[tokio::test]
    async fn client_send_targeted_enqueues_target_device_id() {
        let store = Arc::new(MemoryStore::new());
        let handler = Arc::new(DummyHandler);
        let client = Client::new("ws://127.0.0.1:9".to_string(), store.clone(), handler);

        let msg_id = client
            .send_targeted(serde_json::json!({ "test": 1 }), Some("phone_x".to_string()))
            .await
            .unwrap();

        let outbox = store.outbox().await;
        assert_eq!(outbox.len(), 1);
        assert_eq!(outbox[0].message_id, msg_id);
        assert_eq!(outbox[0].target_device_id, Some("phone_x".to_string()));
    }

    #[tokio::test]
    async fn handshake_timeout_when_ready_missing_and_preserves_ack_head() {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_hdr_async, tungstenite::Message};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_urls = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let seen_urls_server = seen_urls.clone();

        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let urls = seen_urls_server.clone();
                let mut ws = accept_hdr_async(
                    stream,
                    move |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                        urls.lock().unwrap().push(req.uri().to_string());
                        Ok(resp)
                    },
                )
                .await
                .unwrap();
                if attempt == 0 {
                    // Stall without sending `ready` so the client hits connect_timeout.
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        drop(ws);
                    });
                } else {
                    let ready = serde_json::to_string(&ServerFrame::Ready {
                        endpoint: Endpoint::Two,
                        peers: None,
                    })
                    .unwrap();
                    ws.send(Message::Text(ready.into())).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        });

        let disconnects = Arc::new(std::sync::Mutex::new(Vec::<Option<String>>::new()));
        let connected = Arc::new(tokio::sync::Notify::new());
        struct TrackHandler {
            disconnects: Arc<std::sync::Mutex<Vec<Option<String>>>>,
            connected: Arc<tokio::sync::Notify>,
        }
        impl ClientHandler for TrackHandler {
            fn on_payload(&self, _payload: Value) {}
            fn on_connected(&self) {
                self.connected.notify_one();
            }
            fn on_disconnected(&self, error: Option<String>) {
                self.disconnects.lock().unwrap().push(error);
            }
        }

        let store = Arc::new(MemoryStore::new());
        let handler = Arc::new(TrackHandler {
            disconnects: disconnects.clone(),
            connected: connected.clone(),
        });
        let client = Client::new_with_ack_head(
            format!("ws://{addr}/ws?id=test&endpoint=2&device_id=dev1"),
            true,
            store,
            handler,
        )
        .with_connect_timeout(Duration::from_millis(80));

        let c = client.clone();
        let handle = tokio::spawn(async move { c.run().await });

        // First attempt times out after 80ms; trigger reconnect(false) to skip backoff.
        tokio::time::sleep(Duration::from_millis(130)).await;
        client.reconnect(false);

        tokio::time::timeout(Duration::from_millis(500), connected.notified())
            .await
            .expect("second attempt should connect promptly after reconnect(false)");

        client.close();
        handle.await.unwrap().unwrap();
        server.await.unwrap();

        let errs = disconnects.lock().unwrap();
        assert!(
            errs.iter()
                .any(|e| e.as_deref().is_some_and(|s| s.contains("timed out"))),
            "expected timeout disconnect, got {errs:?}"
        );
        let urls = seen_urls.lock().unwrap();
        assert_eq!(urls.len(), 2);
        assert!(urls[0].contains("ack_head=true"));
        assert!(
            urls[1].contains("ack_head=true"),
            "ack_head must survive a timed-out handshake"
        );
    }

    #[tokio::test]
    async fn reconnect_force_replaces_active_connection_immediately() {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let ready = serde_json::to_string(&ServerFrame::Ready {
                    endpoint: Endpoint::Two,
                    peers: None,
                })
                .unwrap();
                ws.send(Message::Text(ready.into())).await.unwrap();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let _ = ws.close(None).await;
                });
            }
        });

        let connected_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connected = Arc::new(tokio::sync::Notify::new());
        struct CountHandler {
            count: Arc<std::sync::atomic::AtomicUsize>,
            connected: Arc<tokio::sync::Notify>,
        }
        impl ClientHandler for CountHandler {
            fn on_payload(&self, _payload: Value) {}
            fn on_connected(&self) {
                self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.connected.notify_one();
            }
        }

        let store = Arc::new(MemoryStore::new());
        let handler = Arc::new(CountHandler {
            count: connected_count.clone(),
            connected: connected.clone(),
        });
        let client = Client::new(
            format!("ws://{addr}/ws?id=test&endpoint=2&device_id=dev1"),
            store,
            handler,
        );
        let c = client.clone();
        let handle = tokio::spawn(async move { c.run().await });

        tokio::time::timeout(Duration::from_millis(500), connected.notified())
            .await
            .expect("first connect");
        client.reconnect(true);
        tokio::time::timeout(Duration::from_millis(500), connected.notified())
            .await
            .expect("forced reconnect should connect immediately without backoff");

        client.close();
        handle.await.unwrap().unwrap();
        server.await.unwrap();
        assert_eq!(
            connected_count.load(std::sync::atomic::Ordering::SeqCst),
            2
        );
    }

    #[tokio::test]
    async fn idle_timeout_drops_silent_connection_and_reconnects() {
        use futures_util::SinkExt;
        use tokio::net::TcpListener;
        use tokio_tungstenite::{accept_async, tungstenite::Message};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                let mut ws = accept_async(stream).await.unwrap();
                let ready = serde_json::to_string(&ServerFrame::Ready {
                    endpoint: Endpoint::Two,
                    peers: None,
                })
                .unwrap();
                ws.send(Message::Text(ready.into())).await.unwrap();
                tokio::spawn(async move {
                    // Stay completely silent (simulating a half-open socket).
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    let _ = ws.close(None).await;
                });
            }
        });

        let connected_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let connected = Arc::new(tokio::sync::Notify::new());
        let disconnected = Arc::new(tokio::sync::Notify::new());
        let errors = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));

        struct SilentHandler {
            count: Arc<std::sync::atomic::AtomicUsize>,
            connected: Arc<tokio::sync::Notify>,
            disconnected: Arc<tokio::sync::Notify>,
            errors: Arc<std::sync::Mutex<Vec<String>>>,
        }
        impl ClientHandler for SilentHandler {
            fn on_payload(&self, _payload: Value) {}
            fn on_connected(&self) {
                self.count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                self.connected.notify_one();
            }
            fn on_disconnected(&self, error: Option<String>) {
                if let Some(err) = error {
                    self.errors.lock().unwrap().push(err);
                }
                self.disconnected.notify_one();
            }
        }

        let store = Arc::new(MemoryStore::new());
        let handler = Arc::new(SilentHandler {
            count: connected_count.clone(),
            connected: connected.clone(),
            disconnected: disconnected.clone(),
            errors: errors.clone(),
        });
        let client = Client::new(
            format!("ws://{addr}/ws?id=test&endpoint=2&device_id=dev1"),
            store,
            handler,
        )
        .with_idle_timeout(Duration::from_millis(80));
        let c = client.clone();
        let handle = tokio::spawn(async move { c.run().await });

        tokio::time::timeout(Duration::from_millis(500), connected.notified())
            .await
            .expect("first connect");
        tokio::time::timeout(Duration::from_millis(500), disconnected.notified())
            .await
            .expect("silent connection should time out");
        client.reconnect(false);
        tokio::time::timeout(Duration::from_millis(500), connected.notified())
            .await
            .expect("second connect after idle timeout");

        client.close();
        handle.await.unwrap().unwrap();
        server.await.unwrap();
        assert_eq!(
            connected_count.load(std::sync::atomic::Ordering::SeqCst),
            2
        );
        let errs = errors.lock().unwrap();
        assert!(
            errs.iter().any(|e| e.contains("silent")),
            "expected silent disconnect error, got {errs:?}"
        );
    }
}

