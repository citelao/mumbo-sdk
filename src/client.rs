use futures_util::{Sink, SinkExt, Stream, StreamExt, TryStreamExt, stream::FuturesUnordered};
use prost::Message;
use serde::Serialize;
use std::io;
use std::net::SocketAddr;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{broadcast, mpsc};
use tokio_util::{
    codec::{FramedRead, FramedWrite},
    sync::CancellationToken,
};

mod accept_any_cert;

use crate::state::MumbleEvent;
use crate::udp::{Command, UdpVoice};
use crate::{
    ServerToClientMessage, ServerToClientUdpMessage, UdpMessageId,
    state::{ConnectionStatus, MumbleState},
};

#[derive(Clone)]
pub struct MumbleClient {
    // TODO: Exposed via helper methods?
    state: Arc<Mutex<MumbleState>>,
    cancel: CancellationToken,

    outgoing: mpsc::UnboundedSender<crate::ClientToServerMessage>,

    /// Desired explicit mute state.
    ///
    /// This is separate from the actual mute state of the client---deafening
    /// mutes too. This variable tracks what the mute value will be when
    /// undeafened. For the client's current mute state (factoring in
    /// deafening), use [`is_self_muted`](Self::is_self_muted).
    ///
    /// Shared across clones so the audio loop sees mute changes immediately,
    /// without waiting for the server to echo our UserState back.
    own_mute: Arc<AtomicBool>,
    self_deafened: Arc<AtomicBool>,

    // Whether voice currently goes over UDP (vs. the TCP tunnel).
    voice_over_udp: Arc<AtomicBool>,
}

/// Self-mute as the user sees it: what they asked for, and whether the server
/// has confirmed it yet. Audio stops as soon as a mute is requested, so
/// `Muting` is already silent; it just isn't visible to other users yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SelfMuteStatus {
    Unmuted,
    Muting,
    Muted,
    Unmuting,
}

/// Self-deafen as the user sees it, like [`SelfMuteStatus`]. The server stops
/// sending us voice only once it confirms, so `Deafening` may still play some.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum SelfDeafStatus {
    Undeafened,
    Deafening,
    Deafened,
    Undeafening,
}

pub struct Connection {
    pub client: MumbleClient,

    // All incoming events! For debug.
    pub debug: broadcast::Receiver<ServerToClientMessage>,

    // Audio packets, ready for decoding.
    pub audio: mpsc::Receiver<crate::raw_udp::Audio>,

    // General server events, like users joining, leaving, & updating.
    pub events: mpsc::UnboundedReceiver<crate::state::MumbleEvent>,
}

#[derive(Debug, Error)]
pub enum MumbleConnectionError {
    #[error("Invalid DNS name: {0}")]
    InvalidDnsError(#[from] rustls::pki_types::InvalidDnsNameError),

    #[error("IO error: {0}")]
    IoError(#[from] io::Error),

    #[error("TLS error: {0}")]
    TlsError(#[from] rustls::Error),

    #[error("Unexpected server close")]
    UnexpectedServerClose,

    #[error("Disconnected from server")]
    Disconnected,

    /// See [`ConnectionOptions::timeout`].
    #[error("Timed out connecting to server")]
    TimedOut,

    #[error("Prost decode error: {0}")]
    ProstDecodeError(#[from] prost::DecodeError),

    #[error("Prost encode error: {0}")]
    ProstEncodeError(#[from] prost::EncodeError),
}

pub struct ConnectionOptions {
    // URL to Server, e.g. "mywebsite.chat"
    pub server: String,

    // Port to connect to; defaults to 64738
    pub port: Option<u16>,

    // Server password, if required
    pub password: Option<String>,

    // Username to use
    pub username: Option<String>,

    /// How we describe ourselves to the server (shown in its user info),
    /// e.g. "blurt 0.1.0".
    pub client_release: Option<String>,

    /// How long to try before failing with [`MumbleConnectionError::TimedOut`].
    /// Covers everything `connect` does: DNS, TCP, TLS, and the handshake.
    /// Defaults to 10 seconds; `None` means no limit.
    pub timeout: Option<Duration>,
}

impl Default for ConnectionOptions {
    fn default() -> Self {
        Self {
            server: String::new(),
            port: None,
            password: None,
            username: None,
            client_release: None,
            timeout: Some(Duration::from_secs(10)),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ServerStats {
    pub round_trip_time: u64,
    pub server_version_v2: u64,
    pub user_count: u32,
    pub max_user_count: u32,
    pub max_bandwidth_per_user: u32,
}

pub async fn get_server_stats(
    server: String,
    port: Option<u16>,
) -> Result<ServerStats, MumbleConnectionError> {
    let port = port.unwrap_or(64738);
    let addr = tokio::net::lookup_host((server.as_str(), port))
        .await?
        .next()
        .ok_or(MumbleConnectionError::IoError(io::Error::other(
            "No address found",
        )))?;
    let bind = if addr.is_ipv6() {
        "[::]:0"
    } else {
        "0.0.0.0:0"
    };

    log::trace!("Pinging server {} on port {}", server, port);

    let timestamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;

    let socket = tokio::net::UdpSocket::bind(bind).await?;
    socket.connect(addr).await?;
    let ping_message = crate::raw_udp::Ping {
        timestamp,
        request_extended_information: true,
        ..Default::default()
    };
    let mut ping_buf = Vec::new();
    ping_buf.push(crate::raw_udp::Ping::TYPE_ID);
    ping_message.encode(&mut ping_buf)?;
    let sent = Instant::now();
    socket.send(&ping_buf).await?;

    let mut buf = [0u8; crate::udp::MAX_DATAGRAM];
    let len = tokio::time::timeout(crate::udp::PING_TIMEOUT, socket.recv(&mut buf))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "no reply to the ping"))??;
    let round_trip_time = sent.elapsed().as_millis() as u64;

    let [crate::raw_udp::Ping::TYPE_ID, body @ ..] = &buf[..len] else {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "reply is not a ping").into());
    };
    let response = crate::raw_udp::Ping::decode(body)?;
    if response.timestamp != timestamp {
        return Err(io::Error::new(io::ErrorKind::InvalidData, "reply is to another ping").into());
    }

    Ok(ServerStats {
        round_trip_time,
        server_version_v2: response.server_version_v2,
        user_count: response.user_count,
        max_user_count: response.max_user_count,
        max_bandwidth_per_user: response.max_bandwidth_per_user,
    })
}

/// How long an address gets before we try the next one alongside it, as
/// recommended by RFC 8305.
const CONNECT_HEAD_START: Duration = Duration::from_millis(250);

pub async fn connect(options: ConnectionOptions) -> Result<Connection, MumbleConnectionError> {
    match options.timeout {
        Some(limit) => tokio::time::timeout(limit, connect_untimed(options))
            .await
            .unwrap_or(Err(MumbleConnectionError::TimedOut)),
        None => connect_untimed(options).await,
    }
}

async fn connect_untimed(options: ConnectionOptions) -> Result<Connection, MumbleConnectionError> {
    // Connection process:
    //
    // https://github.com/mumble-voip/mumble/blob/master/docs/dev/network-protocol/establishing_connection.md
    let server = &options.server;
    let port = options.port.unwrap_or(64738);
    log::info!("Connecting to server {} on port {}", server, port);

    let server_name = rustls::pki_types::ServerName::try_from(server.clone())?;
    let addrs = tokio::net::lookup_host((server.as_str(), port)).await?;
    let tcp = connect_to_any(addrs, tokio::net::TcpStream::connect).await?;
    // Low latency matters more than fewer packets: voice may be tunnelled here.
    tcp.set_nodelay(true)?;
    // Voice goes over UDP to the same address the TCP connection reached.
    let udp_server = tcp.peer_addr()?;

    // TODO: we accept any cert because many servers self-sign. We should figure
    // out how to handle this better.
    let tls = accept_any_cert::make_connector()?
        .connect(server_name, tcp)
        .await?;

    connect_over(tls, options, Some(udp_server)).await
}

/// Connects to whichever address answers first. Each gets a head start on the
/// next, so an address that never answers (often IPv6 on a network that drops
/// it) can't use up the whole [`ConnectionOptions::timeout`].
async fn connect_to_any<T, F: Future<Output = io::Result<T>>>(
    addrs: impl IntoIterator<Item = SocketAddr>,
    connect: impl Fn(SocketAddr) -> F,
) -> io::Result<T> {
    let mut error = io::Error::new(io::ErrorKind::AddrNotAvailable, "No address found");
    // Dropping this on return abandons the attempts that lost.
    let mut attempts = FuturesUnordered::new();
    for addr in addrs {
        attempts.push(connect(addr));
        // Wait for either an existing attempt to finish or our
        // `CONNECT_HEAD_START` timeout.
        match tokio::time::timeout(CONNECT_HEAD_START, attempts.next()).await {
            Ok(Some(Ok(connected))) => return Ok(connected),
            // Error connecting; push the next address.
            Ok(Some(Err(e))) => error = e,
            // Timeout; push the next address.
            Err(_) => {}
            // No attempts left to wait for (can't happen: we just pushed one); push next address
            Ok(None) => {}
        }
    }
    // After enqueuing all addresses, wait again, without a timeout now, for the
    // first successful connection.
    while let Some(result) = attempts.next().await {
        match result {
            Ok(connected) => return Ok(connected),
            Err(e) => error = e,
        }
    }
    Err(error)
}

/// Runs the Mumble handshake and starts the connection over an already-open
/// stream: TLS in production, an in-memory pipe in tests. Without a
/// `udp_server`, voice only goes through the TCP tunnel.
async fn connect_over(
    stream: impl AsyncRead + AsyncWrite + Send + 'static,
    options: ConnectionOptions,
    udp_server: Option<SocketAddr>,
) -> Result<Connection, MumbleConnectionError> {
    const DEBUG_CHANNEL_CAPACITY: usize = 512;
    let (debug_tx, debug_rx) = broadcast::channel::<ServerToClientMessage>(DEBUG_CHANNEL_CAPACITY);

    let (stream_read, stream_write) = tokio::io::split(stream);
    let mut reader =
        FramedRead::new(stream_read, crate::codec::MumbleCodec::default()).inspect(move |msg| {
            if let Ok(msg) = msg {
                if let ServerToClientMessage::UdpTunnel(ServerToClientUdpMessage::Audio(_)) = msg {
                    // Audio messages are noisy.
                    // log::trace!("Received audio message: {:?}", msg);
                } else if let ServerToClientMessage::Ping(_) = msg {
                    // Pings are verbose.
                    log::trace!("Received server message: {:?}", msg);
                } else if let ServerToClientMessage::CryptSetup(_) = msg {
                    // Do not log crypto keys!
                } else {
                    log::debug!("Received server message: {:?}", msg);
                }
                if debug_tx.receiver_count() > 0 {
                    let _ = debug_tx.send(msg.clone());
                }
            }
        });
    let mut writer = FramedWrite::new(stream_write, crate::codec::MumbleCodec::default());

    // Send a version message!
    let (major, minor, patch) = (1u32, 5u32, 0u32);
    let our_version: u32 = (major << 16) | (minor << 8) | patch;
    let our_version_v2: u64 =
        (u64::from(major) << 48) | (u64::from(minor) << 32) | (u64::from(patch) << 16);

    let version = crate::raw::Version {
        // not necessary, but nice
        os: Some(std::env::consts::OS.into()),
        release: Some(
            options
                .client_release
                .clone()
                .unwrap_or_else(|| concat!("mumbo-sdk ", env!("CARGO_PKG_VERSION")).into()),
        ),
        os_version: None,

        // required
        version_v1: Some(our_version),
        version_v2: Some(our_version_v2),
    };
    writer
        .send(crate::ClientToServerMessage::Version(version))
        .await?;
    log::info!("Version message sent to server");

    // Wait for the server's version message.
    //
    // ```
    // [2026-10-15][01:44:44][INFO][mumbo_lib] Received version message: Version
    // { version_v1: Some(67071), version_v2: Some(281496510595072), release:
    // Some("1.5.901"), os: Some("Linux"), os_version: Some("Ubuntu 24.04.4 LTS
    // [arm64]") }
    // ```
    let Some(crate::ServerToClientMessage::Version(version)) = reader.try_next().await? else {
        return Err(MumbleConnectionError::UnexpectedServerClose);
    };
    log::info!("Received version message: {:?}", version);

    let authenticate = crate::raw::Authenticate {
        username: options.username,
        password: options.password,

        // We don't support authentication tokens for now
        tokens: vec![],

        // Outdated params
        celt_versions: vec![],
        opus: Some(true),
        client_type: Some(0),
    };
    writer
        .send(crate::ClientToServerMessage::Authenticate(authenticate))
        .await?;
    log::info!("Authenticate message sent to server");

    let state = Arc::new(Mutex::new(MumbleState::default()));

    // Unbounded: an event must never be dropped (a lost UserRemove leaves a
    // ghost user), and the driver must never wait on the app (that would stall
    // pings). Events are infrequent, so the queue stays small.
    let (events_tx, events_rx) = mpsc::unbounded_channel();

    // Assume 20ms packets, let's buffer ~10 seconds worth of audio.
    const AUDIO_CHANNEL_BUFFER_SIZE: usize = 512;
    // Checked at compile time.
    const _: () = assert!(AUDIO_CHANNEL_BUFFER_SIZE > (10 * 1000 / 20));
    let (audio_tx, audio_rx) = tokio::sync::mpsc::channel(AUDIO_CHANNEL_BUFFER_SIZE);

    let voice_over_udp = Arc::new(AtomicBool::new(false));
    let mut udp = UdpVoice::new(udp_server, voice_over_udp.clone());

    // Let's wait for the handshake to complete.
    while state.lock().unwrap().connection_status() == &ConnectionStatus::Connecting {
        let Some(message) = reader.try_next().await? else {
            return Err(MumbleConnectionError::UnexpectedServerClose);
        };
        // The server sends its UDP keys during the handshake.
        if let ServerToClientMessage::CryptSetup(setup) = &message {
            if let Some(reply) = udp.on_crypt_setup(setup, Instant::now()).await {
                writer
                    .send(crate::ClientToServerMessage::CryptSetup(reply))
                    .await?;
            }
            continue;
        }
        apply_and_publish(&state, &events_tx, message)?;
    }

    let (server_tx, server_rx) = mpsc::unbounded_channel::<crate::ClientToServerMessage>();

    let cancellation_token = CancellationToken::new();
    let run_state = state.clone();
    let run_cancel = cancellation_token.clone();
    tokio::spawn(async move {
        let result = run(
            reader,
            writer,
            run_state,
            audio_tx,
            events_tx.clone(),
            udp,
            server_rx,
            run_cancel,
        )
        .await;

        let reason = match result {
            Ok(()) => None,
            Err(e) => {
                log::error!("connection ended: {e}");
                Some(e.to_string())
            }
        };
        // send() only fails if nobody is listening; ignore that
        let _ = events_tx.send(crate::state::MumbleEvent::Disconnected { reason });
    });

    Ok(Connection {
        client: MumbleClient {
            state,
            cancel: cancellation_token,
            outgoing: server_tx,
            own_mute: Arc::new(AtomicBool::new(false)),
            self_deafened: Arc::new(AtomicBool::new(false)),
            voice_over_udp,
        },
        events: events_rx,
        debug: debug_rx,
        audio: audio_rx,
    })
}

/// Applies a message to the state and publishes any resulting event.
fn apply_and_publish(
    state: &Mutex<MumbleState>,
    events: &mpsc::UnboundedSender<crate::state::MumbleEvent>,
    message: ServerToClientMessage,
) -> Result<(), MumbleConnectionError> {
    let event = state.lock().unwrap().apply(message)?;
    if let Some(event) = event {
        // Only fails if the app dropped its receiver, i.e. nobody is listening.
        let _ = events.send(event);
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
async fn run(
    mut reader: impl Stream<Item = Result<ServerToClientMessage, io::Error>> + Unpin + Send + 'static,
    mut writer: impl Sink<crate::ClientToServerMessage, Error = io::Error> + Unpin + Send + 'static,
    state: Arc<Mutex<MumbleState>>,
    audio_tx: tokio::sync::mpsc::Sender<crate::raw_udp::Audio>,
    events_tx: mpsc::UnboundedSender<crate::state::MumbleEvent>,
    mut udp: UdpVoice,
    mut server_rx: mpsc::UnboundedReceiver<crate::ClientToServerMessage>,
    cancellation_token: CancellationToken,
) -> Result<(), MumbleConnectionError> {
    // Mumble requires pings every 30s by default; be eager.
    let mut ping_interval = tokio::time::interval(Duration::from_secs(15));
    // UdpVoice decides when to actually ping; this only needs to tick faster
    // than its probe interval.
    let mut udp_tick = tokio::time::interval(Duration::from_millis(250));
    udp_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut udp_buf = vec![0u8; crate::udp::MAX_DATAGRAM];
    let epoch = Instant::now();

    // Handles a message from the server, whether it came over TCP or UDP.
    let deliver = |message: ServerToClientMessage| {
        // Voice goes to the audio task to be played; the state only
        // tracks who is speaking.
        if let ServerToClientMessage::UdpTunnel(ServerToClientUdpMessage::Audio(m)) = &message
            && let Err(e) = audio_tx.try_send(m.clone())
        {
            log::error!("Dropping voice packet: {e}");
        }
        // One bad update (e.g. a UserState for an unknown channel) must not
        // end the call; the handshake above is where errors are fatal.
        if let Err(e) = apply_and_publish(&state, &events_tx, message) {
            log::warn!("Ignoring server message that could not be applied: {e}");
            // send() only fails if nobody is listening; ignore that
            let _ = events_tx.send(MumbleEvent::MessageError {
                reason: e.to_string(),
            });
        }
    };

    log::info!("Starting client run loop");
    loop {
        tokio::select! {
            // Poll in order: cancellation, then reads, then writes.
            // A cancelled client should not read or write messages.
            // A failed write should not drop unread server messages.
            biased;
            _ = cancellation_token.cancelled() => {
                log::info!("Cancellation requested, shutting down client loop");
                break;
            }
            message = reader.try_next() => {
                let Some(message) = message? else { break }; // None -> server closed

                // The server re-keys or resyncs UDP at any time.
                if let ServerToClientMessage::CryptSetup(setup) = &message {
                    if let Some(reply) = udp.on_crypt_setup(setup, Instant::now()).await {
                        writer.send(crate::ClientToServerMessage::CryptSetup(reply)).await?;
                    }
                    continue;
                }
                deliver(message);
            }
            received = udp.recv(&mut udp_buf) => {
                match received {
                    Ok(len) => match udp.on_datagram(&udp_buf[..len], Instant::now()) {
                        Command::Audio(audio) => deliver(ServerToClientMessage::UdpTunnel(ServerToClientUdpMessage::Audio(audio))),
                        Command::RequestResync(setup) => writer.send(crate::ClientToServerMessage::CryptSetup(setup)).await?,
                        Command::Nothing => {}
                    },
                    // E.g. ECONNREFUSED after an ICMP port-unreachable: pings
                    // go unanswered and voice falls back to the tunnel.
                    Err(e) => log::debug!("UDP receive failed: {e}"),
                }
            }
            _ = udp_tick.tick() => {
                // Voice fell back to the tunnel: have the server follow.
                if let Some(ping) = udp.tick(Instant::now()).await {
                    writer.send(crate::ClientToServerMessage::UdpTunnel(crate::ClientToServerUdpMessage::Ping(ping))).await?;
                }
            }
            message = server_rx.recv() => {
                if let Some(message) = message {
                    if let crate::ClientToServerMessage::UdpTunnel(crate::ClientToServerUdpMessage::Audio(_)) = message {
                        // Audio messages are noisy.
                        // log::trace!("Sending audio message: {:?}", msg);
                    } else if let crate::ClientToServerMessage::CryptSetup(_) = message {
                        // Do not log crypto keys!
                    } else {
                        log::trace!("Sending message to server: {:?}", message);
                    }
                    // The protocol's size limit applies to voice on either
                    // transport; like the official client, don't send it.
                    if let crate::ClientToServerMessage::UdpTunnel(crate::ClientToServerUdpMessage::Audio(audio)) = &message
                        && !crate::udp::fits_datagram(audio)
                    {
                        log::warn!("Dropping a voice packet too large to send ({} bytes of Opus)", audio.opus_data.len());
                        continue;
                    }
                    // Voice goes over UDP when that works, else through the tunnel.
                    let sent_over_udp = match &message {
                        crate::ClientToServerMessage::UdpTunnel(crate::ClientToServerUdpMessage::Audio(audio)) => {
                            udp.send_audio(audio).await
                        }
                        _ => false,
                    };
                    if !sent_over_udp {
                        writer.send(message.clone()).await?;
                    }

                    // Handle any bookkeeping needed for specific messages.
                    match &message {
                        crate::ClientToServerMessage::UdpTunnel(crate::ClientToServerUdpMessage::Audio(m)) => {
                            // The server doesn't echo our voice, so track our own speaking.
                            let mut state = state.lock().unwrap();
                            let me = state.current_user_session;
                            if let Some(event) = me.and_then(|me| state.set_speaking(me, !m.is_terminator)) {
                                // send() only fails if nobody is listening; ignore that
                                let _ = events_tx.send(event);
                            }
                        }
                        crate::ClientToServerMessage::TextMessage(m) => {
                            // Add the message to the local chat history.
                            let mut state = state.lock().unwrap();
                            let user_id = state.current_user_session;
                            state.chat_messages.push(crate::state::TextMessage::ChatTextMessage(crate::state::ChatTextMessage {
                                timestamp: chrono::Utc::now(),
                                actor: user_id,
                                session: m.session.clone(),
                                content: m.message.clone(),
                            }));
                            // send() only fails if nobody is listening; ignore that
                            let _ = events_tx.send(crate::state::MumbleEvent::ChatMessage);
                        }
                        _ => {
                            // No-op
                        }
                    }
                } else {
                    log::info!("Server channel closed, disconnecting");
                    break; // Channel closed, disconnect
                }
            }
            _ = ping_interval.tick() => {
                log::trace!("Sending ping to server");
                // The server shows these UDP counters in its connection stats.
                let stats = udp.stats();
                let ping = crate::raw::Ping {
                    timestamp: Some(u64::try_from(epoch.elapsed().as_millis()).unwrap_or(u64::MAX)),
                    good: Some(stats.good),
                    late: Some(stats.late),
                    lost: Some(stats.lost),
                    resync: Some(stats.resync),
                    udp_ping_avg: udp.rtt().map(|rtt| rtt.as_secs_f32() * 1000.0),
                    ..Default::default()
                };
                writer.send(crate::ClientToServerMessage::Ping(ping)).await?;
            }
        }
    }
    log::info!("Disconnected from server");
    Ok(())
}

/// `message` quoted for logs, with its middle elided if it's long: with an
/// image it's ~128 KB of base64. Keeps both ends, e.g. `<img src="data:[...] />`.
fn log_preview(message: &str) -> String {
    const HEAD_CHARS: usize = 80;
    const TAIL_CHARS: usize = 20;
    let length = message.chars().count();
    if length <= HEAD_CHARS + TAIL_CHARS {
        return format!("\"{message}\"");
    }
    let head: String = message.chars().take(HEAD_CHARS).collect();
    let tail: String = message.chars().skip(length - TAIL_CHARS).collect();
    format!("\"{head}[...]{tail}\"")
}

impl MumbleClient {
    pub fn disconnect(&self) {
        self.cancel.cancel();
    }

    pub fn state(&self) -> Arc<Mutex<MumbleState>> {
        self.state.clone()
    }

    /// Whether the voice we send currently goes over UDP. It starts on the TCP
    /// tunnel and moves to UDP once the server answers a UDP ping.
    ///
    /// This says nothing certain about the voice we receive: the server picks
    /// that transport itself, and only switches to UDP once it receives a UDP
    /// packet from us. Until then, incoming voice arrives through the TCP
    /// tunnel even while this returns `true`. The official client behaves the
    /// same way.
    pub fn is_voice_over_udp(&self) -> bool {
        self.voice_over_udp.load(Ordering::Relaxed)
    }

    /// Sends one Opus packet. Set `is_terminator` on the last packet of a
    /// burst so listeners know the speaker stopped rather than lost packets.
    pub fn send_audio(
        &self,
        audio: &[u8],
        frame_counter: u64,
        is_terminator: bool,
    ) -> Result<(), MumbleConnectionError> {
        let muted = self.is_self_muted();
        if muted && !is_terminator {
            return Ok(());
        }
        // Muting mid-burst must still end the burst, or listeners (and our own
        // state) would keep us marked as speaking; send it without any voice.
        let audio = if muted { &[] } else { audio };
        let packet = crate::ClientToServerMessage::UdpTunnel(
            crate::ClientToServerUdpMessage::Audio(crate::raw_udp::Audio {
                opus_data: audio.to_vec(),

                // Normal speech
                header: Some(crate::raw_udp::audio::Header::Target(0)),

                // Server loop-back
                // header: Some(crate::raw_udp::audio::Header::Target(31)),
                frame_number: frame_counter,
                is_terminator,

                ..Default::default()
            }),
        );
        self.send(packet)
    }

    /// Sends a text message to the specified channel.
    ///
    /// Defaults to the current user's channel.
    ///
    /// `message` must be well-formed XML (e.g. `<br />`, `<img ... />`, no
    /// `&nbsp;`). Murmur re-parses messages longer than the server's
    /// `message_length` as XML to measure them without their images, and
    /// rejects them with `PermissionDenied { type: TextTooLong }` if that
    /// parse fails. See `contrib/text-message-tester`.
    pub fn send_channel_message(
        &self,
        message: String,
        channel_id: Option<u32>,
    ) -> Result<(), MumbleConnectionError> {
        let channel_id = if let Some(channel_id) = channel_id {
            channel_id
        } else {
            self.state
                .lock()
                .unwrap()
                .current_user()
                .ok_or(MumbleConnectionError::Disconnected)?
                .channel_id
        };

        log::info!(
            "Sending text message to channel {:?} ({} characters): {}",
            channel_id,
            message.len(),
            log_preview(&message)
        );
        self.send(crate::ClientToServerMessage::TextMessage(
            crate::raw::TextMessage {
                message: message.clone(),
                channel_id: vec![channel_id],
                ..Default::default()
            },
        ))?;
        Ok(())
    }

    /// Send a DM to one or more users specified by their session IDs.
    ///
    /// `message` must be well-formed XML; see [`Self::send_channel_message`].
    pub fn send_user_message(
        &self,
        message: String,
        session: Vec<u32>,
    ) -> Result<(), MumbleConnectionError> {
        log::info!(
            "Sending text message to users {:?} ({} characters): {}",
            session,
            message.len(),
            log_preview(&message)
        );
        self.send(crate::ClientToServerMessage::TextMessage(
            crate::raw::TextMessage {
                message: message.clone(),
                session,
                ..Default::default()
            },
        ))?;
        Ok(())
    }

    /// Mutes or unmutes the microphone: stops sending audio and tells the
    /// server (and so other users) that we are self-muted.
    /// Note: the mute/unmute message is sent over TCP, whereas voice may be
    /// sent over UDP, so the server may process some voice packets with an
    /// outdated mute/unmute state. Not likely to be an issue in practice.
    ///
    /// Unmuting also undeafens, as Murmur does.
    pub fn set_self_mute(&self, muted: bool) -> Result<(), MumbleConnectionError> {
        self.own_mute.store(muted, Ordering::Relaxed);
        if !muted {
            self.self_deafened.store(false, Ordering::Relaxed);
        }
        self.send(crate::ClientToServerMessage::UserState(Box::new(
            crate::raw::UserState {
                self_mute: Some(muted),
                ..Default::default()
            },
        )))
    }

    /// Deafen or undeafen us.
    ///
    /// Deafened, the server sends us no voice. Deafened also implicitly sets
    /// muted, so we send no mic audio either; undeafening returns to previous
    /// mute state.
    pub fn set_self_deaf(&self, deafened: bool) -> Result<(), MumbleConnectionError> {
        self.self_deafened.store(deafened, Ordering::Relaxed);
        // If deafening, we mute, too.
        // If undeafening, we return to previous mute state.
        let desired_mute = deafened || self.own_mute.load(Ordering::Relaxed);
        self.send(crate::ClientToServerMessage::UserState(Box::new(
            crate::raw::UserState {
                self_deaf: Some(deafened),
                self_mute: Some(desired_mute),
                ..Default::default()
            },
        )))
    }

    /// Whether we asked to be deafened. Takes effect immediately, before the
    /// server confirms, so the audio engine can stop playback at once.
    pub fn is_self_deafened(&self) -> bool {
        self.self_deafened.load(Ordering::Relaxed)
    }

    /// Whether we asked to be muted (directly, or by deafening).
    pub fn is_self_muted(&self) -> bool {
        self.own_mute.load(Ordering::Relaxed) || self.is_self_deafened()
    }

    pub fn set_channel(&self, channel_id: u32) -> Result<(), MumbleConnectionError> {
        self.send(crate::ClientToServerMessage::UserState(Box::new(
            crate::raw::UserState {
                channel_id: Some(channel_id),
                ..Default::default()
            },
        )))
    }

    /// Compares the mute we last requested against the one the server last
    /// reported for us. Until the server's `UserState` arrives, the two differ.
    pub fn self_mute_status(&self) -> SelfMuteStatus {
        let requested = self.is_self_muted();
        let confirmed = self
            .state
            .lock()
            .unwrap()
            .current_user()
            .is_some_and(|user| user.self_mute);
        match (requested, confirmed) {
            (false, false) => SelfMuteStatus::Unmuted,
            (true, false) => SelfMuteStatus::Muting,
            (true, true) => SelfMuteStatus::Muted,
            (false, true) => SelfMuteStatus::Unmuting,
        }
    }

    /// Compares the deafen we last requested against the one the server last
    /// reported for us, like [`self_mute_status`](Self::self_mute_status).
    pub fn self_deaf_status(&self) -> SelfDeafStatus {
        let requested = self.is_self_deafened();
        let confirmed = self
            .state
            .lock()
            .unwrap()
            .current_user()
            .is_some_and(|user| user.self_deaf);
        match (requested, confirmed) {
            (false, false) => SelfDeafStatus::Undeafened,
            (true, false) => SelfDeafStatus::Deafening,
            (true, true) => SelfDeafStatus::Deafened,
            (false, true) => SelfDeafStatus::Undeafening,
        }
    }

    /// Asks the server to kick `session`. Only works with the server's kick
    /// permission, e.g. as an admin; otherwise the server denies it.
    pub fn kick(&self, session: u32, reason: Option<String>) -> Result<(), MumbleConnectionError> {
        self.send(crate::ClientToServerMessage::UserRemove(
            crate::raw::UserRemove {
                session,
                reason,
                ..Default::default()
            },
        ))
    }

    fn send(&self, message: crate::ClientToServerMessage) -> Result<(), MumbleConnectionError> {
        self.outgoing
            .send(message)
            .map_err(|_| MumbleConnectionError::Disconnected)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::codec::{MumbleFrame, MumbleFrameCodec};
    use crate::udp::testing::ServerCrypt;
    use crate::{TcpMessageId, UdpMessageId, raw, raw_udp};
    use prost::Message;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
    use std::time::Duration;
    use tokio::net::UdpSocket;

    #[test]
    fn log_preview_quotes_short_messages_whole() {
        assert_eq!(log_preview("hi"), r#""hi""#);
    }

    /// Keeps both ends, so an image still shows its `<img src="data:...` and
    /// its closing ` />`.
    #[test]
    fn log_preview_elides_the_middle_of_long_messages() {
        let message = format!(r#"<img src="data:image/png;base64,{}" />"#, "A".repeat(200));
        let preview = log_preview(&message);
        assert_eq!(
            preview,
            format!(
                r#""{}[...]{}""#,
                &message[..80],
                &message[message.len() - 20..]
            )
        );
    }

    #[test]
    fn log_preview_counts_characters_not_bytes() {
        let message = "é".repeat(150);
        assert_eq!(
            log_preview(&message),
            format!(r#""{}[...]{}""#, "é".repeat(80), "é".repeat(20))
        );
    }
    use tokio::io::DuplexStream;
    use tokio_util::codec::Framed;

    /// Generous bound so a broken test fails instead of hanging.
    const TIMEOUT: Duration = Duration::from_secs(5);

    /// The server end of an in-memory connection, speaking raw frames.
    struct FakeServer {
        frames: Framed<DuplexStream, MumbleFrameCodec>,
    }

    impl FakeServer {
        async fn send<M: TcpMessageId>(&mut self, message: M) {
            let frame = MumbleFrame {
                type_id: M::TYPE_ID,
                payload: message.encode_to_vec().into(),
            };
            self.frames.send(frame).await.unwrap();
        }

        async fn send_audio(&mut self, audio: raw_udp::Audio) {
            // Tunnelled voice: one UDP type byte, then the protobuf.
            let mut payload = vec![raw_udp::Audio::TYPE_ID];
            payload.extend(audio.encode_to_vec());
            self.frames
                .send(MumbleFrame {
                    type_id: raw::UdpTunnel::TYPE_ID,
                    payload: payload.into(),
                })
                .await
                .unwrap();
        }

        /// The next frame the client sent, or `None` once it hung up.
        async fn receive(&mut self) -> Option<MumbleFrame> {
            tokio::time::timeout(TIMEOUT, self.frames.next())
                .await
                .unwrap()
                .map(Result::unwrap)
        }

        async fn receive_message<M: TcpMessageId>(&mut self) -> M {
            loop {
                let frame = self.receive().await.expect("client hung up");
                // Keepalives arrive whenever; they're never what a test is waiting for.
                if frame.type_id == raw::Ping::TYPE_ID && M::TYPE_ID != raw::Ping::TYPE_ID {
                    continue;
                }
                assert_eq!(frame.type_id, M::TYPE_ID, "unexpected message type");
                return M::decode(frame.payload).unwrap();
            }
        }

        /// The next voice packet the client sent, skipping pings.
        async fn receive_audio(&mut self) -> raw_udp::Audio {
            loop {
                let frame = self.receive().await.expect("client hung up");
                if frame.type_id == raw::Ping::TYPE_ID {
                    continue;
                }
                assert_eq!(
                    frame.type_id,
                    raw::UdpTunnel::TYPE_ID,
                    "unexpected message type"
                );
                assert_eq!(
                    frame.payload[0],
                    raw_udp::Audio::TYPE_ID,
                    "not a voice packet"
                );
                return raw_udp::Audio::decode(&frame.payload[1..]).unwrap();
            }
        }

        /// Reads the client's opening Version and Authenticate, and answers with Version.
        async fn greet(&mut self) -> raw::Authenticate {
            self.receive_message::<raw::Version>().await;
            self.send(raw::Version {
                version_v2: Some(1 << 48 | 5 << 32),
                ..Default::default()
            })
            .await;
            self.receive_message::<raw::Authenticate>().await
        }

        /// Completes the handshake with one other user already on the server.
        async fn accept(&mut self) {
            self.greet().await;
            self.sync().await;
        }

        /// Ends the handshake, with one other user already on the server.
        async fn sync(&mut self) {
            self.send(user(1, "Alice")).await;
            self.send(user(2, "me")).await;
            self.send(raw::ServerSync {
                session: Some(2),
                ..Default::default()
            })
            .await;
        }
    }

    fn user(session: u32, name: &str) -> raw::UserState {
        raw::UserState {
            session: Some(session),
            name: Some(name.to_string()),
            ..Default::default()
        }
    }

    fn options() -> ConnectionOptions {
        ConnectionOptions {
            server: "test.invalid".to_string(),
            port: None,
            password: Some("hunter2".to_string()),
            username: Some("me".to_string()),
            ..Default::default()
        }
    }

    /// Starts a client handshake against a fake server.
    fn start() -> (
        tokio::task::JoinHandle<Result<Connection, MumbleConnectionError>>,
        FakeServer,
    ) {
        start_with_udp(None)
    }

    /// Like [`start`], for a server that may also be reachable over UDP.
    fn start_with_udp(
        udp_server: Option<SocketAddr>,
    ) -> (
        tokio::task::JoinHandle<Result<Connection, MumbleConnectionError>>,
        FakeServer,
    ) {
        let (client_end, server_end) = tokio::io::duplex(64 * 1024);
        let connecting = tokio::spawn(connect_over(client_end, options(), udp_server));
        (
            connecting,
            FakeServer {
                frames: Framed::new(server_end, MumbleFrameCodec),
            },
        )
    }

    async fn connected() -> (Connection, FakeServer) {
        let (connecting, mut server) = start();
        server.accept().await;
        let connection = tokio::time::timeout(TIMEOUT, connecting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        (connection, server)
    }

    /// Names of the users the client thinks are speaking.
    fn speaking(client: &MumbleClient) -> Vec<String> {
        client
            .state()
            .lock()
            .unwrap()
            .users()
            .iter()
            .filter(|u| u.is_speaking)
            .map(|u| u.name.clone())
            .collect()
    }

    /// Discards the events reported so far, e.g. from the handshake.
    fn drain_events(connection: &mut Connection) {
        while connection.events.try_recv().is_ok() {}
    }

    fn user_names(client: &MumbleClient) -> Vec<String> {
        client
            .state()
            .lock()
            .unwrap()
            .users()
            .iter()
            .map(|u| u.name.clone())
            .collect()
    }

    #[tokio::test]
    async fn handshake_sends_version_then_credentials() {
        let (_connecting, mut server) = start();

        let version = server.receive_message::<raw::Version>().await;
        server.send(raw::Version::default()).await;
        let authenticate = server.receive_message::<raw::Authenticate>().await;

        assert_eq!(
            version.version_v2,
            Some(1 << 48 | 5 << 32),
            "should claim 1.5.0"
        );
        assert_eq!(authenticate.username.as_deref(), Some("me"));
        assert_eq!(authenticate.password.as_deref(), Some("hunter2"));
        assert_eq!(
            authenticate.opus,
            Some(true),
            "must advertise Opus or the server may fall back to CELT"
        );
    }

    #[tokio::test]
    async fn connect_keeps_every_user_sent_before_server_sync() {
        let (connection, _server) = connected().await;

        assert_eq!(user_names(&connection.client), ["Alice", "me"]);
    }

    #[tokio::test]
    async fn connect_waits_for_server_sync() {
        let (mut connecting, mut server) = start();
        server.greet().await;
        server.send(user(1, "Alice")).await;

        // Everything but ServerSync has arrived: still connecting.
        let still_waiting = tokio::time::timeout(Duration::from_millis(50), &mut connecting).await;
        assert!(still_waiting.is_err(), "connect returned before ServerSync");

        server
            .send(raw::ServerSync {
                session: Some(2),
                ..Default::default()
            })
            .await;
        tokio::time::timeout(TIMEOUT, connecting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }

    /// How long `connect` tries a server that never answers, up to an hour.
    async fn time_until_giving_up(options: ConnectionOptions) -> Option<Duration> {
        // Accepts connections, but never says anything.
        let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let started = tokio::time::Instant::now();
        let connecting = connect(ConnectionOptions {
            server: "127.0.0.1".to_string(),
            port: Some(silent.local_addr().unwrap().port()),
            ..options
        });

        let error = tokio::time::timeout(Duration::from_secs(60 * 60), connecting)
            .await
            .ok()?
            .err()
            .expect("connect should fail");
        assert!(matches!(error, MumbleConnectionError::TimedOut), "{error}");
        // Timers are only accurate to a millisecond.
        Some(Duration::from_secs(started.elapsed().as_secs()))
    }

    // Paused, the clock skips ahead whenever everything is waiting.
    #[tokio::test(start_paused = true)]
    async fn connect_times_out_after_10_seconds_by_default() {
        let waited = time_until_giving_up(ConnectionOptions::default()).await;
        assert_eq!(waited, Some(Duration::from_secs(10)));
    }

    const FIRST: SocketAddr = SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 1);
    const SECOND: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 2);

    #[tokio::test(start_paused = true)]
    async fn an_address_that_never_answers_does_not_block_the_next() {
        let start = tokio::time::Instant::now();
        let connecting = connect_to_any([FIRST, SECOND], async |addr| {
            if addr == FIRST {
                std::future::pending::<()>().await;
            }
            Ok(addr)
        });
        let connected = tokio::time::timeout(TIMEOUT, connecting)
            .await
            .expect("should try the second address")
            .unwrap();
        assert_eq!(connected, SECOND);
        assert_eq!(start.elapsed(), CONNECT_HEAD_START);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_address_can_still_win_after_its_head_start() {
        let connecting = connect_to_any([FIRST, SECOND], async |addr| {
            if addr == SECOND {
                std::future::pending::<()>().await;
            }
            tokio::time::sleep(CONNECT_HEAD_START * 2).await;
            Ok(addr)
        });
        let connected = tokio::time::timeout(TIMEOUT, connecting).await.unwrap();
        assert_eq!(connected.unwrap(), FIRST);
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_address_moves_on_without_waiting() {
        let start = tokio::time::Instant::now();
        let connected = connect_to_any([FIRST, SECOND], async |addr| {
            if addr == FIRST {
                return Err(io::ErrorKind::ConnectionRefused.into());
            }
            Ok(addr)
        });
        assert_eq!(connected.await.unwrap(), SECOND);
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn fails_with_the_connection_error_when_no_address_works() {
        let connecting = connect_to_any([FIRST, SECOND], async |_| {
            // Still pending when the last head start ends.
            tokio::time::sleep(CONNECT_HEAD_START * 3).await;
            Err::<(), _>(io::ErrorKind::ConnectionRefused.into())
        });
        let error = connecting.await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    }

    #[tokio::test(start_paused = true)]
    async fn connect_timeout_can_be_changed_or_turned_off() {
        for timeout in [Some(Duration::from_secs(3)), None] {
            let options = ConnectionOptions {
                timeout,
                ..Default::default()
            };
            assert_eq!(time_until_giving_up(options).await, timeout);
        }
    }

    #[tokio::test]
    async fn connect_fails_when_the_server_rejects() {
        let (connecting, mut server) = start();
        server.greet().await;
        server
            .send(raw::Reject {
                r#type: Some(raw::reject::RejectType::WrongServerPw as i32),
                reason: Some("Invalid server password".to_string()),
            })
            .await;

        let error = tokio::time::timeout(TIMEOUT, connecting)
            .await
            .unwrap()
            .unwrap()
            .err()
            .expect("connect should fail");

        assert!(
            error.to_string().contains("Invalid server password"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn connect_fails_when_the_server_hangs_up_mid_handshake() {
        let (connecting, mut server) = start();
        server.greet().await;
        drop(server);

        let error = tokio::time::timeout(TIMEOUT, connecting)
            .await
            .unwrap()
            .unwrap()
            .err()
            .expect("connect should fail");

        assert!(
            matches!(error, MumbleConnectionError::UnexpectedServerClose),
            "{error}"
        );
    }

    #[tokio::test]
    async fn audio_goes_to_the_audio_channel_not_the_state() {
        let (mut connection, mut server) = connected().await;

        server
            .send_audio(raw_udp::Audio {
                sender_session: 1,
                opus_data: vec![1, 2, 3],
                ..Default::default()
            })
            .await;
        let audio = tokio::time::timeout(TIMEOUT, connection.audio.recv())
            .await
            .unwrap()
            .unwrap();

        assert_eq!((audio.sender_session, audio.opus_data), (1, vec![1, 2, 3]));
        assert_eq!(user_names(&connection.client), ["Alice", "me"]);
    }

    #[tokio::test]
    async fn voice_too_large_for_the_protocol_is_not_sent() {
        let (connection, mut server) = connected().await;

        let too_large = vec![0; crate::udp::MAX_DATAGRAM];
        connection.client.send_audio(&too_large, 7, false).unwrap();
        connection.client.send_audio(&[2], 8, false).unwrap();

        assert_eq!(server.receive_audio().await.frame_number, 8);
    }

    #[tokio::test]
    async fn only_the_last_packet_of_a_burst_is_a_terminator() {
        let (connection, mut server) = connected().await;

        connection.client.send_audio(&[1], 7, false).unwrap();
        connection.client.send_audio(&[2], 8, true).unwrap();
        let first = server.receive_audio().await;
        let last = server.receive_audio().await;

        assert_eq!(
            (first.opus_data, first.frame_number, first.is_terminator),
            (vec![1], 7, false)
        );
        assert_eq!(
            (last.opus_data, last.frame_number, last.is_terminator),
            (vec![2], 8, true)
        );
    }

    #[tokio::test]
    async fn debug_stream_includes_the_handshake() {
        let (mut connection, _server) = connected().await;

        let mut received = Vec::new();
        while let Ok(message) = connection.debug.try_recv() {
            received.push(message);
        }

        assert!(
            matches!(received[0], ServerToClientMessage::Version(_)),
            "{received:?}"
        );
        assert!(
            matches!(received.last(), Some(ServerToClientMessage::ServerSync(_))),
            "{received:?}"
        );
        assert_eq!(
            received.len(),
            4,
            "Version, two UserStates, ServerSync: {received:?}"
        );
    }

    #[tokio::test]
    async fn events_report_the_handshake_and_later_changes() {
        let (mut connection, mut server) = connected().await;

        // Both users from the handshake were reported before connect returned…
        let mut handshake = Vec::new();
        while let Ok(event) = connection.events.try_recv() {
            handshake.push(event);
        }
        assert!(
            matches!(
                handshake[..],
                [
                    crate::state::MumbleEvent::UsersChanged,
                    crate::state::MumbleEvent::UsersChanged
                ]
            ),
            "{handshake:?}"
        );

        // …and changes keep being reported afterwards.
        server
            .send(raw::TextMessage {
                message: "hi".to_string(),
                ..Default::default()
            })
            .await;
        let event = tokio::time::timeout(TIMEOUT, connection.events.recv())
            .await
            .unwrap();
        assert!(
            matches!(event, Some(crate::state::MumbleEvent::ChatMessage)),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn state_keeps_updating_after_connect() {
        let (connection, mut server) = connected().await;

        server.send(user(3, "Bob")).await;

        wait_until(|| user_names(&connection.client).contains(&"Bob".to_string())).await;
    }

    #[tokio::test]
    async fn bad_or_unknown_messages_do_not_end_the_connection() {
        let (connection, mut server) = connected().await;

        // A message type this crate does not decode...
        server
            .send(raw::UserStats {
                session: Some(1),
                ..Default::default()
            })
            .await;
        // ...a payload that is not valid protobuf...
        server
            .frames
            .send(MumbleFrame {
                type_id: raw::UserState::TYPE_ID,
                payload: vec![0xff, 0xff, 0xff].into(),
            })
            .await
            .unwrap();
        // ...and a valid message the state cannot apply.
        server
            .send(raw::UserState {
                session: Some(1),
                channel_id: Some(999),
                ..Default::default()
            })
            .await;

        server.send(user(3, "Bob")).await;
        wait_until(|| user_names(&connection.client).contains(&"Bob".to_string())).await;
    }

    #[tokio::test]
    async fn messages_the_state_cannot_apply_are_reported() {
        let (mut connection, mut server) = connected().await;
        drain_events(&mut connection);

        server
            .send(raw::UserState {
                session: Some(1),
                channel_id: Some(999),
                ..Default::default()
            })
            .await;
        server.send(user(3, "Bob")).await;

        let event = next_event(&mut connection).await;
        assert!(
            matches!(&event, Some(MumbleEvent::MessageError { reason }) if reason.contains("999")),
            "{event:?}"
        );
        // The connection carries on.
        let event = next_event(&mut connection).await;
        assert!(
            matches!(event, Some(MumbleEvent::UserJoined { .. })),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn unknown_or_undecodable_messages_are_not_reported_as_errors() {
        let (mut connection, mut server) = connected().await;
        drain_events(&mut connection);

        server
            .send(raw::UserStats {
                session: Some(1),
                ..Default::default()
            })
            .await;
        server
            .frames
            .send(MumbleFrame {
                type_id: raw::UserState::TYPE_ID,
                payload: vec![0xff, 0xff, 0xff].into(),
            })
            .await
            .unwrap();
        server.send(user(3, "Bob")).await;

        let event = next_event(&mut connection).await;
        assert!(
            matches!(event, Some(MumbleEvent::UserJoined { .. })),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn disconnect_closes_the_connection() {
        let (mut connection, mut server) = connected().await;

        connection.client.disconnect();

        // The server sees the socket close (after any pings already in flight)…
        while server.receive().await.is_some() {}
        // …and the audio channel closes, which is how the app's audio task stops.
        assert!(
            tokio::time::timeout(TIMEOUT, connection.audio.recv())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn disconnecting_is_reported_as_clean() {
        let (mut connection, _server) = connected().await;

        connection.client.disconnect();

        assert_eq!(disconnect_reason(&mut connection).await, None);
    }

    #[tokio::test]
    async fn server_hanging_up_closes_the_audio_channel() {
        let (mut connection, server) = connected().await;

        drop(server);

        assert!(
            tokio::time::timeout(TIMEOUT, connection.audio.recv())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn server_hanging_up_is_reported_as_clean() {
        let (mut connection, server) = connected().await;

        drop(server);

        assert_eq!(disconnect_reason(&mut connection).await, None);
    }

    #[tokio::test]
    async fn the_servers_last_messages_are_read_even_if_we_write_as_it_hangs_up() {
        let (mut connection, mut server) = connected().await;

        // Without `biased`, each message has an even chance of losing to the failed write.
        for _ in 0..32 {
            server.send(raw::Ping::default()).await;
        }
        drop(server);
        connection.client.set_self_mute(true).unwrap();

        assert_eq!(disconnect_reason(&mut connection).await, None);
    }

    #[tokio::test]
    async fn a_fatal_error_is_reported_with_its_reason() {
        let (mut connection, mut server) = connected().await;

        // A frame header claiming a payload over the codec's 16 MB limit.
        use tokio::io::AsyncWriteExt;
        server
            .frames
            .get_mut()
            .write_all(&[0, 0, 0xff, 0xff, 0xff, 0xff])
            .await
            .unwrap();

        let reason = disconnect_reason(&mut connection).await;
        assert!(
            reason.as_deref().is_some_and(|r| r.contains("too large")),
            "{reason:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pings_every_15_seconds_to_stay_connected() {
        let (_connection, mut server) = connected().await;

        // The first ping goes out as soon as the loop starts.
        assert_eq!(server.receive().await.unwrap().type_id, raw::Ping::TYPE_ID);

        tokio::time::advance(Duration::from_secs(15)).await;
        assert_eq!(server.receive().await.unwrap().type_id, raw::Ping::TYPE_ID);
    }

    #[tokio::test]
    async fn a_full_audio_channel_does_not_stall_the_connection() {
        let (connection, mut server) = connected().await;

        // Nobody reads `connection.audio`; overflow it, then send a state update.
        for _ in 0..600 {
            server
                .send_audio(raw_udp::Audio {
                    sender_session: 1,
                    ..Default::default()
                })
                .await;
        }
        server.send(user(3, "Bob")).await;

        wait_until(|| user_names(&connection.client).contains(&"Bob".to_string())).await;
    }

    #[tokio::test]
    async fn sending_voice_marks_me_as_speaking_until_the_terminator() {
        let (connection, mut server) = connected().await;

        connection.client.send_audio(&[1], 0, false).unwrap();
        server.receive_audio().await;
        wait_until(|| speaking(&connection.client) == ["me"]).await;

        connection.client.send_audio(&[2], 1, true).unwrap();
        server.receive_audio().await;
        wait_until(|| speaking(&connection.client).is_empty()).await;
    }

    #[tokio::test]
    async fn muting_mid_speech_still_ends_speaking() {
        let (connection, mut server) = connected().await;

        connection.client.send_audio(&[1], 0, false).unwrap();
        server.receive_audio().await;
        wait_until(|| speaking(&connection.client) == ["me"]).await;

        connection.client.set_self_mute(true).unwrap();
        connection.client.send_audio(&[2], 1, false).unwrap();
        connection.client.send_audio(&[3], 2, true).unwrap();

        wait_until(|| speaking(&connection.client).is_empty()).await;

        // Packets are ordered, so the first audio after the mute is the
        // terminator only if the ordinary packet was dropped.
        assert_eq!(
            server.receive_message::<raw::UserState>().await.self_mute,
            Some(true)
        );
        let terminator = server.receive_audio().await;
        assert_eq!(
            (
                terminator.opus_data,
                terminator.frame_number,
                terminator.is_terminator
            ),
            (vec![], 2, true)
        );
    }

    #[tokio::test]
    async fn deafening_also_mutes_and_stops_our_voice() {
        let (connection, mut server) = connected().await;

        connection.client.set_self_deaf(true).unwrap();
        let state = server.receive_message::<raw::UserState>().await;
        assert_eq!(state.self_deaf, Some(true));
        assert_eq!(state.self_mute, Some(true));
        assert!(connection.client.is_self_deafened());
        assert!(connection.client.is_self_muted());

        // Muted, so only the terminator of a burst goes out, without voice.
        connection.client.send_audio(&[1], 1, false).unwrap();
        connection.client.send_audio(&[2], 2, true).unwrap();
        let audio = server.receive_audio().await;
        assert_eq!(audio.frame_number, 2);
        assert!(audio.opus_data.is_empty());

        // We weren't muted before deafening, so undeafening unmutes, even
        // after deafening twice.
        connection.client.set_self_deaf(true).unwrap();
        server.receive_message::<raw::UserState>().await;
        connection.client.set_self_deaf(false).unwrap();
        let state = server.receive_message::<raw::UserState>().await;
        assert_eq!(state.self_deaf, Some(false));
        assert_eq!(state.self_mute, Some(false));
        assert!(!connection.client.is_self_muted());
    }

    #[tokio::test]
    async fn undeafening_keeps_a_mute_from_before_deafening() {
        let (connection, mut server) = connected().await;
        connection.client.set_self_mute(true).unwrap();
        server.receive_message::<raw::UserState>().await;

        connection.client.set_self_deaf(true).unwrap();
        server.receive_message::<raw::UserState>().await;
        connection.client.set_self_deaf(false).unwrap();
        let state = server.receive_message::<raw::UserState>().await;
        assert_eq!(state.self_deaf, Some(false));
        assert_eq!(state.self_mute, Some(true));
        assert!(connection.client.is_self_muted());
    }

    #[tokio::test]
    async fn muting_while_deafened_stays_muted_after_undeafening() {
        let (connection, mut server) = connected().await;
        connection.client.set_self_deaf(true).unwrap();
        server.receive_message::<raw::UserState>().await;
        connection.client.set_self_mute(true).unwrap();
        server.receive_message::<raw::UserState>().await;

        connection.client.set_self_deaf(false).unwrap();
        let state = server.receive_message::<raw::UserState>().await;
        assert_eq!(state.self_mute, Some(true));
        assert!(connection.client.is_self_muted());
    }

    #[tokio::test]
    async fn unmuting_also_undeafens() {
        let (connection, mut server) = connected().await;
        connection.client.set_self_deaf(true).unwrap();
        server.receive_message::<raw::UserState>().await;

        connection.client.set_self_mute(false).unwrap();
        assert!(!connection.client.is_self_deafened());
    }

    #[tokio::test]
    async fn deafen_is_pending_until_the_server_confirms() {
        let (connection, mut server) = connected().await;
        let client = &connection.client;
        assert_eq!(client.self_deaf_status(), SelfDeafStatus::Undeafened);

        client.set_self_deaf(true).unwrap();
        assert_eq!(client.self_deaf_status(), SelfDeafStatus::Deafening);

        server.receive_message::<raw::UserState>().await;
        server
            .send(raw::UserState {
                session: Some(2),
                self_deaf: Some(true),
                self_mute: Some(true),
                ..Default::default()
            })
            .await;
        wait_until(|| client.self_deaf_status() == SelfDeafStatus::Deafened).await;

        // Unmuting undeafens too.
        client.set_self_mute(false).unwrap();
        assert_eq!(client.self_deaf_status(), SelfDeafStatus::Undeafening);

        server.receive_message::<raw::UserState>().await;
        server
            .send(raw::UserState {
                session: Some(2),
                self_deaf: Some(false),
                self_mute: Some(false),
                ..Default::default()
            })
            .await;
        wait_until(|| client.self_deaf_status() == SelfDeafStatus::Undeafened).await;
    }

    #[tokio::test]
    async fn mute_is_pending_until_the_server_confirms() {
        let (connection, mut server) = connected().await;
        let client = &connection.client;
        assert_eq!(client.self_mute_status(), SelfMuteStatus::Unmuted);

        client.set_self_mute(true).unwrap();
        assert_eq!(client.self_mute_status(), SelfMuteStatus::Muting);

        server.receive_message::<raw::UserState>().await;
        server
            .send(raw::UserState {
                session: Some(2),
                self_mute: Some(true),
                ..Default::default()
            })
            .await;
        wait_until(|| client.self_mute_status() == SelfMuteStatus::Muted).await;

        client.set_self_mute(false).unwrap();
        assert_eq!(client.self_mute_status(), SelfMuteStatus::Unmuting);

        server.receive_message::<raw::UserState>().await;
        server
            .send(raw::UserState {
                session: Some(2),
                self_mute: Some(false),
                ..Default::default()
            })
            .await;
        wait_until(|| client.self_mute_status() == SelfMuteStatus::Unmuted).await;
    }

    #[tokio::test]
    async fn sending_voice_is_reported() {
        let (mut connection, mut server) = connected().await;
        drain_events(&mut connection);

        connection.client.send_audio(&[1], 0, false).unwrap();
        server.receive_audio().await;
        let event = tokio::time::timeout(TIMEOUT, connection.events.recv())
            .await
            .unwrap();

        assert!(
            matches!(event, Some(crate::state::MumbleEvent::UsersChanged)),
            "{event:?}"
        );
    }

    #[tokio::test]
    async fn received_voice_is_played_and_marks_the_sender_as_speaking() {
        let (mut connection, mut server) = connected().await;

        server
            .send_audio(raw_udp::Audio {
                sender_session: 1,
                opus_data: vec![1, 2, 3],
                ..Default::default()
            })
            .await;

        let audio = tokio::time::timeout(TIMEOUT, connection.audio.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(audio.opus_data, [1, 2, 3]);
        assert_eq!(speaking(&connection.client), ["Alice"]);
    }

    // See state::tests::continued_speech_is_reported_once.
    #[tokio::test]
    async fn my_continued_speech_is_reported_once() {
        let (mut connection, mut server) = connected().await;
        drain_events(&mut connection);

        for frame in 0..5 {
            connection.client.send_audio(&[1], frame, false).unwrap();
            server.receive_audio().await;
        }
        // Give the client loop a moment to report anything else.
        tokio::time::sleep(Duration::from_millis(50)).await;

        let mut events = Vec::new();
        while let Ok(event) = connection.events.try_recv() {
            events.push(event);
        }
        assert_eq!(events.len(), 1, "{events:?}");
    }

    /// Pings a server that answers with whatever `reply` makes of the ping's timestamp.
    async fn server_stats_from(
        reply: fn(u64) -> Vec<u8>,
    ) -> Result<ServerStats, MumbleConnectionError> {
        let server = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = server.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut buf = [0; crate::udp::MAX_DATAGRAM];
            let (len, client) = server.recv_from(&mut buf).await.unwrap();
            let timestamp = raw_udp::Ping::decode(&buf[1..len]).unwrap().timestamp;
            server.send_to(&reply(timestamp), client).await.unwrap();
        });
        get_server_stats("127.0.0.1".into(), Some(port)).await
    }

    fn ping_reply(kind: u8, timestamp: u64) -> Vec<u8> {
        let mut datagram = vec![kind];
        let ping = raw_udp::Ping {
            timestamp,
            user_count: 3,
            ..Default::default()
        };
        ping.encode(&mut datagram).unwrap();
        datagram
    }

    #[tokio::test]
    async fn server_stats_come_from_the_ping_reply() {
        let stats = server_stats_from(|t| ping_reply(raw_udp::Ping::TYPE_ID, t))
            .await
            .unwrap();

        assert_eq!(stats.user_count, 3);
    }

    #[tokio::test]
    async fn server_stats_reject_a_bad_reply() {
        let bad_replies: [fn(u64) -> Vec<u8>; 3] = [
            |_| vec![],                                    // Empty.
            |t| ping_reply(raw_udp::Audio::TYPE_ID, t),    // Not a ping.
            |t| ping_reply(raw_udp::Ping::TYPE_ID, t + 1), // To another ping.
        ];
        for bad_reply in bad_replies {
            let result = server_stats_from(bad_reply).await;
            assert!(matches!(
                result,
                Err(MumbleConnectionError::IoError(e)) if e.kind() == io::ErrorKind::InvalidData
            ));
        }

        let not_a_message = server_stats_from(|_| vec![raw_udp::Ping::TYPE_ID, 0xff]).await;
        assert!(matches!(
            not_a_message,
            Err(MumbleConnectionError::ProstDecodeError(_))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn server_stats_give_up_on_a_silent_server() {
        // Bound, so the ping is not refused, but nothing ever answers.
        let silent = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = silent.local_addr().unwrap().port();

        let result = get_server_stats("127.0.0.1".into(), Some(port)).await;

        assert!(matches!(
            result,
            Err(MumbleConnectionError::IoError(e)) if e.kind() == io::ErrorKind::TimedOut
        ));
    }

    /// The UDP side of a fake server, keyed to match `ServerCrypt::setup()`.
    struct FakeUdpServer {
        socket: UdpSocket,
        crypt: ServerCrypt,
        client: Option<SocketAddr>,
    }

    impl FakeUdpServer {
        async fn new() -> Self {
            Self {
                socket: UdpSocket::bind("127.0.0.1:0").await.unwrap(),
                crypt: ServerCrypt::new(),
                client: None,
            }
        }

        /// The next datagram from the client, decrypted: its type and body.
        async fn receive(&mut self) -> (u8, Vec<u8>) {
            let mut buf = [0; crate::udp::MAX_DATAGRAM];
            let (len, from) = tokio::time::timeout(TIMEOUT, self.socket.recv_from(&mut buf))
                .await
                .unwrap()
                .unwrap();
            self.client = Some(from);
            self.crypt.open(&buf[..len])
        }

        /// The next voice packet the client sent over UDP, skipping pings.
        async fn receive_audio(&mut self) -> raw_udp::Audio {
            loop {
                let (kind, body) = self.receive().await;
                if kind == raw_udp::Audio::TYPE_ID {
                    return raw_udp::Audio::decode(body.as_slice()).unwrap();
                }
            }
        }

        async fn send(&mut self, kind: u8, message: &impl Message) {
            let sealed = self.crypt.seal(kind, message);
            let client = self.client.expect("the client has not sent anything yet");
            self.socket.send_to(&sealed, client).await.unwrap();
        }
    }

    /// Connects with UDP keys sent during the handshake, as real servers do.
    async fn connected_with_udp(udp: &FakeUdpServer) -> (Connection, FakeServer) {
        let (connecting, mut server) = start_with_udp(Some(udp.socket.local_addr().unwrap()));
        server.greet().await;
        server.send(ServerCrypt::setup()).await;
        server.sync().await;
        let connection = tokio::time::timeout(TIMEOUT, connecting)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        (connection, server)
    }

    #[tokio::test]
    async fn voice_moves_to_udp_once_the_server_answers() {
        let mut udp = FakeUdpServer::new().await;
        let (mut connection, mut server) = connected_with_udp(&udp).await;

        // The client pings over UDP; until the server answers, voice is tunnelled.
        let (kind, ping) = udp.receive().await;
        assert_eq!(kind, raw_udp::Ping::TYPE_ID);
        assert!(!connection.client.is_voice_over_udp());
        connection.client.send_audio(&[1], 1, false).unwrap();
        assert_eq!(server.receive_audio().await.frame_number, 1);

        let ping = raw_udp::Ping::decode(ping.as_slice()).unwrap();
        udp.send(raw_udp::Ping::TYPE_ID, &ping).await;
        wait_until(|| connection.client.is_voice_over_udp()).await;

        // Our voice now goes over UDP...
        connection.client.send_audio(&[2], 2, false).unwrap();
        assert_eq!(udp.receive_audio().await.frame_number, 2);

        // ...and so does the server's.
        let audio = raw_udp::Audio {
            sender_session: 1,
            frame_number: 5,
            opus_data: vec![9],
            ..Default::default()
        };
        udp.send(raw_udp::Audio::TYPE_ID, &audio).await;
        let received = tokio::time::timeout(TIMEOUT, connection.audio.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, audio);
        // (We are speaking too: our own burst has not ended.)
        wait_until(|| speaking(&connection.client).contains(&"Alice".to_string())).await;
    }

    #[tokio::test]
    async fn voice_stays_on_tcp_when_udp_gets_no_answer() {
        let mut udp = FakeUdpServer::new().await;
        let (connection, mut server) = connected_with_udp(&udp).await;

        // Pinged, but never answered.
        udp.receive().await;
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(!connection.client.is_voice_over_udp());
        connection.client.send_audio(&[1], 1, false).unwrap();
        assert_eq!(server.receive_audio().await.frame_number, 1);
    }

    #[tokio::test]
    async fn answers_a_nonce_request_over_tcp() {
        let udp = FakeUdpServer::new().await;
        let (_connection, mut server) = connected_with_udp(&udp).await;

        server.send(raw::CryptSetup::default()).await;

        let reply = server.receive_message::<raw::CryptSetup>().await;
        assert!(reply.client_nonce.is_some());
        assert!(reply.key.is_none() && reply.server_nonce.is_none());
    }

    async fn wait_until(condition: impl Fn() -> bool) {
        tokio::time::timeout(TIMEOUT, async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("condition never became true");
    }

    /// The next event, failing instead of hanging if none arrives.
    async fn next_event(connection: &mut Connection) -> Option<MumbleEvent> {
        tokio::time::timeout(TIMEOUT, connection.events.recv())
            .await
            .expect("no event arrived")
    }

    /// The reason the connection ended, skipping any events before it.
    async fn disconnect_reason(connection: &mut Connection) -> Option<String> {
        loop {
            match next_event(connection).await {
                Some(MumbleEvent::Disconnected { reason }) => {
                    // No more events will follow.
                    let after = next_event(connection).await;
                    assert!(after.is_none(), "event after Disconnected: {after:?}");
                    return reason;
                }
                Some(_) => continue,
                None => panic!("events ended without a Disconnected"),
            }
        }
    }
}
