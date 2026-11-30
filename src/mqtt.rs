//! MQTT/Home Assistant runtime core.
//!
//! The module owns the MQTT connection, availability, HA discovery, command
//! admission through [`crate::protocol`], and the local notification hand-off.
//! Power and notification side effects are delegated to [`crate::platform`] and
//! [`crate::ipc`]; no command is executed before it passed protocol validation
//! and persistent de-duplication.
//!
//! Lifecycle:
//! `CONNECT -> subscribe(command[, birth]) -> publish discovery (retained, QoS 1)
//! -> publish availability online (retained, QoS 1) -> ready`.
//! Every publish that gates readiness is confirmed by the exact PUBACK/SUBACK
//! packet id reported by the event loop, not by sleeping. A dropped connection
//! fails all outstanding waiters so a shutdown flow cannot deadlock on an ack
//! that will never arrive.
//!
//! See `docs/mqtt.md` for topics, discovery payloads, cleanup scope, and
//! limitations.

use crate::config::Config;
use anyhow::{Context, Result, anyhow, bail};
use rumqttc::{
    AsyncClient, Event, EventLoop, Incoming, LastWill, MqttOptions, Outgoing,
    Publish as MqttPublish, QoS, SubscribeFilter, SubscribeReasonCode, Transport,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, mpsc, oneshot, watch};

use crate::ipc::Status;
use crate::localization::ShutdownReason;
use crate::platform::PowerOperation;
use crate::protocol::{Action, Command, CommandGuard, Limits};

/// Retained availability payload while the agent is ready.
pub const AVAILABILITY_ONLINE: &str = "online";
/// Retained availability payload while the agent is absent (also the LWT).
pub const AVAILABILITY_OFFLINE: &str = "offline";

const COMMAND_SUBSCRIPTION_QOS: QoS = QoS::AtLeastOnce;
const BIRTH_SUBSCRIPTION_QOS: QoS = QoS::AtLeastOnce;
const READY_PUBLISH_QOS: QoS = QoS::AtLeastOnce;
const STATE_PUBLISH_QOS: QoS = QoS::AtMostOnce;
const RESPONSE_PUBLISH_QOS: QoS = QoS::AtLeastOnce;

const PUBLISH_ACK_TIMEOUT: Duration =
    Duration::from_millis(if cfg!(test) { 2_000 } else { 10_000 });
const OFFLINE_ACK_TIMEOUT: Duration = Duration::from_millis(if cfg!(test) { 700 } else { 5_000 });
const SUBACK_TIMEOUT: Duration = Duration::from_millis(if cfg!(test) { 2_000 } else { 10_000 });
const SHUTDOWN_DEADLINE: Duration = Duration::from_millis(if cfg!(test) { 3_000 } else { 8_000 });
const SHUTDOWN_COOLDOWN: Duration = Duration::from_millis(if cfg!(test) { 1_000 } else { 5_000 });
const SHUTDOWN_NOTIFICATION_TIMEOUT: Duration =
    Duration::from_millis(if cfg!(test) { 1_500 } else { 5_000 });
const MAX_COMMAND_TASKS: usize = 4;
const ANNOUNCE_RETRY_CAP: Duration = Duration::from_secs(60);
const STATE_INTERVAL: Duration = Duration::from_secs(30);
const ERROR_TEXT_BYTES: usize = 200;
const RECONNECT_ATTEMPT_CAP: u32 = 6;

/// MQTT topic set derived from the configured prefix and the device identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topics {
    pub availability: String,
    pub state: String,
    pub command: String,
    pub response: String,
}

impl Topics {
    pub fn new(config: &Config, id: &str) -> Self {
        let base = format!("{}/{}", config.mqtt.prefix, id);
        Self {
            availability: format!("{base}/availability"),
            state: format!("{base}/state"),
            command: format!("{base}/command"),
            response: format!("{base}/response"),
        }
    }
}

/// Convenience wrapper around [`Topics::new`].
pub fn topics(config: &Config, id: &str) -> Topics {
    Topics::new(config, id)
}

/// Stable production client id derived from the persisted device identity.
pub fn client_id(id: &str) -> String {
    format!("cloverlink-{id}")
}

/// Isolate first-run connectivity checks from the real device session.
fn test_client_id() -> String {
    format!("cloverlink-test-{}", uuid::Uuid::new_v4().simple())
}

/// A retained MQTT discovery configuration and its exact topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiscoveryMessage {
    pub topic: String,
    pub payload: String,
}

/// Render a fresh protocol request per button press. QoS redelivery keeps the same ID.
fn power_command_template(operation: PowerOperation) -> &'static str {
    match operation {
        PowerOperation::Shutdown => {
            r#"{"v":1,"request_id":"ha-{{ utcnow().strftime('%Y%m%dT%H%M%S%f') }}","action":"shutdown","expires_at":{{ (as_timestamp(utcnow()) | int) + 180 }}}"#
        }
        PowerOperation::Restart => {
            r#"{"v":1,"request_id":"ha-restart-{{ utcnow().strftime('%Y%m%dT%H%M%S%f') }}","action":"restart","expires_at":{{ (as_timestamp(utcnow()) | int) + 180 }}}"#
        }
    }
}

/// The HA MQTT notify command template.
///
/// HA's MQTT notify entity only forwards the message as `value`; the title is
/// fixed to `CloverLink` because there is no title variable. `to_json` performs
/// the required string escaping without rewriting the user's message text.
pub fn notify_command_template() -> &'static str {
    r#"{"v":1,"request_id":"ha-{{ utcnow().strftime('%Y%m%dT%H%M%S%f') }}","action":"notify","expires_at":{{ (as_timestamp(utcnow()) | int) + 180 }},"title":"CloverLink","message":{{ value | to_json }}}"#
}

/// All discovery messages published for a device. Empty when discovery is off.
///
/// Published retained with QoS 1 before availability `online`. The exact topic
/// list is intentionally public so tests and operators can clean up only these
/// entities after an isolated run.
pub fn discovery_messages(config: &Config, id: &str) -> Vec<DiscoveryMessage> {
    if !config.discovery.enabled {
        return Vec::new();
    }

    let topics = Topics::new(config, id);
    let node = format!("cloverlink_{id}");
    let entity = entity_component(id);
    let availability = json!([{
        "topic": topics.availability,
        "payload_available": AVAILABILITY_ONLINE,
        "payload_not_available": AVAILABILITY_OFFLINE,
    }]);
    let notify_availability = json!([
        {
            "topic": topics.availability,
            "payload_available": AVAILABILITY_ONLINE,
            "payload_not_available": AVAILABILITY_OFFLINE,
        },
        {
            "topic": topics.state,
            "value_template": if config.notifications.enabled { "{{ 'online' if value_json.notification_available else 'offline' }}" } else { "{{ 'offline' }}" },
            "payload_available": AVAILABILITY_ONLINE,
            "payload_not_available": AVAILABILITY_OFFLINE,
        },
    ]);
    let device = json!({
        "identifiers": [node],
        "name": config.device.name,
        "manufacturer": "LanYangYang-114",
        "model": "CloverLink",
        "sw_version": env!("CARGO_PKG_VERSION"),
    });

    let power_button = |operation| {
        let (name, action, icon, enabled) = match operation {
            PowerOperation::Shutdown => {
                ("Shutdown", "shutdown", "mdi:power", config.shutdown.enabled)
            }
            PowerOperation::Restart => (
                "Restart",
                "restart",
                "mdi:restart",
                config.shutdown.restart_enabled,
            ),
        };
        DiscoveryMessage {
            topic: format!("{}/button/{id}/{action}/config", config.discovery.prefix),
            payload: json!({
                "name": name,
                "unique_id": format!("{node}_{action}"),
                "default_entity_id": format!("button.cloverlink_{entity}_{action}"),
                "command_topic": topics.command,
                "command_template": power_command_template(operation),
                "payload_press": action,
                "qos": 1,
                "retain": false,
                "entity_category": "config",
                "icon": icon,
                "device": device,
                "availability": [{
                    "topic": topics.availability,
                    "value_template": if enabled { "{{ value }}" } else { "{{ 'offline' }}" },
                    "payload_available": AVAILABILITY_ONLINE,
                    "payload_not_available": AVAILABILITY_OFFLINE,
                }],
            })
            .to_string(),
        }
    };

    let notify = json!({
        "name": "CloverLink",
        "unique_id": format!("{node}_notify"),
        "default_entity_id": format!("notify.cloverlink_{entity}"),
        "command_topic": topics.command,
        "command_template": notify_command_template(),
        "qos": 1,
        "retain": false,
        "icon": "mdi:bell-ring-outline",
        "device": device,
        "availability": notify_availability,
        "availability_mode": "all",
    });

    let status = json!({
        "name": "Status",
        "unique_id": format!("{node}_status"),
        "default_entity_id": format!("sensor.cloverlink_{entity}_status"),
        "state_topic": topics.state,
        "value_template": "{{ value_json.status }}",
        "json_attributes_topic": topics.state,
        "json_attributes_template": "{{ {'uptime_secs': value_json.uptime_secs, 'notification_available': value_json.notification_available, 'last_error': value_json.last_error} | tojson }}",
        "icon": "mdi:heart-pulse",
        "entity_category": "diagnostic",
        "qos": 0,
        "device": device,
        "availability": availability,
    });

    let connectivity = json!({
        "unique_id": format!("{node}_connectivity"),
        "default_entity_id": format!("binary_sensor.cloverlink_{entity}_connectivity"),
        "state_topic": topics.availability,
        "device_class": "connectivity",
        "payload_on": AVAILABILITY_ONLINE,
        "payload_off": AVAILABILITY_OFFLINE,
        "entity_category": "diagnostic",
        "qos": 0,
        "device": device,
    });

    let ip_address = json!({
        "name": "IP address",
        "unique_id": format!("{node}_ip_address"),
        "default_entity_id": format!("sensor.cloverlink_{entity}_ip_address"),
        "state_topic": topics.state,
        "value_template": "{{ value_json.ip_address | default(none, true) }}",
        "icon": "mdi:ip-network",
        "entity_category": "diagnostic",
        "device": device,
        "availability": availability,
    });

    let toast = json!({
        "name": "Toast notification",
        "unique_id": format!("{node}_toast"),
        "default_entity_id": format!("text.cloverlink_{entity}_toast"),
        "command_topic": topics.command,
        "command_template": notify_command_template(),
        "min": 1,
        "max": 255,
        "mode": "text",
        "optimistic": true,
        "qos": 1,
        "retain": false,
        "icon": "mdi:message-text-outline",
        "device": device,
        "availability": notify_availability,
        "availability_mode": "all",
    });

    vec![
        power_button(PowerOperation::Shutdown),
        DiscoveryMessage {
            topic: format!("{}/notify/{id}/notify/config", config.discovery.prefix),
            payload: notify.to_string(),
        },
        DiscoveryMessage {
            topic: format!("{}/sensor/{id}/status/config", config.discovery.prefix),
            payload: status.to_string(),
        },
        DiscoveryMessage {
            topic: format!(
                "{}/binary_sensor/{id}/connectivity/config",
                config.discovery.prefix
            ),
            payload: connectivity.to_string(),
        },
        DiscoveryMessage {
            topic: format!("{}/sensor/{id}/ip_address/config", config.discovery.prefix),
            payload: ip_address.to_string(),
        },
        DiscoveryMessage {
            topic: format!("{}/text/{id}/toast/config", config.discovery.prefix),
            payload: toast.to_string(),
        },
        power_button(PowerOperation::Restart),
    ]
}

fn entity_component(id: &str) -> String {
    let mut out = String::with_capacity(id.len());
    for byte in id.chars() {
        if byte.is_ascii_alphanumeric() || byte == '_' {
            out.push(byte.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    out
}

/// Diagnostic state payload consumed by the discovery entities.
pub fn state_payload(
    connected: bool,
    notification_available: bool,
    uptime_secs: u64,
    last_error: Option<&str>,
    ip_address: Option<&str>,
) -> String {
    let error = last_error.map(sanitize_text);
    let status = if connected && error.is_none() {
        "ok"
    } else {
        "degraded"
    };
    json!({
        "v": crate::protocol::PROTOCOL_VERSION,
        "status": status,
        "mqtt_connected": connected,
        "notification_available": notification_available,
        "uptime_secs": uptime_secs,
        "last_error": error,
        "ip_address": ip_address,
    })
    .to_string()
}

fn sanitize_text(text: &str) -> String {
    let mut out = String::with_capacity(text.len().min(ERROR_TEXT_BYTES));
    for ch in text.chars() {
        if out.len() + ch.len_utf8() > ERROR_TEXT_BYTES {
            break;
        }
        out.push(if ch.is_control() { ' ' } else { ch });
    }
    out
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs() as i64)
        .unwrap_or(0)
}

type PowerFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

/// Test power action paths without touching the operating system.
trait PowerAction: Send + Sync {
    fn request(&self, operation: PowerOperation, mock: bool) -> PowerFuture<'_>;
}

struct PlatformPower;

impl PowerAction for PlatformPower {
    fn request(&self, operation: PowerOperation, mock: bool) -> PowerFuture<'_> {
        Box::pin(crate::platform::request_power(operation, mock))
    }
}

/// Run the MQTT runtime until `stop` becomes true.
///
/// `status` is updated with the real connection/readiness state and the last
/// error. Pre-existing status fields not listed here (for example the uptime
/// maintained by the CLI) are left alone except for connection bookkeeping.
pub async fn run(
    config: Config,
    id: String,
    status: Arc<RwLock<Status>>,
    stop: watch::Receiver<bool>,
) -> Result<()> {
    run_with_power(config, id, status, stop, Arc::new(PlatformPower)).await
}

async fn run_with_power(
    config: Config,
    id: String,
    status: Arc<RwLock<Status>>,
    stop: watch::Receiver<bool>,
    power: Arc<dyn PowerAction>,
) -> Result<()> {
    {
        let mut guard = status.write().await;
        guard.running = true;
        guard.mqtt_connected = false;
        guard.device_id = id.clone();
    }

    if *stop.borrow() {
        status.write().await.running = false;
        return Ok(());
    }

    let result = run_agent(config, id, status.clone(), stop, power).await;

    {
        let mut guard = status.write().await;
        guard.running = false;
        guard.mqtt_connected = false;
        if let Err(error) = &result {
            guard.last_error = Some(sanitize_text(&format!("{error:#}")));
        }
    }
    result
}

async fn run_agent(
    config: Config,
    id: String,
    status: Arc<RwLock<Status>>,
    mut stop: watch::Receiver<bool>,
    power: Arc<dyn PowerAction>,
) -> Result<()> {
    if !crate::config::valid_id(&id) {
        bail!("invalid device id for the MQTT runtime");
    }
    config.validate().context("invalid configuration")?;
    if !config.mqtt.tls {
        tracing::warn!(port = config.mqtt.port, "MQTT connection is not using TLS");
    }

    crate::identity::ensure_dir(&config.device.data_dir)
        .context("cannot prepare the runtime directory")?;
    let guard = Arc::new(Mutex::new(
        CommandGuard::open(
            config.device.data_dir.join("requests.json"),
            Limits::default(),
        )
        .map_err(|error| anyhow!("cannot open the command de-duplication store: {error}"))?,
    ));
    let shutdown_gate = Arc::new(ShutdownGate::new());

    let topics = Topics::new(&config, &id);
    let options = build_options(&config, &client_id(&id), Some(&topics.availability))?;
    let (client, eventloop) = AsyncClient::new(options, 128);
    let (event_tx, mut event_rx) = mpsc::channel(256);
    let (outbound_tx, mut outbound_rx) = mpsc::channel(128);
    let flags = Arc::new(Flags::default());
    let poller = tokio::spawn(poll_loop(
        eventloop,
        event_tx,
        stop.clone(),
        config.mqtt.port,
        config.mqtt.tls,
    ));

    let mut tasks: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();
    let command_slots = Arc::new(tokio::sync::Semaphore::new(MAX_COMMAND_TASKS));
    let mut tracker = AckTracker::default();
    let mut shutting_down = false;
    let mut shutdown_deadline: Option<Instant> = None;
    let mut state_tick = tokio::time::interval(STATE_INTERVAL);
    state_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    let outcome = loop {
        while tasks.try_join_next().is_some() {}

        tokio::select! {
            changed = stop.changed(), if !shutting_down => {
                if changed.is_err() || *stop.borrow() {
                    shutting_down = true;
                    flags.shutting_down.store(true, Ordering::SeqCst);
                    shutdown_deadline = Some(Instant::now() + SHUTDOWN_DEADLINE);
                    spawn_shutdown_flow(outbound_tx.clone(), flags.clone(), topics.availability.clone());
                }
            }
            _ = async {
                match shutdown_deadline {
                    Some(deadline) => tokio::time::sleep_until(deadline.into()).await,
                    None => std::future::pending::<()>().await,
                }
            }, if shutting_down => {
                tracing::warn!("graceful MQTT shutdown timed out; dropping the connection for the last will");
                status.write().await.last_error =
                    Some("graceful MQTT shutdown timed out; last will covers offline".to_owned());
                break Ok(());
            }
            event = event_rx.recv() => {
                let Some(event) = event else {
                    break if shutting_down || *stop.borrow() {
                        Ok(())
                    } else {
                        Err(anyhow!("MQTT event loop ended unexpectedly"))
                    };
                };
                match event {
                    LoopEvent::Connected => {
                        let generation = flags.generation.fetch_add(1, Ordering::SeqCst) + 1;
                        flags.announced.store(false, Ordering::SeqCst);
                        status.write().await.mqtt_connected = false;
                        tracker.fail_all("MQTT connection was reset before acknowledgement");
                        if !shutting_down && !shutdown_gate.is_in_flight() {
                            tasks.spawn(announce(AnnounceTask {
                                config: config.clone(),
                                id: id.clone(),
                                outbound: outbound_tx.clone(),
                                flags: flags.clone(),
                                shutdown_gate: shutdown_gate.clone(),
                                generation,
                                status: status.clone(),
                                stop: stop.clone(),
                            }));
                        }
                    }
                    LoopEvent::Disconnected(error) => {
                        flags.generation.fetch_add(1, Ordering::SeqCst);
                        flags.announced.store(false, Ordering::SeqCst);
                        {
                            let mut guard = status.write().await;
                            guard.mqtt_connected = false;
                            guard.last_error = Some(sanitize_text(&format!("MQTT disconnected: {error}")));
                        }
                        tracker.fail_all("MQTT connection lost");
                    }
                    LoopEvent::OutgoingPublish(pkid) => {
                        tracker.on_outgoing_publish(pkid);
                    }
                    LoopEvent::OutgoingSubscribe(pkid) => {
                        tracker.on_outgoing_subscribe(pkid);
                    }
                    LoopEvent::PubAck(pkid) => {
                        if !tracker.on_puback(pkid) {
                            tracing::debug!(pkid, "ignoring PUBACK without a tracked request");
                        }
                    }
                    LoopEvent::SubAck { pkid, codes } => {
                        if !tracker.on_suback(pkid, &codes) {
                            tracing::debug!(pkid, "ignoring SUBACK without a tracked request");
                        }
                    }
                    LoopEvent::Publish(publish) => {
                        if publish.topic == topics.command {
                            let generation = flags.generation.load(Ordering::SeqCst);
                            if shutting_down {
                                queue_response(
                                    &outbound_tx,
                                    generation,
                                    &topics,
                                    response_payload("", "failed", Some("shutting_down")),
                                );
                            } else if let Ok(permit) = command_slots.clone().try_acquire_owned() {
                                let context = CommandContext {
                                    config: config.clone(),
                                    status: status.clone(),
                                    outbound: outbound_tx.clone(),
                                    guard: guard.clone(),
                                    shutdown_gate: shutdown_gate.clone(),
                                    power: power.clone(),
                                    flags: flags.clone(),
                                    stop: stop.clone(),
                                    generation,
                                    topics: topics.clone(),
                                };
                                tasks.spawn(async move {
                                    let _permit = permit;
                                    handle_command(context, publish).await;
                                });
                            } else {
                                tracing::warn!("too many concurrent MQTT commands; rejecting");
                                queue_response(
                                    &outbound_tx,
                                    generation,
                                    &topics,
                                    response_payload("", "failed", Some("busy")),
                                );
                            }
                        } else if config.discovery.enabled
                            && publish.topic == config.discovery.birth_topic
                            && publish.payload.as_ref() == b"online"
                            && !shutting_down
                            && !shutdown_gate.is_in_flight()
                        {
                            let generation = flags.generation.load(Ordering::SeqCst);
                            tasks.spawn(refresh_discovery(
                                config.clone(),
                                id.clone(),
                                outbound_tx.clone(),
                                flags.clone(),
                                shutdown_gate.clone(),
                                generation,
                                status.clone(),
                            ));
                        } else {
                            tracing::debug!("ignoring unrelated MQTT publish");
                        }
                    }
                    LoopEvent::DisconnectSent => {
                        if shutting_down {
                            break Ok(());
                        }
                    }
                }
            }
            command = outbound_rx.recv() => {
                let Some(command) = command else {
                    break Ok(());
                };
                match command {
                    Outbound::Publish { generation, topic, qos, retain, payload, confirm } => {
                        if generation.is_some_and(|required| required != flags.generation.load(Ordering::SeqCst)) {
                            if let Some(confirm) = confirm {
                                let _ = confirm.send(Err("MQTT connection changed before publish".to_owned()));
                            }
                            continue;
                        }
                        tracker.enqueue_publish(confirm);
                        if client.try_publish(topic, qos, retain, payload).is_err() {
                            if let Some(Some(confirm)) = tracker.rollback_publish() {
                                let _ = confirm.send(Err("cannot queue MQTT publish".to_owned()));
                            }
                            tracing::warn!("cannot queue MQTT publish");
                        }
                    }
                    Outbound::Subscribe { generation, topics: filters, confirm } => {
                        if generation.is_some_and(|required| required != flags.generation.load(Ordering::SeqCst)) {
                            if let Some(confirm) = confirm {
                                let _ = confirm.send(Err("MQTT connection changed before subscribe".to_owned()));
                            }
                            continue;
                        }
                        let filters = filters
                            .into_iter()
                            .map(|(topic, qos)| SubscribeFilter::new(topic, qos))
                            .collect::<Vec<_>>();
                        tracker.enqueue_subscribe(confirm);
                        if client.try_subscribe_many(filters).is_err() {
                            if let Some(Some(confirm)) = tracker.rollback_subscribe() {
                                let _ = confirm.send(Err("cannot queue MQTT subscribe".to_owned()));
                            }
                            tracing::warn!("cannot queue MQTT subscribe");
                        }
                    }
                    Outbound::Disconnect => {
                        if client.try_disconnect().is_err() {
                            tracing::warn!("cannot queue MQTT disconnect");
                        }
                    }
                    Outbound::Abort => break Ok(()),
                }
            }
            _ = state_tick.tick() => {
                if shutting_down {
                    continue;
                }
                if flags.announced.load(Ordering::SeqCst) {
                    let payload = state_snapshot(&status).await;
                    let _ = outbound_tx.try_send(Outbound::Publish {
                        generation: Some(flags.generation.load(Ordering::SeqCst)),
                        topic: topics.state.clone(),
                        qos: STATE_PUBLISH_QOS,
                        retain: true,
                        payload: payload.into_bytes(),
                        confirm: None,
                    });
                }
                if config.notifications.enabled {
                    let dir = config.device.data_dir.clone();
                    let state = status.clone();
                    tasks.spawn(async move {
                        let available = crate::ipc::notification_available(&dir).await;
                        state.write().await.notification_available = available;
                    });
                }
            }
        }
    };

    poller.abort();
    let _ = poller.await;
    tracing::info!(purpose = "agent", "MQTT runtime stopped; connection closed");
    tasks.abort_all();
    outcome
}

/// Prevents a second, distinct shutdown request from starting while one is
/// already executing. `request_id` de-duplication alone cannot cover repeated
/// HA button presses, which always generate a new id.
struct ShutdownGate {
    in_flight: AtomicBool,
    cooldown_until: Mutex<Option<Instant>>,
}

impl ShutdownGate {
    fn new() -> Self {
        Self {
            in_flight: AtomicBool::new(false),
            cooldown_until: Mutex::new(None),
        }
    }

    fn try_begin(&self) -> bool {
        if self.in_flight.swap(true, Ordering::SeqCst) {
            return false;
        }
        let until = *self
            .cooldown_until
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if until.is_some_and(|until| Instant::now() < until) {
            self.in_flight.store(false, Ordering::SeqCst);
            return false;
        }
        true
    }

    fn finish(&self, cooldown: Duration) {
        *self
            .cooldown_until
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Instant::now() + cooldown);
        self.in_flight.store(false, Ordering::SeqCst);
    }

    fn release(&self) {
        self.in_flight.store(false, Ordering::SeqCst);
    }

    fn is_in_flight(&self) -> bool {
        self.in_flight.load(Ordering::SeqCst)
    }
}

#[derive(Default)]
struct Flags {
    generation: AtomicU64,
    announced: AtomicBool,
    shutting_down: AtomicBool,
}

enum LoopEvent {
    Connected,
    Disconnected(String),
    Publish(MqttPublish),
    PubAck(u16),
    SubAck {
        pkid: u16,
        codes: Vec<SubscribeReasonCode>,
    },
    OutgoingPublish(u16),
    OutgoingSubscribe(u16),
    DisconnectSent,
}

enum Outbound {
    Publish {
        generation: Option<u64>,
        topic: String,
        qos: QoS,
        retain: bool,
        payload: Vec<u8>,
        confirm: Option<AckSender>,
    },
    Subscribe {
        generation: Option<u64>,
        topics: Vec<(String, QoS)>,
        confirm: Option<AckSender>,
    },
    Disconnect,
    Abort,
}

type AckSender = oneshot::Sender<Result<(), String>>;

/// Correlates our own publish/subscribe requests with the packet ids the event
/// loop actually assigned.
///
/// `Outgoing::Publish`/`Outgoing::Subscribe` events are emitted in request
/// order; every request we enqueue leaves one slot, so a slot can only be bound
/// to the packet id that belongs to it. PUBACK/SUBACK packets with unknown ids
/// are ignored instead of completing a different request.
#[derive(Default)]
struct AckTracker {
    unbound_publish: VecDeque<Option<AckSender>>,
    publish_waiters: HashMap<u16, AckSender>,
    unbound_subscribe: VecDeque<Option<AckSender>>,
    subscribe_waiters: HashMap<u16, AckSender>,
}

impl AckTracker {
    fn enqueue_publish(&mut self, confirm: Option<AckSender>) {
        self.unbound_publish.push_back(confirm);
    }

    fn rollback_publish(&mut self) -> Option<Option<AckSender>> {
        self.unbound_publish.pop_back()
    }

    fn on_outgoing_publish(&mut self, pkid: u16) -> bool {
        let Some(confirm) = self.unbound_publish.pop_front() else {
            tracing::debug!(pkid, "outgoing publish without a local request slot");
            return false;
        };
        if let Some(confirm) = confirm {
            if pkid == 0 {
                let _ = confirm.send(Err(
                    "broker assigned no packet id to a QoS 1 publish".to_owned()
                ));
            } else {
                self.publish_waiters.insert(pkid, confirm);
            }
        }
        true
    }

    fn on_puback(&mut self, pkid: u16) -> bool {
        let Some(confirm) = self.publish_waiters.remove(&pkid) else {
            return false;
        };
        let _ = confirm.send(Ok(()));
        true
    }

    fn enqueue_subscribe(&mut self, confirm: Option<AckSender>) {
        self.unbound_subscribe.push_back(confirm);
    }

    fn rollback_subscribe(&mut self) -> Option<Option<AckSender>> {
        self.unbound_subscribe.pop_back()
    }

    fn on_outgoing_subscribe(&mut self, pkid: u16) -> bool {
        let Some(confirm) = self.unbound_subscribe.pop_front() else {
            tracing::debug!(pkid, "outgoing subscribe without a local request slot");
            return false;
        };
        if let Some(confirm) = confirm {
            self.subscribe_waiters.insert(pkid, confirm);
        }
        true
    }

    fn on_suback(&mut self, pkid: u16, codes: &[SubscribeReasonCode]) -> bool {
        let Some(confirm) = self.subscribe_waiters.remove(&pkid) else {
            return false;
        };
        let result = if codes.is_empty() {
            Err("broker returned an empty SUBACK".to_owned())
        } else if codes
            .iter()
            .any(|code| matches!(code, SubscribeReasonCode::Failure))
        {
            Err("broker rejected at least one subscription".to_owned())
        } else {
            Ok(())
        };
        let _ = confirm.send(result);
        true
    }

    fn fail_all(&mut self, reason: &str) {
        for confirm in self.unbound_publish.drain(..).flatten() {
            let _ = confirm.send(Err(reason.to_owned()));
        }
        for confirm in self.unbound_subscribe.drain(..).flatten() {
            let _ = confirm.send(Err(reason.to_owned()));
        }
        for (_, confirm) in self.publish_waiters.drain() {
            let _ = confirm.send(Err(reason.to_owned()));
        }
        for (_, confirm) in self.subscribe_waiters.drain() {
            let _ = confirm.send(Err(reason.to_owned()));
        }
    }
}

async fn poll_loop(
    mut eventloop: EventLoop,
    events: mpsc::Sender<LoopEvent>,
    mut stop: watch::Receiver<bool>,
    port: u16,
    tls: bool,
) {
    let mut attempt = 0u32;
    let mut connecting = true;

    loop {
        if connecting {
            log_connection_attempt("agent", attempt.saturating_add(1), port, tls);
            connecting = false;
        }
        // Do not stop merely because `stop` became true: graceful shutdown
        // still needs this task to carry the offline PUBACK and DISCONNECT.
        // The supervisor aborts the task if it must drop the socket for LWT.
        match eventloop.poll().await {
            Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                tracing::info!(
                    purpose = "agent",
                    session_present = ack.session_present,
                    "MQTT connection established (CONNACK)"
                );
                attempt = 0;
                if events.send(LoopEvent::Connected).await.is_err() {
                    break;
                }
            }
            Ok(Event::Incoming(Incoming::PubAck(ack))) => {
                if events.send(LoopEvent::PubAck(ack.pkid)).await.is_err() {
                    break;
                }
            }
            Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                if events
                    .send(LoopEvent::SubAck {
                        pkid: ack.pkid,
                        codes: ack.return_codes,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(Event::Incoming(Incoming::Publish(publish))) => {
                if events.send(LoopEvent::Publish(publish)).await.is_err() {
                    break;
                }
            }
            Ok(Event::Outgoing(Outgoing::Publish(pkid))) => {
                if events.send(LoopEvent::OutgoingPublish(pkid)).await.is_err() {
                    break;
                }
            }
            Ok(Event::Outgoing(Outgoing::Subscribe(pkid))) => {
                if events
                    .send(LoopEvent::OutgoingSubscribe(pkid))
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                tracing::info!(purpose = "agent", "MQTT DISCONNECT sent");
                if events.send(LoopEvent::DisconnectSent).await.is_err() {
                    break;
                }
                if *stop.borrow() {
                    break;
                }
            }
            Ok(_) => {}
            Err(error) => {
                // Never retransmit packets from the old session: a clean session
                // start plus explicit pending cleanup prevents stale PUBACKs from
                // being matched against new requests.
                eventloop.pending.clear();
                let _ = eventloop.state.clean();
                if *stop.borrow() {
                    tracing::info!(
                        purpose = "agent",
                        kind = connection_error_kind(&error),
                        "MQTT connection closed while stopping; no retry"
                    );
                    break;
                }
                let kind = connection_error_kind(&error);
                let delay = backoff_delay(attempt, jitter_seed());
                attempt = attempt.saturating_add(1);
                tracing::info!(
                    purpose = "agent",
                    kind,
                    attempt,
                    retry_ms = delay.as_millis() as u64,
                    "MQTT connection lost; retrying with backoff"
                );
                if events
                    .send(LoopEvent::Disconnected(kind.to_owned()))
                    .await
                    .is_err()
                {
                    break;
                }
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = stop.changed() => {}
                }
                if *stop.borrow() {
                    break;
                }
                connecting = true;
            }
        }
    }
}

// Do not log the host: malformed URLs/userinfo and arbitrary configuration text
// can contain secrets. Fixed fields keep these records bounded and safe.
fn log_connection_attempt(purpose: &'static str, attempt: u32, port: u16, tls: bool) {
    tracing::info!(purpose, attempt, port, tls, "MQTT connection attempt");
}

/// Stable, non-sensitive category for connection failures. The upstream
/// error is deliberately not formatted with MQTT options, credentials, or
/// packet contents.
fn connection_error_kind(error: &rumqttc::ConnectionError) -> &'static str {
    use rumqttc::ConnectionError;
    match error {
        ConnectionError::ConnectionRefused(_) => "connection_refused",
        ConnectionError::NetworkTimeout => "network_timeout",
        ConnectionError::FlushTimeout => "flush_timeout",
        ConnectionError::Io(_) => "io",
        ConnectionError::Tls(_) => "tls",
        ConnectionError::NotConnAck(_) => "protocol",
        ConnectionError::RequestsDone => "requests_done",
        _ => "other",
    }
}

/// Exponential reconnect delay with bounded jitter: 1s, 2s, 4s, ... 60s max.
fn backoff_delay(attempt: u32, seed: u64) -> Duration {
    let exponent = attempt.min(RECONNECT_ATTEMPT_CAP);
    let base_ms = 1_000u64
        .saturating_mul(1u64 << exponent)
        .min(ANNOUNCE_RETRY_CAP.as_millis() as u64);
    let jitter_span = base_ms / 4 + 1;
    let jitter = if jitter_span > 1 {
        seed % jitter_span
    } else {
        0
    };
    Duration::from_millis((base_ms + jitter).min(ANNOUNCE_RETRY_CAP.as_millis() as u64))
}

fn jitter_seed() -> u64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let sequence = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.subsec_nanos() as u64)
        .unwrap_or(0);
    nanos ^ sequence.wrapping_mul(0x9E37_79B9_7F4A_7C15)
}

fn build_options(
    config: &Config,
    client_id: &str,
    will_topic: Option<&str>,
) -> Result<MqttOptions> {
    config.validate().context("invalid configuration")?;
    let mut options = MqttOptions::new(client_id, config.mqtt.host.clone(), config.mqtt.port);
    options.set_keep_alive(Duration::from_secs(config.mqtt.keep_alive_secs));
    // A clean session avoids replaying commands queued while the agent was
    // offline; subscriptions and discovery are rebuilt after every connect.
    options.set_clean_session(true);

    if let Some(username) = &config.mqtt.username {
        let password = config.password()?.unwrap_or_default();
        options.set_credentials(username.clone(), password);
    }

    if config.mqtt.tls {
        let transport = match &config.mqtt.ca_file {
            Some(path) => {
                let ca = std::fs::read(path).context("cannot read MQTT CA file")?;
                Transport::tls(ca, None, None)
            }
            None => Transport::tls_with_default_config(),
        };
        options.set_transport(transport);
    }

    if let Some(topic) = will_topic {
        options.set_last_will(LastWill::new(
            topic,
            AVAILABILITY_OFFLINE,
            QoS::AtLeastOnce,
            true,
        ));
    }

    Ok(options)
}

struct AnnounceTask {
    config: Config,
    id: String,
    outbound: mpsc::Sender<Outbound>,
    flags: Arc<Flags>,
    shutdown_gate: Arc<ShutdownGate>,
    generation: u64,
    status: Arc<RwLock<Status>>,
    stop: watch::Receiver<bool>,
}

async fn announce(task: AnnounceTask) {
    let AnnounceTask {
        config,
        id,
        outbound,
        flags,
        shutdown_gate,
        generation,
        status,
        mut stop,
    } = task;
    let ip_address = broker_route_ip(&config.mqtt.host, config.mqtt.port).await;
    if flags.generation.load(Ordering::SeqCst) != generation || *stop.borrow() {
        return;
    }
    status.write().await.ip_address = ip_address;
    let topics = Topics::new(&config, &id);
    let messages = discovery_messages(&config, &id);
    let mut attempt = 0u32;

    loop {
        if *stop.borrow()
            || flags.shutting_down.load(Ordering::SeqCst)
            || flags.generation.load(Ordering::SeqCst) != generation
            || shutdown_gate.is_in_flight()
        {
            return;
        }

        let mut subscriptions = vec![(topics.command.clone(), COMMAND_SUBSCRIPTION_QOS)];
        if config.discovery.enabled {
            subscriptions.push((config.discovery.birth_topic.clone(), BIRTH_SUBSCRIPTION_QOS));
        }

        let outcome: Result<(), String> = async {
            subscribe_confirmed(&outbound, Some(generation), subscriptions, SUBACK_TIMEOUT).await?;

            for message in &messages {
                if flags.generation.load(Ordering::SeqCst) != generation {
                    return Err("MQTT connection changed during discovery".to_owned());
                }
                publish_confirmed(
                    &outbound,
                    Some(generation),
                    message.topic.clone(),
                    READY_PUBLISH_QOS,
                    true,
                    message.payload.as_bytes().to_vec(),
                    PUBLISH_ACK_TIMEOUT,
                )
                .await?;
            }

            if flags.shutting_down.load(Ordering::SeqCst) || shutdown_gate.is_in_flight() {
                return Err("shutdown started before availability announcement".to_owned());
            }
            publish_confirmed(
                &outbound,
                Some(generation),
                topics.availability.clone(),
                READY_PUBLISH_QOS,
                true,
                AVAILABILITY_ONLINE.as_bytes().to_vec(),
                PUBLISH_ACK_TIMEOUT,
            )
            .await?;
            Ok(())
        }
        .await;

        match outcome {
            Ok(()) => {
                if flags.generation.load(Ordering::SeqCst) != generation {
                    return;
                }
                flags.announced.store(true, Ordering::SeqCst);
                {
                    let mut guard = status.write().await;
                    guard.mqtt_connected = true;
                    guard.last_error = None;
                }
                tracing::info!(
                    device_id = %id,
                    "MQTT ready: subscriptions, discovery and availability confirmed"
                );

                let payload = state_snapshot(&status).await;
                let _ = publish_best_effort(
                    &outbound,
                    Some(generation),
                    topics.state.clone(),
                    STATE_PUBLISH_QOS,
                    true,
                    payload.into_bytes(),
                )
                .await;

                if config.notifications.enabled {
                    let available =
                        crate::ipc::notification_available(&config.device.data_dir).await;
                    status.write().await.notification_available = available;
                }
                return;
            }
            Err(error) => {
                flags.announced.store(false, Ordering::SeqCst);
                {
                    let mut guard = status.write().await;
                    guard.mqtt_connected = false;
                    guard.last_error =
                        Some(sanitize_text(&format!("MQTT announcement failed: {error}")));
                }
                attempt = attempt.saturating_add(1);
                let delay = backoff_delay(attempt, jitter_seed());
                tracing::warn!(
                    %error,
                    retry_ms = delay.as_millis() as u64,
                    "MQTT announcement failed; retrying"
                );
                tokio::select! {
                    _ = tokio::time::sleep(delay) => {}
                    _ = stop.changed() => {}
                }
            }
        }
    }
}

async fn refresh_discovery(
    config: Config,
    id: String,
    outbound: mpsc::Sender<Outbound>,
    flags: Arc<Flags>,
    shutdown_gate: Arc<ShutdownGate>,
    generation: u64,
    status: Arc<RwLock<Status>>,
) {
    if !flags.announced.load(Ordering::SeqCst)
        || flags.shutting_down.load(Ordering::SeqCst)
        || flags.generation.load(Ordering::SeqCst) != generation
        || shutdown_gate.is_in_flight()
    {
        return;
    }

    let topics = Topics::new(&config, &id);
    let messages = discovery_messages(&config, &id);
    for message in &messages {
        if flags.generation.load(Ordering::SeqCst) != generation
            || flags.shutting_down.load(Ordering::SeqCst)
            || shutdown_gate.is_in_flight()
        {
            return;
        }
        if publish_confirmed(
            &outbound,
            Some(generation),
            message.topic.clone(),
            READY_PUBLISH_QOS,
            true,
            message.payload.as_bytes().to_vec(),
            PUBLISH_ACK_TIMEOUT,
        )
        .await
        .is_err()
        {
            return;
        }
    }

    if shutdown_gate.is_in_flight() || flags.shutting_down.load(Ordering::SeqCst) {
        return;
    }
    if publish_confirmed(
        &outbound,
        Some(generation),
        topics.availability.clone(),
        READY_PUBLISH_QOS,
        true,
        AVAILABILITY_ONLINE.as_bytes().to_vec(),
        PUBLISH_ACK_TIMEOUT,
    )
    .await
    .is_err()
    {
        return;
    }

    let payload = state_snapshot(&status).await;
    let _ = publish_best_effort(
        &outbound,
        Some(generation),
        topics.state,
        STATE_PUBLISH_QOS,
        true,
        payload.into_bytes(),
    )
    .await;
}

async fn state_snapshot(status: &Arc<RwLock<Status>>) -> String {
    let guard = status.read().await;
    state_payload(
        guard.mqtt_connected,
        guard.notification_available,
        guard.uptime_secs,
        guard.last_error.as_deref(),
        guard.ip_address.as_deref(),
    )
}

/// Report the local address selected by the OS route to the Broker, not a public
/// IP obtained from an external service. UDP connect selects a route without
/// transmitting a datagram. Refresh this on each MQTT connection generation.
async fn broker_route_ip(host: &str, port: u16) -> Option<String> {
    tokio::time::timeout(Duration::from_secs(2), async {
        let addresses = tokio::net::lookup_host((host, port)).await.ok()?;
        for address in addresses {
            let bind = if address.is_ipv4() {
                "0.0.0.0:0"
            } else {
                "[::]:0"
            };
            let Ok(socket) = tokio::net::UdpSocket::bind(bind).await else {
                continue;
            };
            if socket.connect(address).await.is_ok() {
                let ip = socket.local_addr().ok()?.ip();
                if !ip.is_unspecified() {
                    return Some(ip.to_string());
                }
            }
        }
        None
    })
    .await
    .ok()
    .flatten()
}

fn spawn_shutdown_flow(outbound: mpsc::Sender<Outbound>, flags: Arc<Flags>, availability: String) {
    tokio::spawn(async move {
        // Try to clear retained availability even when readiness was interrupted
        // after `online` reached the broker. If it cannot be confirmed, drop the
        // socket instead of sending DISCONNECT so the LWT covers offline.
        let generation = flags.generation.load(Ordering::SeqCst);
        let confirmed = publish_confirmed(
            &outbound,
            Some(generation),
            availability,
            QoS::AtLeastOnce,
            true,
            AVAILABILITY_OFFLINE.as_bytes().to_vec(),
            OFFLINE_ACK_TIMEOUT,
        )
        .await;

        match confirmed {
            Ok(()) => {
                let _ = outbound.send(Outbound::Disconnect).await;
            }
            Err(error) => {
                tracing::warn!(
                    %error,
                    "offline availability was not confirmed; dropping the connection so the last will applies"
                );
                let _ = outbound.send(Outbound::Abort).await;
            }
        }
    });
}

async fn publish_confirmed(
    outbound: &mpsc::Sender<Outbound>,
    generation: Option<u64>,
    topic: String,
    qos: QoS,
    retain: bool,
    payload: Vec<u8>,
    wait: Duration,
) -> Result<(), String> {
    let (confirm, acknowledgement) = oneshot::channel();
    outbound
        .send(Outbound::Publish {
            generation,
            topic,
            qos,
            retain,
            payload,
            confirm: Some(confirm),
        })
        .await
        .map_err(|_| "MQTT runtime stopped".to_owned())?;
    wait_for_ack(acknowledgement, wait).await
}

async fn publish_best_effort(
    outbound: &mpsc::Sender<Outbound>,
    generation: Option<u64>,
    topic: String,
    qos: QoS,
    retain: bool,
    payload: Vec<u8>,
) -> Result<(), String> {
    outbound
        .send(Outbound::Publish {
            generation,
            topic,
            qos,
            retain,
            payload,
            confirm: None,
        })
        .await
        .map_err(|_| "MQTT runtime stopped".to_owned())
}

async fn subscribe_confirmed(
    outbound: &mpsc::Sender<Outbound>,
    generation: Option<u64>,
    topics: Vec<(String, QoS)>,
    wait: Duration,
) -> Result<(), String> {
    let (confirm, acknowledgement) = oneshot::channel();
    outbound
        .send(Outbound::Subscribe {
            generation,
            topics,
            confirm: Some(confirm),
        })
        .await
        .map_err(|_| "MQTT runtime stopped".to_owned())?;
    wait_for_ack(acknowledgement, wait).await
}

async fn wait_for_ack(
    acknowledgement: oneshot::Receiver<Result<(), String>>,
    wait: Duration,
) -> Result<(), String> {
    match tokio::time::timeout(wait, acknowledgement).await {
        Ok(Ok(result)) => result,
        Ok(Err(_)) => Err("acknowledgement channel closed".to_owned()),
        Err(_) => Err("timed out waiting for broker confirmation".to_owned()),
    }
}

struct CommandContext {
    config: Config,
    status: Arc<RwLock<Status>>,
    outbound: mpsc::Sender<Outbound>,
    guard: Arc<Mutex<CommandGuard>>,
    shutdown_gate: Arc<ShutdownGate>,
    power: Arc<dyn PowerAction>,
    flags: Arc<Flags>,
    stop: watch::Receiver<bool>,
    generation: u64,
    topics: Topics,
}

impl CommandContext {
    fn cancelled_before_power(&self) -> bool {
        *self.stop.borrow()
            || self.flags.shutting_down.load(Ordering::SeqCst)
            || self.flags.generation.load(Ordering::SeqCst) != self.generation
    }
}

async fn handle_command(context: CommandContext, publish: MqttPublish) {
    let raw = publish.payload.as_ref();
    let now = unix_now();
    let (admitted, limits) = {
        let mut guard = context
            .guard
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let limits = *guard.limits();
        (guard.admit(raw, publish.retain, now), limits)
    };

    let command = match admitted {
        Ok(command) => command,
        Err(error) => {
            let code = error.code().as_str().to_owned();
            // Duplicate/rate/store failures happen after a complete, valid
            // parse. Re-run the same strict parser so the response can carry the
            // request id without ever trusting an arbitrary JSON field. Errors
            // that cannot be parsed safely (retained, malformed, expired, ...)
            // deliberately keep an empty id.
            let request_id = safe_request_id(raw, publish.retain, now, &limits);
            tracing::warn!(
                code = code.as_str(),
                has_request_id = !request_id.is_empty(),
                "MQTT command rejected"
            );
            respond(
                &context,
                response_payload(&request_id, "failed", Some(&code)),
            )
            .await;
            return;
        }
    };

    match command.action {
        Action::Shutdown => handle_power(context, command, PowerOperation::Shutdown).await,
        Action::Restart => handle_power(context, command, PowerOperation::Restart).await,
        Action::Notify => handle_notify(context, command).await,
    }
}

/// Only a command that passes the full strict protocol parser can contribute a
/// request id to an error response.
fn safe_request_id(raw: &[u8], retained: bool, now: i64, limits: &Limits) -> String {
    crate::protocol::parse_command(raw, retained, now, limits)
        .map(|command| command.request_id)
        .unwrap_or_default()
}

async fn handle_power(context: CommandContext, command: Command, operation: PowerOperation) {
    let (enabled, disabled_code, cancelled_code) = match operation {
        PowerOperation::Shutdown => (
            context.config.shutdown.enabled,
            "shutdown_disabled",
            "shutdown_cancelled",
        ),
        PowerOperation::Restart => (
            context.config.shutdown.restart_enabled,
            "restart_disabled",
            "restart_cancelled",
        ),
    };
    if !enabled {
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some(disabled_code)),
        )
        .await;
        return;
    }

    let mock = context.config.shutdown.mock;
    // A simulated power action only submits a notification. Refuse before claiming
    // `accepted` when desktop notifications are off, so the result does not
    // imply that the user was told about a power action that never happens.
    if mock && !context.config.notifications.enabled {
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some("notification_disabled")),
        )
        .await;
        return;
    }

    // Shutdown and restart share one flight gate, including notification delivery.
    // Only an actual platform power attempt needs the additional cooldown.
    // Persistent request-id de-duplication and protocol rate limits still apply.
    if !context.shutdown_gate.try_begin() {
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some("already_in_progress")),
        )
        .await;
        return;
    }

    respond(
        &context,
        response_payload(&command.request_id, "accepted", None),
    )
    .await;

    // A simulated power action never publishes offline and never reaches the platform
    // power backend; it only tells the user's Companion that the request was
    // received.
    if mock {
        handle_mock_power(context, command, operation, cancelled_code).await;
        return;
    }

    let offline_confirmed = match publish_confirmed(
        &context.outbound,
        Some(context.generation),
        context.topics.availability.clone(),
        QoS::AtLeastOnce,
        true,
        AVAILABILITY_OFFLINE.as_bytes().to_vec(),
        OFFLINE_ACK_TIMEOUT,
    )
    .await
    {
        Ok(()) => true,
        Err(_) => {
            tracing::warn!(
                "availability offline was not confirmed; continuing the accepted power action"
            );
            context.status.write().await.last_error =
                Some("offline availability not confirmed".to_owned());
            false
        }
    };

    // A service stop or a reconnect between acceptance and the power call must
    // not reach the OS after the runtime is shutting down.
    if context.cancelled_before_power() {
        context.shutdown_gate.release();
        tracing::warn!("power action cancelled because the agent is stopping or reconnected");
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some(cancelled_code)),
        )
        .await;
        if offline_confirmed {
            restore_online(&context).await;
        }
        // The accepted request will not reach the OS; tell the user after the
        // original response and availability have been restored. This is
        // best-effort and bounded so a stopping agent is not held open.
        deliver_power_notice(&context, operation, ShutdownReason::Cancelled).await;
        return;
    }

    match context.power.request(operation, mock).await {
        Ok(()) => {
            // The OS accepted the request; do not claim the machine has shut
            // down. The gate stays closed so discovery refresh cannot publish
            // `online` over the retained offline while the power action is pending.
            tracing::info!("power action submitted to the platform; not claiming completion");
        }
        Err(error) => {
            // Only the reviewed category leaves this function. Raw platform
            // error text is never put in a response, notification, or log.
            let reason = ShutdownReason::from_error(&error);
            drop(error);
            tracing::error!("power action failed");
            context.status.write().await.last_error = Some("power action failed".to_owned());
            respond(
                &context,
                response_payload(&command.request_id, "failed", Some("power_action_failed")),
            )
            .await;
            restore_online(&context).await;
            // The failure notification is secondary: it never changes the
            // failed response or overwrites the power error in status.
            deliver_power_notice(&context, operation, reason).await;
            // A failed API call may still have partially reached the OS. Keep
            // single-flight through recovery/notification and bound new attempts.
            context.shutdown_gate.finish(SHUTDOWN_COOLDOWN);
        }
    }
}

/// Deliver a reviewed power failure category to the same-user notification endpoint.
///
/// The response and availability recovery must already be done by the caller.
/// Delivery is best-effort and bounded; a missing notification endpoint never masks the
/// original power failure and this never writes raw error text.
async fn deliver_power_notice(
    context: &CommandContext,
    operation: PowerOperation,
    reason: ShutdownReason,
) -> bool {
    if !context.config.notifications.enabled {
        return false;
    }
    match tokio::time::timeout(
        SHUTDOWN_NOTIFICATION_TIMEOUT,
        crate::ipc::deliver_power_notification(&context.config.device.data_dir, operation, reason),
    )
    .await
    {
        Ok(Ok(())) => {
            context.status.write().await.notification_available = true;
            true
        }
        Ok(Err(_)) => {
            tracing::warn!("power notification delivery failed");
            context.status.write().await.notification_available = false;
            false
        }
        Err(_) => {
            tracing::warn!("power notification delivery timed out");
            context.status.write().await.notification_available = false;
            false
        }
    }
}

/// Complete a simulated power action by handing a reviewed mock reason to the same-user
/// Companion over the protected local IPC. No availability change, no platform
/// power call, and no claim that the machine is shutting down. The Companion
/// renders the message in its own user's system language.
async fn handle_mock_power(
    context: CommandContext,
    command: Command,
    operation: PowerOperation,
    cancelled_code: &str,
) {
    if context.cancelled_before_power() {
        context.shutdown_gate.release();
        tracing::warn!("mock power action cancelled because the agent is stopping or reconnected");
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some(cancelled_code)),
        )
        .await;
        return;
    }

    if deliver_power_notice(&context, operation, ShutdownReason::Mock).await {
        // No platform attempt occurred. A new active request may notify again
        // immediately; replay of this request_id is still rejected upstream.
        context.shutdown_gate.release();
        respond(
            &context,
            response_payload(&command.request_id, "succeeded", None),
        )
        .await;
    } else {
        context.status.write().await.last_error = Some("notification failed".to_owned());
        context.shutdown_gate.release();
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some("notification_failed")),
        )
        .await;
    }
}

async fn restore_online(context: &CommandContext) {
    if *context.stop.borrow() || context.flags.shutting_down.load(Ordering::SeqCst) {
        return;
    }
    let generation = context.flags.generation.load(Ordering::SeqCst);
    if publish_confirmed(
        &context.outbound,
        Some(generation),
        context.topics.availability.clone(),
        QoS::AtLeastOnce,
        true,
        AVAILABILITY_ONLINE.as_bytes().to_vec(),
        OFFLINE_ACK_TIMEOUT,
    )
    .await
    .is_err()
    {
        tracing::warn!("could not restore online availability");
    }
}

async fn handle_notify(context: CommandContext, command: Command) {
    if !context.config.notifications.enabled {
        respond(
            &context,
            response_payload(&command.request_id, "failed", Some("notification_disabled")),
        )
        .await;
        return;
    }

    let title = command.title.as_deref().unwrap_or("CloverLink");
    let message = command.message.as_deref().unwrap_or_default();
    match crate::ipc::deliver_notification(&context.config.device.data_dir, title, message).await {
        Ok(()) => {
            context.status.write().await.notification_available = true;
            respond(
                &context,
                response_payload(&command.request_id, "succeeded", None),
            )
            .await;
        }
        Err(_) => {
            tracing::warn!("notification delivery failed");
            {
                let mut guard = context.status.write().await;
                guard.notification_available = false;
                guard.last_error = Some("notification failed".to_owned());
            }
            respond(
                &context,
                response_payload(&command.request_id, "failed", Some("notification_failed")),
            )
            .await;
        }
    }
}

/// Response JSON. Protocol-level rejections use [`ErrorCode`]; platform/agent
/// failures use stable integration codes because the protocol intentionally has
/// no power or desktop-session error variants.
fn response_payload(request_id: &str, status: &str, code: Option<&str>) -> String {
    let mut value = json!({
        "v": crate::protocol::PROTOCOL_VERSION,
        "request_id": request_id,
        "status": status,
    });
    if let Some(code) = code {
        value["code"] = Value::String(code.to_owned());
    }
    value.to_string()
}

fn queue_response(
    outbound: &mpsc::Sender<Outbound>,
    generation: u64,
    topics: &Topics,
    payload: String,
) {
    let _ = outbound.try_send(Outbound::Publish {
        generation: Some(generation),
        topic: topics.response.clone(),
        qos: RESPONSE_PUBLISH_QOS,
        retain: false,
        payload: payload.into_bytes(),
        confirm: None,
    });
}

async fn respond(context: &CommandContext, payload: String) {
    if let Err(error) = publish_best_effort(
        &context.outbound,
        Some(context.generation),
        context.topics.response.clone(),
        RESPONSE_PUBLISH_QOS,
        false,
        payload.into_bytes(),
    )
    .await
    {
        tracing::warn!(%error, "cannot publish MQTT command response");
    }
}

/// Validate DNS/TCP/TLS/MQTT authentication with a temporary client id.
///
/// The probe only performs CONNECT and DISCONNECT: no LWT, availability,
/// discovery, subscription, or control message is sent, so it cannot overwrite
/// retained state or exercise an ACL grant. ACL publish/subscribe checks are a
/// separate, explicitly isolated operation.
pub async fn test_connection(config: &Config) -> Result<()> {
    config.validate().context("invalid configuration")?;
    if !config.mqtt.tls {
        tracing::warn!(
            port = config.mqtt.port,
            "MQTT test connection is not using TLS"
        );
    }

    let client = test_client_id();
    let options = build_options(config, &client, None)?;
    let (mqtt, mut eventloop) = AsyncClient::new(options, 8);

    let probe = async {
        log_connection_attempt("test", 1, config.mqtt.port, config.mqtt.tls);
        loop {
            match eventloop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(ack))) => {
                    tracing::info!(
                        purpose = "test",
                        session_present = ack.session_present,
                        "MQTT connection established (CONNACK)"
                    );
                    break;
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::info!(
                        purpose = "test",
                        kind = connection_error_kind(&error),
                        "MQTT connection failed; no retry"
                    );
                    return Err(anyhow!(
                        "MQTT authentication failed: {}",
                        connection_error_kind(&error)
                    ));
                }
            }
        }

        let _ = mqtt.disconnect().await;
        if tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                match eventloop.poll().await {
                    Ok(Event::Outgoing(Outgoing::Disconnect)) => {
                        tracing::info!(purpose = "test", "MQTT DISCONNECT sent");
                        break;
                    }
                    Err(error) => {
                        tracing::info!(
                            purpose = "test",
                            kind = connection_error_kind(&error),
                            "MQTT connection closed during test cleanup; no retry"
                        );
                        break;
                    }
                    Ok(_) => {}
                }
            }
        })
        .await
        .is_err()
        {
            tracing::info!(
                purpose = "test",
                "MQTT DISCONNECT timed out; closing connection"
            );
        }
        Ok(())
    };

    tokio::time::timeout(Duration::from_secs(20), probe)
        .await
        .map_err(|_| {
            tracing::info!(
                purpose = "test",
                kind = "timeout",
                "MQTT test timed out; closing connection"
            );
            anyhow!("MQTT test timed out")
        })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ErrorCode;
    use serde_json::Value as JsonValue;
    use std::io;
    use std::net::SocketAddr;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::tcp::OwnedWriteHalf;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::UnboundedSender;
    use tracing::instrument::WithSubscriber;

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    impl io::Write for CapturedLogs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[derive(Clone, Copy)]
    enum FakePowerFailure {
        None,
        Generic,
        #[cfg(unix)]
        PermissionDenied,
    }

    #[derive(Clone)]
    struct FakePower {
        failure: FakePowerFailure,
        calls: Arc<AtomicUsize>,
        restarts: Arc<AtomicUsize>,
    }

    impl FakePower {
        fn new(fail: bool) -> Self {
            Self {
                failure: if fail {
                    FakePowerFailure::Generic
                } else {
                    FakePowerFailure::None
                },
                calls: Arc::new(AtomicUsize::new(0)),
                restarts: Arc::new(AtomicUsize::new(0)),
            }
        }

        #[cfg(unix)]
        fn permission_denied() -> Self {
            Self {
                failure: FakePowerFailure::PermissionDenied,
                calls: Arc::new(AtomicUsize::new(0)),
                restarts: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    impl PowerAction for FakePower {
        fn request(&self, operation: PowerOperation, _mock: bool) -> PowerFuture<'_> {
            let calls = self.calls.clone();
            let restarts = self.restarts.clone();
            let failure = self.failure;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if operation == PowerOperation::Restart {
                    restarts.fetch_add(1, Ordering::SeqCst);
                }
                match failure {
                    FakePowerFailure::None => Ok(()),
                    FakePowerFailure::Generic => Err(anyhow!("simulated platform power failure")),
                    #[cfg(unix)]
                    FakePowerFailure::PermissionDenied => Err(anyhow::Error::new(
                        crate::platform::PlatformError::PermissionDenied(
                            "simulated permission detail".into(),
                        ),
                    )),
                }
            })
        }
    }

    fn test_config() -> Config {
        Config::default()
    }

    fn parse(payload: &str) -> JsonValue {
        serde_json::from_str(payload).expect("valid discovery JSON")
    }

    #[test]
    fn topics_match_the_documented_layout() {
        let config = test_config();
        let topics = topics(&config, "abc123");
        assert_eq!(topics.availability, "cloverlink/abc123/availability");
        assert_eq!(topics.state, "cloverlink/abc123/state");
        assert_eq!(topics.command, "cloverlink/abc123/command");
        assert_eq!(topics.response, "cloverlink/abc123/response");
        assert_eq!(client_id("abc123"), "cloverlink-abc123");
    }

    #[test]
    fn discovery_exposes_button_and_diagnostics() {
        let config = test_config();
        let messages = discovery_messages(&config, "abc123");
        assert_eq!(messages.len(), 7);
        assert_eq!(
            messages
                .iter()
                .map(|m| m.topic.as_str())
                .collect::<Vec<_>>(),
            vec![
                "homeassistant/button/abc123/shutdown/config",
                "homeassistant/notify/abc123/notify/config",
                "homeassistant/sensor/abc123/status/config",
                "homeassistant/binary_sensor/abc123/connectivity/config",
                "homeassistant/sensor/abc123/ip_address/config",
                "homeassistant/text/abc123/toast/config",
                "homeassistant/button/abc123/restart/config",
            ]
        );

        let topics = Topics::new(&config, "abc123");
        let button = parse(&messages[0].payload);
        assert_eq!(button["unique_id"], "cloverlink_abc123_shutdown");
        assert_eq!(
            button["default_entity_id"],
            "button.cloverlink_abc123_shutdown"
        );
        assert_eq!(button["command_topic"], topics.command);
        assert_eq!(button["payload_press"], "shutdown");
        assert!(
            button["command_template"]
                .as_str()
                .unwrap()
                .contains("request_id")
        );
        assert!(
            button["command_template"]
                .as_str()
                .unwrap()
                .contains("expires_at")
        );
        assert_eq!(button["device"]["identifiers"][0], "cloverlink_abc123");
        assert_eq!(button["device"]["manufacturer"], "LanYangYang-114");
        assert_eq!(button["device"]["model"], "CloverLink");
        assert_eq!(button["availability"][0]["topic"], topics.availability);
        assert_eq!(
            button["availability"][0]["value_template"],
            "{{ 'offline' }}"
        );
        let mut enabled = config.clone();
        enabled.shutdown.enabled = true;
        assert_eq!(
            parse(&discovery_messages(&enabled, "abc123")[0].payload)["availability"][0]["value_template"],
            "{{ value }}"
        );

        let restart = parse(&messages[6].payload);
        assert_eq!(restart["name"], "Restart");
        assert_eq!(
            restart["default_entity_id"],
            "button.cloverlink_abc123_restart"
        );
        assert_eq!(restart["command_topic"], topics.command);
        assert_eq!(restart["payload_press"], "restart");
        assert_eq!(restart["retain"], false);
        assert!(
            restart["command_template"]
                .as_str()
                .unwrap()
                .contains(r#""action":"restart""#)
        );
        assert_eq!(
            restart["availability"][0]["value_template"],
            "{{ 'offline' }}"
        );
        assert_eq!(
            parse(&discovery_messages(&enabled, "abc123")[6].payload)["availability"][0]["value_template"],
            "{{ 'offline' }}"
        );
        enabled.shutdown.restart_enabled = true;
        assert_eq!(
            parse(&discovery_messages(&enabled, "abc123")[6].payload)["availability"][0]["value_template"],
            "{{ value }}"
        );

        let notify = parse(&messages[1].payload);
        assert_eq!(notify["unique_id"], "cloverlink_abc123_notify");
        assert_eq!(notify["default_entity_id"], "notify.cloverlink_abc123");
        assert_eq!(notify["command_topic"], topics.command);
        let notify_template = notify["command_template"].as_str().unwrap();
        assert!(notify_template.contains(r#""action":"notify""#));
        assert!(notify_template.contains(r#""title":"CloverLink""#));
        assert!(notify_template.contains(r#""message"#));
        assert!(notify_template.contains("to_json"));
        assert_eq!(notify["availability_mode"], "all");
        assert_eq!(notify["availability"][0]["topic"], topics.availability);
        assert_eq!(notify["availability"][1]["topic"], topics.state);
        assert!(
            notify["availability"][1]["value_template"]
                .as_str()
                .unwrap()
                .contains("notification_available")
        );

        let status = parse(&messages[2].payload);
        assert_eq!(status["state_topic"], topics.state);
        assert_eq!(status["entity_category"], "diagnostic");
        assert_eq!(status["device"]["identifiers"][0], "cloverlink_abc123");

        let connectivity = parse(&messages[3].payload);
        assert_eq!(connectivity["state_topic"], topics.availability);
        assert_eq!(connectivity["payload_on"], "online");
        assert_eq!(connectivity["payload_off"], "offline");
        assert!(connectivity.get("availability").is_none());
        assert_eq!(connectivity["device_class"], "connectivity");
        assert_eq!(connectivity["entity_category"], "diagnostic");
        assert_eq!(
            connectivity["default_entity_id"],
            "binary_sensor.cloverlink_abc123_connectivity"
        );
        let ip = parse(&messages[4].payload);
        assert_eq!(ip["state_topic"], topics.state);
        assert_eq!(ip["entity_category"], "diagnostic");
        assert!(
            ip["value_template"]
                .as_str()
                .unwrap()
                .contains("ip_address")
        );
        let toast = parse(&messages[5].payload);
        assert_eq!(toast["command_topic"], topics.command);
        assert_eq!(toast["command_template"], notify_command_template());
        assert_eq!(toast["retain"], false);
        assert_eq!(toast["max"], 255);
        assert_eq!(toast["availability_mode"], "all");
        assert!(toast.get("state_topic").is_none());

        let mut unique: Vec<&str> = messages.iter().map(|m| m.topic.as_str()).collect();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), messages.len());
    }

    #[test]
    fn discovery_entity_ids_are_safe_for_ha() {
        let config = test_config();
        let messages = discovery_messages(&config, "Dev-01");
        let button = parse(&messages[0].payload);
        assert_eq!(
            button["default_entity_id"],
            "button.cloverlink_dev_01_shutdown"
        );
        assert_eq!(button["unique_id"], "cloverlink_Dev-01_shutdown");
    }

    #[test]
    fn discovery_is_disabled_cleanly() {
        let mut config = test_config();
        config.discovery.enabled = false;
        assert!(discovery_messages(&config, "abc123").is_empty());
    }

    #[tokio::test]
    async fn broker_route_ip_is_local_and_unknown_host_is_bounded() {
        assert_eq!(
            broker_route_ip("127.0.0.1", 1883).await.as_deref(),
            Some("127.0.0.1")
        );
        assert_eq!(broker_route_ip("invalid host name", 1883).await, None);
    }

    #[test]
    fn command_templates_render_protocol_v1_envelopes() {
        let template = power_command_template(PowerOperation::Shutdown);
        assert!(template.contains(r#""v":1"#));
        assert!(template.contains(r#""action":"shutdown""#));
        assert!(template.contains(r#""request_id""#));
        assert!(template.contains(r#""expires_at""#));
        assert!(template.contains("utcnow()"));
        assert!(template.contains("as_timestamp"));
        assert!(template.contains("+ 180"));

        let notify = notify_command_template();
        assert!(notify.contains(r#""action":"notify""#));
        assert!(notify.contains(r#""title":"CloverLink""#));
        assert!(notify.contains("to_json"));
        assert!(notify.contains(r#""message":{{ value | to_json }}"#));
    }

    #[test]
    fn error_responses_only_reuse_a_fully_validated_request_id() {
        let limits = Limits::default();
        let now = 1_700_000_000;
        let valid = serde_json::to_vec(&json!({
            "v": 1,
            "request_id": "req-00000001",
            "action": "shutdown",
            "expires_at": now + 60,
        }))
        .unwrap();
        assert_eq!(safe_request_id(&valid, false, now, &limits), "req-00000001");
        assert_eq!(safe_request_id(&valid, true, now, &limits), "");
        assert_eq!(safe_request_id(b"not json", false, now, &limits), "");
        assert_eq!(
            safe_request_id(
                br#"{"request_id":"req-00000001","action":"shutdown"}"#,
                false,
                now,
                &limits
            ),
            ""
        );
        assert_eq!(safe_request_id(&valid, false, now + 61, &limits), "");
    }

    #[test]
    fn shutdown_gate_is_single_flight_and_has_cooldown() {
        let gate = ShutdownGate::new();
        assert!(gate.try_begin());
        assert!(!gate.try_begin(), "a second request must be rejected");
        gate.finish(Duration::ZERO);
        assert!(gate.try_begin(), "cooldown elapsed");
        gate.release();
        assert!(gate.try_begin());
        gate.finish(SHUTDOWN_COOLDOWN);
        assert!(
            !gate.try_begin(),
            "a real power attempt must retain cooldown"
        );
        assert!(
            !gate.is_in_flight(),
            "cooldown rejection must release single-flight"
        );
    }

    #[test]
    fn state_payload_reports_diagnostics() {
        let ok = parse(&state_payload(true, true, 42, None, Some("192.0.2.10")));
        assert_eq!(ok["ip_address"], "192.0.2.10");
        assert_eq!(ok["status"], "ok");
        assert_eq!(ok["mqtt_connected"], true);
        assert_eq!(ok["notification_available"], true);
        assert_eq!(ok["uptime_secs"], 42);
        assert!(ok["last_error"].is_null());

        let degraded = parse(&state_payload(
            true,
            false,
            7,
            Some("line\nbreak\u{7}"),
            None,
        ));
        assert_eq!(degraded["status"], "degraded");
        assert_eq!(degraded["notification_available"], false);
        assert_eq!(degraded["last_error"], "line break ");

        let long = "x".repeat(500);
        let truncated = parse(&state_payload(false, false, 0, Some(&long), None));
        assert_eq!(truncated["status"], "degraded");
        assert_eq!(
            truncated["last_error"].as_str().unwrap().len(),
            ERROR_TEXT_BYTES
        );
    }

    #[test]
    fn ack_tracker_matches_packet_ids_exactly() {
        let mut tracker = AckTracker::default();
        let (first, first_rx) = oneshot::channel();
        let (second, second_rx) = oneshot::channel();
        tracker.enqueue_publish(Some(first));

        assert!(tracker.on_outgoing_publish(7));
        assert!(!tracker.on_puback(9), "unknown PUBACK must not resolve");
        assert!(tracker.on_puback(7));
        assert_eq!(first_rx.blocking_recv().unwrap(), Ok(()));

        tracker.enqueue_publish(Some(second));
        assert!(tracker.on_outgoing_publish(8));
        assert!(tracker.on_puback(8));
        assert_eq!(second_rx.blocking_recv().unwrap(), Ok(()));
    }

    #[test]
    fn ack_tracker_keeps_fifo_alignment_with_untracked_publishes() {
        let mut tracker = AckTracker::default();
        let (confirm, receiver) = oneshot::channel();
        tracker.enqueue_publish(None);
        tracker.enqueue_publish(Some(confirm));

        assert!(tracker.on_outgoing_publish(0));
        assert!(tracker.on_outgoing_publish(5));
        assert!(tracker.on_puback(5));
        assert_eq!(receiver.blocking_recv().unwrap(), Ok(()));
    }

    #[test]
    fn ack_tracker_fails_all_waiters_on_disconnect() {
        let mut tracker = AckTracker::default();
        let (first, first_rx) = oneshot::channel();
        let (second, second_rx) = oneshot::channel();
        tracker.enqueue_publish(Some(first));
        tracker.enqueue_subscribe(Some(second));

        tracker.fail_all("connection lost");
        assert!(first_rx.blocking_recv().unwrap().is_err());
        assert!(second_rx.blocking_recv().unwrap().is_err());
        assert!(!tracker.on_puback(1));
        assert!(!tracker.on_suback(1, &[SubscribeReasonCode::Success(QoS::AtLeastOnce)]));
    }

    #[test]
    fn ack_tracker_validates_suback_codes() {
        let mut tracker = AckTracker::default();
        let (confirm, receiver) = oneshot::channel();
        tracker.enqueue_subscribe(Some(confirm));
        assert!(tracker.on_outgoing_subscribe(3));
        assert!(tracker.on_suback(3, &[SubscribeReasonCode::Success(QoS::AtLeastOnce)]));
        assert_eq!(receiver.blocking_recv().unwrap(), Ok(()));

        let (confirm, receiver) = oneshot::channel();
        tracker.enqueue_subscribe(Some(confirm));
        assert!(tracker.on_outgoing_subscribe(4));
        assert!(tracker.on_suback(4, &[SubscribeReasonCode::Failure]));
        assert!(receiver.blocking_recv().unwrap().is_err());
    }

    #[test]
    fn backoff_is_bounded_and_grows() {
        let mut previous = Duration::ZERO;
        for attempt in 0..10 {
            let delay = backoff_delay(attempt, 0);
            assert!(delay >= previous);
            assert!(delay <= ANNOUNCE_RETRY_CAP);
            previous = delay;
        }
        assert_eq!(backoff_delay(0, 0), Duration::from_secs(1));
        assert_eq!(backoff_delay(99, 0), ANNOUNCE_RETRY_CAP);
        assert!(backoff_delay(0, u64::MAX) <= Duration::from_millis(1_250));
    }

    #[test]
    fn all_connection_options_use_inline_or_legacy_password_without_changing_it() {
        let mut config = test_config();
        config.mqtt.username = Some("test-user".into());
        let marker = "fictional-test-password\n ";
        config.mqtt.password = Some(marker.into());
        for will in [None, Some("test/availability")] {
            let options = build_options(&config, "test-client", will).unwrap();
            let credentials = options.credentials().expect("credentials configured");
            assert!(credentials.username == "test-user");
            assert!(credentials.password == marker);
        }

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("password");
        let mut file = crate::identity::create_private(&path).unwrap();
        std::io::Write::write_all(&mut file, b"fictional-legacy-password\r\n").unwrap();
        drop(file);
        config.mqtt.password = None;
        config.mqtt.password_file = Some(path);
        let options = build_options(&config, "test-client", None).unwrap();
        assert!(options.credentials().unwrap().password == "fictional-legacy-password");

        config.mqtt.password = Some(marker.into());
        let error = match build_options(&config, "test-client", None) {
            Ok(_) => panic!("conflicting credential sources must fail"),
            Err(error) => format!("{error:#}"),
        };
        assert!(error.contains("mutually exclusive"));
        assert!(!error.contains(marker));
    }

    #[test]
    fn connection_errors_never_render_upstream_sensitive_details() {
        let marker = "mqtt://user:fictional-secret@broker/private-payload";
        let error = rumqttc::ConnectionError::Io(io::Error::other(marker));
        assert_eq!(connection_error_kind(&error), "io");
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            log_connection_attempt("agent", u32::MAX, 1883, false);
            tracing::info!(
                kind = connection_error_kind(&error),
                "MQTT connection failed"
            );
        });
        let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("MQTT connection attempt"));
        assert!(output.contains("kind=\"io\""));
        assert!(!output.contains(marker));
        assert!(output.len() < 1024);
    }

    #[test]
    fn test_connection_uses_isolated_identity() {
        let first = test_client_id();
        let second = test_client_id();
        assert!(first.starts_with("cloverlink-test-"));
        assert_ne!(first, second);
        assert_ne!(first, client_id("abc123"));
    }

    #[test]
    fn response_payloads_are_minimal_json() {
        let accepted = parse(&response_payload("req-00000001", "accepted", None));
        assert_eq!(accepted["v"], 1);
        assert_eq!(accepted["request_id"], "req-00000001");
        assert_eq!(accepted["status"], "accepted");
        assert!(accepted.get("code").is_none());

        let failed = parse(&response_payload("req-00000001", "failed", Some("expired")));
        assert_eq!(failed["status"], "failed");
        assert_eq!(failed["code"], "expired");
    }

    #[test]
    fn protocol_error_codes_are_stable_strings() {
        assert_eq!(ErrorCode::Retained.as_str(), "retained");
        assert_eq!(ErrorCode::DuplicateRequest.as_str(), "duplicate_request");
    }

    // ------------------------------------------------------------------
    // Minimal in-process MQTT 3.1.1 broker used for life-cycle tests.
    // It supports CONNECT/SUBSCRIBE/PUBLISH/PUBACK/PING/DISCONNECT, retained
    // messages, echo delivery, and last-will publication on abnormal close.
    // It is not a conformance broker; the real broker/HA validation is done by
    // the integration owner.
    // ------------------------------------------------------------------

    mod broker {
        use super::*;

        #[derive(Clone, Debug)]
        pub enum Recorded {
            Connect {
                client_id: String,
            },
            Subscribe {
                topic: String,
                qos: u8,
            },
            Publish {
                topic: String,
                payload: Vec<u8>,
                retain: bool,
                qos: u8,
            },
            Disconnect,
            Will {
                topic: String,
                payload: Vec<u8>,
                retain: bool,
            },
        }

        enum OutgoingFrame {
            Frame(Vec<u8>),
            Close,
            Publish {
                topic: String,
                payload: Vec<u8>,
                retain: bool,
                qos: u8,
            },
        }

        struct Subscriber {
            filter: String,
            qos: u8,
            sender: UnboundedSender<OutgoingFrame>,
        }

        #[derive(Default)]
        struct State {
            log: Vec<Recorded>,
            retained: HashMap<String, Vec<u8>>,
            subscribers: Vec<Subscriber>,
        }

        impl State {
            fn record(&mut self, event: Recorded) {
                self.log.push(event);
            }

            fn publish(&mut self, topic: &str, payload: &[u8], retain: bool, qos: u8) {
                self.publish_recorded(
                    Recorded::Publish {
                        topic: topic.to_owned(),
                        payload: payload.to_vec(),
                        retain,
                        qos,
                    },
                    topic,
                    payload,
                    retain,
                    qos,
                );
            }

            fn publish_will(&mut self, topic: &str, payload: &[u8], retain: bool, qos: u8) {
                self.publish_recorded(
                    Recorded::Will {
                        topic: topic.to_owned(),
                        payload: payload.to_vec(),
                        retain,
                    },
                    topic,
                    payload,
                    retain,
                    qos,
                );
            }

            fn publish_recorded(
                &mut self,
                event: Recorded,
                topic: &str,
                payload: &[u8],
                retain: bool,
                qos: u8,
            ) {
                self.log.push(event);
                if retain {
                    if payload.is_empty() {
                        self.retained.remove(topic);
                    } else {
                        self.retained.insert(topic.to_owned(), payload.to_vec());
                    }
                }
                let mut index = 0;
                while index < self.subscribers.len() {
                    let subscriber = &self.subscribers[index];
                    let matches = subscriber.filter == topic;
                    if matches && !subscriber.sender.is_closed() {
                        let _ = subscriber.sender.send(OutgoingFrame::Publish {
                            topic: topic.to_owned(),
                            payload: payload.to_vec(),
                            retain: false,
                            qos: subscriber.qos.min(qos),
                        });
                        index += 1;
                    } else if subscriber.sender.is_closed() {
                        self.subscribers.remove(index);
                    } else {
                        index += 1;
                    }
                }
            }
        }

        pub struct TestBroker {
            pub addr: SocketAddr,
            state: Arc<Mutex<State>>,
            withhold_offline_ack: Arc<AtomicBool>,
            listener: tokio::task::JoinHandle<()>,
        }

        impl TestBroker {
            pub async fn start() -> Self {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .await
                    .expect("bind test broker");
                let addr = listener.local_addr().expect("broker address");
                let state = Arc::new(Mutex::new(State::default()));
                let withhold_offline_ack = Arc::new(AtomicBool::new(false));
                let task_state = state.clone();
                let task_flag = withhold_offline_ack.clone();
                let listener_task = tokio::spawn(async move {
                    loop {
                        let Ok((stream, _)) = listener.accept().await else {
                            break;
                        };
                        let connection_state = task_state.clone();
                        let connection_flag = task_flag.clone();
                        tokio::spawn(serve_connection(stream, connection_state, connection_flag));
                    }
                });
                Self {
                    addr,
                    state,
                    withhold_offline_ack,
                    listener: listener_task,
                }
            }

            pub fn log(&self) -> Vec<Recorded> {
                self.state.lock().unwrap().log.clone()
            }

            pub fn publish(&self, topic: &str, payload: &[u8], retain: bool) {
                self.state
                    .lock()
                    .unwrap()
                    .publish(topic, payload, retain, 1);
            }

            pub fn withhold_offline_ack(&self, value: bool) {
                self.withhold_offline_ack.store(value, Ordering::SeqCst);
            }

            pub fn disconnect_clients(&self) {
                for subscriber in &self.state.lock().unwrap().subscribers {
                    let _ = subscriber.sender.send(OutgoingFrame::Close);
                }
            }
        }

        impl Drop for TestBroker {
            fn drop(&mut self) {
                self.listener.abort();
            }
        }

        async fn serve_connection(
            stream: TcpStream,
            state: Arc<Mutex<State>>,
            withhold_offline_ack: Arc<AtomicBool>,
        ) {
            let (mut reader, writer) = stream.into_split();
            let (out_tx, mut out_rx) = tokio::sync::mpsc::unbounded_channel::<OutgoingFrame>();
            let writer_task = tokio::spawn(async move {
                let mut writer: OwnedWriteHalf = writer;
                let mut next_pkid = 1u16;
                while let Some(frame) = out_rx.recv().await {
                    let bytes = match frame {
                        OutgoingFrame::Frame(frame) => frame,
                        OutgoingFrame::Close => break,
                        OutgoingFrame::Publish {
                            topic,
                            payload,
                            retain,
                            qos,
                        } => {
                            next_pkid = next_pkid.wrapping_add(1);
                            if next_pkid == 0 {
                                next_pkid = 1;
                            }
                            encode_publish(&topic, &payload, retain, qos, next_pkid)
                        }
                    };
                    if writer.write_all(&bytes).await.is_err() {
                        break;
                    }
                    let _ = writer.flush().await;
                }
            });

            let mut will: Option<(String, Vec<u8>, bool, u8)> = None;
            let mut clean_disconnect = false;

            loop {
                let packet = match read_packet(&mut reader).await {
                    Ok(Some(packet)) => packet,
                    Ok(None) | Err(_) => break,
                };
                let (first, body) = packet;
                let packet_type = first >> 4;
                let flags = first & 0x0f;

                match packet_type {
                    1 => {
                        let Ok(connect) = parse_connect(&body) else {
                            break;
                        };
                        state.lock().unwrap().record(Recorded::Connect {
                            client_id: connect.client_id,
                        });
                        will = connect.will;
                        let _ = out_tx.send(OutgoingFrame::Frame(vec![0x20, 0x02, 0x00, 0x00]));
                    }
                    8 => {
                        let Ok((pkid, filters)) = parse_subscribe(&body) else {
                            break;
                        };
                        let mut return_codes = Vec::new();
                        for (topic, qos) in &filters {
                            return_codes.push(*qos);
                            state.lock().unwrap().subscribers.push(Subscriber {
                                filter: topic.clone(),
                                qos: *qos,
                                sender: out_tx.clone(),
                            });
                            state.lock().unwrap().record(Recorded::Subscribe {
                                topic: topic.clone(),
                                qos: *qos,
                            });
                        }
                        let mut suback = vec![0u8; 2];
                        suback[..2].copy_from_slice(&pkid.to_be_bytes());
                        suback.extend(return_codes);
                        let _ = out_tx.send(OutgoingFrame::Frame(encode_packet(0x90, &suback)));
                        // Deliver matching retained messages after SUBACK.
                        let retained: Vec<(String, Vec<u8>, u8)> = {
                            let state = state.lock().unwrap();
                            filters
                                .iter()
                                .filter_map(|(topic, _)| {
                                    state
                                        .retained
                                        .get(topic)
                                        .map(|payload| (topic.clone(), payload.clone(), 1))
                                })
                                .collect()
                        };
                        for (topic, payload, qos) in retained {
                            let _ = out_tx.send(OutgoingFrame::Publish {
                                topic,
                                payload,
                                retain: true,
                                qos,
                            });
                        }
                    }
                    3 => {
                        let qos = (flags >> 1) & 0x03;
                        let retain = flags & 0x01 != 0;
                        let Ok((topic, pkid, payload)) = parse_publish(&body, qos) else {
                            break;
                        };
                        let acknowledge = qos > 0
                            && !(retain
                                && topic.ends_with("/availability")
                                && payload == AVAILABILITY_OFFLINE.as_bytes()
                                && withhold_offline_ack.load(Ordering::SeqCst));
                        if acknowledge {
                            let mut puback = vec![0u8; 2];
                            puback[..2].copy_from_slice(&pkid.to_be_bytes());
                            let _ = out_tx.send(OutgoingFrame::Frame(encode_packet(0x40, &puback)));
                        }
                        state.lock().unwrap().publish(&topic, &payload, retain, qos);
                    }
                    12 => {
                        let _ = out_tx.send(OutgoingFrame::Frame(vec![0xD0, 0x00]));
                    }
                    14 => {
                        clean_disconnect = true;
                        state.lock().unwrap().record(Recorded::Disconnect);
                        break;
                    }
                    _ => {}
                }
            }

            if !clean_disconnect {
                if let Some((topic, payload, retain, qos)) = will {
                    state
                        .lock()
                        .unwrap()
                        .publish_will(&topic, &payload, retain, qos);
                }
            }

            drop(out_tx);
            let _ = writer_task.await;
        }

        struct Connect {
            client_id: String,
            will: Option<(String, Vec<u8>, bool, u8)>,
        }

        struct Cursor<'a> {
            data: &'a [u8],
            position: usize,
        }

        impl<'a> Cursor<'a> {
            fn new(data: &'a [u8]) -> Self {
                Self { data, position: 0 }
            }

            fn u8(&mut self) -> io::Result<u8> {
                let value = *self
                    .data
                    .get(self.position)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "packet"))?;
                self.position += 1;
                Ok(value)
            }

            fn u16(&mut self) -> io::Result<u16> {
                let bytes = self.bytes(2)?;
                Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
            }

            fn bytes(&mut self, length: usize) -> io::Result<&'a [u8]> {
                let end = self
                    .position
                    .checked_add(length)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "packet length"))?;
                let slice = self
                    .data
                    .get(self.position..end)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "packet"))?;
                self.position = end;
                Ok(slice)
            }

            fn string(&mut self) -> io::Result<String> {
                let length = self.u16()? as usize;
                let bytes = self.bytes(length)?;
                String::from_utf8(bytes.to_vec())
                    .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "utf-8"))
            }

            fn binary(&mut self) -> io::Result<Vec<u8>> {
                let length = self.u16()? as usize;
                Ok(self.bytes(length)?.to_vec())
            }

            fn rest(&mut self) -> &'a [u8] {
                let rest = &self.data[self.position..];
                self.position = self.data.len();
                rest
            }
        }

        fn parse_connect(body: &[u8]) -> io::Result<Connect> {
            let mut cursor = Cursor::new(body);
            let _protocol = cursor.string()?;
            let _level = cursor.u8()?;
            let flags = cursor.u8()?;
            let _keep_alive = cursor.u16()?;
            let client_id = cursor.string()?;
            let will = if flags & 0x04 != 0 {
                let topic = cursor.string()?;
                let payload = cursor.binary()?;
                let qos = (flags >> 3) & 0x03;
                let retain = flags & 0x20 != 0;
                Some((topic, payload, retain, qos))
            } else {
                None
            };
            Ok(Connect { client_id, will })
        }

        fn parse_subscribe(body: &[u8]) -> io::Result<(u16, Vec<(String, u8)>)> {
            let mut cursor = Cursor::new(body);
            let pkid = cursor.u16()?;
            let mut filters = Vec::new();
            while cursor.position < body.len() {
                let topic = cursor.string()?;
                let qos = cursor.u8()? & 0x03;
                filters.push((topic, qos));
            }
            Ok((pkid, filters))
        }

        fn parse_publish(body: &[u8], qos: u8) -> io::Result<(String, u16, Vec<u8>)> {
            let mut cursor = Cursor::new(body);
            let topic = cursor.string()?;
            let pkid = if qos > 0 { cursor.u16()? } else { 0 };
            Ok((topic, pkid, cursor.rest().to_vec()))
        }

        async fn read_packet<R: tokio::io::AsyncRead + Unpin>(
            reader: &mut R,
        ) -> io::Result<Option<(u8, Vec<u8>)>> {
            let mut first = [0u8; 1];
            match reader.read_exact(&mut first).await {
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
                Err(error) => return Err(error),
            }

            let mut length = 0usize;
            let mut multiplier = 1usize;
            loop {
                let mut byte = [0u8; 1];
                reader.read_exact(&mut byte).await?;
                length += ((byte[0] & 0x7f) as usize)
                    .checked_mul(multiplier)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "length"))?;
                if byte[0] & 0x80 == 0 {
                    break;
                }
                multiplier = multiplier
                    .checked_mul(128)
                    .filter(|value| *value <= 128 * 128 * 128)
                    .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "length"))?;
            }
            let mut body = vec![0u8; length];
            reader.read_exact(&mut body).await?;
            Ok(Some((first[0], body)))
        }

        fn encode_packet(first: u8, body: &[u8]) -> Vec<u8> {
            let mut packet = vec![first];
            encode_length(body.len(), &mut packet);
            packet.extend_from_slice(body);
            packet
        }

        fn encode_publish(
            topic: &str,
            payload: &[u8],
            retain: bool,
            qos: u8,
            pkid: u16,
        ) -> Vec<u8> {
            let mut body = Vec::with_capacity(2 + topic.len() + payload.len() + 2);
            body.extend_from_slice(&(topic.len() as u16).to_be_bytes());
            body.extend_from_slice(topic.as_bytes());
            if qos > 0 {
                body.extend_from_slice(&pkid.to_be_bytes());
            }
            body.extend_from_slice(payload);
            let first = 0x30 | ((qos & 0x03) << 1) | u8::from(retain);
            encode_packet(first, &body)
        }

        fn encode_length(mut length: usize, output: &mut Vec<u8>) {
            loop {
                let mut byte = (length % 128) as u8;
                length /= 128;
                if length > 0 {
                    byte |= 0x80;
                }
                output.push(byte);
                if length == 0 {
                    break;
                }
            }
        }
    }

    async fn wait_for(mut predicate: impl FnMut() -> bool, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if predicate() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        predicate()
    }

    async fn wait_ready(status: &Arc<RwLock<Status>>) {
        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await,
            "agent never became ready"
        );
    }

    /// Assert the exact serialized shutdown-notification request shape. The
    /// Agent must send a reviewed reason, never rendered user text.
    #[cfg(unix)]
    fn assert_shutdown_frame(frame: &JsonValue, expected: ShutdownReason) {
        assert_eq!(frame["op"], "notify_shutdown");
        let reason: ShutdownReason =
            serde_json::from_value(frame["reason"].clone()).expect("reviewed shutdown reason");
        assert_eq!(reason, expected);
        assert_eq!(
            frame.as_object().expect("frame object").len(),
            2,
            "shutdown frame must contain only op and reason"
        );
        assert!(frame.get("title").is_none());
        assert!(frame.get("message").is_none());
    }

    fn responded(
        log: &[broker::Recorded],
        topics: &Topics,
        request_id: &str,
        status: &str,
        code: Option<&str>,
    ) -> bool {
        log.iter().any(|event| {
            if let broker::Recorded::Publish {
                topic,
                payload,
                retain: false,
                ..
            } = event
            {
                if topic != &topics.response {
                    return false;
                }
                let text = String::from_utf8_lossy(payload);
                text.contains(&format!(r#""request_id":"{request_id}""#))
                    && text.contains(&format!(r#""status":"{status}""#))
                    && code.is_none_or(|code| text.contains(&format!(r#""code":"{code}""#)))
            } else {
                false
            }
        })
    }

    fn published_offline(log: &[broker::Recorded], topics: &Topics) -> bool {
        log.iter().any(|event| {
            matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: true, .. }
                    if topic == &topics.availability
                        && payload == AVAILABILITY_OFFLINE.as_bytes()
            )
        })
    }

    #[cfg(unix)]
    mod companion {
        use super::*;
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
        use tokio::net::UnixListener;
        use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

        pub struct FakeCompanion {
            pub received: UnboundedReceiver<JsonValue>,
            pub task: tokio::task::JoinHandle<()>,
        }

        /// Bind the real Companion IPC endpoint in the private data directory
        /// and record the next `deliveries` notification frames. This exercises
        /// the production socket path, not an in-process shortcut.
        pub fn start(data_dir: &std::path::Path, deliveries: usize) -> FakeCompanion {
            use std::os::unix::fs::PermissionsExt;
            std::fs::create_dir_all(data_dir).expect("create data dir");
            std::fs::set_permissions(data_dir, std::fs::Permissions::from_mode(0o700))
                .expect("private data dir");
            let listener =
                UnixListener::bind(data_dir.join("notifier.sock")).expect("bind companion socket");
            let (sender, received): (UnboundedSender<_>, UnboundedReceiver<_>) =
                tokio::sync::mpsc::unbounded_channel();
            let task = tokio::spawn(async move {
                let mut delivered = 0;
                while delivered < deliveries {
                    let (stream, _) = listener.accept().await.expect("companion accept");
                    let (read_half, mut write_half) = stream.into_split();
                    let mut reader = BufReader::new(read_half);
                    let mut line = String::new();
                    reader
                        .read_line(&mut line)
                        .await
                        .expect("notification frame");
                    let value: JsonValue = serde_json::from_str(&line).expect("notification JSON");
                    match value["op"].as_str() {
                        // Readiness probes use the same endpoint; answer them
                        // without recording a notification.
                        Some("ping") => {}
                        Some("notify" | "notify_shutdown" | "notify_restart") => {
                            sender.send(value).expect("record notification");
                            delivered += 1;
                        }
                        other => panic!("unexpected Companion request: {other:?}"),
                    }
                    write_half
                        .write_all(b"{\"ok\":true,\"status\":null,\"error\":null}\n")
                        .await
                        .expect("reply");
                    write_half.flush().await.expect("flush");
                }
            });
            FakeCompanion { received, task }
        }
    }

    fn power_config(directory: &tempfile::TempDir, port: u16, mock: bool) -> Config {
        let mut config = Config::default();
        config.device.data_dir = directory.path().join("data");
        config.mqtt.host = "127.0.0.1".into();
        config.mqtt.port = port;
        config.mqtt.keep_alive_secs = 5;
        config.shutdown.enabled = true;
        config.shutdown.mock = mock;
        config.notifications.enabled = false;
        config
    }

    fn command_json(request_id: &str, action: &str) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "v": 1,
            "request_id": request_id,
            "action": action,
            "expires_at": unix_now() + 60,
        }))
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_connection_authenticates_without_mqtt_side_effects() {
        let broker = broker::TestBroker::start().await;
        let mut config = Config::default();
        config.mqtt.host = "127.0.0.1".into();
        config.mqtt.port = broker.addr.port();
        config.mqtt.keep_alive_secs = 5;
        config.mqtt.username = Some("test-user".into());
        config.mqtt.password = Some("fictional-test-probe-secret".into());
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();

        tokio::time::timeout(Duration::from_secs(10), test_connection(&config))
            .with_subscriber(subscriber)
            .await
            .expect("test_connection completed")
            .expect("test_connection succeeded");
        let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        assert!(output.contains("MQTT connection attempt"));
        assert!(output.contains("MQTT connection established (CONNACK)"));
        assert!(output.contains("MQTT DISCONNECT sent"));
        assert!(!output.contains("fictional-test-probe-secret"));

        let log = broker.log();
        let connects: Vec<&str> = log
            .iter()
            .filter_map(|event| match event {
                broker::Recorded::Connect { client_id } => Some(client_id.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(connects.len(), 1);
        assert!(connects[0].starts_with("cloverlink-test-"));
        assert_ne!(connects[0], client_id("abc123"));
        assert!(
            wait_for(
                || broker
                    .log()
                    .iter()
                    .any(|event| matches!(event, broker::Recorded::Disconnect)),
                Duration::from_secs(2)
            )
            .await,
            "probe must disconnect"
        );
        assert!(
            !log.iter().any(|event| matches!(
                event,
                broker::Recorded::Subscribe { .. } | broker::Recorded::Publish { .. }
            )),
            "probe must not subscribe or publish"
        );
        assert!(
            !log.iter()
                .any(|event| matches!(event, broker::Recorded::Will { .. }))
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn run_orders_discovery_before_online_and_stops_cleanly() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = Config::default();
        config.device.data_dir = directory.path().join("data");
        config.mqtt.host = "127.0.0.1".into();
        config.mqtt.port = broker.addr.port();
        config.mqtt.keep_alive_secs = 5;
        config.shutdown.enabled = true;
        config.shutdown.mock = true;
        config.notifications.enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 2);

        let id = "devabc123".to_owned();
        let topics = Topics::new(&config, &id);
        let discovery = discovery_messages(&config, &id);
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(config.clone(), id.clone(), status.clone(), stop_rx));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await,
            "agent never became ready"
        );

        let log = broker.log();
        let online_index = log
            .iter()
            .position(|event| {
                matches!(
                    event,
                    broker::Recorded::Publish { topic, payload, retain: true, qos, .. }
                        if topic == &topics.availability
                            && payload == AVAILABILITY_ONLINE.as_bytes()
                            && *qos == 1
                )
            })
            .expect("online availability published");
        let subscribe_index = log
            .iter()
            .position(|event| {
                matches!(
                    event,
                    broker::Recorded::Subscribe { topic, qos, .. }
                        if topic == &topics.command && *qos == 1
                )
            })
            .expect("command subscription at QoS 1");
        assert!(subscribe_index < online_index, "subscribe before online");

        for message in &discovery {
            let index = log
                .iter()
                .position(|event| {
                    matches!(
                        event,
                        broker::Recorded::Publish { topic, retain: true, qos, .. }
                            if topic == &message.topic && *qos == 1
                    )
                })
                .unwrap_or_else(|| panic!("missing discovery topic {}", message.topic));
            assert!(index < online_index, "discovery before online");
        }

        // HA birth refreshes discovery without changing readiness.
        let discovery_count = |log: &[broker::Recorded]| {
            log.iter()
                .filter(|event| matches!(event, broker::Recorded::Publish { topic, .. } if discovery.iter().any(|m| &m.topic == topic)))
                .count()
        };
        let before_birth = discovery_count(&log);
        broker.publish("homeassistant/status", b"online", false);
        assert!(
            wait_for(
                || discovery_count(&broker.log()) > before_birth,
                Duration::from_secs(2)
            )
            .await,
            "birth message did not refresh discovery"
        );

        // Mock shutdown: accepted, Companion notified, succeeded. It must not
        // publish offline or call the power backend.
        broker.publish(
            &topics.command,
            &command_json("req-00000001", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(&broker.log(), &topics, "req-00000001", "succeeded", None),
                Duration::from_secs(3)
            )
            .await,
            "mock shutdown did not succeed"
        );
        let frame = tokio::time::timeout(Duration::from_secs(2), companion.received.recv())
            .await
            .expect("mock shutdown notification")
            .expect("recorded notification");
        assert_shutdown_frame(&frame, ShutdownReason::Mock);

        let log = broker.log();
        assert!(
            !published_offline(&log, &topics),
            "mock shutdown must not publish offline"
        );
        assert!(status.read().await.mqtt_connected);

        // A distinct sequential mock request is another active action, not a
        // power retry. It must notify even inside the old cooldown window.
        broker.publish(
            &topics.command,
            &command_json("req-00000002", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(&broker.log(), &topics, "req-00000002", "succeeded", None),
                Duration::from_secs(2)
            )
            .await,
            "a second sequential mock request must notify again"
        );
        let frame = companion
            .received
            .recv()
            .await
            .expect("second mock notification");
        assert_shutdown_frame(&frame, ShutdownReason::Mock);

        // A QoS 1 style redelivery of the same request must not execute twice.
        broker.publish(
            &topics.command,
            &command_json("req-00000001", "shutdown"),
            false,
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            companion.received.try_recv().is_err(),
            "duplicate request_id executed the mock notification again"
        );
        assert!(
            responded(
                &broker.log(),
                &topics,
                "req-00000001",
                "failed",
                Some("duplicate_request")
            ),
            "duplicate request must be reported without executing again"
        );

        stop_tx.send(true).expect("stop signal");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exited")
            .expect("run task")
            .expect("run result");

        assert!(
            wait_for(
                || broker
                    .log()
                    .iter()
                    .any(|event| matches!(event, broker::Recorded::Disconnect)),
                Duration::from_secs(2)
            )
            .await,
            "broker did not observe the clean DISCONNECT"
        );
        let log = broker.log();
        let last_availability = log.iter().rev().find(|event| {
            matches!(
                event,
                broker::Recorded::Publish { topic, .. } if topic == &topics.availability
            )
        });
        assert!(matches!(
            last_availability,
            Some(broker::Recorded::Publish { payload, retain: true, .. })
                if payload == AVAILABILITY_OFFLINE.as_bytes()
        ));
        assert!(
            log.iter()
                .any(|event| matches!(event, broker::Recorded::Disconnect)),
            "confirmed offline must be followed by MQTT DISCONNECT"
        );
        assert!(
            !log.iter()
                .any(|event| matches!(event, broker::Recorded::Will { .. })),
            "clean disconnect must not trigger the last will"
        );
        assert!(!status.read().await.running);
        assert!(!status.read().await.mqtt_connected);
    }

    /// Non-Unix companion to the lifecycle test: this only asserts the broker
    /// observations that do not need desktop IPC, so the protocol QoS checks
    /// stay compiled and meaningful on every target.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn broker_records_command_subscription_and_publish_qos() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = Config::default();
        config.device.data_dir = directory.path().join("data");
        config.mqtt.host = "127.0.0.1".into();
        config.mqtt.port = broker.addr.port();
        config.mqtt.keep_alive_secs = 5;
        config.shutdown.enabled = false;
        config.notifications.enabled = false;

        let id = "qoscheck".to_owned();
        let topics = Topics::new(&config, &id);
        let discovery = discovery_messages(&config, &id);
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(config, id, status.clone(), stop_rx));

        wait_ready(&status).await;

        let log = broker.log();
        assert!(
            log.iter().any(|event| matches!(
                event,
                broker::Recorded::Subscribe { topic, qos }
                    if topic == &topics.command && *qos == 1
            )),
            "command subscription must be recorded at QoS 1"
        );
        assert!(
            log.iter().any(|event| matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: true, qos }
                    if topic == &topics.availability
                        && payload == AVAILABILITY_ONLINE.as_bytes()
                        && *qos == 1
            )),
            "online availability must be recorded as retained QoS 1"
        );
        for message in &discovery {
            assert!(
                log.iter().any(|event| matches!(
                    event,
                    broker::Recorded::Publish { topic, retain: true, qos, .. }
                        if topic == &message.topic && *qos == 1
                )),
                "retained discovery publish missing at QoS 1: {}",
                message.topic
            );
        }

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    // The current-thread runtime keeps the local tracing subscriber installed
    // while polling the Agent's spawned event loop, without a global subscriber
    // or changes to production task instrumentation.
    #[tokio::test]
    async fn agent_reconnect_logs_attempts_connacks_and_safe_retry_category() {
        let logs = CapturedLogs::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::INFO)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), true);
        config.shutdown.enabled = false;
        config.mqtt.username = Some("test-user".into());
        config.mqtt.password = Some("fictional-reconnect-secret".into());
        let topics = Topics::new(&config, "reconnectlogs");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(config, "reconnectlogs".into(), status.clone(), stop_rx));

        wait_ready(&status).await;
        broker.disconnect_clients();
        let reconnected = wait_for(
            || {
                let connects = broker
                    .log()
                    .iter()
                    .filter(|event| matches!(event, broker::Recorded::Connect { .. }))
                    .count();
                let ready = status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false);
                connects >= 2 && ready
            },
            Duration::from_secs(8),
        )
        .await;

        // Always stop the Agent before assertions, including a failed reconnect,
        // so a test failure does not leave its event-loop task retrying.
        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        assert!(reconnected, "agent must reconnect and become ready again");

        let output = String::from_utf8(logs.0.lock().unwrap().clone()).unwrap();
        let attempts: Vec<_> = output
            .lines()
            .filter(|line| line.contains("MQTT connection attempt"))
            .collect();
        let connected: Vec<_> = output
            .lines()
            .filter(|line| line.contains("MQTT connection established (CONNACK)"))
            .collect();
        assert!(
            attempts.len() >= 2,
            "initial and reconnect attempts missing"
        );
        assert!(
            connected.len() >= 2,
            "initial and reconnect CONNACKs missing"
        );
        assert!(
            attempts
                .iter()
                .chain(&connected)
                .all(|line| line.contains("INFO") && line.contains("purpose=\"agent\""))
        );
        assert!(output.lines().any(|line| {
            line.contains("INFO")
                && line.contains("purpose=\"agent\"")
                && line.contains("MQTT connection lost; retrying with backoff")
                // rumqttc wraps an established socket's EOF in MqttState,
                // currently mapped to the stable, non-sensitive "other" kind.
                && line.contains("kind=\"other\"")
                && line.contains("retry_ms=")
        }));
        assert!(output.matches("MQTT ready:").count() >= 2);
        assert!(!output.contains("fictional-reconnect-secret"));
        assert!(!output.contains(&topics.command));
        assert!(!output.contains("\"mqtt_connected\""));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_without_offline_puback_drops_connection_for_lwt() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = Config::default();
        config.device.data_dir = directory.path().join("data");
        config.mqtt.host = "127.0.0.1".into();
        config.mqtt.port = broker.addr.port();
        config.mqtt.keep_alive_secs = 5;
        config.shutdown.enabled = false;
        config.notifications.enabled = false;

        let topics = Topics::new(&config, "ltwdev01");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let task = tokio::spawn(run(config, "ltwdev01".into(), status.clone(), stop_rx));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await,
            "agent never became ready"
        );

        broker.withhold_offline_ack(true);
        stop_tx.send(true).expect("stop signal");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exited")
            .expect("run task")
            .expect("run result");

        assert!(
            wait_for(
                || broker
                    .log()
                    .iter()
                    .any(|event| matches!(event, broker::Recorded::Will { .. })),
                Duration::from_secs(2)
            )
            .await,
            "abnormal close must let the broker publish the last will"
        );
        let log = broker.log();
        assert!(
            !log.iter()
                .any(|event| matches!(event, broker::Recorded::Disconnect)),
            "unconfirmed offline must not send DISCONNECT"
        );
        assert!(log.iter().any(|event| matches!(
            event,
            broker::Recorded::Will { topic, payload, retain: true }
                if topic == &topics.availability && payload == AVAILABILITY_OFFLINE.as_bytes()
        )));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_checks_its_own_enable_switch() {
        for (enabled, code, expected_calls) in [
            (false, "restart_disabled", 0),
            (true, "power_action_failed", 1),
        ] {
            let broker = broker::TestBroker::start().await;
            let directory = tempfile::tempdir().unwrap();
            let mut config = power_config(&directory, broker.addr.port(), false);
            config.shutdown.restart_enabled = enabled;
            let topics = Topics::new(&config, "restart1");
            let status = Arc::new(RwLock::new(Status::default()));
            let (stop_tx, stop_rx) = watch::channel(false);
            let power = FakePower::new(true);
            let task = tokio::spawn(run_with_power(
                config,
                "restart1".into(),
                status.clone(),
                stop_rx,
                Arc::new(power.clone()),
            ));
            wait_ready(&status).await;
            broker.publish(
                &topics.command,
                &command_json("req-0000restart", "restart"),
                false,
            );
            assert!(
                wait_for(
                    || responded(
                        &broker.log(),
                        &topics,
                        "req-0000restart",
                        "failed",
                        Some(code)
                    ),
                    Duration::from_secs(3)
                )
                .await
            );
            assert_eq!(power.calls(), expected_calls);
            assert_eq!(power.restarts.load(Ordering::SeqCst), expected_calls);
            if expected_calls == 0 {
                assert!(!published_offline(&broker.log(), &topics));
            }
            stop_tx.send_replace(true);
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap()
                .unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_power_failure_returns_failed_and_restores_online() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let config = power_config(&directory, broker.addr.port(), false);
        let topics = Topics::new(&config, "powerfail1");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(true);
        let task = tokio::spawn(run_with_power(
            config,
            "powerfail1".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000101", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || broker.log().iter().any(|event| matches!(
                    event,
                    broker::Recorded::Publish { topic, payload, retain: false, .. }
                        if topic == &topics.response
                            && String::from_utf8_lossy(payload).contains(r#""status":"failed""#)
                            && String::from_utf8_lossy(payload).contains(r#""code":"power_action_failed""#)
                )),
                Duration::from_secs(3)
            )
            .await,
            "platform failure must produce a failed response"
        );
        assert_eq!(power.calls(), 1, "the injected backend was called once");
        assert!(
            wait_for(
                || {
                    let log = broker.log();
                    let online = log
                        .iter()
                        .filter(|event| matches!(
                            event,
                            broker::Recorded::Publish { topic, payload, retain: true, .. }
                                if topic == &topics.availability && payload == AVAILABILITY_ONLINE.as_bytes()
                        ))
                        .count();
                    online >= 2
                },
                Duration::from_secs(2)
            )
            .await,
            "failed real power must restore online availability"
        );
        assert!(
            status
                .read()
                .await
                .last_error
                .as_deref()
                .is_some_and(|error| error == "power action failed")
        );

        broker.publish(
            &topics.command,
            &command_json("req-00000111", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000111",
                    "failed",
                    Some("already_in_progress")
                ),
                Duration::from_secs(2)
            )
            .await
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000101", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000101",
                    "failed",
                    Some("duplicate_request")
                ),
                Duration::from_secs(2)
            )
            .await
        );
        assert_eq!(
            power.calls(),
            1,
            "neither cooldown nor QoS replay may retry power"
        );

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disabled_shutdown_fails_without_offline_or_backend_call() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), false);
        config.shutdown.enabled = false;
        let topics = Topics::new(&config, "powerdisabled");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "powerdisabled".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000102", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || broker.log().iter().any(|event| matches!(
                    event,
                    broker::Recorded::Publish { topic, payload, retain: false, .. }
                        if topic == &topics.response
                            && String::from_utf8_lossy(payload).contains(r#""status":"failed""#)
                            && String::from_utf8_lossy(payload).contains(r#""code":"shutdown_disabled""#)
                )),
                Duration::from_secs(3)
            )
            .await,
            "disabled shutdown must fail"
        );
        assert_eq!(power.calls(), 0, "the backend must not be called");
        let log = broker.log();
        assert!(
            !log.iter().any(|event| matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: true, .. }
                    if topic == &topics.availability && payload == AVAILABILITY_OFFLINE.as_bytes()
            )),
            "disabled shutdown request must not publish offline"
        );
        assert!(
            !log.iter().any(|event| matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: false, .. }
                    if topic == &topics.response
                        && String::from_utf8_lossy(payload).contains(r#""status":"accepted""#)
            )),
            "disabled shutdown request must not be announced as accepted"
        );

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_power_success_keeps_gate_closed_against_birth_refresh() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let config = power_config(&directory, broker.addr.port(), false);
        let topics = Topics::new(&config, "powersuccess");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config.clone(),
            "powersuccess".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000103", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || broker.log().iter().any(|event| matches!(
                    event,
                    broker::Recorded::Publish { topic, payload, retain: true, .. }
                        if topic == &topics.availability && payload == AVAILABILITY_OFFLINE.as_bytes()
                )),
                Duration::from_secs(3)
            )
            .await,
            "accepted shutdown publishes retained offline"
        );
        assert!(
            wait_for(|| power.calls() == 1, Duration::from_secs(2)).await,
            "the injected backend should be called after offline is confirmed"
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000113", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000113",
                    "failed",
                    Some("already_in_progress")
                ),
                Duration::from_secs(2)
            )
            .await
        );
        broker.publish(
            &topics.command,
            &command_json("req-00000103", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000103",
                    "failed",
                    Some("duplicate_request")
                ),
                Duration::from_secs(2)
            )
            .await
        );
        assert_eq!(power.calls(), 1, "submitted power must never reenter");

        let online_before = broker
            .log()
            .iter()
            .filter(|event| matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: true, .. }
                    if topic == &topics.availability && payload == AVAILABILITY_ONLINE.as_bytes()
            ))
            .count();
        broker.publish(&config.discovery.birth_topic, b"online", false);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let online_after = broker
            .log()
            .iter()
            .filter(|event| matches!(
                event,
                broker::Recorded::Publish { topic, payload, retain: true, .. }
                    if topic == &topics.availability && payload == AVAILABILITY_ONLINE.as_bytes()
            ))
            .count();
        assert_eq!(
            online_before, online_after,
            "birth refresh must not overwrite offline while the power action is pending"
        );

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_cancels_accepted_power_before_the_platform_call() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let config = power_config(&directory, broker.addr.port(), false);
        let topics = Topics::new(&config, "powercancel");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "powercancel".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        assert!(
            wait_for(
                || status
                    .try_read()
                    .map(|state| state.mqtt_connected)
                    .unwrap_or(false),
                Duration::from_secs(5)
            )
            .await
        );
        broker.withhold_offline_ack(true);
        broker.publish(
            &topics.command,
            &command_json("req-00000104", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || broker.log().iter().any(|event| matches!(
                    event,
                    broker::Recorded::Publish { topic, payload, retain: false, .. }
                        if topic == &topics.response
                            && String::from_utf8_lossy(payload).contains(r#""status":"accepted""#)
                )),
                Duration::from_secs(2)
            )
            .await,
            "shutdown must be accepted before the cancellation window"
        );
        stop_tx.send(true).expect("stop");

        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        assert_eq!(
            power.calls(),
            0,
            "an accepted command must not reach the backend after stop"
        );
    }

    #[tokio::test]
    async fn run_rejects_an_invalid_configuration() {
        let mut config = Config::default();
        config.mqtt.host = "bad/host".into();
        let status = Arc::new(RwLock::new(Status::default()));
        let (_stop_tx, stop_rx) = watch::channel(false);
        let error = run(config, "abc123".into(), status, stop_rx)
            .await
            .expect_err("invalid configuration must fail");
        assert!(format!("{error:#}").contains("invalid configuration"));
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mock_shutdown_notifies_companion_without_power_or_offline() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), true);
        config.notifications.enabled = true;
        config.shutdown.restart_enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 2);

        let topics = Topics::new(&config, "mocknotify");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config.clone(),
            "mocknotify".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;

        broker.publish(
            &topics.command,
            &command_json("req-00000201", "shutdown"),
            false,
        );
        let frame = tokio::time::timeout(Duration::from_secs(3), companion.received.recv())
            .await
            .expect("companion notification")
            .expect("recorded notification");
        assert_shutdown_frame(&frame, ShutdownReason::Mock);
        assert!(
            wait_for(
                || responded(&broker.log(), &topics, "req-00000201", "succeeded", None),
                Duration::from_secs(3)
            )
            .await,
            "mock shutdown must report succeeded after the notification"
        );
        assert_eq!(power.calls(), 0, "mock shutdown must not call power");
        assert!(
            !published_offline(&broker.log(), &topics),
            "mock shutdown must not publish offline"
        );
        assert!(status.read().await.notification_available);

        // A new sequential action just after success must notify again.
        broker.publish(
            &topics.command,
            &command_json("req-00000202", "restart"),
            false,
        );
        assert!(
            wait_for(
                || responded(&broker.log(), &topics, "req-00000202", "succeeded", None),
                Duration::from_secs(2)
            )
            .await,
            "mock restart must be available after a simulated shutdown"
        );
        let frame = companion
            .received
            .recv()
            .await
            .expect("second mock notification");
        assert_eq!(frame, json!({"op":"notify_restart", "reason":"mock"}));

        // MQTT redelivery is not an active action and must not notify again.
        broker.publish(
            &topics.command,
            &command_json("req-00000202", "restart"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000202",
                    "failed",
                    Some("duplicate_request")
                ),
                Duration::from_secs(3)
            )
            .await,
            "mock redelivery must stay duplicate"
        );
        assert!(companion.received.try_recv().is_err());
        assert_eq!(power.calls(), 0);
        assert!(!published_offline(&broker.log(), &topics));

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        tokio::time::timeout(Duration::from_secs(2), companion.task)
            .await
            .expect("companion finished")
            .expect("companion task");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mock_shutdown_without_companion_reports_notification_failed() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), true);
        config.notifications.enabled = true;
        // No Companion is listening on the notifier endpoint.

        let topics = Topics::new(&config, "mocknocomp");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "mocknocomp".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;

        broker.publish(
            &topics.command,
            &command_json("req-00000204", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000204",
                    "failed",
                    Some("notification_failed")
                ),
                Duration::from_secs(3)
            )
            .await,
            "a missing Companion must fail truthfully"
        );
        assert_eq!(power.calls(), 0);
        assert!(!published_offline(&broker.log(), &topics));
        {
            let guard = status.read().await;
            assert!(!guard.notification_available);
            assert_eq!(guard.last_error.as_deref(), Some("notification failed"));
        }

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disabled_shutdown_is_rejected_without_notification_or_power() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), true);
        config.shutdown.enabled = false;
        config.notifications.enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "disabled");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "disabled".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;

        broker.publish(
            &topics.command,
            &command_json("req-00000205", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000205",
                    "failed",
                    Some("shutdown_disabled")
                ),
                Duration::from_secs(2)
            )
            .await,
            "disabled shutdown must be rejected"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            companion.received.try_recv().is_err(),
            "disabled shutdown must not notify the Companion"
        );
        assert_eq!(power.calls(), 0);
        assert!(!published_offline(&broker.log(), &topics));

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        companion.task.abort();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn mock_shutdown_with_disabled_notifications_is_rejected_without_ipc() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let config = power_config(&directory, broker.addr.port(), true);
        assert!(!config.notifications.enabled);
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "notifoff");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "notifoff".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;

        broker.publish(
            &topics.command,
            &command_json("req-00000206", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000206",
                    "failed",
                    Some("notification_disabled")
                ),
                Duration::from_secs(2)
            )
            .await,
            "disabled notifications must reject mock shutdown"
        );
        assert!(
            !responded(&broker.log(), &topics, "req-00000206", "accepted", None),
            "a rejected mock shutdown must not be announced as accepted"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert!(
            companion.received.try_recv().is_err(),
            "disabled notifications must not reach the Companion"
        );
        assert_eq!(power.calls(), 0);
        assert!(!published_offline(&broker.log(), &topics));
        assert!(!status.read().await.notification_available);

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        companion.task.abort();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_power_failure_notification_does_not_change_the_failed_response() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), false);
        config.notifications.enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "powerfail2");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(true);
        let task = tokio::spawn(run_with_power(
            config,
            "powerfail2".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;
        broker.publish(
            &topics.command,
            &command_json("req-00000303", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000303",
                    "failed",
                    Some("power_action_failed")
                ),
                Duration::from_secs(3)
            )
            .await,
            "platform failure must remain a failed power response"
        );
        let frame = tokio::time::timeout(Duration::from_secs(3), companion.received.recv())
            .await
            .expect("power failure notification")
            .expect("recorded notification");
        assert_shutdown_frame(&frame, ShutdownReason::SystemFailure);
        assert!(
            !responded(&broker.log(), &topics, "req-00000303", "succeeded", None),
            "notification delivery must not turn the power failure into success"
        );
        assert_eq!(
            status.read().await.last_error.as_deref(),
            Some("power action failed")
        );
        assert_eq!(power.calls(), 1);

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn permission_denied_power_failure_is_classified_without_raw_details() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), false);
        config.notifications.enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "powerperm");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::permission_denied();
        let task = tokio::spawn(run_with_power(
            config,
            "powerperm".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;
        broker.publish(
            &topics.command,
            &command_json("req-00000304", "shutdown"),
            false,
        );
        let frame = tokio::time::timeout(Duration::from_secs(3), companion.received.recv())
            .await
            .expect("permission failure notification")
            .expect("recorded notification");
        assert_shutdown_frame(&frame, ShutdownReason::PermissionDenied);
        assert!(
            !frame.to_string().contains("simulated permission detail"),
            "raw platform error text must never reach the notification frame"
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000304",
                    "failed",
                    Some("power_action_failed")
                ),
                Duration::from_secs(3)
            )
            .await,
            "permission failure must keep the stable power failure code"
        );
        assert_eq!(
            status.read().await.last_error.as_deref(),
            Some("power action failed")
        );
        assert_eq!(power.calls(), 1);

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unreachable_failure_notification_does_not_mask_the_power_error() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), false);
        config.notifications.enabled = true;
        // No Companion is listening on the notifier endpoint.

        let topics = Topics::new(&config, "powernoipc");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(true);
        let task = tokio::spawn(run_with_power(
            config,
            "powernoipc".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;
        broker.publish(
            &topics.command,
            &command_json("req-00000305", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000305",
                    "failed",
                    Some("power_action_failed")
                ),
                Duration::from_secs(3)
            )
            .await,
            "unreachable notification must not change the failed power response"
        );
        // The response precedes the bounded notification attempt; give the
        // failed IPC connect time to settle without changing the power error.
        tokio::time::sleep(Duration::from_millis(300)).await;
        {
            let guard = status.read().await;
            assert_eq!(guard.last_error.as_deref(), Some("power action failed"));
            assert!(!guard.notification_available);
        }
        assert!(
            !responded(&broker.log(), &topics, "req-00000305", "succeeded", None),
            "an unreachable notification must not mask the power failure"
        );
        assert_eq!(power.calls(), 1);

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn real_power_failure_with_notifications_disabled_does_not_contact_companion() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let config = power_config(&directory, broker.addr.port(), false);
        assert!(!config.notifications.enabled);
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "powerquiet");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(true);
        let task = tokio::spawn(run_with_power(
            config,
            "powerquiet".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;
        broker.publish(
            &topics.command,
            &command_json("req-00000306", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(
                    &broker.log(),
                    &topics,
                    "req-00000306",
                    "failed",
                    Some("power_action_failed")
                ),
                Duration::from_secs(3)
            )
            .await,
            "disabled notifications must not change the power failure response"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(
            companion.received.try_recv().is_err(),
            "notifications.enabled=false must suppress failure notices"
        );

        stop_tx.send(true).expect("stop");
        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
        companion.task.abort();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stop_cancelling_an_accepted_power_notifies_failure_without_power() {
        let broker = broker::TestBroker::start().await;
        let directory = tempfile::tempdir().expect("temp dir");
        let mut config = power_config(&directory, broker.addr.port(), false);
        config.notifications.enabled = true;
        let mut companion = companion::start(&config.device.data_dir, 1);

        let topics = Topics::new(&config, "powerstop");
        let status = Arc::new(RwLock::new(Status::default()));
        let (stop_tx, stop_rx) = watch::channel(false);
        let power = FakePower::new(false);
        let task = tokio::spawn(run_with_power(
            config,
            "powerstop".into(),
            status.clone(),
            stop_rx,
            Arc::new(power.clone()),
        ));

        wait_ready(&status).await;
        broker.withhold_offline_ack(true);
        broker.publish(
            &topics.command,
            &command_json("req-00000307", "shutdown"),
            false,
        );
        assert!(
            wait_for(
                || responded(&broker.log(), &topics, "req-00000307", "accepted", None),
                Duration::from_secs(2)
            )
            .await,
            "shutdown must be accepted before the cancellation window"
        );
        // Let the handler reach the offline-confirmation wait, then cancel
        // while the shutdown flow still has time for a bounded notice.
        tokio::time::sleep(Duration::from_millis(500)).await;
        stop_tx.send(true).expect("stop");

        let frame = tokio::time::timeout(Duration::from_secs(3), companion.received.recv())
            .await
            .expect("cancelled power notification")
            .expect("recorded notification");
        assert_shutdown_frame(&frame, ShutdownReason::Cancelled);
        assert_eq!(
            power.calls(),
            0,
            "a cancelled accepted request must not reach the backend"
        );

        tokio::time::timeout(Duration::from_secs(8), task)
            .await
            .expect("run exits")
            .expect("task")
            .expect("run result");
    }
}
