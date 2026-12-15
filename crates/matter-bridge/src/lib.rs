//! Native Matter projection of a temperature observation stream from any backend.
#![recursion_limit = "256"]
// With cluster families left out, their (still compiled) types go unused.
#![cfg_attr(
    not(all(
        feature = "lighting",
        feature = "covers",
        feature = "climate",
        feature = "energy",
        feature = "air",
        feature = "measurements",
        feature = "buttons",
        feature = "radar",
        feature = "battery",
        feature = "modes",
        feature = "configuration"
    )),
    allow(dead_code, unused_imports, unused_variables)
)]
mod air;
mod battery;
mod stable_waker;
pub use battery::{Battery, PrimaryCell};
mod fan;
mod thermostat;
pub use fan::FanSequence;
pub use thermostat::{CalibrationRange, HeatCommand, HeatLimits, ThermostatCapabilities};
pub mod configuration;
mod meter;
pub mod modes;
mod notifications;
pub mod radar;
mod restore;
mod soil;
#[doc(hidden)]
pub use restore::verify_kv_state;
mod validity;
pub use air::AirSubstance;
pub use meter::{Accuracy, ElectricalMeasurement, ElectricalQuantity, PowerMode};
mod button;
mod cover;
pub use cover::{CoverCommand, CoverType};
mod detectors;
pub use detectors::Technology;
mod color;
pub use color::{ColorCommand, ColorFeatures, ColorLimits};
mod changes;
mod labels;
mod live;
pub use changes::{Applied, Reply, Update, Updates};
mod level;
pub use level::{LevelAction, LevelCommand};
mod identify;
mod local_identify;
pub use identify::Presentation;
mod command_scope;
#[cfg(feature = "groups-scenes")]
mod groups;
#[cfg(feature = "groups-scenes")]
mod groups_core;
mod model;
mod power;
pub use command_scope::{CommandPermit, Commands};
#[cfg(feature = "groups-scenes")]
mod scenes;
#[cfg(feature = "groups-scenes")]
mod scenes_core;
use anyhow::{Context, Result, ensure};
pub use button::Gesture;
pub use power::{CommandError, LightingCommand, Operation, PowerCommand, Receipt, Request};
use rs_matter::{
    BasicCommData, DevCommData,
    basic_info::BasicInfoConfig,
    crypto::{Crypto, default_crypto},
    dm::{
        devices::test::{DAC_PRIVKEY, TEST_DEV_ATT, TEST_DEV_DET},
        networks::eth::EthNetwork,
    },
    pairing::{Spake2pVerifierPassword, Spake2pVerifierPasswordRef},
    persist::KvBlobStore,
    stack::{MatterStack, eth::EthernetDriver},
    utils::init::InitMaybeUninit,
};
use std::collections::BTreeMap;
use std::time::{Duration, Instant};
use tokio::sync::watch;

#[derive(Clone, Copy)]
pub struct Sample {
    pub value: Option<i64>,
    pub received: Instant,
}

pub type AttributePath = (u16, u32, u32);
/// One ordered projection snapshot. A receipt identifies the revision that
/// contains its confirmed device observations.
#[derive(Default, Clone)]
pub struct Samples {
    revision: u64,
    values: BTreeMap<AttributePath, Sample>,
    activity: BTreeMap<u16, Instant>,
    invalidated: BTreeMap<u16, Instant>,
    transitions: BTreeMap<(u16, u32), Instant>,
    source_driven: std::collections::BTreeSet<u16>,
    unknown: std::collections::BTreeSet<u16>,
    /// Endpoints of peers that report only on change, so their silence is
    /// normal. They become unreachable only through a network
    /// membership event (leave or retirement), never through quiet time.
    quiet: std::collections::BTreeSet<u16>,
    /// When a delivery to the endpoint's peer last failed. Any later activity
    /// or sample is newer evidence and makes it reachable again.
    unreachable: BTreeMap<u16, Instant>,
}
impl Samples {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }
    /// A backend-admitted transition, used only to classify reporting readiness.
    /// It never establishes a physical value or schedules work.
    pub fn mark_transition(&mut self, endpoint: u16, cluster: u32, at: Instant) {
        if self.accepts(endpoint, at)
            && self
                .transitions
                .get(&(endpoint, cluster))
                .is_none_or(|old| *old < at)
        {
            self.transitions.insert((endpoint, cluster), at);
        }
    }
    pub(crate) fn transition(&self, endpoint: u16, cluster: u32) -> Option<Instant> {
        self.transitions.get(&(endpoint, cluster)).copied()
    }
    /// Liveness of `endpoint` follows its source instead of a freshness timeout:
    /// it is reachable while it has a value and is not marked unknown, and its
    /// values never expire. Used where the source reports loss explicitly (an
    /// alarm panel's zone status, for example).
    pub fn set_source_driven(&mut self, endpoint: u16) {
        self.source_driven.insert(endpoint);
    }
    pub fn is_source_driven(&self, endpoint: u16) -> bool {
        self.source_driven.contains(&endpoint)
    }
    /// The source no longer knows a source-driven endpoint's state. It becomes
    /// unreachable and keeps its last values until the next insert for it.
    pub fn mark_unknown(&mut self, endpoint: u16) {
        if self.unknown.insert(endpoint) {
            self.revision = self
                .revision
                .checked_add(1)
                .expect("observation revision exhausted");
        }
    }
    pub fn insert(&mut self, path: AttributePath, sample: Sample) -> Option<Sample> {
        if !self.accepts(path.0, sample.received) {
            return None;
        }
        self.unknown.remove(&path.0);
        self.revision = self
            .revision
            .checked_add(1)
            .expect("observation revision exhausted");
        self.values.insert(path, sample)
    }
    pub fn accepts(&self, endpoint: u16, received: Instant) -> bool {
        self.invalidated
            .get(&endpoint)
            .is_none_or(|&at| received >= at)
    }
    /// A verified physical peer can keep several endpoints alive without changing
    /// any value or its observation timestamp.
    pub fn mark_active(&mut self, endpoint: u16, at: Instant) {
        if !self.accepts(endpoint, at) || self.activity.get(&endpoint).is_some_and(|&old| old >= at)
        {
            return;
        }
        self.activity.insert(endpoint, at);
        self.revision = self
            .revision
            .checked_add(1)
            .expect("observation revision exhausted");
    }
    /// When each endpoint was last confirmed active, if it was.
    pub fn activity(&self) -> impl Iterator<Item = (u16, Instant)> + '_ {
        self.activity.iter().map(|(&ep, &at)| (ep, at))
    }
    pub fn invalidate_endpoint(&mut self, endpoint: u16, at: Instant) {
        if self
            .invalidated
            .get(&endpoint)
            .is_some_and(|&old| old >= at)
        {
            return;
        }
        self.invalidated.insert(endpoint, at);
        self.activity
            .retain(|&ep, seen| ep != endpoint || *seen > at);
        self.transitions
            .retain(|&(ep, _), seen| ep != endpoint || *seen > at);
        self.values
            .retain(|&(ep, _, _), sample| ep != endpoint || sample.received >= at);
        self.revision = self
            .revision
            .checked_add(1)
            .expect("observation revision exhausted");
    }
    /// Mark endpoints whose peer reports only on change; see `quiet`.
    pub fn set_quiet(&mut self, endpoints: impl IntoIterator<Item = u16>) {
        self.quiet.extend(endpoints);
        self.revision = self
            .revision
            .checked_add(1)
            .expect("observation revision exhausted");
    }
    pub fn is_quiet(&self, endpoint: u16) -> bool {
        self.quiet.contains(&endpoint)
    }
    /// A frame to this endpoint's peer was not delivered (no APS
    /// acknowledgement). Values are kept; only reachability changes.
    pub fn mark_unreachable(&mut self, endpoint: u16, at: Instant) {
        if self
            .unreachable
            .get(&endpoint)
            .is_some_and(|&old| old >= at)
        {
            return;
        }
        self.unreachable.insert(endpoint, at);
        self.revision = self
            .revision
            .checked_add(1)
            .expect("observation revision exhausted");
    }
    fn heard_since(&self, endpoint: u16, at: Instant) -> bool {
        self.activity.get(&endpoint).is_some_and(|&seen| seen > at)
            || self
                .values
                .iter()
                .any(|(&(ep, _, _), sample)| ep == endpoint && sample.received > at)
    }
    pub fn reachable(&self, endpoint: u16, now: Instant, freshness: Duration) -> bool {
        if let Some(&failed) = self.unreachable.get(&endpoint)
            && !self.heard_since(endpoint, failed)
        {
            return false;
        }
        if self.quiet.contains(&endpoint) {
            // Invalidation already discarded everything older than the event,
            // so anything left was heard after the peer last (re)joined.
            return self.activity.contains_key(&endpoint)
                || self.values.keys().any(|&(ep, _, _)| ep == endpoint);
        }
        if self.source_driven.contains(&endpoint) {
            return !self.unknown.contains(&endpoint)
                && self.values.keys().any(|&(ep, _, _)| ep == endpoint);
        }
        if let Some(&active) = self.activity.get(&endpoint) {
            return active + freshness > now;
        }
        if self.invalidated.contains_key(&endpoint) {
            return false;
        }
        self.values
            .iter()
            .any(|(&(ep, _, _), sample)| ep == endpoint && sample.received + freshness > now)
    }
    pub(crate) fn activity_deadline(&self, now: Instant, freshness: Duration) -> Option<Instant> {
        let explicit = self
            .activity
            .iter()
            .filter(|(ep, _)| !self.quiet.contains(ep))
            .map(|(_, &at)| at);
        let inferred = self.values.iter().filter_map(|(&(ep, _, _), sample)| {
            (!self.activity.contains_key(&ep)
                && !self.invalidated.contains_key(&ep)
                && !self.source_driven.contains(&ep)
                && !self.quiet.contains(&ep))
            .then_some(sample.received)
        });
        explicit
            .chain(inferred)
            .map(|at| at + freshness)
            .filter(|at| *at > now)
            .min()
    }
}
impl std::ops::Deref for Samples {
    type Target = BTreeMap<AttributePath, Sample>;
    fn deref(&self) -> &Self::Target {
        &self.values
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    ModeSelect,
    DeviceConfiguration(u32),
    SoilMoisture(Accuracy),
    HeatThermostat(HeatLimits),
    Thermostat(ThermostatCapabilities),
    Fan(FanSequence),
    AcActivePower(Accuracy),
    AcVoltage(Accuracy),
    CumulativeImportedEnergy(Accuracy),
    CumulativeExportedEnergy(Accuracy),
    ElectricalMeasurement(ElectricalMeasurement),
    Air(AirSubstance),
    PositionAwareCover(CoverType),
    Contact,
    WaterLeak,
    Occupancy(Technology),
    Temperature,
    Humidity,
    Illuminance,
    Pressure,
    Flow,
    Button,
    OnOffLight,
    DimmableLight,
    ColorTemperatureLight(ColorLimits),
    ExtendedColorLight(ColorFeatures),
    DimmableOutlet,
    Outlet,
}

impl Kind {
    fn supports_scenes(self) -> bool {
        matches!(
            self,
            Self::OnOffLight
                | Self::DimmableLight
                | Self::ColorTemperatureLight(_)
                | Self::ExtendedColorLight(_)
                | Self::Outlet
                | Self::DimmableOutlet
        )
    }

    pub fn measurement(cluster: u32) -> Option<Self> {
        Some(match cluster {
            0x0400 => Self::Illuminance,
            0x0402 => Self::Temperature,
            0x0403 => Self::Pressure,
            0x0404 => Self::Flow,
            0x0405 => Self::Humidity,
            _ => return None,
        })
    }
    pub fn dimmable(self) -> bool {
        matches!(
            self,
            Self::DimmableLight
                | Self::ColorTemperatureLight(_)
                | Self::ExtendedColorLight(_)
                | Self::DimmableOutlet
        )
    }
    pub fn meter(self) -> Option<((u32, u32), Accuracy)> {
        Some(match self {
            Self::AcActivePower(a) => ((0x90, 8), a),
            Self::ElectricalMeasurement(m) => ((0x90, m.quantity.attribute()), m.accuracy),
            Self::CumulativeImportedEnergy(a) => ((0x91, 1), a),
            Self::CumulativeExportedEnergy(a) => ((0x91, 2), a),
            _ => return None,
        })
    }
    pub fn electrical(self) -> bool {
        self.meter().is_some()
            || matches!(
                self,
                Self::Outlet | Self::DimmableOutlet | Self::AcVoltage(_)
            )
    }
    pub fn color(self) -> Option<ColorFeatures> {
        match self {
            Self::ColorTemperatureLight(v) => Some(v.into()),
            Self::ExtendedColorLight(v) => Some(v),
            _ => None,
        }
    }
    /// Whether this build carries the handlers this kind needs.
    pub fn available(self) -> bool {
        match self {
            Self::Contact | Self::WaterLeak | Self::Occupancy(_) => true,
            Self::ModeSelect => cfg!(feature = "modes"),
            Self::DeviceConfiguration(_) => cfg!(feature = "configuration"),
            Self::SoilMoisture(_)
            | Self::Temperature
            | Self::Humidity
            | Self::Illuminance
            | Self::Pressure
            | Self::Flow => cfg!(feature = "measurements"),
            Self::HeatThermostat(_) | Self::Thermostat(_) | Self::Fan(_) => {
                cfg!(feature = "climate")
            }
            Self::AcActivePower(_)
            | Self::AcVoltage(_)
            | Self::CumulativeImportedEnergy(_)
            | Self::CumulativeExportedEnergy(_)
            | Self::ElectricalMeasurement(_) => cfg!(feature = "energy"),
            Self::Air(_) => cfg!(feature = "air"),
            Self::PositionAwareCover(_) => cfg!(feature = "covers"),
            Self::Button => cfg!(feature = "buttons"),
            Self::OnOffLight
            | Self::DimmableLight
            | Self::ColorTemperatureLight(_)
            | Self::ExtendedColorLight(_)
            | Self::DimmableOutlet
            | Self::Outlet => cfg!(feature = "lighting"),
        }
    }
    pub fn cluster(self) -> u32 {
        match self {
            Self::DeviceConfiguration(_) => configuration::CLUSTER_ID,
            Self::ModeSelect => 0x50,
            Self::SoilMoisture(_) => 0x430,
            Self::HeatThermostat(_) | Self::Thermostat(_) => 0x201,
            Self::Fan(_) => 0x202,
            Self::AcActivePower(_) | Self::AcVoltage(_) | Self::ElectricalMeasurement(_) => 0x90,
            Self::CumulativeImportedEnergy(_) | Self::CumulativeExportedEnergy(_) => 0x91,
            Self::Air(substance) => substance.cluster(),
            Self::PositionAwareCover(_) => 0x0102,
            Self::Contact | Self::WaterLeak => 0x0045,
            Self::Occupancy(_) => 0x0406,
            Self::Illuminance => 0x0400,
            Self::Temperature => 0x0402,
            Self::Pressure => 0x0403,
            Self::Flow => 0x0404,
            Self::Humidity => 0x0405,
            Self::Button => 0x003b,
            Self::OnOffLight
            | Self::DimmableLight
            | Self::ColorTemperatureLight(_)
            | Self::ExtendedColorLight(_)
            | Self::DimmableOutlet
            | Self::Outlet => 6,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EndpointFeatures {
    pub labels: BTreeMap<u16, String>,
    /// Zigbee Basic manufacturer and model names, exposed as bridged VendorName and ProductName.
    pub names: BTreeMap<u16, (String, String)>,
    /// Bridged SerialNumber: the Zigbee IEEE address and source endpoint, so a controller can match
    /// an accessory to the device it replaced. UniqueID stays the commissioned identity.
    pub serials: BTreeMap<u16, String>,
    pub modes: BTreeMap<u16, modes::Definition>,
    pub radar: BTreeMap<u16, radar::Settings>,
    pub lighting: std::collections::BTreeSet<u16>,
    pub batteries: BTreeMap<u16, Battery>,
    pub measurements: BTreeMap<u16, std::collections::BTreeSet<u32>>,
    pub meters: meter::Calibrations,
    pub voltages: BTreeMap<u16, Accuracy>,
    pub power_modes: BTreeMap<u16, PowerMode>,
    pub cover_mode_masks: BTreeMap<u16, u8>,
    pub identification: BTreeMap<u16, Presentation>,
    pub identification_effects: std::collections::BTreeSet<u16>,
    pub concentrations: BTreeMap<u16, Vec<AirSubstance>>,
    /// Bridged UniqueID per endpoint. Without an entry it is the first 28
    /// characters of the instance ID followed by `-{endpoint:x}`.
    pub unique_ids: BTreeMap<u16, String>,
    /// Bridged Basic Information with only UniqueID and Reachable.
    pub minimal_basic: std::collections::BTreeSet<u16>,
    /// Identify handled on the bridge itself (IdentifyType None, local
    /// countdown) for endpoints without a physical identification method.
    pub local_identify: std::collections::BTreeSet<u16>,
    /// Contact, leak and occupancy detectors that read false instead of
    /// failing when no value is known.
    pub false_when_unknown: std::collections::BTreeSet<u16>,
}

pub struct Instance<'a> {
    pub instance_id: &'a str,
    pub passcode: u32,
    pub discriminator: u16,
    pub matter_port: u16,
    pub freshness: Duration,
    /// Root Basic Information NodeLabel/DeviceName shown by controllers for the bridge.
    pub bridge_name: &'a str,
}

const HEAP: usize = 512 * 1024;

/// The most bridged endpoints one bridge serves.
pub const MAX_BRIDGED_ENDPOINTS: usize = 500;

/// The served endpoints: root, aggregator and the bridged endpoints, which can
/// be added and removed while the bridge serves.
pub(crate) type Node = rs_matter::dm::SharedDynamicNode<'static, { MAX_BRIDGED_ENDPOINTS + 2 }>;

/// The endpoints of `node` that have cluster `cluster`.
pub(crate) fn endpoints_with(node: &Node, cluster: u32) -> Vec<u16> {
    use rs_matter::dm::Metadata;
    node.access(|node| {
        node.endpoints
            .iter()
            .filter(|ep| ep.clusters.iter().any(|c| c.id == cluster))
            .map(|ep| ep.id)
            .collect()
    })
}

/// What the bridge runs on: its fabric store, network and root identity.
pub struct Platform<'a, S, N> {
    /// Matter fabric, ACL and bridge settings storage.
    pub store: S,
    /// Becomes true when a durable write failed; serving then stops so the
    /// instance is reopened from its last durable state.
    pub storage_failed: Option<watch::Receiver<bool>>,
    pub network: N,
    /// Root Basic Information. `None` presents vendor "zigbee-matter-rs",
    /// `Instance::bridge_name` as product and device name, and this crate's
    /// version, as zigbee-matter-rs always has.
    pub basic_info: Option<&'a BasicInfoConfig<'a>>,
    /// Where the endpoint composition fingerprint is kept between starts, so
    /// a changed composition bumps ConfigurationVersion. `None` never bumps it.
    pub composition: Option<&'a dyn CompositionRecord>,
    /// Changes to the bridged endpoints, applied while the bridge serves (see
    /// [`Update`]). `None` serves the endpoints it starts with.
    pub updates: Option<Updates>,
}

/// Durable record of the last served endpoint composition (see [`Platform`]).
pub trait CompositionRecord {
    /// The fingerprint recorded by the last start that bumped, if any.
    fn previous(&self) -> Option<String>;
    /// Record `fingerprint` durably (replace atomically where possible).
    fn record(&self, fingerprint: &str) -> std::io::Result<()>;
}

/// Run one development-attested bridge on the given platform until it fails.
/// The caller owns shutdown and may serve again in the same process afterwards.
pub async fn serve_on<S: KvBlobStore, N: EthernetDriver>(
    settings: Instance<'_>,
    platform: Platform<'_, S, N>,
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
    rx: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<Request>,
) -> Result<()> {
    // See stable_waker: without it rs-matter's timer queue keeps the task awake.
    boxed_future(move || {
        stable_waker::StableWaker::new(serve_matter(
            settings, platform, kinds, features, rx, gestures, requests,
        ))
    })
    .await
}

async fn serve_matter<S: KvBlobStore, N: EthernetDriver>(
    settings: Instance<'_>,
    platform: Platform<'_, S, N>,
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
    rx: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<Request>,
) -> Result<()> {
    let comm = BasicCommData {
        password: Spake2pVerifierPassword::new_from_ref(Spake2pVerifierPasswordRef::new(
            &settings.passcode.to_le_bytes(),
        )),
        discriminator: settings.discriminator,
    };
    // Startup runs out of line: inlined, its temporaries would stay reserved in
    // this future's poll frame, on the stack, for as long as the bridge serves.
    let endpoints = checked_endpoints(&settings, kinds, features)?;
    let mut node = Box::<Node>::new_uninit();
    node.init_with(Node::init());
    // SAFETY: init_with completed and initialized the entire boxed node.
    let node = unsafe { node.assume_init() };
    for ep in &endpoints {
        node.add_initial(ep.clone())
            .map_err(|_| anyhow::anyhow!("too many endpoints"))?;
    }
    let live = live::Composition::new(kinds, features);
    let default_details = BasicInfoConfig {
        vendor_name: "zigbee-matter-rs",
        product_name: settings.bridge_name,
        sw_ver_str: env!("CARGO_PKG_VERSION"),
        device_name: settings.bridge_name,
        serial_no: settings.instance_id,
        ..TEST_DEV_DET
    };
    let details = platform.basic_info.unwrap_or(&default_details);
    // Built in place on the heap, per call: a supervisor may serve again after
    // a failure without restarting the process.
    let mut space = Box::<MatterStack<HEAP, EthNetwork>>::new_uninit();
    space.init_with(MatterStack::init_with_port(
        details,
        DevCommData::Passcode(comm),
        &TEST_DEV_ATT,
        settings.matter_port,
    ));
    // SAFETY: init_with completed and initialized the entire boxed stack.
    let stack = unsafe { space.assume_init() };
    let mut store = platform.store;
    let storage_failed = async {
        match platform.storage_failed {
            // Fires on a reported failure or when the store's sender is gone.
            Some(mut failed) => drop(failed.wait_for(|&failed| failed).await),
            None => std::future::pending().await,
        }
    };
    let labels = labels::Labels::load(&live.features.labels, kinds.keys().copied(), &mut store)?;
    let crypto = default_crypto(rand::rng(), DAC_PRIVKEY);
    boxed_future(|| stack.startup(&crypto, &mut store)).await?;
    let shapes = shapes(&endpoints, kinds);
    if let Some(record) = platform.composition {
        announce_composition(stack.matter(), stack.kv(&mut store), record, &shapes);
    }
    eprintln!(
        "Matter operational fabrics: {}",
        stack.matter().with_state(|s| s.fabrics.iter().count())
    );
    let rand = crypto.rand()?;
    let network = platform.network;
    let run = boxed_future(|| {
        let dm = model::handlers(
            stack.matter(),
            rand,
            &node,
            &live,
            labels,
            rx,
            gestures,
            requests,
            settings.instance_id,
            settings.freshness,
            changes::Applier::new(platform.composition, shapes, platform.updates),
        );
        stack.run_eth(network, &crypto, dm, stack.kv(store), ())
    });
    let mut run = run;
    tokio::select! {
        biased;
        _ = storage_failed => anyhow::bail!("Matter storage write failed; reopen the saved instance before serving"),
        result = &mut run => { result?; return Ok(()); }
        () = STOP.notified() => {}
    }
    // The stack keeps running while the sessions are closed: its transport
    // sends the messages.
    tokio::select! {
        result = &mut run => { result?; }
        closed = boxed_future(|| close_sessions(stack.matter(), &crypto)) => {
            eprintln!("Stopping: closed {closed} controller sessions");
        }
    }
    Ok(())
}

static STOP: tokio::sync::Notify = tokio::sync::Notify::const_new();

/// Ask the running bridge ([`serve_on`]) to close its controller sessions and
/// return. One bridge per process: a request made while none is serving is
/// kept for the next one, as `tokio::sync::Notify::notify_one` does.
///
/// Session keys live only in memory, so a restart leaves each controller
/// holding a session the bridge no longer has. The protocol gives the bridge no
/// way to answer a message on such a session, and a controller only gives up on
/// it once its retransmissions run out: Apple Home took about 30 s after a
/// restart on 2026-12-08, trying each old session in turn. Closing every
/// session before stopping lets each controller open a new one with its next
/// command. Nothing can be sent after a crash or power cut.
pub fn stop() {
    STOP.notify_one();
}

/// Send CloseSession on every active CASE session, each handed to the socket
/// before the next. CloseSession is not acknowledged.
async fn close_sessions<C: rs_matter::crypto::Crypto>(
    matter: &rs_matter::Matter<'_>,
    crypto: C,
) -> usize {
    use rs_matter::session::SessionMode;
    use rs_matter::transport::proto::sc::{SCStatusCodes, sc_write};
    use rs_matter::transport::session::SessionState;
    let transport = matter.transport();
    let ids: Vec<u32> = transport.with_sessions(|sessions| {
        sessions
            .iter()
            .filter(|s| {
                s.state() == SessionState::Active
                    && matches!(s.get_session_mode(), SessionMode::Case { .. })
            })
            .map(|s| s.id())
            .collect()
    });
    let mut closed = 0;
    for id in ids {
        let Ok(mut exchange) = transport.initiate_for_session(&crypto, id) else {
            continue;
        };
        if exchange
            .send_with(|_, wb| sc_write(wb, SCStatusCodes::CloseSession, &[]))
            .await
            .is_err()
        {
            continue;
        }
        // The message is queued, not yet sent: the transmit slot frees once
        // the transport has handed it to the socket.
        if exchange.init_send().await.is_ok() {
            closed += 1;
        }
    }
    closed
}

type Attributes = Vec<rs_matter::dm::Attribute>;

/// Controllers cache each bridged endpoint's composition. When device types,
/// clusters or features change (a dimmable light gaining colour temperature),
/// ConfigurationVersion tells them to read it again without re-pairing.
#[inline(never)]
fn announce_composition<K: rs_matter::persist::KvBlobStoreAccess>(
    matter: &rs_matter::Matter<'_>,
    kv: K,
    record: &dyn CompositionRecord,
    shapes: &BTreeMap<u16, String>,
) {
    let composition = fingerprint(shapes);
    let previous = record.previous();
    if previous.as_deref().map(str::trim) == Some(composition.as_str()) {
        return;
    }
    // Advisory only: a failure here must never stop the bridge serving.
    // No record yet (first start, or an older release): bump once, since
    // the composition may already differ from what controllers saw.
    match matter.bump_configuration_version(kv, &NoSubscribers) {
        Ok(version) => {
            eprintln!("Endpoint composition changed: ConfigurationVersion {version}");
            if let Err(e) = record.record(&composition) {
                eprintln!("Could not record the endpoint composition: {e}");
            }
        }
        Err(e) => {
            eprintln!("Endpoint composition changed; ConfigurationVersion bump failed: {e:?}")
        }
    }
}

/// Nothing has subscribed before the data model runs.
struct NoSubscribers;
impl rs_matter::dm::AttrChangeNotifier for NoSubscribers {
    fn notify_attr_changed(&self, _: u16, _: u32, _: u32) {}
    fn notify_cluster_changed(&self, _: u16, _: u32) {}
    fn notify_endpoint_changed(&self, _: u16) {}
    fn notify_all_changed(&self) {}
}

/// What controllers cache about one endpoint. Two endpoints with the same
/// shape need nothing re-read but their attribute values.
pub(crate) fn shape(ep: &rs_matter::dm::Endpoint<'_>, kind: Option<&Kind>) -> String {
    let mut text = format!("{}:", ep.id);
    for t in ep.device_types {
        text.push_str(&format!("d{}.{},", t.dtype, t.drev));
    }
    for c in ep.clusters {
        text.push_str(&format!("c{}.{}.{},", c.id, c.revision, c.feature_map));
    }
    text.push_str(&format!("k{kind:?};"));
    text
}

/// Whether endpoint `ep` keeps the device types and clusters controllers
/// have cached when it goes from `before` to `after`: if not, it is a new
/// device to them. This builds the endpoint's metadata twice, which stays
/// allocated (see [`served_endpoints`]): use it to check a change, not on
/// every report.
pub fn same_shape(
    ep: u16,
    before: (Kind, &EndpointFeatures),
    after: (Kind, &EndpointFeatures),
) -> Result<bool> {
    let shape_of = |(kind, features): (Kind, &EndpointFeatures)| -> Result<String> {
        let endpoint = served_endpoints(&BTreeMap::from([(ep, kind)]), &features.only(ep))?
            .into_iter()
            .find(|e| e.id == ep)
            .with_context(|| format!("endpoint {ep} has no metadata"))?;
        Ok(shape(&endpoint, Some(&kind)))
    };
    Ok(shape_of(before)? == shape_of(after)?)
}

/// The shape of each served endpoint, by endpoint ID.
fn shapes(
    endpoints: &[rs_matter::dm::Endpoint<'_>],
    kinds: &BTreeMap<u16, Kind>,
) -> BTreeMap<u16, String> {
    endpoints
        .iter()
        .map(|ep| (ep.id, shape(ep, kinds.get(&ep.id))))
        .collect()
}

/// A stable digest (FNV-1a) of what controllers cache about each endpoint.
pub(crate) fn fingerprint(shapes: &BTreeMap<u16, String>) -> String {
    let hash = shapes
        .values()
        .flat_map(|shape| shape.bytes())
        .fold(0xcbf2_9ce4_8422_2325_u64, |h, b| {
            (h ^ u64::from(b)).wrapping_mul(0x0000_0100_0000_01b3)
        });
    format!("{hash:016x}")
}

#[cfg(test)]
fn composition_fingerprint(
    endpoints: &[rs_matter::dm::Endpoint<'_>],
    kinds: &BTreeMap<u16, Kind>,
) -> String {
    fingerprint(&shapes(endpoints, kinds))
}

#[inline(never)]
fn checked_endpoints(
    settings: &Instance<'_>,
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
) -> Result<Vec<rs_matter::dm::Endpoint<'static>>> {
    ensure!(
        matches!(settings.instance_id.len(), 24 | 32)
            && settings.instance_id.bytes().all(|b| b.is_ascii_hexdigit()),
        "invalid instance ID"
    );
    check_endpoints(kinds, features)?;
    served_endpoints(kinds, features)
}

/// The metadata of root, aggregator and every endpoint in `kinds`.
///
/// The device type, cluster and attribute lists are leaked: endpoints are
/// added while the bridge serves, and the data model borrows their metadata
/// for as long as it runs. That is a few hundred bytes for each endpoint
/// added or changed, and once more for each start of [`serve_on`].
#[inline(never)]
pub(crate) fn served_endpoints(
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
) -> Result<Vec<rs_matter::dm::Endpoint<'static>>> {
    let mut endpoints = model::endpoints(kinds, features);
    let (climate_attributes, meter_attributes) = cluster_attributes(kinds, features);
    let climate_attributes = Box::leak(Box::new(climate_attributes));
    let meter_attributes = Box::leak(Box::new(meter_attributes));
    let (mut device_types, mut clusters) = cluster_lists(
        &endpoints,
        kinds,
        features,
        climate_attributes,
        meter_attributes,
    )?;
    for ep in &mut endpoints {
        if let Some(types) = device_types.remove(&ep.id) {
            ep.device_types = Box::leak(types.into_boxed_slice());
        }
        if let Some(list) = clusters.remove(&ep.id) {
            ep.clusters = Box::leak(list.into_boxed_slice());
        }
    }
    Ok(endpoints)
}

/// Check the configured endpoints and their physical evidence before serving.
/// Offline configuration checks run this too, so a manifest that cannot serve
/// fails before the radio is handed over.
pub fn check_endpoints(kinds: &BTreeMap<u16, Kind>, features: &EndpointFeatures) -> Result<()> {
    ensure!(
        !kinds.is_empty() && kinds.keys().all(|ep| (2..=0xfffe).contains(ep)),
        "invalid bridged endpoints"
    );
    ensure!(
        kinds.len() <= MAX_BRIDGED_ENDPOINTS,
        "more than {MAX_BRIDGED_ENDPOINTS} bridged endpoints"
    );
    ensure!(
        kinds.values().all(|kind| kind.available())
            && (cfg!(feature = "modes") || features.modes.is_empty())
            && (cfg!(feature = "radar") || features.radar.is_empty())
            && (cfg!(feature = "lighting") || features.lighting.is_empty())
            && (cfg!(feature = "battery") || features.batteries.is_empty())
            && (cfg!(feature = "measurements") || features.measurements.is_empty())
            && (cfg!(feature = "energy")
                || features.meters.is_empty()
                    && features.voltages.is_empty()
                    && features.power_modes.is_empty())
            && (cfg!(feature = "air") || features.concentrations.is_empty())
            && (cfg!(feature = "covers") || features.cover_mode_masks.is_empty()),
        "endpoint needs a cluster family this build leaves out"
    );
    ensure!(
        features.lighting.iter().all(|id| matches!(
            kinds.get(id),
            Some(
                Kind::OnOffLight
                    | Kind::DimmableLight
                    | Kind::ColorTemperatureLight(_)
                    | Kind::ExtendedColorLight(_)
                    | Kind::Outlet
                    | Kind::DimmableOutlet
            )
        )),
        "lighting feature requires a bound light or plug-in endpoint"
    );
    ensure!(
        features
            .identification
            .keys()
            .all(|id| kinds.contains_key(id)),
        "unbound Identify endpoint"
    );
    ensure!(
        features
            .identification_effects
            .iter()
            .all(|id| features.identification.contains_key(id)),
        "Identify effects require a bound Identify endpoint"
    );
    ensure!(
        features.unique_ids.keys().all(|id| kinds.contains_key(id))
            && features
                .unique_ids
                .values()
                .all(|u| !u.is_empty() && u.len() <= 32)
            && features
                .minimal_basic
                .iter()
                .all(|id| kinds.contains_key(id)),
        "invalid bridged identity"
    );
    ensure!(
        features
            .local_identify
            .iter()
            .all(|id| kinds.contains_key(id) && !features.identification.contains_key(id)),
        "local Identify requires a bound endpoint without a physical method"
    );
    ensure!(
        features.false_when_unknown.iter().all(|id| matches!(
            kinds.get(id),
            Some(Kind::Contact | Kind::WaterLeak | Kind::Occupancy(_))
        )),
        "false_when_unknown applies to detectors only"
    );
    ensure!(
        features
            .concentrations
            .keys()
            .all(|id| matches!(kinds.get(id), Some(Kind::Air(_)))),
        "unbound concentration endpoint"
    );
    for (id, kind) in kinds {
        if let Some(c) = kind.color() {
            ensure!(
                c.bits() != 0
                    && (!c.startup_temperature || c.temperature.is_some())
                    && c.temperature.is_none_or(|t| t.min_mireds > 0
                        && t.min_mireds <= t.max_mireds
                        && t.max_mireds <= 0xfeff),
                "invalid colour capabilities"
            );
            ensure!(
                !c.enhanced_hue || c.hue_saturation,
                "enhanced hue requires hue and saturation"
            );
            ensure!(
                c.temperature.is_none() || c.startup_temperature,
                "Matter colour temperature requires physical StartUpColorTemperatureMireds; select only supported HS/XY capabilities when available"
            );
        }
        if matches!(
            kind,
            Kind::DimmableLight
                | Kind::ColorTemperatureLight(_)
                | Kind::ExtendedColorLight(_)
                | Kind::DimmableOutlet
        ) {
            ensure!(
                features.lighting.contains(id),
                "dimmable Matter endpoint {id} requires physical Lighting services: its interview \
                 lacks typed OnOff values, writable access or received commands. A record copied \
                 from another bridge needs a radio interview: run --adopt with that record and it is re-interviewed. \
                 A lamp that lacks these services needs \"emulate_lighting\": true on its source"
            );
            ensure!(
                features.identification.contains_key(id),
                "dimmable Matter endpoint {id} requires an \"identify\" presentation, such as \"light_output\""
            );
            ensure!(
                features.identification_effects.contains(id),
                "dimmable Matter endpoint {id} requires interviewed Identify TriggerEffect evidence, \
                 or \"emulate_lighting\": true on its source"
            );
        }
        if let Kind::DeviceConfiguration(mask) = kind {
            ensure!(
                *mask != 0 && (*mask >> configuration::FIELDS.len()) == 0,
                "invalid configuration capabilities"
            );
        }
        if let Kind::SoilMoisture(a) = kind {
            ensure!(
                a.valid() && a.minimum >= 0 && a.maximum <= 100 && a.fixed_max <= 100,
                "invalid soil measurement limits"
            );
        }
        let primary = kind.meter();
        if let Kind::ElectricalMeasurement(m) = kind {
            ensure!(
                m.power_mode.permits(m.quantity)
                    && features.power_modes.get(id).copied().unwrap_or_default() == m.power_mode,
                "electrical quantity conflicts with endpoint power mode"
            );
        }
        if let Some((path, a)) = primary {
            ensure!(
                a.valid() && (path.0 != 0x91 || a.minimum == 0),
                "invalid primary meter calibration"
            );
        }
        if let Some(meters) = features.meters.get(id) {
            ensure!(
                !meters.is_empty() && kind.electrical(),
                "invalid metered endpoint"
            );
            for (&path, a) in meters {
                ensure!(
                    matches!(path, (0x90, 4 | 5 | 8..=12 | 14 | 17) | (0x91, 1 | 2))
                        && a.valid()
                        && (path.0 != 0x91 || a.minimum == 0),
                    "invalid electrical quantity or calibration"
                );
                ensure!(
                    !primary.is_some_and(|(p, c)| p == path && c != *a),
                    "conflicting meter calibration"
                );
            }
            if meters.keys().any(|(cl, _)| *cl == 0x90) {
                ensure!(
                    meters.contains_key(&(0x90, 8)),
                    "electrical measurements require ActivePower calibration"
                );
                if features.power_modes.get(id) == Some(&PowerMode::Dc) {
                    ensure!(
                        meters
                            .keys()
                            .all(|(cl, attr)| *cl != 0x90 || matches!(attr, 4 | 5 | 8))
                            && !features.voltages.contains_key(id),
                        "DC endpoint cannot advertise AC quantities"
                    );
                }
            }
            if let Some(a) = meters.get(&(0x90, 14)) {
                ensure!(
                    a.minimum >= 0 && a.maximum <= 1_000_000,
                    "frequency outside Matter range"
                );
            }
            if let Some(a) = meters.get(&(0x90, 17)) {
                ensure!(
                    a.minimum >= -10_000 && a.maximum <= 10_000,
                    "power factor outside Matter range"
                );
            }
            if let (Some(imported), Some(exported)) =
                (meters.get(&(0x91, 1)), meters.get(&(0x91, 2)))
            {
                ensure!(
                    imported == exported,
                    "Matter energy cluster requires one shared calibration for import and export"
                );
            }
        }
    }
    ensure!(
        features.meters.keys().all(|id| kinds.contains_key(id)),
        "unbound meter endpoint"
    );
    ensure!(
        features.power_modes.keys().all(|id| features
            .meters
            .get(id)
            .is_some_and(|m| m.contains_key(&(0x90, 8)))),
        "power mode requires a bound power meter"
    );
    ensure!(
        features.measurements.iter().all(|(ep, clusters)| kinds
            .get(ep)
            .is_some_and(|kind| Kind::measurement(kind.cluster()) == Some(*kind))
            && !clusters.is_empty()
            && clusters.iter().all(|cl| Kind::measurement(*cl).is_some())),
        "invalid environmental endpoint"
    );
    ensure!(
        features
            .batteries
            .iter()
            .all(|(ep, b)| kinds.contains_key(ep) && b.valid()),
        "invalid battery endpoint"
    );
    ensure!(
        features
            .modes
            .iter()
            .all(|(id, d)| kinds.get(id) == Some(&Kind::ModeSelect) && d.valid())
            && kinds
                .iter()
                .all(|(id, k)| *k != Kind::ModeSelect || features.modes.contains_key(id)),
        "invalid discrete setting definition"
    );
    ensure!(
        features
            .radar
            .iter()
            .all(|(id, r)| kinds.get(id) == Some(&Kind::Occupancy(Technology::Radar)) && r.valid()),
        "invalid radar configuration"
    );
    ensure!(
        features.voltages.iter().all(|(id, a)| a.valid()
            && (matches!(kinds.get(id), Some(Kind::AcActivePower(_)))
                || features
                    .meters
                    .get(id)
                    .is_some_and(|m| m.contains_key(&(0x90, 8)))))
            && kinds.iter().all(
                |(id, k)| !matches!(k, Kind::AcVoltage(a) if features.voltages.get(id) != Some(a))
            ),
        "invalid voltage calibration"
    );
    Ok(())
}

#[inline(never)]
fn cluster_attributes(
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
) -> (BTreeMap<u16, Attributes>, BTreeMap<(u16, u32), Attributes>) {
    let climate_attributes: BTreeMap<_, _> = kinds
        .iter()
        .filter_map(|(&id, &kind)| {
            ThermostatCapabilities::from_kind(kind).map(|cap| (id, cap.attributes()))
        })
        .collect();
    let meter_attributes: BTreeMap<_, _> = features
        .meters
        .iter()
        .flat_map(|(&ep, quantities)| {
            [0x90, 0x91]
                .into_iter()
                .filter(move |cl| quantities.keys().any(|(c, _)| c == cl))
                .map(move |cl| {
                    (
                        (ep, cl),
                        meter::attributes(cl, quantities, features.voltages.contains_key(&ep)),
                    )
                })
        })
        .collect();
    (climate_attributes, meter_attributes)
}

#[allow(clippy::type_complexity)]
#[inline(never)]
fn cluster_lists<'a>(
    endpoints: &[rs_matter::dm::Endpoint<'a>],
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
    climate_attributes: &'a BTreeMap<u16, Attributes>,
    meter_attributes: &'a BTreeMap<(u16, u32), Attributes>,
) -> Result<(
    BTreeMap<u16, Vec<rs_matter::dm::DeviceType>>,
    BTreeMap<u16, Vec<rs_matter::dm::Cluster<'a>>>,
)> {
    let mut device_types = BTreeMap::new();
    let mut clusters = BTreeMap::new();
    for ep in endpoints {
        // Root and aggregator have fixed metadata and no physical device kind.
        let Some(kind) = kinds.get(&ep.id).copied() else {
            continue;
        };
        let identify = features.identification.contains_key(&ep.id);
        let gases = features.concentrations.get(&ep.id);
        let meters = features.meters.get(&ep.id);
        let voltage = features.voltages.contains_key(&ep.id);
        let measurements = features.measurements.get(&ep.id);
        let battery = features.batteries.get(&ep.id);
        let radar = features.radar.get(&ep.id);
        let lighting = features.lighting.contains(&ep.id);
        let scenes = kinds.get(&ep.id).is_some_and(|kind| kind.supports_scenes());
        let groups = scenes
            || matches!(
                kinds.get(&ep.id),
                Some(Kind::Fan(_) | Kind::HeatThermostat(_) | Kind::Thermostat(_))
            );
        let minimal_basic = features.minimal_basic.contains(&ep.id);
        let local_identify = features.local_identify.contains(&ep.id);
        if matches!(kinds.get(&ep.id), Some(Kind::DeviceConfiguration(_)))
            || minimal_basic
            || local_identify
            || identify
            || gases.is_some()
            || meters.is_some()
            || voltage
            || measurements.is_some()
            || battery.is_some()
            || radar.is_some()
            || groups
            || lighting
            || kind.color().is_some()
            || ThermostatCapabilities::from_kind(kind).is_some()
            || matches!(kind, Kind::Fan(_))
        {
            let mut list = ep.clusters.to_vec();
            if minimal_basic {
                for c in &mut list {
                    if c.id == model::BASIC_MINIMAL.id {
                        *c = model::BASIC_MINIMAL;
                    }
                }
            }
            if local_identify {
                list.insert(2, model::LOCAL_IDENTIFY);
            }
            if let Some(cap) = ThermostatCapabilities::from_kind(kind) {
                ensure!(cap.valid(), "invalid thermostat capabilities");
                if let Some(c) = list.iter_mut().find(|c| c.id == 0x201) {
                    *c = cap.metadata(&climate_attributes[&ep.id]);
                }
            }
            if let Kind::Fan(sequence) = kind {
                if let Some(c) = list.iter_mut().find(|c| c.id == 0x202) {
                    *c = sequence.metadata();
                }
            }
            if let Some(features) = kind.color() {
                if let Some(cluster) = list.iter_mut().find(|c| c.id == 0x300) {
                    *cluster = color::cluster(features);
                }
            }
            if let Some(Kind::DeviceConfiguration(mask)) = kinds.get(&ep.id) {
                list.push(configuration::metadata(*mask));
            }
            if let Some(radar) = radar {
                list.push(radar::SENSITIVITY);
                for c in &mut list {
                    if c.id == 0x406 {
                        *c = radar.occupancy_metadata();
                    }
                }
            }
            if lighting {
                for cluster in &mut list {
                    if cluster.id == 6 {
                        *cluster = model::LIGHTING;
                    }
                    if cluster.id == 8 {
                        *cluster = model::LEVEL_STARTUP;
                    }
                }
            }
            #[cfg(feature = "groups-scenes")]
            if groups {
                list.push(model::GROUPS);
            }
            #[cfg(feature = "groups-scenes")]
            if scenes {
                list.push(model::SCENES);
            }
            if let Some(measurements) = measurements {
                let mut types = ep.device_types.to_vec();
                for &cluster in measurements {
                    let (device, metadata) = model::measurement_metadata(cluster)
                        .ok_or_else(|| anyhow::anyhow!("unknown measurement cluster"))?;
                    if !types.iter().any(|t| t.dtype == device.dtype) {
                        types.push(device);
                    }
                    if !list.iter().any(|c| c.id == cluster) {
                        list.push(metadata);
                    }
                }
                device_types.insert(ep.id, types);
            }
            if let Some(battery) = battery {
                list.push(battery.metadata());
                let types = device_types
                    .entry(ep.id)
                    .or_insert_with(|| ep.device_types.to_vec());
                types.push(rs_matter::dm::devices::DEV_TYPE_POWER_SOURCE);
            }
            if identify {
                list.push(if features.identification_effects.contains(&ep.id) {
                    model::IDENTIFY_EFFECTS
                } else {
                    model::IDENTIFY
                });
            }
            if let Some(meters) = meters {
                let types = device_types
                    .entry(ep.id)
                    .or_insert_with(|| ep.device_types.to_vec());
                let electrical = rs_matter::dm::devices::DEV_TYPE_ELECTRICAL_SENSOR;
                if !types.iter().any(|d| d.dtype == electrical.dtype) {
                    types.insert(types.len() - 1, electrical);
                }
                for cluster in
                    std::iter::once(0x9c).chain(meters.keys().map(|(cluster, _)| *cluster))
                {
                    if !list.iter().any(|c| c.id == cluster) {
                        list.push(
                            meter::metadata(cluster)
                                .ok_or_else(|| anyhow::anyhow!("unknown electrical cluster"))?,
                        );
                    }
                }
            }
            if let Some(quantities) = meters {
                for (&(owner, cluster), attrs) in meter_attributes {
                    if owner == ep.id {
                        let meta = meter::with_attributes(
                            cluster,
                            attrs,
                            quantities,
                            features
                                .power_modes
                                .get(&ep.id)
                                .copied()
                                .unwrap_or_default(),
                        );
                        if let Some(existing) = list.iter_mut().find(|c| c.id == cluster) {
                            *existing = meta;
                        } else {
                            list.push(meta);
                        }
                    }
                }
            }
            if voltage && meters.is_none() {
                if let Some(c) = list.iter_mut().find(|c| c.id == 0x90) {
                    *c = meter::voltage_metadata();
                } else {
                    list.push(meter::voltage_metadata());
                }
                if !list.iter().any(|c| c.id == 0x9c) {
                    list.push(meter::metadata(0x9c).unwrap());
                }
            }
            for gas in gases.into_iter().flatten() {
                if !list.iter().any(|c| c.id == gas.cluster()) {
                    list.push(gas.metadata());
                }
            }
            clusters.insert(ep.id, list);
        }
    }
    Ok((device_types, clusters))
}

/// Build a future directly into the heap, behind a trait object. A large
/// future built inline is first assembled in the caller's stack frame, and
/// async poll frames keep that space reserved for as long as they run, below
/// everything the bridge does. Kept out of line so the temporary lives in this
/// short-lived frame instead.
#[inline(never)]
pub(crate) fn boxed_future<'a, F: Future + 'a>(
    make: impl FnOnce() -> F,
) -> std::pin::Pin<Box<dyn Future<Output = F::Output> + 'a>> {
    Box::pin(make())
}

#[cfg(test)]
mod endpoint_check_tests {
    use super::*;

    #[test]
    fn a_new_name_keeps_the_shape_and_a_new_kind_does_not() {
        let mut named = EndpointFeatures::default();
        named.labels.insert(5, "Hall".into());
        let none = EndpointFeatures::default();
        assert!(same_shape(5, (Kind::OnOffLight, &none), (Kind::OnOffLight, &named)).unwrap());
        assert!(!same_shape(5, (Kind::DimmableLight, &none), (Kind::OnOffLight, &none)).unwrap());
        assert!(!same_shape(5, (Kind::Temperature, &none), (Kind::Pressure, &none)).unwrap());
    }

    #[test]
    fn composition_fingerprint_follows_kinds_and_endpoints() {
        let eps = [rs_matter::dm::Endpoint {
            id: 5,
            device_types: &[],
            clusters: &[],
            ..rs_matter::dm::Endpoint::new(5, &[], &[])
        }];
        let a = composition_fingerprint(&eps, &BTreeMap::from([(5, Kind::DimmableLight)]));
        let b = composition_fingerprint(&eps, &BTreeMap::from([(5, Kind::Outlet)]));
        assert_ne!(a, b);
        assert_eq!(
            a,
            composition_fingerprint(&eps, &BTreeMap::from([(5, Kind::DimmableLight)]))
        );
        assert_eq!(a.len(), 16);
    }

    #[test]
    fn dimmable_endpoints_need_lighting_and_identify_evidence_before_serving() {
        let kinds = BTreeMap::from([(4, Kind::DimmableLight)]);
        let mut features = EndpointFeatures::default();
        let error = check_endpoints(&kinds, &features).unwrap_err().to_string();
        assert!(
            error.contains("endpoint 4 requires physical Lighting services"),
            "{error}"
        );
        features.lighting.insert(4);
        let error = check_endpoints(&kinds, &features).unwrap_err().to_string();
        assert!(error.contains("\"identify\" presentation"), "{error}");
        features.identification.insert(4, Presentation::LightOutput);
        let error = check_endpoints(&kinds, &features).unwrap_err().to_string();
        assert!(error.contains("TriggerEffect"), "{error}");
        features.identification_effects.insert(4);
        check_endpoints(&kinds, &features).unwrap();
    }
}
