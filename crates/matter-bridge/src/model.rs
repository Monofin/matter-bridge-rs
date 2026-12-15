use crate::identify::Identify;
use crate::local_identify::LocalIdentify;
use crate::meter::Electrical;
use rs_matter::dm::clusters::decl::identify::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::mode_select::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::{
    electrical_energy_measurement as electrical_energy,
    electrical_power_measurement as electrical_power, power_topology,
};
#[cfg(feature = "groups-scenes")]
pub(crate) const GROUPS: Cluster<'static> =
    <crate::groups::Groups<'static> as rs_matter::dm::clusters::groups::ClusterHandler>::CLUSTER;
#[cfg(feature = "groups-scenes")]
pub(crate) const SCENES: Cluster<'static> = <crate::scenes_core::ScenesHandler<'static,128> as rs_matter::dm::clusters::decl::scenes_management::ClusterAsyncHandler>::CLUSTER;
pub(crate) const LIGHTING: Cluster<'static> = Power::<true>::CLUSTER;
pub(crate) const LEVEL_STARTUP: Cluster<'static> = Level::<true>::CLUSTER;
pub(crate) const IDENTIFY_EFFECTS: Cluster<'static> = IDENTIFY.with_cmds(rs_matter::with!(
    identify::CommandId::Identify | identify::CommandId::TriggerEffect
));
pub(crate) const IDENTIFY: Cluster<'static> = Identify::CLUSTER;
pub(crate) const LOCAL_IDENTIFY: Cluster<'static> =
    <LocalIdentify as rs_matter::dm::clusters::identify::ClusterHandler>::CLUSTER;
pub(crate) const BASIC_MINIMAL: Cluster<'static> = Basic::CLUSTER.with_attrs(rs_matter::with!(
    required;
    basic::AttributeId::UniqueID | basic::AttributeId::Reachable
));
use crate::air::{AirSubstance, Concentration, Overall};
use crate::button::{Gesture, Switch};
use crate::color::Color;
use crate::cover::WindowCover;
use crate::detectors::{BooleanState, COMBINED, CONTACT, Occupancy, PIR, Technology, ULTRASONIC};
use crate::fan::Fan;
use crate::level::Level;
use crate::power::Power;
use crate::soil::Soil;
use crate::thermostat::Thermostat;
use crate::{HEAP, Kind, Samples};
use basic::ClusterHandler as _;
use rand::Rng;
use rs_matter::dm::clusters::decl::color_control::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::fan_control::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::level_control::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::on_off::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::soil_measurement::{self, ClusterHandler as _};
use rs_matter::dm::clusters::decl::switch::{self, ClusterHandler as _};
use rs_matter::dm::clusters::decl::thermostat::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::window_covering::{self, ClusterAsyncHandler as _};
use rs_matter::dm::clusters::decl::{
    air_quality, carbon_dioxide_concentration_measurement as co2,
    carbon_monoxide_concentration_measurement as co,
    formaldehyde_concentration_measurement as hcho,
    nitrogen_dioxide_concentration_measurement as no2, ozone_concentration_measurement as ozone,
    pm_25_concentration_measurement as pm25,
};
use rs_matter::dm::clusters::decl::{
    boolean_state::{self, ClusterHandler as _},
    occupancy_sensing::{self, ClusterHandler as _},
};
use rs_matter::{
    Matter, clusters, devices,
    dm::{
        Async, Cluster, DataModel, Dataver, EmptyHandler, Endpoint, HandlerContext, InvokeContext,
        ReadContext, WriteContext,
        clusters::{
            decl::{
                bridged_device_basic_information as basic, flow_measurement as flow,
                illuminance_measurement as illuminance, pressure_measurement as pressure,
                relative_humidity_measurement as humidity, temperature_measurement as temp,
            },
            desc::{self, ClusterHandler as _},
        },
        devices::*,
        networks::eth::EthNetwork,
    },
    error::{Error, ErrorCode},
    stack::MatterStack,
    tlv::{Nullable, TLVBuilderParent, Utf8StrBuilder},
    with,
};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub(crate) fn path(ctx: &impl ReadContext) -> crate::AttributePath {
    let attr = ctx.attr();
    (attr.endpoint_id, attr.cluster_id, attr.attr_id)
}
pub(crate) struct View {
    #[cfg(feature = "groups-scenes")]
    pub(crate) scenes: Rc<crate::scenes_core::ScenesState<128>>,
    pub(crate) projected: watch::Sender<u64>,
    reachable: RefCell<std::collections::BTreeSet<u16>>,
    pub(crate) energy_seconds: RefCell<BTreeMap<(u16, u32), (Instant, u32)>>,
    pub(crate) values: RefCell<BTreeMap<crate::AttributePath, i64>>,
    pub(crate) measurement_version: Dataver,
    basic_version: Dataver,
    /// A copy of the composition's, kept in step by the change applier.
    pub(crate) false_when_unknown: crate::live::Set,
}
impl View {
    /// Drop what is known about a retired or reshaped endpoint.
    pub(crate) fn forget(&self, ep: u16) {
        self.reachable.borrow_mut().remove(&ep);
        self.values.borrow_mut().retain(|&(e, _, _), _| e != ep);
        self.energy_seconds
            .borrow_mut()
            .retain(|&(e, _), _| e != ep);
    }
    pub(crate) fn read<T: TryFrom<i64>>(
        &self,
        ctx: impl ReadContext,
    ) -> Result<Nullable<T>, Error> {
        self.values
            .borrow()
            .get(&path(&ctx))
            .map(|v| {
                T::try_from(*v)
                    .map(Nullable::some)
                    .map_err(|_| ErrorCode::InvalidState.into())
            })
            .unwrap_or_else(|| Ok(Nullable::none()))
    }
}

// These five standard clusters share the nullable MeasuredValue/Min/Max layout.
// Each generated adapter retains the cluster's own signedness and attribute IDs.
macro_rules! measurement {
    ($handler:ident, $module:ident, $ty:ty) => {
        struct $handler(Rc<View>);
        impl $module::ClusterHandler for $handler {
            const CLUSTER: Cluster<'static> = $module::FULL_CLUSTER
                .with_features(0)
                .with_attrs(with!(required))
                .with_cmds(with!());
            fn dataver(&self) -> u32 {
                self.0.measurement_version.get()
            }
            fn dataver_changed(&self) {
                self.0.measurement_version.changed();
            }
            fn measured_value(&self, ctx: impl ReadContext) -> Result<Nullable<$ty>, Error> {
                self.0.read(ctx)
            }
            fn min_measured_value(&self, _: impl ReadContext) -> Result<Nullable<$ty>, Error> {
                Ok(Nullable::none())
            }
            fn max_measured_value(&self, _: impl ReadContext) -> Result<Nullable<$ty>, Error> {
                Ok(Nullable::none())
            }
        }
    };
}
measurement!(Temperature, temp, i16);
measurement!(Humidity, humidity, u16);
measurement!(Illuminance, illuminance, u16);
measurement!(Pressure, pressure, i16);
measurement!(Flow, flow, u16);
use {
    flow::ClusterHandler as _, humidity::ClusterHandler as _, illuminance::ClusterHandler as _,
    pressure::ClusterHandler as _, temp::ClusterHandler as _,
};

pub(crate) fn measurement_metadata(
    cluster: u32,
) -> Option<(rs_matter::dm::DeviceType, Cluster<'static>)> {
    Some(match cluster {
        0x0400 => (DEV_TYPE_LIGHT_SENSOR, Illuminance::CLUSTER),
        0x0402 => (DEV_TYPE_TEMPERATURE_SENSOR, Temperature::CLUSTER),
        0x0403 => (DEV_TYPE_PRESSURE_SENSOR, Pressure::CLUSTER),
        0x0404 => (DEV_TYPE_FLOW_SENSOR, Flow::CLUSTER),
        0x0405 => (DEV_TYPE_HUMIDITY_SENSOR, Humidity::CLUSTER),
        _ => return None,
    })
}

#[cfg(test)]
mod descriptor_tests {
    use super::*;

    #[test]
    fn sparse_colour_augments_a_satisfied_device_type() {
        for (hs, xy, ct, expected) in [
            (true, false, false, 0x101),
            (false, true, false, 0x101),
            (true, true, false, 0x101),
            (false, false, true, 0x10c),
            (true, false, true, 0x10c),
            (false, true, true, 0x10d),
            (true, true, true, 0x10d),
        ] {
            let colour = crate::ColorFeatures {
                hue_saturation: hs,
                enhanced_hue: false,
                xy,
                temperature: ct.then_some(crate::ColorLimits {
                    min_mireds: 153,
                    max_mireds: 500,
                }),
                startup_temperature: ct,
            };
            let kinds = BTreeMap::from([(2, Kind::ExtendedColorLight(colour))]);
            let endpoints = endpoints(&kinds, &crate::EndpointFeatures::default());
            let endpoint = endpoints.iter().find(|e| e.id == 2).unwrap();
            assert!(
                endpoint
                    .device_types
                    .iter()
                    .any(|device| device.dtype == expected)
            );
            assert!(endpoint.clusters.iter().any(|cluster| cluster.id == 0x300));
            if expected != 0x10d {
                assert!(
                    !endpoint
                        .device_types
                        .iter()
                        .any(|device| device.dtype == 0x10d)
                );
            }
        }
    }
}

pub fn endpoints<'a>(
    kinds: &BTreeMap<u16, Kind>,
    features: &crate::EndpointFeatures,
) -> Vec<Endpoint<'a>> {
    let mut endpoints = vec![
        MatterStack::<HEAP, EthNetwork>::eth_root_endpoint(),
        Endpoint::new(
            1,
            devices!(DEV_TYPE_AGGREGATOR),
            clusters!(desc::DescHandler::CLUSTER),
        ),
    ];
    macro_rules! endpoint {
        ($id:expr,$device:ident,$handler:ty) => {
            Endpoint::new(
                $id,
                devices!($device, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    <$handler>::CLUSTER
                ),
            )
        };
    }
    macro_rules! occupancy_endpoint {
        ($id:expr,$features:expr) => {{
            const SENSOR: Cluster<'static> = Occupancy::CLUSTER.with_features($features);
            Endpoint::new(
                $id,
                devices!(DEV_TYPE_OCCUPANCY_SENSOR, DEV_TYPE_BRIDGED_NODE),
                clusters!(desc::DescHandler::CLUSTER, Basic::CLUSTER, SENSOR),
            )
        }};
    }
    macro_rules! meter_endpoint {
        ($id:expr,$module:ident) => {
            Endpoint::new(
                $id,
                devices!(DEV_TYPE_ELECTRICAL_SENSOR, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    <Electrical as power_topology::ClusterHandler>::CLUSTER,
                    <Electrical as $module::ClusterHandler>::CLUSTER
                ),
            )
        };
    }
    macro_rules! air_endpoint {
        ($id:expr,$module:ident) => {
            Endpoint::new(
                $id,
                devices!(DEV_TYPE_AIR_QUALITY_SENSOR, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    <Overall as air_quality::ClusterHandler>::CLUSTER,
                    <Concentration as $module::ClusterHandler>::CLUSTER
                ),
            )
        };
    }
    for (&id, kind) in kinds {
        endpoints.push(match kind {
            Kind::ModeSelect => endpoint!(id, DEV_TYPE_MODE_SELECT, crate::modes::Modes),
            Kind::DeviceConfiguration(_) => Endpoint::new(
                id,
                devices!(DEV_TYPE_BRIDGED_NODE),
                clusters!(desc::DescHandler::CLUSTER, Basic::CLUSTER),
            ),
            Kind::SoilMoisture(_) => endpoint!(id, DEV_TYPE_SOIL_SENSOR, Soil),
            Kind::HeatThermostat(_) | Kind::Thermostat(_) => {
                endpoint!(id, DEV_TYPE_THERMOSTAT, Thermostat)
            }
            Kind::Fan(_) => endpoint!(id, DEV_TYPE_FAN, Fan),
            Kind::AcActivePower(_) | Kind::AcVoltage(_) | Kind::ElectricalMeasurement(_) => {
                meter_endpoint!(id, electrical_power)
            }
            Kind::CumulativeImportedEnergy(_) | Kind::CumulativeExportedEnergy(_) => {
                meter_endpoint!(id, electrical_energy)
            }
            Kind::Air(substance) => match substance {
                AirSubstance::CarbonMonoxide => air_endpoint!(id, co),
                AirSubstance::CarbonDioxide => air_endpoint!(id, co2),
                AirSubstance::NitrogenDioxide => air_endpoint!(id, no2),
                AirSubstance::Ozone => air_endpoint!(id, ozone),
                AirSubstance::Formaldehyde => air_endpoint!(id, hcho),
                AirSubstance::Pm25Mass => air_endpoint!(id, pm25),
            },
            Kind::PositionAwareCover(kind) if kind.combined() => {
                endpoint!(id, DEV_TYPE_WINDOW_COVERING, WindowCover<false, true>)
            }
            Kind::PositionAwareCover(kind) if kind.tilt() => {
                endpoint!(id, DEV_TYPE_WINDOW_COVERING, WindowCover<true>)
            }
            Kind::PositionAwareCover(_) => {
                endpoint!(id, DEV_TYPE_WINDOW_COVERING, WindowCover<false>)
            }
            Kind::Contact => endpoint!(id, DEV_TYPE_CONTACT_SENSOR, BooleanState),
            Kind::WaterLeak => endpoint!(id, DEV_TYPE_WATER_LEAK_DETECTOR, BooleanState),
            Kind::Occupancy(t) => match t {
                Technology::Radar => {
                    occupancy_endpoint!(id, occupancy_sensing::Feature::RADAR.bits())
                }
                Technology::Pir => occupancy_endpoint!(id, PIR),
                Technology::Ultrasonic => occupancy_endpoint!(id, ULTRASONIC),
                Technology::PirAndUltrasonic => occupancy_endpoint!(id, COMBINED),
                Technology::PhysicalContact => occupancy_endpoint!(id, CONTACT),
            },
            Kind::ExtendedColorLight(features)
                if features.temperature.is_some() && !features.xy =>
            {
                Endpoint::new(
                    id,
                    devices!(DEV_TYPE_COLOR_TEMPERATURE_LIGHT, DEV_TYPE_BRIDGED_NODE),
                    clusters!(
                        desc::DescHandler::CLUSTER,
                        Basic::CLUSTER,
                        Power::<false>::CLUSTER,
                        Level::<false>::CLUSTER,
                        Color::CLUSTER
                    ),
                )
            }
            Kind::ExtendedColorLight(features) if features.temperature.is_some() && features.xy => {
                Endpoint::new(
                    id,
                    devices!(DEV_TYPE_EXTENDED_COLOR_LIGHT, DEV_TYPE_BRIDGED_NODE),
                    clusters!(
                        desc::DescHandler::CLUSTER,
                        Basic::CLUSTER,
                        Power::<false>::CLUSTER,
                        Level::<false>::CLUSTER,
                        Color::CLUSTER
                    ),
                )
            }
            // Matter Core permits additional clusters that augment the device
            // type. Sparse colour is a dimmable light with Color Control; it
            // must not claim Extended Color Light's mandatory XY and CT.
            Kind::ExtendedColorLight(_) => Endpoint::new(
                id,
                devices!(DEV_TYPE_DIMMABLE_LIGHT, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    Power::<false>::CLUSTER,
                    Level::<false>::CLUSTER,
                    Color::CLUSTER
                ),
            ),
            Kind::DimmableOutlet => Endpoint::new(
                id,
                devices!(DEV_TYPE_DIMMABLE_PLUG_IN_UNIT, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    Power::<false>::CLUSTER,
                    Level::<false>::CLUSTER
                ),
            ),
            Kind::ColorTemperatureLight(_) => Endpoint::new(
                id,
                devices!(DEV_TYPE_COLOR_TEMPERATURE_LIGHT, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    Power::<false>::CLUSTER,
                    Level::<false>::CLUSTER,
                    Color::CLUSTER
                ),
            ),
            Kind::DimmableLight => Endpoint::new(
                id,
                devices!(DEV_TYPE_DIMMABLE_LIGHT, DEV_TYPE_BRIDGED_NODE),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    Power::<false>::CLUSTER,
                    Level::<false>::CLUSTER
                ),
            ),
            Kind::OnOffLight => endpoint!(id, DEV_TYPE_ON_OFF_LIGHT, Power),
            Kind::Outlet if features.meters.contains_key(&id) => Endpoint::new(
                id,
                devices!(
                    DEV_TYPE_ON_OFF_PLUG_IN_UNIT,
                    DEV_TYPE_ELECTRICAL_SENSOR,
                    DEV_TYPE_BRIDGED_NODE
                ),
                clusters!(
                    desc::DescHandler::CLUSTER,
                    Basic::CLUSTER,
                    Power::<false>::CLUSTER
                ),
            ),
            Kind::Outlet => endpoint!(id, DEV_TYPE_ON_OFF_PLUG_IN_UNIT, Power),
            Kind::Button => endpoint!(id, DEV_TYPE_GENERIC_SWITCH, Switch),
            Kind::Temperature => endpoint!(id, DEV_TYPE_TEMPERATURE_SENSOR, Temperature),
            Kind::Humidity => endpoint!(id, DEV_TYPE_HUMIDITY_SENSOR, Humidity),
            Kind::Illuminance => endpoint!(id, DEV_TYPE_LIGHT_SENSOR, Illuminance),
            Kind::Pressure => endpoint!(id, DEV_TYPE_PRESSURE_SENSOR, Pressure),
            Kind::Flow => endpoint!(id, DEV_TYPE_FLOW_SENSOR, Flow),
        });
    }
    endpoints
}

struct Basic<'a> {
    labels: Rc<RefCell<crate::labels::Labels<'a>>>,
    names: &'a crate::live::Table<(String, String)>,
    unique_ids: &'a crate::live::Table<String>,
    serials: &'a crate::live::Table<String>,
    view: Rc<View>,
    instance: &'a str,
    kinds: &'a crate::live::Table<Kind>,
    generation: watch::Receiver<u64>,
    input: watch::Receiver<Samples>,
    freshness: Duration,
}
impl basic::ClusterHandler for Basic<'_> {
    const CLUSTER: Cluster<'static> = basic::FULL_CLUSTER
        .with_features(0)
        .with_attrs(with!(required;basic::AttributeId::UniqueID|basic::AttributeId::Reachable|basic::AttributeId::NodeLabel|basic::AttributeId::VendorName|basic::AttributeId::ProductName|basic::AttributeId::SerialNumber))
        .with_cmds(with!());
    fn dataver(&self) -> u32 {
        self.view.basic_version.get()
    }
    fn dataver_changed(&self) {
        self.view.basic_version.changed();
    }
    fn reachable(&self, ctx: impl ReadContext) -> Result<bool, Error> {
        Ok(self
            .view
            .reachable
            .borrow()
            .contains(&ctx.attr().endpoint_id))
    }
    fn node_label<P: TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set(&self.labels.borrow().get(ctx.attr().endpoint_id))?)
    }
    fn set_node_label(&self, ctx: impl WriteContext, value: &str) -> Result<(), Error> {
        use rs_matter::persist::KvBlobStoreAccess;
        let ep = ctx.attr().endpoint_id;
        ctx.kv()
            .access(|store, scratch| self.labels.borrow_mut().set(ep, value, store, scratch))
    }
    fn vendor_name<P: TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        let name = self
            .names
            .get(&ctx.attr().endpoint_id)
            .map(|n| n.0)
            .unwrap_or_default();
        Ok(out.set(&name)?)
    }
    fn product_name<P: TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        let name = self
            .names
            .get(&ctx.attr().endpoint_id)
            .map(|n| n.1)
            .unwrap_or_default();
        Ok(out.set(&name)?)
    }
    fn serial_number<P: TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        out: Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        Ok(out.set(
            &self
                .serials
                .get(&ctx.attr().endpoint_id)
                .unwrap_or_default(),
        )?)
    }
    fn unique_id<P: TLVBuilderParent>(
        &self,
        ctx: impl ReadContext,
        b: Utf8StrBuilder<P>,
    ) -> Result<P, Error> {
        let ep = ctx.attr().endpoint_id;
        if let Some(id) = self.unique_ids.get(&ep) {
            return Ok(b.set(&id)?);
        }
        // Preserve endpoint 2's already commissioned identity. Limit the total to 32 bytes.
        let suffix = format!("-{ep:x}");
        let prefix = 28.min(32 - suffix.len()).min(self.instance.len());
        Ok(b.set(&format!("{}{}", &self.instance[..prefix], suffix))?)
    }
    fn handle_keep_active(
        &self,
        _: impl InvokeContext,
        _: basic::KeepActiveRequest<'_>,
    ) -> Result<(), Error> {
        Err(ErrorCode::CommandNotFound.into())
    }
    async fn run(&self, ctx: impl HandlerContext) -> Result<(), Error> {
        // Samples restored from before this start are not radio latency.
        let started = Instant::now();
        let mut rx = self.input.clone();
        let mut generation = self.generation.clone();
        let readiness_paths = |kinds: &BTreeMap<u16, Kind>| {
            kinds
                .keys()
                .flat_map(|&ep| {
                    (4..=14)
                        .chain([17])
                        .map(move |attr| (ep, 0x90, attr))
                        .chain([0, 1, 2, 3, 4, 7, 0x4000].map(move |attr| (ep, 0x300, attr)))
                })
                .collect::<Vec<_>>()
        };
        let mut readiness =
            crate::notifications::Readiness::new(readiness_paths(&self.kinds.snapshot()));
        loop {
            let now = Instant::now();
            let mut earliest: Option<Instant>;
            // The served endpoints, as of this pass.
            let kinds = &self.kinds.snapshot();
            if generation.has_changed().unwrap_or(false) {
                generation.mark_unchanged();
                readiness.serve(readiness_paths(kinds));
            }
            {
                let input = rx.borrow_and_update();
                let mut values = self.view.values.borrow_mut();
                // Properties on a lamp or cover can arrive and expire independently.
                let mut reachable = self.view.reachable.borrow_mut();
                let current: std::collections::BTreeSet<_> = kinds
                    .keys()
                    .copied()
                    .filter(|ep| input.reachable(*ep, now, self.freshness))
                    .collect();
                earliest = input.activity_deadline(now, self.freshness);
                let paths: std::collections::BTreeSet<_> =
                    values.keys().chain(input.keys()).copied().collect();
                let mut completed = std::collections::BTreeSet::new();
                let mut timer_reports = std::collections::BTreeSet::new();
                for (&ep, kind) in kinds {
                    if kind.color().is_none() {
                        continue;
                    }
                    let path = (ep, 0x300, 2);
                    let value = crate::validity::value(path, &input, kinds, now, self.freshness);
                    let (report, finished) = readiness.color_timer(
                        ep,
                        value,
                        input.get(&path).map(|s| s.received),
                        input.transition(ep, 0x300),
                    );
                    if report {
                        timer_reports.insert(ep);
                    }
                    if finished {
                        completed.insert(ep);
                    }
                }
                for path @ (ep, cluster, attr) in paths {
                    let value = crate::validity::value(path, &input, kinds, now, self.freshness);
                    if let Some(expiry) = input.get(&path).and_then(|sample| {
                        crate::validity::deadline(path, sample, &input, kinds, now, self.freshness)
                    }) {
                        earliest = Some(earliest.map_or(expiry, |d| d.min(expiry)));
                    }
                    let energy_snapshot = if cluster == 0x91 && matches!(attr, 1 | 2) {
                        let mut stamps = self.view.energy_seconds.borrow_mut();
                        if let Some(v) = value {
                            let received = input[&path].received;
                            if stamps
                                .get(&(ep, attr))
                                .is_none_or(|(seen, _)| *seen != received)
                            {
                                let stamp =
                                    crate::meter::publish_snapshot(&ctx, ep, attr, v, received)?;
                                stamps.insert((ep, attr), (received, stamp));
                                true
                            } else {
                                false
                            }
                        } else {
                            stamps.remove(&(ep, attr));
                            false
                        }
                    } else {
                        false
                    };
                    if values.get(&path).copied() != value || energy_snapshot {
                        match value {
                            Some(v) => {
                                values.insert(path, v);
                            }
                            None => {
                                values.remove(&path);
                            }
                        }
                        if matches!(
                            (cluster, attr),
                            (6, 0) | (8, 0) | (0x300, 0 | 1 | 3 | 4 | 7 | 8 | 0x4000 | 0x4001)
                        ) {
                            #[cfg(feature = "groups-scenes")]
                            {
                                crate::scenes_core::SceneInvalidator::scenable_attribute_changed(
                                    &*self.view.scenes,
                                    ep,
                                );
                                ctx.notify_attr_changed(ep, 0x62, 2);
                            }
                        }
                        self.view.measurement_version.changed();
                        if kinds.get(&ep) != Some(&Kind::Button)
                            && if cluster == 0x300 && attr == 2 {
                                timer_reports.remove(&ep)
                            } else {
                                readiness.changed_at_completion(path, now, completed.contains(&ep))
                            }
                        {
                            ctx.notify_attr_changed(ep, cluster, attr);
                            if let (Some(_), Some(sample)) = (value, input.get(&path))
                                && sample.received >= started
                            {
                                log::info!(
                                    target: "latency",
                                    "change {ep}/{cluster:#x}/{attr:#x}: {} us after the radio frame",
                                    sample.received.elapsed().as_micros()
                                );
                            }
                        }
                    }
                }
                for ep in timer_reports {
                    ctx.notify_attr_changed(ep, 0x300, 2);
                }
                for ep in completed {
                    readiness.complete_color(ep, now, |(ep, cl, attr)| {
                        ctx.notify_attr_changed(ep, cl, attr)
                    });
                }
                for &ep in reachable.symmetric_difference(&current) {
                    self.view.basic_version.changed();
                    ctx.notify_attr_changed(
                        ep,
                        Self::CLUSTER.id,
                        basic::AttributeId::Reachable as _,
                    );
                }
                *reachable = current;
                self.view.projected.send_replace(input.revision());
            }
            readiness.flush(now, |(ep, cl, attr)| ctx.notify_attr_changed(ep, cl, attr));
            if let Some(due) = readiness.next_deadline() {
                earliest = Some(earliest.map_or(due, |e| e.min(due)));
            }
            let expiry = async {
                match earliest {
                    Some(at) => tokio::time::sleep_until(at.into()).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                result = rx.changed() => result.map_err(|_| ErrorCode::InvalidState)?,
                // A served endpoint was added, changed or retired.
                _ = generation.changed() => (),
                _ = expiry => (),
            }
        }
    }
}
#[inline(never)]
pub fn handlers<'a>(
    matter: &'a Matter<'a>,
    mut rng: impl Rng + Copy + 'a,
    node: &'a crate::Node,
    live: &'a crate::live::Composition,
    labels: crate::labels::Labels<'a>,
    input: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<crate::Request>,
    instance: &'a str,
    freshness: Duration,
    applier: crate::changes::Applier<'a>,
) -> impl DataModel + 'a {
    let kinds = &live.kinds;
    let features = &live.features;
    let labels = Rc::new(RefCell::new(labels));
    let identify_types = &features.identification;
    let names = &features.names;
    let meters = &features.meters;
    let voltages = &features.voltages;
    let power_modes = &features.power_modes;
    let batteries = &features.batteries;
    let modes = &features.modes;
    let radar = &features.radar;
    let cover_mode_masks = &features.cover_mode_masks;
    let lighting = &features.lighting;
    let requests = crate::Commands::new(requests);
    let view = Rc::new(View {
        projected: watch::channel(0).0,
        #[cfg(feature = "groups-scenes")]
        scenes: Rc::new(crate::scenes_core::ScenesState::for_endpoints(
            crate::endpoints_with(node, SCENES.id),
        )),
        reachable: Default::default(),
        energy_seconds: Default::default(),
        values: Default::default(),
        basic_version: Dataver::new_rand(&mut rng),
        measurement_version: Dataver::new_rand(&mut rng),
        false_when_unknown: crate::live::Set::new(features.false_when_unknown.snapshot()),
    });
    let local_identify = LocalIdentify::new(
        features.local_identify.snapshot(),
        Dataver::new_rand(&mut rng),
        || Dataver::new_rand(&mut rng),
    );
    #[cfg(feature = "groups-scenes")]
    let group_scenes = rs_matter::dm::ChainedHandler::new_with_matcher(
        |_: u16, c: u32| c == GROUPS.id,
        Async(rs_matter::dm::clusters::groups::HandlerAdaptor(
            crate::groups::Groups {
                matter,
                version: Dataver::new_rand(&mut rng),
                input: input.clone(),
                freshness,
                scenes: view.scenes.clone(),
            },
        )),
        rs_matter::dm::ChainedHandler::new_with_matcher(
            |_: u16, c: u32| c == SCENES.id,
            rs_matter::dm::clusters::decl::scenes_management::HandlerAsyncAdaptor(
                crate::scenes_core::ScenesHandler::new(
                    Dataver::new_rand(&mut rng),
                    matter,
                    view.scenes.clone(),
                    crate::scenes::LightingScenes {
                        view: view.clone(),
                        requests: requests.clone(),
                        kinds,
                    },
                ),
            ),
            EmptyHandler,
        ),
    );
    #[cfg(not(feature = "groups-scenes"))]
    let group_scenes = EmptyHandler;
    // Matches no cluster: its `run` applies changes to the endpoints.
    let h = EmptyHandler.chain(
        |_, _| false,
        applier.serve(
            matter,
            node,
            live,
            view.clone(),
            labels.clone(),
            local_identify.clone(),
            rng,
        ),
    );
    #[cfg(feature = "configuration")]
    let h = h.chain(
        |e, c| e >= 2 && c == crate::configuration::CLUSTER_ID,
        crate::configuration::Configuration {
            view: view.clone(),
            kinds,
            requests: requests.clone(),
        },
    );
    #[cfg(feature = "modes")]
    let h = h.chain(
        |ep, c| ep >= 2 && c == 0x50,
        mode_select::HandlerAsyncAdaptor(crate::modes::Modes {
            view: view.clone(),
            definitions: modes,
            requests: requests.clone(),
        }),
    );
    let h = h.chain(
        |ep, c| ep >= 2 && (c == 0x0004 || c == 0x0062),
        group_scenes,
    );
    #[cfg(feature = "battery")]
    let h = h.chain(
        |ep, c| ep >= 2 && c == 0x2f,
        Async(rs_matter::dm::clusters::decl::power_source::HandlerAdaptor(
            crate::battery::PowerSource {
                view: view.clone(),
                batteries,
            },
        )),
    );
    let h = h.chain(
        |ep, c| ep >= 2 && c == IDENTIFY.id,
        rs_matter::dm::ChainedHandler::new_with_matcher(
            move |ep: u16, _: u32| features.local_identify.contains(&ep),
            Async(identify::HandlerAdaptor(local_identify.clone())),
            identify::HandlerAsyncAdaptor(Identify {
                methods: identify_types,
                input: input.clone(),
                requests: requests.clone(),
                version: Dataver::new_rand(&mut rng),
                freshness,
            }),
        ),
    );
    let h = h.chain(
        |e, c| e >= 2 && c == Basic::CLUSTER.id,
        Async(basic::HandlerAdaptor(Basic {
            labels: labels.clone(),
            names,
            unique_ids: &features.unique_ids,
            serials: &features.serials,
            view: view.clone(),
            input: input.clone(),
            kinds,
            generation: live.generation.subscribe(),
            instance,
            freshness,
        })),
    );
    #[cfg(feature = "energy")]
    let h = h.chain(
        |e, c| e >= 2 && c == power_topology::FULL_CLUSTER.id,
        Async(power_topology::HandlerAdaptor(Electrical {
            view: view.clone(),
            kinds,
            meters,
            voltages,
            power_modes,
        })),
    );
    #[cfg(feature = "energy")]
    let h = h.chain(
        |e, c| e >= 2 && c == electrical_power::FULL_CLUSTER.id,
        Async(electrical_power::HandlerAdaptor(Electrical {
            view: view.clone(),
            kinds,
            meters,
            voltages,
            power_modes,
        })),
    );
    #[cfg(feature = "energy")]
    let h = h.chain(
        |e, c| e >= 2 && c == electrical_energy::FULL_CLUSTER.id,
        Async(electrical_energy::HandlerAdaptor(Electrical {
            view: view.clone(),
            kinds,
            meters,
            voltages,
            power_modes,
        })),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == air_quality::FULL_CLUSTER.id,
        Async(air_quality::HandlerAdaptor(Overall(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == co::FULL_CLUSTER.id,
        Async(co::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == co2::FULL_CLUSTER.id,
        Async(co2::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == no2::FULL_CLUSTER.id,
        Async(no2::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == ozone::FULL_CLUSTER.id,
        Async(ozone::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == hcho::FULL_CLUSTER.id,
        Async(hcho::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "air")]
    let h = h.chain(
        |e, c| e >= 2 && c == pm25::FULL_CLUSTER.id,
        Async(pm25::HandlerAdaptor(Concentration(view.clone()))),
    );
    #[cfg(feature = "covers")]
    let h = h
            .chain(
                |ep,cluster| ep>=2 && cluster==window_covering::FULL_CLUSTER.id,
                rs_matter::dm::ChainedHandler::new_with_matcher(
                    move |ep:u16,_:u32| matches!(kinds.get(&ep),Some(Kind::PositionAwareCover(kind)) if kind.combined()),
                    window_covering::HandlerAsyncAdaptor(WindowCover::<false,true>{mode_masks:cover_mode_masks,kinds,view:view.clone(),requests:requests.clone()}),
                    rs_matter::dm::ChainedHandler::new_with_matcher(
                        move |ep:u16,_:u32| matches!(kinds.get(&ep),Some(Kind::PositionAwareCover(kind)) if kind.tilt()),
                        window_covering::HandlerAsyncAdaptor(WindowCover::<true>{mode_masks:cover_mode_masks,kinds,view:view.clone(),requests:requests.clone()}),
                        window_covering::HandlerAsyncAdaptor(WindowCover::<false>{mode_masks:cover_mode_masks,kinds,view:view.clone(),requests:requests.clone()}),
                    ),
                ),
            );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Soil::CLUSTER.id,
        Async(soil_measurement::HandlerAdaptor(Soil {
            view: view.clone(),
            kinds,
        })),
    );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Temperature::CLUSTER.id,
        Async(temp::HandlerAdaptor(Temperature(view.clone()))),
    );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Humidity::CLUSTER.id,
        Async(humidity::HandlerAdaptor(Humidity(view.clone()))),
    );
    let h = h.chain(
        |ep, c| ep >= 2 && c == BooleanState::CLUSTER.id,
        Async(boolean_state::HandlerAdaptor(BooleanState(view.clone()))),
    );
    #[cfg(feature = "radar")]
    let h = h.chain(
        |ep, c| ep >= 2 && c == 0x80,
        rs_matter::dm::clusters::decl::boolean_state_configuration::HandlerAsyncAdaptor(
            crate::radar::Radar {
                view: view.clone(),
                settings: radar,
                requests: requests.clone(),
            },
        ),
    );
    #[cfg(feature = "radar")]
    let h = h.chain(
        |ep, c| ep >= 2 && c == 0x406,
        rs_matter::dm::ChainedHandler::new_with_matcher(
            move |ep: u16, _: u32| radar.contains_key(&ep),
            occupancy_sensing::HandlerAsyncAdaptor(crate::radar::Radar {
                view: view.clone(),
                settings: radar,
                requests: requests.clone(),
            }),
            Async(occupancy_sensing::HandlerAdaptor(Occupancy(
                view.clone(),
                kinds,
            ))),
        ),
    );
    #[cfg(not(feature = "radar"))]
    let h = h.chain(
        |ep, c| ep >= 2 && c == 0x406,
        Async(occupancy_sensing::HandlerAdaptor(Occupancy(
            view.clone(),
            kinds,
        ))),
    );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Pressure::CLUSTER.id,
        Async(pressure::HandlerAdaptor(Pressure(view.clone()))),
    );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Illuminance::CLUSTER.id,
        Async(illuminance::HandlerAdaptor(Illuminance(view.clone()))),
    );
    #[cfg(feature = "lighting")]
    let h = h.chain(
        |e, c| e >= 2 && c == Color::CLUSTER.id,
        color_control::HandlerAsyncAdaptor(Color {
            view: view.clone(),
            requests: requests.clone(),
            kinds,
            input: input.clone(),
            freshness,
        }),
    );
    #[cfg(feature = "lighting")]
    let h = h.chain(
        |e, c| e >= 2 && c == Level::<false>::CLUSTER.id,
        rs_matter::dm::ChainedHandler::new_with_matcher(
            move |ep: u16, _: u32| lighting.contains(&ep),
            level_control::HandlerAsyncAdaptor(Level::<true> {
                view: view.clone(),
                requests: requests.clone(),
                input: input.clone(),
                freshness,
            }),
            level_control::HandlerAsyncAdaptor(Level::<false> {
                view: view.clone(),
                requests: requests.clone(),
                input: input.clone(),
                freshness,
            }),
        ),
    );
    #[cfg(feature = "climate")]
    let h = h.chain(
        |e, c| e >= 2 && c == thermostat::FULL_CLUSTER.id,
        thermostat::HandlerAsyncAdaptor(Thermostat {
            kinds,
            input: input.clone(),
            requests: requests.clone(),
            freshness,
            version: Dataver::new_rand(&mut rng),
        }),
    );
    #[cfg(feature = "climate")]
    let h = h.chain(
        |e, c| e >= 2 && c == fan_control::FULL_CLUSTER.id,
        fan_control::HandlerAsyncAdaptor(Fan {
            kinds,
            input: input.clone(),
            requests: requests.clone(),
            freshness,
            version: Dataver::new_rand(&mut rng),
            intents: Default::default(),
            writing: tokio::sync::Mutex::new(()),
        }),
    );
    #[cfg(feature = "lighting")]
    let h = h.chain(
        |e, c| e >= 2 && c == Power::<false>::CLUSTER.id,
        rs_matter::dm::ChainedHandler::new_with_matcher(
            move |ep: u16, _: u32| lighting.contains(&ep),
            on_off::HandlerAsyncAdaptor(Power::<true> {
                view: view.clone(),
                requests: requests.clone(),
                input: input.clone(),
                freshness,
            }),
            on_off::HandlerAsyncAdaptor(Power::<false> {
                view: view.clone(),
                requests: requests.clone(),
                input: input.clone(),
                freshness,
            }),
        ),
    );
    #[cfg(feature = "buttons")]
    let h = h.chain(
        |e, c| e >= 2 && c == Switch::CLUSTER.id,
        Async(switch::HandlerAdaptor(Switch {
            events: tokio::sync::Mutex::new(gestures),
            version: Dataver::new_rand(&mut rng),
        })),
    );
    #[cfg(feature = "measurements")]
    let h = h.chain(
        |e, c| e >= 2 && c == Flow::CLUSTER.id,
        Async(flow::HandlerAdaptor(Flow(view))),
    );
    // The last link is matched first, and each link a request passes is a
    // stack frame: keep the root node (commissioning, CASE, ACL) and
    // Descriptor, which every controller reads, at the front.
    let h = h.chain(
        |e, c| e >= 2 && c == desc::DescHandler::CLUSTER.id,
        Async(desc::DescHandler::new(Dataver::new_rand(&mut rng)).adapt()),
    );
    let h = h.chain(
        |e, c| e == 1 && c == desc::DescHandler::CLUSTER.id,
        Async(desc::DescHandler::new_aggregator(Dataver::new_rand(&mut rng)).adapt()),
    );
    let h = h.chain(
        |e, _| e == 0,
        Async(MatterStack::<HEAP, EthNetwork>::root_handler(
            matter,
            &(),
            rng,
        )),
    );
    #[cfg(not(feature = "buttons"))]
    drop(gestures);
    (node, h)
}
