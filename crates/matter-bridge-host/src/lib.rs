//! Linux hosting for [`matter_bridge`]: durable file-backed fabric storage,
//! backup verification, the standard network stack with built-in mDNS, and
//! optional pinning to one network interface. Everything in `matter_bridge` is
//! re-exported, so a Linux bridge needs only this crate.
#![recursion_limit = "256"]
mod netif;
mod storage;
pub use matter_bridge::*;
pub use netif::OnlyNetif;
pub use storage::{CompositionFile, FabricStore, verify_restored_state};

use anyhow::Result;
use rs_matter::{
    dm::networks::SysNetifs,
    stack::{eth::PreexistingEthernet, net::std::StdNetStack},
    transport::network::mdns::builtin::BuiltinMdns,
};
use std::{collections::BTreeMap, path::Path};
use tokio::sync::watch;

/// Run one development-attested bridge per process. The caller owns shutdown.
pub async fn serve(
    settings: Instance<'_>,
    fabric_dir: &Path,
    kinds: &BTreeMap<u16, Kind>,
    rx: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<Request>,
) -> Result<()> {
    serve_with_features(
        settings,
        fabric_dir,
        kinds,
        &EndpointFeatures::default(),
        rx,
        gestures,
        requests,
    )
    .await
}

/// [`serve`] with endpoint features, on every interface, with a [`FabricStore`]
/// in `fabric_dir`.
pub async fn serve_with_features(
    settings: Instance<'_>,
    fabric_dir: &Path,
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
    rx: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<Request>,
) -> Result<()> {
    serve_with_updates(
        settings, fabric_dir, kinds, features, rx, gestures, requests, None,
    )
    .await
}

/// [`serve_with_features`], applying each [`Update`] from `updates` while it
/// serves: bridged endpoints are added, retired, renamed and changed without
/// a restart.
#[allow(clippy::too_many_arguments)]
pub async fn serve_with_updates(
    settings: Instance<'_>,
    fabric_dir: &Path,
    kinds: &BTreeMap<u16, Kind>,
    features: &EndpointFeatures,
    rx: watch::Receiver<Samples>,
    gestures: tokio::sync::mpsc::Receiver<(u16, Gesture)>,
    requests: tokio::sync::mpsc::Sender<Request>,
    updates: Option<Updates>,
) -> Result<()> {
    let store = FabricStore::open(fabric_dir)?;
    let storage_failed = Some(store.failures());
    let composition = CompositionFile::in_dir(fabric_dir);
    serve_on(
        settings,
        Platform {
            store,
            storage_failed,
            network: std_network(None),
            basic_info: None,
            composition: Some(&composition),
            updates,
        },
        kinds,
        features,
        rx,
        gestures,
        requests,
    )
    .await
}

/// The standard network stack and built-in mDNS responder, on every interface
/// or only on `interface`.
pub fn std_network(
    interface: Option<&str>,
) -> PreexistingEthernet<StdNetStack, OnlyNetif<SysNetifs>, &'static (), BuiltinMdns> {
    PreexistingEthernet::new(
        StdNetStack::new(),
        OnlyNetif::new(SysNetifs, interface),
        &(),
        BuiltinMdns::new(),
    )
}
