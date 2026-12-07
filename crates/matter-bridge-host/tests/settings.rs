//! Endpoint settings that cannot be honoured are refused before serving.
#![recursion_limit = "256"]
use matter_bridge_host::{EndpointFeatures, Instance, Kind, Samples, serve_with_features};
use std::{collections::BTreeMap, time::Duration};

fn refused(kinds: BTreeMap<u16, Kind>, features: EndpointFeatures) -> String {
    let dir = tempdir();
    let (_samples, rx) = tokio::sync::watch::channel(Samples::new());
    let (_gestures, gestures) = tokio::sync::mpsc::channel(1);
    let (requests, _pending) = tokio::sync::mpsc::channel(1);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        let settings = Instance {
            instance_id: "0123456789abcdef01234567",
            passcode: 20202021,
            discriminator: 3840,
            matter_port: 5540,
            freshness: Duration::from_secs(30),
            bridge_name: "Settings test bridge",
        };
        tokio::time::timeout(
            Duration::from_secs(5),
            serve_with_features(settings, &dir, &kinds, &features, rx, gestures, requests),
        )
        .await
        .expect("invalid settings must be refused, not served")
    });
    let _ = std::fs::remove_dir_all(&dir);
    format!("{:#}", result.expect_err("settings accepted"))
}

fn tempdir() -> std::path::PathBuf {
    use std::sync::atomic::{AtomicU32, Ordering};
    static N: AtomicU32 = AtomicU32::new(0);
    let dir = std::env::temp_dir().join(format!(
        "matter-bridge-settings-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[test]
fn risco_presentation_settings_are_checked() {
    let contact = BTreeMap::from([(2, Kind::Contact), (3, Kind::Temperature)]);
    let mut f = EndpointFeatures::default();
    f.false_when_unknown.insert(3);
    assert!(refused(contact.clone(), f).contains("detectors only"));

    let mut f = EndpointFeatures::default();
    f.local_identify.insert(9);
    assert!(refused(contact.clone(), f).contains("local Identify"));

    let mut f = EndpointFeatures::default();
    f.unique_ids.insert(2, "x".repeat(33));
    assert!(refused(contact.clone(), f).contains("bridged identity"));

    let mut f = EndpointFeatures::default();
    f.unique_ids.insert(2, String::new());
    assert!(refused(contact.clone(), f).contains("bridged identity"));

    let mut f = EndpointFeatures::default();
    f.minimal_basic.insert(7);
    assert!(refused(contact, f).contains("bridged identity"));
}
