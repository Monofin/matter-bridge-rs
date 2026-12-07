//! A supervisor may serve again in the same process after the bridge stops
//! (matter-risco restarts Matter 30 s after a failure).
#![recursion_limit = "256"]
use matter_bridge_host::{Instance, Kind, Samples, serve};
use std::{collections::BTreeMap, time::Duration};

#[test]
fn bridge_can_be_served_again_in_the_same_process() {
    let dir = std::env::temp_dir().join(format!("matter-bridge-restart-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let kinds = BTreeMap::from([(2, Kind::Contact)]);
    let port = 20000 + (std::process::id() % 20000) as u16;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for round in 0..2 {
        let (_samples, rx) = tokio::sync::watch::channel(Samples::new());
        let (_gestures, gestures) = tokio::sync::mpsc::channel(1);
        let (requests, _pending) = tokio::sync::mpsc::channel(1);
        let settings = Instance {
            instance_id: "0123456789abcdef01234567",
            passcode: 20202021,
            discriminator: 3840,
            matter_port: port,
            freshness: Duration::from_secs(30),
            bridge_name: "Restart test bridge",
        };
        let outcome = runtime.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(2),
                serve(settings, &dir, &kinds, rx, gestures, requests),
            )
            .await
        });
        assert!(
            outcome.is_err(),
            "round {round}: bridge stopped early: {outcome:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
