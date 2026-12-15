//! A serving bridge adds, renames, reshapes and retires bridged endpoints
//! without a restart, and refuses an update it cannot serve without changing
//! anything.
#![recursion_limit = "256"]
use matter_bridge_host::{
    Applied, EndpointFeatures, Instance, Kind, Samples, Update, serve_with_updates, stop,
};
use std::{collections::BTreeMap, time::Duration};

#[test]
fn endpoints_change_while_the_bridge_serves() {
    let dir = std::env::temp_dir().join(format!("matter-bridge-live-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let start = BTreeMap::from([(2, Kind::Contact), (3, Kind::Temperature)]);
    let (_samples, rx) = tokio::sync::watch::channel(Samples::new());
    let (_gestures, gestures) = tokio::sync::mpsc::channel(1);
    let (requests, _pending) = tokio::sync::mpsc::channel(1);
    let (updates, received) = tokio::sync::mpsc::channel(1);
    let port = 20000 + (std::process::id() % 20000) as u16;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let settings = Instance {
            instance_id: "0123456789abcdef01234567",
            passcode: 20202021,
            discriminator: 3840,
            matter_port: port,
            freshness: Duration::from_secs(30),
            bridge_name: "Live update test bridge",
        };
        let apply_with = |kinds: BTreeMap<u16, Kind>,
                          features: EndpointFeatures,
                          same_id_reshape| {
            let updates = updates.clone();
            async move {
                let (reply, answer) = tokio::sync::oneshot::channel::<anyhow::Result<Applied>>();
                let update = Update {
                    kinds,
                    features,
                    same_id_reshape,
                };
                updates.send((update, reply)).await.expect("bridge stopped");
                answer.await.expect("no answer")
            }
        };
        let apply = |kinds, features| apply_with(kinds, features, false);
        let steps = async {
            let added = BTreeMap::from([
                (2, Kind::Contact),
                (3, Kind::Temperature),
                (4, Kind::Humidity),
            ]);
            let applied = apply(added.clone(), EndpointFeatures::default())
                .await
                .unwrap();
            // An added endpoint bumps ConfigurationVersion, as a restart would.
            let after_add = applied.configuration_version.expect("no bump on add");
            assert_eq!(
                applied,
                Applied {
                    added: vec![4],
                    configuration_version: Some(after_add),
                    ..Applied::default()
                }
            );

            // The same set again changes nothing.
            let applied = apply(added.clone(), EndpointFeatures::default())
                .await
                .unwrap();
            assert!(applied.is_empty(), "{applied:?}");

            let mut named = EndpointFeatures::default();
            named.labels.insert(2, "Back door".into());
            let applied = apply(added.clone(), named.clone()).await.unwrap();
            assert_eq!(
                applied,
                Applied {
                    updated: vec![2],
                    ..Applied::default()
                }
            );

            let mut reshaped = added.clone();
            reshaped.insert(3, Kind::Pressure);
            // Refused unless asked for: not every controller follows it.
            assert!(apply(reshaped.clone(), named.clone()).await.is_err());
            let applied = apply_with(reshaped.clone(), named.clone(), true)
                .await
                .unwrap();
            assert_eq!(applied.reshaped, vec![3]);
            let after_reshape = applied.configuration_version.expect("no bump on reshape");
            assert!(after_reshape > after_add);
            assert!(applied.added.is_empty() && applied.retired.is_empty());

            // Refused whole: endpoint 1 is the aggregator.
            let mut refused = reshaped.clone();
            refused.insert(1, Kind::Contact);
            refused.remove(&4);
            assert!(apply(refused, named.clone()).await.is_err());

            reshaped.remove(&4);
            let applied = apply(reshaped, named).await.unwrap();
            let after_retire = applied.configuration_version.expect("no bump on retire");
            assert!(after_retire > after_reshape);
            assert_eq!(
                applied,
                Applied {
                    retired: vec![4],
                    configuration_version: Some(after_retire),
                    ..Applied::default()
                }
            );
            stop();
        };
        let none = EndpointFeatures::default();
        let serve = serve_with_updates(
            settings,
            &dir,
            &start,
            &none,
            rx,
            gestures,
            requests,
            Some(received),
        );
        let (served, ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(serve, steps)
        })
        .await
        .expect("updates were not applied");
        served.expect("bridge failed");
    });
    let _ = std::fs::remove_dir_all(&dir);
}
