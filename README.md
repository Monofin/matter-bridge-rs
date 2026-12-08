# matter-bridge-rs

Shared Matter bridge crates, built on [rs-matter](https://github.com/project-chip/rs-matter), for small
bridges that present non-Matter devices as Matter bridged endpoints. Each bridge is its own binary and
depends on these crates by pinned git revision; nothing is shared at runtime.

Consumers today:

- [zigbee-matter-rs](https://github.com/Monofin/zigbee-matter-rs): Zigbee (EZSP) devices.
- [matter-risco](https://github.com/Monofin/matter-risco): Risco alarm zones (adoption in progress).

## Crates

- `crates/matter-bridge`: endpoint model, observation validity and liveness, every cluster handler
  (lighting, colour, covers, sensors, meters, climate, Groups and Scenes, ...), command plumbing and
  the idle-spin fix (`StableWaker`). Moved from zigbee-matter-rs `crates/matter-frontend` with its
  history.
- `crates/matter-bridge-host`: Linux hosting: durable file-backed fabric storage (`FabricStore`),
  backup verification, the endpoint composition record, the standard network stack with optional
  interface pinning, and `serve`/`serve_with_features`. Re-exports `matter-bridge`.
- `vendor/rs-matter-node-core`: rs-matter's node core at the pinned revision with strict fabric
  storage and a 128-endpoint group profile. Required. See `vendor/rs-matter-node-core/UPSTREAM.md`.
- `vendor/rs-matter-im`: rs-matter's interaction model at the pinned revision with exact
  changed-attribute tracking, concurrent subscription reporters (at most one report in flight per
  subscriber) and a `latency` log target. Optional per bridge; it needs `max-im-buffers-64` on
  `rs-matter-stack`. See `vendor/rs-matter-im/UPSTREAM.md`.

## Using it

```toml
[dependencies]
matter-bridge = { git = "https://github.com/Monofin/matter-bridge-rs", rev = "<commit>" }

# Required in the consumer's workspace root as well: Cargo ignores [patch] in dependencies.
[patch."https://github.com/project-chip/rs-matter"]
rs-matter-node-core = { git = "https://github.com/Monofin/matter-bridge-rs", rev = "<same commit>" }
# Optional: exact change tracking and concurrent reporters (also enable
# rs-matter-stack's max-im-buffers-64).
rs-matter-im = { git = "https://github.com/Monofin/matter-bridge-rs", rev = "<same commit>" }
```

Each bridge chooses its own rs-matter sizing features. Bump the revision in a bridge only after that
bridge's own qualification suite passes on it.

## Parity checks

`qualification/matter_surface.py` is the reference copy of the Matter surface snapshot used by each
bridge's controller tests. It reads every endpoint's Descriptor, global attribute lists, FeatureMap,
ClusterRevision and descriptive values at the TLV level and compares them with a recorded golden file.
Copy it unchanged into a bridge's test suite.

## Tests

```sh
cargo test --locked --workspace --all-targets
cargo test --locked --manifest-path vendor/rs-matter-node-core/Cargo.toml \
  --features strict-fabric-storage,groups,max-group-endpoints-per-fabric-128,max-groups-per-fabric-32,max-group-keys-per-fabric-5 --lib
cargo test --locked --manifest-path vendor/rs-matter-im/Cargo.toml
```

## Licence

Original code is MIT OR Apache-2.0. Adapted rs-matter code stays Apache-2.0; see THIRD-PARTY.md.
