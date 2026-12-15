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

rs-matter comes from the [Monofin/rs-matter](https://github.com/Monofin/rs-matter) fork, branch
`monofin`: upstream main plus shared dynamic endpoints (`SharedDynamicNode`, live add and remove of
bridged endpoints), strict fabric storage, a 128-endpoint group profile, exact changed-attribute
tracking and concurrent subscription reporters (which need `max-im-buffers-64` on `rs-matter-stack`).
Each change is its own branch in the fork, described in its `FORK.md`, and is meant for upstream.

## Using it

```toml
[dependencies]
matter-bridge = { git = "https://github.com/Monofin/matter-bridge-rs", rev = "<commit>" }
# Any direct rs-matter dependencies use the same fork revision as this crate.
rs-matter = { git = "https://github.com/Monofin/rs-matter", rev = "<fork commit>" }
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
```

## Licence

Original code is MIT OR Apache-2.0. Adapted rs-matter code stays Apache-2.0; see THIRD-PARTY.md.
