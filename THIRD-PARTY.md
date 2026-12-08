# Licensing and provenance

Original project code is available under MIT OR Apache-2.0. It was written for, and moved here from,
[Monofin/zigbee-matter-rs](https://github.com/Monofin/zigbee-matter-rs); history is preserved.

The Matter implementation is Project CHIP rs-matter, pinned in `crates/matter-bridge/Cargo.toml`, under
Apache-2.0. Tests and examples use its published development attestation credentials. Household
operational credentials are generated on the target. [rs-matter licence](https://github.com/project-chip/rs-matter/blob/caeeff5835ed31af12b36da3146ac55c751535c8/LICENSE),
also in `notices/rs-matter-LICENSE`.

## Adapted rs-matter Groups and Scenes Management handlers

`crates/matter-bridge/src/groups_core.rs` and `scenes_core.rs` derive from Project CHIP Authors'
Apache-2.0 implementation in
[`project-chip/rs-matter`](https://github.com/project-chip/rs-matter/tree/caeeff5835ed31af12b36da3146ac55c751535c8/rs-matter-dm/src/clusters)
at revision `caeeff5835ed31af12b36da3146ac55c751535c8`. Their original copyright and Apache-2.0
notices remain in those files. Local adaptations return persistence failures, stage or roll back
mutations, isolate scene bookkeeping by endpoint, and verify physically confirmed scene values before
declaring a recall valid. These adapted files remain Apache-2.0; they are not relicensed under MIT.

## Adapted rs-matter interaction model reporters

`vendor/rs-matter-im` is the Apache-2.0 package from the same pinned
`caeeff5835ed31af12b36da3146ac55c751535c8` rs-matter revision. Its original
copyright headers and licence are retained. The standalone manifest expands
upstream workspace metadata; changed attributes are tracked exactly instead of
in a fixed table that coarsens to wildcards, reports log their latency, and
subscription reports go out from several reporters, at
most one in flight per subscriber, so a slow subscriber does not delay the
others. See `vendor/rs-matter-im/UPSTREAM.md`. This adaptation remains
Apache-2.0.

## Adapted rs-matter node-core capacity

`vendor/rs-matter-node-core` is the Apache-2.0 package from the same pinned rs-matter revision. Its
original copyright headers and licence are retained. The standalone manifest expands upstream
workspace metadata; a local opt-in feature allows 128 endpoints per group, with full-capacity
persistence tests, and `strict-fabric-storage` makes fabric, Basic Information and clock loading
fail closed. See `vendor/rs-matter-node-core/UPSTREAM.md`. This adaptation remains Apache-2.0.
