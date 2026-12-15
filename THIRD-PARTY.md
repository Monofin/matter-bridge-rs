# Licensing and provenance

Original project code is available under MIT OR Apache-2.0. It was written for, and moved here from,
[Monofin/zigbee-matter-rs](https://github.com/Monofin/zigbee-matter-rs); history is preserved.

The Matter implementation is Project CHIP rs-matter under Apache-2.0, taken from the
[Monofin/rs-matter](https://github.com/Monofin/rs-matter) fork pinned in `crates/matter-bridge/Cargo.toml`.
The fork's changes stay Apache-2.0 and are meant for upstream; see its `FORK.md`. Tests and examples use its published development attestation credentials. Household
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
