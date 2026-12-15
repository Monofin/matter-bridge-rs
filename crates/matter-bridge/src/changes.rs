//! Changes to the bridged endpoints while the bridge serves.
//!
//! The bridge owner sends the whole new set of bridged endpoints ([`Update`]);
//! the bridge works out what changed and applies it, all of it or none of it,
//! with the same result as a restart on the new set:
//!
//! - An endpoint that is new is added. Subscribers get its attributes and the
//!   new Descriptor PartsList of the root and the aggregator.
//! - An endpoint that is gone is retired: removed from the node, out of every
//!   group, its scenes and its controller-assigned name forgotten.
//! - An endpoint whose shape (device types, clusters, features) changed is
//!   removed and added back under the same ID.
//!
//! Any of these bumps ConfigurationVersion, as a restart on the new set would,
//! so a controller that watches it rather than PartsList reads the node again.
//! A new endpoint is listed in the PartsLists, and ConfigurationVersion
//! bumped, only once every subscriber has been sent its attributes: Apple
//! Home builds a bridged accessory's details (maker, model, serial) when it
//! sees the endpoint listed, and does not update them later. Retirements in
//! the same update go out first, in a report of their own: Home adds no
//! accessory from a PartsList change that also removes one.
//! - An endpoint whose shape is the same but whose values changed (its name,
//!   for example) has every attribute reported again.
//!
//! Every other endpoint is untouched. Nothing here waits on a timer: the wait
//! for subscribers ends with their reports.
use crate::live::Composition;
use crate::local_identify::LocalIdentify;
use crate::model::View;
use crate::{CompositionRecord, EndpointFeatures, Kind, Node};
use anyhow::{Context as _, Result, anyhow};
use rand::Rng;
use rs_matter::Matter;
use rs_matter::dm::{
    AsyncHandler, Dataver, DmError, DmErrorCode, HandlerContext, ImStats as _, ImStatusErrorCode,
    InvokeContext, InvokeReply, LifecycleOp, MatchContext, ReadContext, ReadReply, WriteContext,
};
use rs_matter::error::Error;
use rs_matter::persist::KvBlobStoreAccess;
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

/// The bridged endpoints the bridge is to serve from now on.
#[derive(Clone, Debug, Default)]
pub struct Update {
    pub kinds: BTreeMap<u16, Kind>,
    pub features: EndpointFeatures,
    /// Let an endpoint take another device type or cluster set under its ID.
    /// The bridge then bumps its ConfigurationVersion, as the specification
    /// asks, but a controller that only follows PartsList keeps the old
    /// shape: the Home Assistant Matter Server (8.1) does. Without this, such
    /// an update is refused, so the caller can retire the endpoint and add a
    /// new one, which every controller follows.
    pub same_id_reshape: bool,
}

/// What an [`Update`] changed, by endpoint ID.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Applied {
    pub added: Vec<u16>,
    pub retired: Vec<u16>,
    /// Same shape, new values (a new name, for example).
    pub updated: Vec<u16>,
    /// New shape under the same ID.
    pub reshaped: Vec<u16>,
    /// The new ConfigurationVersion, when an endpoint was added, retired or
    /// reshaped.
    pub configuration_version: Option<u32>,
}

impl Applied {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty()
            && self.retired.is_empty()
            && self.updated.is_empty()
            && self.reshaped.is_empty()
    }
}

/// Where the bridge answers one [`Update`]. An error means nothing changed,
/// unless the store failed, which stops the bridge as any failed write does.
pub type Reply = tokio::sync::oneshot::Sender<Result<Applied>>;

/// The changes a serving bridge applies, in order.
pub type Updates = tokio::sync::mpsc::Receiver<(Update, Reply)>;

/// What the applier needs from before the data model exists.
pub(crate) struct Applier<'a> {
    record: Option<&'a dyn CompositionRecord>,
    shapes: BTreeMap<u16, String>,
    updates: Option<Updates>,
}

impl<'a> Applier<'a> {
    pub(crate) fn new(
        record: Option<&'a dyn CompositionRecord>,
        shapes: BTreeMap<u16, String>,
        updates: Option<Updates>,
    ) -> Self {
        Self {
            record,
            shapes,
            updates,
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn serve<R: Rng + Copy>(
        self,
        matter: &'a Matter<'a>,
        node: &'a Node,
        live: &'a Composition,
        view: Rc<View>,
        labels: Rc<RefCell<crate::labels::Labels<'a>>>,
        local_identify: LocalIdentify,
        rng: R,
    ) -> Changer<'a, R> {
        Changer {
            matter,
            node,
            live,
            view,
            labels,
            local_identify,
            rng: Cell::new(rng),
            record: self.record,
            shapes: RefCell::new(self.shapes),
            updates: RefCell::new(self.updates),
        }
    }
}

/// Applies each [`Update`] from its handler `run`, which holds the change
/// notifier of the running data model. Matches no cluster.
pub(crate) struct Changer<'a, R> {
    matter: &'a Matter<'a>,
    node: &'a Node,
    live: &'a Composition,
    view: Rc<View>,
    labels: Rc<RefCell<crate::labels::Labels<'a>>>,
    local_identify: LocalIdentify,
    rng: Cell<R>,
    record: Option<&'a dyn CompositionRecord>,
    shapes: RefCell<BTreeMap<u16, String>>,
    updates: RefCell<Option<Updates>>,
}

const DESCRIPTOR: u32 = 0x001d;
const PARTS_LIST: u32 = 0x0003;

/// Passes every change notification on except the Descriptor PartsList
/// ones, which it keeps for later.
struct HoldPartsLists<'c, C> {
    inner: &'c C,
    held: RefCell<BTreeSet<u16>>,
}
impl<C: rs_matter::dm::AttrChangeNotifier> rs_matter::dm::AttrChangeNotifier
    for HoldPartsLists<'_, C>
{
    fn notify_attr_changed(&self, endpoint: u16, cluster: u32, attr: u32) {
        if cluster == DESCRIPTOR && attr == PARTS_LIST {
            self.held.borrow_mut().insert(endpoint);
        } else {
            self.inner.notify_attr_changed(endpoint, cluster, attr);
        }
    }
    fn notify_cluster_changed(&self, endpoint: u16, cluster: u32) {
        self.inner.notify_cluster_changed(endpoint, cluster);
    }
    fn notify_endpoint_changed(&self, endpoint: u16) {
        self.inner.notify_endpoint_changed(endpoint);
    }
    fn notify_all_changed(&self) {
        self.inner.notify_all_changed();
    }
}

/// How one endpoint changes.
enum Step {
    Add(rs_matter::dm::Endpoint<'static>),
    Retire,
    Update,
    Reshape(rs_matter::dm::Endpoint<'static>),
}

impl<R: Rng + Copy> Changer<'_, R> {
    fn dataver(&self) -> Dataver {
        let mut rng = self.rng.get();
        let version = Dataver::new_rand(&mut rng);
        self.rng.set(rng);
        version
    }

    /// Work out every step first: nothing changes unless all of them can be
    /// taken.
    fn plan(&self, update: &Update) -> Result<BTreeMap<u16, Step>> {
        crate::check_endpoints(&update.kinds, &update.features)?;
        let mut steps = BTreeMap::new();
        let served: BTreeSet<u16> = self.live.kinds.keys().into_iter().collect();
        for &ep in served.difference(&update.kinds.keys().copied().collect()) {
            steps.insert(ep, Step::Retire);
        }
        let shapes = self.shapes.borrow();
        for (&ep, &kind) in &update.kinds {
            let features = update.features.only(ep);
            let current = self.live.endpoint(ep);
            if current.as_ref() == Some(&(kind, features.clone())) {
                continue;
            }
            let kinds = BTreeMap::from([(ep, kind)]);
            let endpoint = crate::served_endpoints(&kinds, &features)?
                .into_iter()
                .find(|e| e.id == ep)
                .with_context(|| format!("endpoint {ep} has no metadata"))?;
            let step = match current {
                None => Step::Add(endpoint),
                Some(_) if shapes.get(&ep) == Some(&crate::shape(&endpoint, Some(&kind))) => {
                    Step::Update
                }
                Some(_) if update.same_id_reshape => Step::Reshape(endpoint),
                Some(_) => anyhow::bail!(
                    "endpoint {ep} would become another device type or change its clusters; \
                     controllers do not all follow that under the same ID, so retire it and add a new endpoint"
                ),
            };
            steps.insert(ep, step);
        }
        Ok(steps)
    }

    /// Apply `update`, or with `retire_only` only its retirements.
    fn apply(
        &self,
        ctx: &impl HandlerContext,
        update: &Update,
        retire_only: bool,
    ) -> Result<(Applied, BTreeSet<u16>)> {
        let mut steps = self.plan(update)?;
        if retire_only {
            steps.retain(|_, step| matches!(step, Step::Retire));
        }
        let mut applied = Applied::default();
        let hold = HoldPartsLists {
            inner: ctx,
            held: RefCell::new(BTreeSet::new()),
        };
        if steps.is_empty() {
            return Ok((applied, BTreeSet::new()));
        }
        #[cfg_attr(not(feature = "groups-scenes"), allow(unused_variables))]
        let has = |endpoint: &rs_matter::dm::Endpoint<'_>, cluster: u32| {
            endpoint.clusters.iter().any(|c| c.id == cluster)
        };
        #[cfg_attr(not(feature = "groups-scenes"), allow(unused_variables))]
        let served =
            |ep: u16, cluster: u32| crate::endpoints_with(self.node, cluster).contains(&ep);
        // Storage first: a failure here leaves every endpoint as it was.
        for (&ep, step) in &steps {
            // The operator named the endpoint again: that name replaces one a
            // controller gave it.
            if matches!(step, Step::Update | Step::Reshape(_))
                && self.live.features.labels.get(&ep).as_ref() != update.features.labels.get(&ep)
            {
                ctx.kv()
                    .access(|store, scratch| self.labels.borrow_mut().forget(ep, store, scratch))?;
            }
        }
        for (&ep, step) in &steps {
            match step {
                Step::Add(endpoint) | Step::Reshape(endpoint) => {
                    ctx.kv()
                        .access(|store, _| self.labels.borrow_mut().load_endpoint(ep, store))?;
                    #[cfg(feature = "groups-scenes")]
                    {
                        let scenes = crate::model::SCENES.id;
                        // A stored scene describes the old device: a new
                        // device type starts without scenes.
                        if served(ep, scenes) && matches!(step, Step::Reshape(_)) {
                            self.view.scenes.retire(ctx.kv(), ep)?;
                        }
                        if has(endpoint, scenes) {
                            self.view.scenes.configure(ctx.kv(), ep)?;
                        }
                        if !has(endpoint, crate::model::GROUPS.id)
                            && served(ep, crate::model::GROUPS.id)
                        {
                            crate::groups_core::retire_endpoint(self.matter, ctx.kv(), ep)?;
                        }
                    }
                }
                Step::Retire => {
                    ctx.kv().access(|store, scratch| {
                        self.labels.borrow_mut().forget(ep, store, scratch)
                    })?;
                    #[cfg(feature = "groups-scenes")]
                    {
                        if served(ep, crate::model::SCENES.id) {
                            self.view.scenes.retire(ctx.kv(), ep)?;
                        }
                        if served(ep, crate::model::GROUPS.id) {
                            crate::groups_core::retire_endpoint(self.matter, ctx.kv(), ep)?;
                        }
                    }
                }
                Step::Update => {}
            }
        }
        // Then the node and the tables, which cannot fail.
        let mut shapes = self.shapes.borrow_mut();
        for (ep, step) in steps {
            let kind = update.kinds.get(&ep).copied();
            let features = update.features.only(ep);
            match step {
                Step::Retire => {
                    self.node.remove(ep, ctx);
                    self.live.set(ep, None);
                    self.local_identify.set(ep, None);
                    self.view.forget(ep);
                    shapes.remove(&ep);
                    applied.retired.push(ep);
                }
                Step::Update => {
                    self.live.set(ep, kind.map(|kind| (kind, &features)));
                    self.view
                        .false_when_unknown
                        .set(ep, features.false_when_unknown.contains(&ep));
                    ctx.notify_endpoint_changed(ep);
                    applied.updated.push(ep);
                }
                Step::Add(endpoint) | Step::Reshape(endpoint) => {
                    let reshape = self.node.remove(ep, ctx).is_some();
                    if reshape {
                        self.view.forget(ep);
                    }
                    // The handlers read the tables: fill them before the
                    // endpoint is served.
                    self.live.set(ep, kind.map(|kind| (kind, &features)));
                    self.view
                        .false_when_unknown
                        .set(ep, features.false_when_unknown.contains(&ep));
                    self.local_identify.set(
                        ep,
                        features
                            .local_identify
                            .contains(&ep)
                            .then(|| self.dataver()),
                    );
                    shapes.insert(ep, crate::shape(&endpoint, kind.as_ref()));
                    // Capacity was checked with the plan.
                    if (if reshape {
                        self.node.add(endpoint, ctx)
                    } else {
                        self.node.add(endpoint, &hold)
                    })
                    .is_err()
                    {
                        return Err(anyhow!("endpoint {ep} could not be added"));
                    }
                    if reshape {
                        applied.reshaped.push(ep);
                    } else {
                        applied.added.push(ep);
                    }
                }
            }
        }
        let held = hold.held.into_inner();
        if held.is_empty()
            && !(applied.added.is_empty()
                && applied.retired.is_empty()
                && applied.reshaped.is_empty())
        {
            applied.configuration_version =
                Some(self.matter.bump_configuration_version(ctx.kv(), ctx)?);
        }
        if let Some(record) = self.record {
            // Advisory, as at startup: the next start bumps once more instead.
            if let Err(e) = record.record(&crate::fingerprint(&shapes)) {
                eprintln!("Could not record the endpoint composition: {e}");
            }
        }
        self.live.changed();
        Ok((applied, held))
    }
}

impl<R: Rng + Copy> Changer<'_, R> {
    /// Apply `update` so that each controller sees retirements, then the
    /// attributes of new endpoints, then their listing, each in its own
    /// report. Apple Home adds no accessory from a PartsList change that also
    /// removes one, and builds an accessory's details when it sees it listed.
    async fn apply_in_order(&self, ctx: &impl HandlerContext, update: &Update) -> Result<Applied> {
        let steps = self.plan(update)?;
        let retires = steps.values().any(|step| matches!(step, Step::Retire));
        let adds = steps.values().any(|step| matches!(step, Step::Add(_)));
        let mut retired = Vec::new();
        if retires && adds {
            let (first, _) = self.apply(ctx, update, true)?;
            retired = first.retired;
            ctx.im_stats().wait_changes_reported().await;
        }
        let (mut applied, held) = self.apply(ctx, update, false)?;
        applied.retired.splice(0..0, retired);
        if !held.is_empty() {
            ctx.im_stats().wait_changes_reported().await;
            for &ep in held.iter() {
                ctx.notify_attr_changed(ep, DESCRIPTOR, PARTS_LIST);
            }
            applied.configuration_version =
                Some(self.matter.bump_configuration_version(ctx.kv(), ctx)?);
        }
        Ok(applied)
    }
}

impl<R: Rng + Copy> AsyncHandler for Changer<'_, R> {
    async fn read(&self, _: impl ReadContext, _: impl ReadReply) -> Result<(), DmError> {
        Err(DmErrorCode::Status(ImStatusErrorCode::UnsupportedAttribute).into())
    }
    async fn write(&self, _: impl WriteContext) -> Result<(), DmError> {
        Err(DmErrorCode::Status(ImStatusErrorCode::UnsupportedAttribute).into())
    }
    async fn invoke(&self, _: impl InvokeContext, _: impl InvokeReply) -> Result<(), DmError> {
        Err(DmErrorCode::Status(ImStatusErrorCode::UnsupportedCommand).into())
    }
    fn bump_dataver(&self, _: impl MatchContext) {}
    fn lifecycle(&self, _: impl HandlerContext, _: LifecycleOp) -> Result<(), Error> {
        Ok(())
    }
    async fn run(&self, ctx: impl HandlerContext) -> Result<(), Error> {
        let updates = self.updates.borrow_mut().take();
        if let Some(mut updates) = updates {
            while let Some((update, reply)) = updates.recv().await {
                let result = self.apply_in_order(&ctx, &update).await;
                if let Err(e) = &result {
                    eprintln!("Endpoint update refused: {e:#}");
                }
                // The sender may have given up waiting; the change stands.
                let _ = reply.send(result);
            }
        }
        // No more updates: keep serving what is served.
        core::future::pending().await
    }
}
