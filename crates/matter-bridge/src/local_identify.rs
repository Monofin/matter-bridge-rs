//! Identify answered by the bridge itself, for endpoints whose device has no
//! way to identify physically (an alarm panel zone, for example). It reports
//! IdentifyType None, counts IdentifyTime down locally and accepts Identify and
//! TriggerEffect, as rs-matter's IdentifyHandler does for one endpoint.
use rs_matter::dm::clusters::identify::{self, IdentifyHandler};
use rs_matter::dm::{Cluster, Dataver, HandlerContext, InvokeContext, ReadContext, WriteContext};
use rs_matter::error::{Error, ErrorCode};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

/// Shared by the handler chain and the change applier, which adds and removes
/// endpoints while the bridge serves.
#[derive(Clone)]
pub(crate) struct LocalIdentify(Rc<Inner>);

struct Inner {
    handlers: RefCell<BTreeMap<u16, Rc<IdentifyHandler>>>,
    version: Dataver,
    /// Wakes `run` to serve a changed set of endpoints.
    changed: tokio::sync::Notify,
}

impl LocalIdentify {
    pub(crate) fn new(
        endpoints: impl IntoIterator<Item = u16>,
        version: Dataver,
        rand: impl FnMut() -> Dataver,
    ) -> Self {
        let mut rand = rand;
        Self(Rc::new(Inner {
            handlers: RefCell::new(
                endpoints
                    .into_iter()
                    .map(|ep| (ep, Rc::new(IdentifyHandler::new(rand()))))
                    .collect(),
            ),
            version,
            changed: tokio::sync::Notify::new(),
        }))
    }
    /// Serve `ep` with a fresh countdown (`Some`), or stop serving it.
    pub(crate) fn set(&self, ep: u16, version: Option<Dataver>) {
        let mut handlers = self.0.handlers.borrow_mut();
        match version {
            Some(version) => {
                handlers.insert(ep, Rc::new(IdentifyHandler::new(version)));
            }
            None => {
                handlers.remove(&ep);
            }
        }
        self.0.changed.notify_one();
    }
    fn at(&self, ep: u16) -> Result<Rc<IdentifyHandler>, Error> {
        self.0
            .handlers
            .borrow()
            .get(&ep)
            .cloned()
            .ok_or(ErrorCode::InvalidState.into())
    }
}

impl identify::ClusterHandler for LocalIdentify {
    const CLUSTER: Cluster<'static> = IdentifyHandler::<()>::CLUSTER;
    fn dataver(&self) -> u32 {
        self.0.version.get()
    }
    fn dataver_changed(&self) {
        self.0.version.changed();
    }
    fn identify_time(&self, ctx: impl ReadContext) -> Result<u16, Error> {
        self.at(ctx.attr().endpoint_id)?.identify_time(ctx)
    }
    fn identify_type(&self, ctx: impl ReadContext) -> Result<identify::IdentifyTypeEnum, Error> {
        self.at(ctx.attr().endpoint_id)?.identify_type(ctx)
    }
    fn set_identify_time(&self, ctx: impl WriteContext, v: u16) -> Result<(), Error> {
        self.at(ctx.attr().endpoint_id)?.set_identify_time(ctx, v)
    }
    fn handle_identify(
        &self,
        ctx: impl InvokeContext,
        r: identify::IdentifyRequest<'_>,
    ) -> Result<(), Error> {
        self.at(ctx.cmd().endpoint_id)?.handle_identify(ctx, r)
    }
    fn handle_trigger_effect(
        &self,
        ctx: impl InvokeContext,
        r: identify::TriggerEffectRequest<'_>,
    ) -> Result<(), Error> {
        self.at(ctx.cmd().endpoint_id)?
            .handle_trigger_effect(ctx, r)
    }
    async fn run(&self, ctx: impl HandlerContext) -> Result<(), Error> {
        loop {
            let handlers: Vec<_> = self.0.handlers.borrow().values().cloned().collect();
            // Each session loop runs until it fails; the first failure ends
            // them all. A countdown keeps its absolute deadline when the loops
            // restart for a changed set of endpoints.
            let mut runs: Vec<_> = handlers.iter().map(|h| h.run(&ctx)).collect();
            // SAFETY: `runs` is never moved or resized while pinned.
            let runs = unsafe { core::pin::Pin::new_unchecked(runs.as_mut_slice()) };
            let all = async {
                if handlers.is_empty() {
                    core::future::pending().await
                } else {
                    embassy_futures::select::select_slice(runs).await.0
                }
            };
            tokio::select! {
                result = all => return result,
                () = self.0.changed.notified() => {}
            }
        }
    }
}
