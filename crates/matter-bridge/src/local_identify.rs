//! Identify answered by the bridge itself, for endpoints whose device has no
//! way to identify physically (an alarm panel zone, for example). It reports
//! IdentifyType None, counts IdentifyTime down locally and accepts Identify and
//! TriggerEffect, as rs-matter's IdentifyHandler does for one endpoint.
use rs_matter::dm::clusters::identify::{self, IdentifyHandler};
use rs_matter::dm::{Cluster, Dataver, HandlerContext, InvokeContext, ReadContext, WriteContext};
use rs_matter::error::{Error, ErrorCode};
use std::collections::BTreeMap;

pub(crate) struct LocalIdentify {
    handlers: BTreeMap<u16, IdentifyHandler>,
    version: Dataver,
}

impl LocalIdentify {
    pub(crate) fn new(
        endpoints: impl IntoIterator<Item = u16>,
        version: Dataver,
        rand: impl FnMut() -> Dataver,
    ) -> Self {
        let mut rand = rand;
        Self {
            handlers: endpoints
                .into_iter()
                .map(|ep| (ep, IdentifyHandler::new(rand())))
                .collect(),
            version,
        }
    }
    fn at(&self, ep: u16) -> Result<&IdentifyHandler, Error> {
        self.handlers.get(&ep).ok_or(ErrorCode::InvalidState.into())
    }
}

impl identify::ClusterHandler for LocalIdentify {
    const CLUSTER: Cluster<'static> = IdentifyHandler::<()>::CLUSTER;
    fn dataver(&self) -> u32 {
        self.version.get()
    }
    fn dataver_changed(&self) {
        self.version.changed();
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
        if self.handlers.is_empty() {
            return core::future::pending().await;
        }
        // Each session loop runs until it fails; the first failure ends them all.
        let mut runs: Vec<_> = self.handlers.values().map(|h| h.run(&ctx)).collect();
        // SAFETY: `runs` is never moved or resized while pinned.
        let runs = unsafe { core::pin::Pin::new_unchecked(runs.as_mut_slice()) };
        embassy_futures::select::select_slice(runs).await.0
    }
}
