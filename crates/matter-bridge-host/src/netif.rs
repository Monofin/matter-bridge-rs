//! Restrict Matter to one named interface on a multi-homed host. Without it
//! rs-matter advertises on whichever interface ranks best, which can be a
//! private device link (for example an alarm panel's LAN).
use rs_matter::{
    dm::{
        clusters::gen_diag::{NetifDiag, NetifInfo},
        networks::NetChangeNotif,
    },
    error::Error,
    utils::sync::MaybeSend,
};

pub struct OnlyNetif<N> {
    inner: N,
    name: Option<String>,
}

impl<N> OnlyNetif<N> {
    /// `None` passes every interface through unchanged.
    pub fn new(inner: N, name: Option<&str>) -> Self {
        Self {
            inner,
            name: name.map(str::to_owned),
        }
    }
}

impl<N: NetifDiag> NetifDiag for OnlyNetif<N> {
    fn netifs(&self, f: &mut dyn FnMut(&NetifInfo) -> Result<(), Error>) -> Result<(), Error> {
        self.inner.netifs(&mut |netif| match &self.name {
            Some(name) if name != netif.name => Ok(()),
            _ => f(netif),
        })
    }
}

impl<N: NetChangeNotif> NetChangeNotif for OnlyNetif<N> {
    fn wait_changed(&self) -> impl Future<Output = ()> + MaybeSend {
        self.inner.wait_changed()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rs_matter::dm::clusters::gen_diag::InterfaceTypeEnum;

    struct Two;
    impl NetifDiag for Two {
        fn netifs(&self, f: &mut dyn FnMut(&NetifInfo) -> Result<(), Error>) -> Result<(), Error> {
            for name in ["lan", "panel"] {
                f(&NetifInfo {
                    name,
                    operational: true,
                    offprem_svc_reachable_ipv4: None,
                    offprem_svc_reachable_ipv6: None,
                    hw_addr: &[0; 8],
                    ipv4_addrs: &[],
                    ipv6_addrs: &[],
                    netif_type: InterfaceTypeEnum::Ethernet,
                    netif_index: 0,
                })?;
            }
            Ok(())
        }
    }

    fn seen(name: Option<&str>) -> Vec<String> {
        let mut names = Vec::new();
        OnlyNetif::new(Two, name)
            .netifs(&mut |n| {
                names.push(n.name.to_owned());
                Ok(())
            })
            .unwrap();
        names
    }

    #[test]
    fn interface_pinning_hides_other_interfaces() {
        assert_eq!(seen(None), ["lan", "panel"]);
        assert_eq!(seen(Some("lan")), ["lan"]);
        assert!(seen(Some("absent")).is_empty());
    }
}
