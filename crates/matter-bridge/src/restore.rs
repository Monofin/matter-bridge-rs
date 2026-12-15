//! Check the credentials and bridge settings of a quiescent backup without
//! serving. The platform opens the store read-only; this reads it through an
//! overlay so startup reconciliation never writes to the backup.
use rs_matter::persist::{KvBlobStore, PersistError, PersistErrorCode};

/// Startup may reconcile an owner's generations or create an empty scene partition.
/// Keep those tentative writes in memory when qualifying a read-only backup.
struct BackupView<S> {
    source: S,
    writes: std::collections::BTreeMap<u16, Option<Vec<u8>>>,
}

impl<S: KvBlobStore> KvBlobStore for BackupView<S> {
    fn load<'a>(&mut self, key: u16, buf: &'a mut [u8]) -> Result<Option<&'a [u8]>, PersistError> {
        match self.writes.get(&key) {
            Some(Some(bytes)) => {
                let dest = buf
                    .get_mut(..bytes.len())
                    .ok_or(PersistErrorCode::BufferTooSmall)?;
                dest.copy_from_slice(bytes);
                Ok(Some(dest))
            }
            Some(None) => Ok(None),
            None => self.source.load(key, buf),
        }
    }

    fn store(&mut self, key: u16, data: &[u8], _: &mut [u8]) -> Result<(), PersistError> {
        self.writes.insert(key, Some(data.to_vec()));
        Ok(())
    }

    fn remove(&mut self, key: u16, _: &mut [u8]) -> Result<(), PersistError> {
        self.writes.insert(key, None);
        Ok(())
    }
}

/// Load fabrics, labels, Basic Information settings, the clock, fan intents and
/// (with Groups and Scenes) the scene tables the way startup would. Returns the
/// number of commissioned fabrics; a backup with none is rejected.
pub fn verify_kv_state(
    mut reader: impl KvBlobStore,
    kinds: &std::collections::BTreeMap<u16, crate::Kind>,
) -> anyhow::Result<usize> {
    use rs_matter::{
        persist::{KV_BUF_SIZE, SharedKvBlobStore},
        utils::{cell::RefCell, sync::blocking::Mutex},
    };
    let mut fabrics = rs_matter_node_core::fabric::Fabrics::new();
    let mut buf = vec![0; KV_BUF_SIZE];
    fabrics.load_persist(&mut reader, &mut buf)?;
    let count = fabrics.iter().count();
    anyhow::ensure!(count != 0, "backup has no commissioned fabric");
    let labels = crate::live::Table::new(std::collections::BTreeMap::new());
    crate::labels::Labels::load(&labels, kinds.keys().copied(), &mut reader)?;
    let scratch = Mutex::new(RefCell::new([0; KV_BUF_SIZE]));
    let access = SharedKvBlobStore::new(
        BackupView {
            source: reader,
            writes: Default::default(),
        },
        &scratch,
    );
    rs_matter_node_core::basic_info::BasicInfoSettings::new().load_persist(&access)?;
    rs_matter_node_core::rtc::Rtc::new().load_persist(&access)?;
    crate::fan::load_intents(&access)?;
    #[cfg(feature = "groups-scenes")]
    crate::scenes_core::ScenesState::<128>::for_endpoints(
        kinds
            .iter()
            .filter_map(|(&ep, kind)| kind.supports_scenes().then_some(ep)),
    )
    .load_persist(&access)?;
    Ok(count)
}
