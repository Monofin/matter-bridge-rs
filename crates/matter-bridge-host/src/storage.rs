//! Durable per-key Matter storage. The lock lives as long as the store.
//! Compatible filenames retain existing commissioned fabric identities.
use rs_matter::persist::{KvBlobStore, PersistError, PersistErrorCode};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    path::{Path, PathBuf},
};

/// The endpoint composition fingerprint, kept as `composition-fingerprint` in
/// the fabric directory (the name zigbee-matter-rs has always used).
pub struct CompositionFile {
    path: PathBuf,
}

impl CompositionFile {
    pub fn in_dir(dir: &Path) -> Self {
        Self {
            path: dir.join("composition-fingerprint"),
        }
    }
}

impl matter_bridge::CompositionRecord for CompositionFile {
    fn previous(&self) -> Option<String> {
        fs::read_to_string(&self.path).ok()
    }
    fn record(&self, fingerprint: &str) -> io::Result<()> {
        let staged = self.path.with_extension("new");
        fs::write(&staged, fingerprint)?;
        fs::rename(&staged, &self.path)
    }
}

pub struct FabricStore {
    root: PathBuf,
    _lock: File,
    failed: tokio::sync::watch::Sender<bool>,
}

fn regular(path: &Path, options: &mut OpenOptions) -> io::Result<File> {
    let file = options
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .mode(0o600)
        .open(path)?;
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected regular Matter storage file",
        ));
    }
    Ok(file)
}

impl FabricStore {
    pub fn open(root: &Path) -> io::Result<Self> {
        match fs::DirBuilder::new().mode(0o700).create(root) {
            Ok(()) => File::open(root.parent().ok_or(io::ErrorKind::InvalidInput)?)?.sync_all()?,
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => (),
            Err(e) => return Err(e),
        }
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
        let lock = regular(
            &root.join("store.lock"),
            OpenOptions::new().read(true).write(true).create(true),
        )?;
        lock.try_lock().map_err(io::Error::other)?;
        Ok(Self {
            root: root.to_owned(),
            _lock: lock,
            failed: tokio::sync::watch::channel(false).0,
        })
    }

    pub fn failures(&self) -> tokio::sync::watch::Receiver<bool> {
        self.failed.subscribe()
    }

    fn persist(&self, write: impl FnOnce() -> io::Result<()>) -> Result<(), PersistError> {
        if *self.failed.borrow() {
            // A store that failed once refuses every later write as an I/O failure.
            return Err(PersistErrorCode::Io.into());
        }
        if let Err(error) = write() {
            // Some upstream clusters mutate RAM before writing credentials or ACLs.
            // Retire that session instead of continuing with ambiguous durable authority.
            self.failed.send_replace(true);
            return Err(error.into());
        }
        Ok(())
    }

    fn key(&self, key: u16) -> PathBuf {
        self.root.join(format!("k_{key:04x}"))
    }

    fn sync_directory(&self) -> io::Result<()> {
        File::open(&self.root)?.sync_all()
    }
}

impl KvBlobStore for FabricStore {
    fn load<'a>(&mut self, key: u16, buf: &'a mut [u8]) -> Result<Option<&'a [u8]>, PersistError> {
        let mut file = match regular(&self.key(key), OpenOptions::new().read(true)) {
            Ok(file) => file,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let mut len = 0;
        while len < buf.len() {
            match file.read(&mut buf[len..]) {
                Ok(0) => break,
                Ok(n) => len += n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
        let mut extra = [0];
        if file.read(&mut extra)? != 0 {
            return Err(PersistErrorCode::BufferTooSmall.into());
        }
        Ok(Some(&buf[..len]))
    }

    fn store(&mut self, key: u16, data: &[u8], _: &mut [u8]) -> Result<(), PersistError> {
        self.persist(|| {
            let path = self.key(key);
            let pending = path.with_extension("pending");
            // Only the exclusive store owner may discard a previous incomplete write.
            // Creating a fresh inode avoids truncating a linked or reused staging file.
            match fs::remove_file(&pending) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::NotFound => (),
                Err(e) => return Err(e),
            }
            let mut file = regular(&pending, OpenOptions::new().write(true).create_new(true))?;
            file.write_all(data)?;
            file.sync_all()?;
            fs::rename(pending, path)?;
            self.sync_directory()
        })
    }

    fn remove(&mut self, key: u16, _: &mut [u8]) -> Result<(), PersistError> {
        self.persist(|| {
            match fs::remove_file(self.key(key)) {
                Ok(()) => self.sync_directory(),
                // A previous unlink may have succeeded before a directory sync
                // failed. Retrying after reopen must confirm that absence is
                // durable too, rather than acknowledging a possible resurrection.
                Err(e) if e.kind() == io::ErrorKind::NotFound => self.sync_directory(),
                Err(e) => Err(e),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn an_absent_key_still_requires_a_durable_directory() -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "matter-store-absent-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        let mut store = FabricStore::open(&dir)?;
        store.remove(99, &mut [])?;
        assert!(!*store.failures().borrow());
        let moved = dir.with_extension("moved");
        fs::rename(&dir, &moved)?;
        // NotFound for the key cannot prove durable deletion if the directory
        // itself is unavailable. This must trip the same fail-closed latch.
        assert!(store.remove(99, &mut []).is_err());
        assert!(*store.failures().borrow());
        drop(store);
        fs::remove_dir_all(moved)?;
        Ok(())
    }

    #[test]
    fn interrupted_replacement_preserves_commissioned_value_and_errors_are_visible()
    -> anyhow::Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "matter-store-{}-{}",
            std::process::id(),
            rand::random::<u64>()
        ));
        let mut store = FabricStore::open(&dir)?;
        assert!(FabricStore::open(&dir).is_err());
        store.store(1, b"old complete", &mut [])?;
        fs::write(dir.join("k_0001.pending"), b"interrupted")?;
        drop(store);
        let mut store = FabricStore::open(&dir)?;
        let mut buf = [0; 32];
        assert_eq!(store.load(1, &mut buf)?, Some(b"old complete".as_slice()));
        assert!(store.load(1, &mut [0; 2]).is_err());
        store.store(1, b"new", &mut [])?;
        assert_eq!(store.load(1, &mut buf)?, Some(b"new".as_slice()));
        fs::create_dir(dir.join("k_0002"))?;
        assert!(store.load(2, &mut buf).is_err());
        assert!(store.remove(2, &mut []).is_err());
        assert!(*store.failures().borrow());
        assert!(store.store(4, b"must reopen", &mut []).is_err());
        drop(store);
        let mut store = FabricStore::open(&dir)?;
        std::os::unix::fs::symlink(dir.join("k_0001"), dir.join("k_0003"))?;
        assert!(store.load(3, &mut buf).is_err());
        store.remove(1, &mut [])?;
        assert!(store.load(1, &mut buf)?.is_none());
        assert!(store.load(4, &mut buf)?.is_none());
        assert_eq!(fs::metadata(&dir)?.permissions().mode() & 0o777, 0o700);
        drop(store);
        fs::remove_dir_all(dir)?;
        Ok(())
    }
}

/// Inspect credentials in a quiescent backup without opening the radio, updating
/// an index, creating a lock, or changing any file in the backup.
pub fn verify_restored_state(
    root: &Path,
    kinds: &std::collections::BTreeMap<u16, matter_bridge::Kind>,
) -> anyhow::Result<usize> {
    let metadata = fs::symlink_metadata(root)?;
    anyhow::ensure!(
        metadata.is_dir() && metadata.permissions().mode() & 0o077 == 0,
        "restored fabric directory must be private"
    );
    let lock = regular(&root.join("store.lock"), OpenOptions::new().read(true))?;
    lock.try_lock_shared().map_err(io::Error::other)?;
    let reader = FabricStore {
        root: root.to_owned(),
        _lock: lock,
        failed: tokio::sync::watch::channel(false).0,
    };
    matter_bridge::verify_kv_state(reader, kinds)
}
