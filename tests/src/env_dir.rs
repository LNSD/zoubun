//! A directory for one test.

use std::path::{
    Path,
    PathBuf,
};

use anyhow::Context as _;
use tempfile::TempDir;

/// Keeps the directories of the tests when it is `1`, to look into them afterwards.
const KEEP: &str = "TESTS_KEEP_TEMP_DIRS";

/// A temporary directory that names its test. It is removed when it is dropped, also by a test that
/// fails.
#[derive(Debug)]
pub struct TestEnvDir(TempDir);

impl TestEnvDir {
    /// Creates a new one.
    ///
    /// # Errors
    ///
    /// Fails if the directory cannot be created.
    pub fn new(test_name: &str) -> anyhow::Result<Self> {
        let mut dir = tempfile::Builder::new()
            .prefix(&format!("tests__{test_name}__"))
            .tempdir()
            .with_context(|| format!("no temporary directory for {test_name}"))?;
        dir.disable_cleanup(std::env::var(KEEP).is_ok_and(|keep| keep == "1"));
        Ok(Self(dir))
    }

    /// The path of a file or a directory in it, which need not exist.
    pub fn file_path(&self, filename: &str) -> PathBuf {
        self.0.path().join(filename)
    }
}

impl std::ops::Deref for TestEnvDir {
    type Target = TempDir;

    fn deref(&self) -> &TempDir {
        &self.0
    }
}

impl AsRef<Path> for TestEnvDir {
    fn as_ref(&self) -> &Path {
        self.0.path()
    }
}
