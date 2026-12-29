//! What isolates one test from all others.

use std::path::Path;

use crate::env_dir::TestEnvDir;

/// Builds a [`TestCtx`].
#[derive(Debug)]
pub struct TestCtxBuilder {
    test_name: String,
}

impl TestCtxBuilder {
    /// Begins the environment of the test with this name.
    pub fn new(test_name: impl Into<String>) -> Self {
        Self {
            test_name: test_name.into(),
        }
    }

    /// Creates the environment.
    ///
    /// # Errors
    ///
    /// Fails if its directory cannot be created.
    pub fn build(self) -> anyhow::Result<TestCtx> {
        let Self { test_name } = self;
        let dir = TestEnvDir::new(&test_name)?;
        Ok(TestCtx { test_name, dir })
    }
}

/// The environment of one test. Dropping it removes its directory.
#[derive(Debug)]
pub struct TestCtx {
    test_name: String,
    dir: TestEnvDir,
}

impl TestCtx {
    /// The name that the builder was given.
    pub fn test_name(&self) -> &str {
        &self.test_name
    }

    /// The root of the directory.
    pub fn path(&self) -> &Path {
        self.dir.as_ref()
    }

    /// The directory itself.
    pub fn test_dir(&self) -> &TestEnvDir {
        &self.dir
    }
}
