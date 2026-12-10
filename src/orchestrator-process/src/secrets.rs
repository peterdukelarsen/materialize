// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Management of user secrets via the local file system.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::Context;
use async_trait::async_trait;
use mz_repr::CatalogItemId;
use mz_secrets::{SecretsController, SecretsReader};
use tokio::fs::{self, OpenOptions};
use tokio::io::AsyncWriteExt;

use crate::ProcessOrchestrator;

#[async_trait]
impl SecretsController for ProcessOrchestrator {
    async fn ensure(&self, id: CatalogItemId, contents: &[u8]) -> Result<(), anyhow::Error> {
        write_secret(&self.secrets_dir, id, contents).await
    }

    async fn delete(&self, id: CatalogItemId) -> Result<(), anyhow::Error> {
        fs::remove_file(self.secrets_dir.join(id.to_string()))
            .await
            .with_context(|| format!("deleting secret {id}"))?;
        Ok(())
    }

    async fn list(&self) -> Result<Vec<CatalogItemId>, anyhow::Error> {
        let mut ids = Vec::new();
        let mut entries = fs::read_dir(&self.secrets_dir)
            .await
            .context("listing secrets")?;
        while let Some(dir) = entries.next_entry().await? {
            let file_name = dir.file_name();
            let file_name = file_name.to_string_lossy();
            // A crash between write and rename can leave a temporary file.
            if file_name.ends_with(TMP_SUFFIX) {
                continue;
            }
            let id: CatalogItemId = file_name.parse()?;
            ids.push(id);
        }
        Ok(ids)
    }

    fn reader(&self) -> Arc<dyn SecretsReader> {
        Arc::new(ProcessSecretsReader {
            secrets_dir: self.secrets_dir.clone(),
        })
    }
}

/// A secrets reader associated with a [`ProcessOrchestrator`].
#[derive(Debug)]
pub struct ProcessSecretsReader {
    secrets_dir: PathBuf,
}

impl ProcessSecretsReader {
    /// Constructs a new [`ProcessSecretsReader`] that reads secrets out of the
    /// specified directory.
    pub fn new(secrets_dir: PathBuf) -> ProcessSecretsReader {
        ProcessSecretsReader { secrets_dir }
    }
}

#[async_trait]
impl SecretsReader for ProcessSecretsReader {
    async fn read(&self, id: CatalogItemId) -> Result<Vec<u8>, anyhow::Error> {
        let contents = fs::read(self.secrets_dir.join(id.to_string()))
            .await
            .with_context(|| format!("reading secret {id}"))?;
        Ok(contents)
    }
}

/// Suffix of the temporary file that [`write_secret`] renames into place.
const TMP_SUFFIX: &str = ".tmp";

async fn write_secret(
    secrets_dir: &Path,
    id: CatalogItemId,
    contents: &[u8],
) -> Result<(), anyhow::Error> {
    // Write to a temporary file and rename it over the secret, so that a
    // concurrent reader never observes a truncated file.
    let file_path = secrets_dir.join(id.to_string());
    let tmp_path = secrets_dir.join(format!("{id}{TMP_SUFFIX}"));
    let mut file = OpenOptions::new()
        .mode(0o600)
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)
        .await
        .with_context(|| format!("writing secret {id}"))?;
    file.write_all(contents)
        .await
        .with_context(|| format!("writing secret {id}"))?;
    file.sync_all()
        .await
        .with_context(|| format!("writing secret {id}"))?;
    fs::rename(&tmp_path, &file_path)
        .await
        .with_context(|| format!("writing secret {id}"))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[mz_ore::test(tokio::test(flavor = "multi_thread", worker_threads = 4))]
    #[cfg_attr(miri, ignore)]
    async fn rewrite_is_never_observed_empty() {
        let dir = std::env::temp_dir().join(format!("mz-secrets-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let id = CatalogItemId::User(1);
        write_secret(&dir, id, b"password").await.unwrap();
        let path = dir.clone();
        let writer = mz_ore::task::spawn(|| "writer", async move {
            for _ in 0..2000 {
                write_secret(&path, id, b"password").await.unwrap();
            }
        });
        let reader = ProcessSecretsReader::new(dir.clone());
        let mut reads = 0;
        while !writer.is_finished() {
            assert_eq!(reader.read(id).await.unwrap(), b"password");
            reads += 1;
        }
        assert!(reads > 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
