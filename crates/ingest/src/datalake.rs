//! Reads `LedgerCloseMeta` from a Stellar ledger data lake (the layout Galexie writes).
//!
//! A data lake has a `.config.json` manifest and one object per batch of ledgers:
//! `{FFFFFFFF-partStart:08X}--{partStart}-{partEnd}/{FFFFFFFF-start:08X}--{start}[-{end}].xdr.zst`,
//! each a zstd-compressed XDR `LedgerCloseMetaBatch`. The partition folder is left out
//! when a partition holds one batch. The inverted prefix lists the newest files first.
//!
//! Supported locations: `s3://`, `gs://`, `http(s)://` and `file://`. The public AWS
//! bucket is read without credentials. Content is not trusted: callers validate every
//! ledger exactly as they validate RPC output.

use std::io::Read;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, ObjectStoreScheme};
use serde::Deserialize;
use stellar_xdr::{LedgerCloseMeta, LedgerCloseMetaBatch, Limits, ReadXdr};
use tide_core::Network;
use url::Url;

use crate::ledger::XDR_DEPTH_LIMIT;

/// Upper bound on one decompressed batch; a mainnet ledger is about 1 MB.
const MAX_BATCH_BYTES: u64 = 512 * 1024 * 1024;
/// Batch objects fetched at once.
const FETCH_CONCURRENCY: usize = 16;
const MANIFEST: &str = ".config.json";

/// The public data lake, by network. Testnet has one folder per reset; the newest is used.
pub fn public_url(network: Network) -> Option<&'static str> {
    match network {
        Network::Mainnet => Some("s3://aws-public-blockchain/v1.1/stellar/ledgers/pubnet"),
        Network::Testnet => Some("s3://aws-public-blockchain/v1.1/stellar/ledgers/testnet"),
        Network::Local => None,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LakeError {
    #[error("data lake URL {0}: {1}")]
    Url(String, String),
    #[error("data lake: {0}")]
    Store(#[from] object_store::Error),
    #[error("data lake manifest: {0}")]
    Manifest(String),
    #[error("data lake serves {got:?}, expected {expected:?}")]
    WrongNetwork { expected: &'static str, got: String },
    #[error("data lake object {key}: {detail}")]
    Object { key: String, detail: String },
}

/// The `.config.json` manifest.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub network_passphrase: String,
    #[serde(default)]
    pub compression: String,
    pub ledgers_per_batch: u32,
    pub batches_per_partition: u32,
}

impl Manifest {
    /// Object key of the batch holding `seq`, relative to the lake root.
    pub fn key(&self, seq: u32) -> String {
        let per = self.ledgers_per_batch.max(1);
        let start = seq / per * per;
        let end = start.saturating_add(per - 1);
        let mut key = String::new();
        if self.batches_per_partition > 1 {
            let size = per.saturating_mul(self.batches_per_partition);
            let p = seq / size * size;
            let p_end = p.saturating_add(size - 1);
            key.push_str(&format!("{:08X}--{p}-{p_end}/", u32::MAX - p));
        }
        key.push_str(&format!("{:08X}--{start}", u32::MAX - start));
        if end != start {
            key.push_str(&format!("-{end}"));
        }
        key.push_str(".xdr");
        if self.compression == "zstd" {
            key.push_str(".zst");
        }
        key
    }

    /// First ledger of the batch holding `seq`.
    pub fn batch_start(&self, seq: u32) -> u32 {
        let per = self.ledgers_per_batch.max(1);
        seq / per * per
    }
}

#[derive(Debug, Clone)]
pub struct DataLake {
    store: Arc<dyn ObjectStore>,
    root: Path,
    manifest: Manifest,
    url: String,
}

impl DataLake {
    /// Opens a data lake and checks that it serves `network`. If `url` has no manifest
    /// but has dated subfolders (as public testnet does), the newest one is used.
    pub async fn open(url: &str, network: Network) -> Result<Self, LakeError> {
        let (store, root) = connect(url)?;
        let (root, manifest) = match read_manifest(store.as_ref(), &root).await? {
            Some(m) => (root, m),
            None => {
                let list = store.list_with_delimiter(Some(&root)).await?;
                let newest = list
                    .common_prefixes
                    .into_iter()
                    .max_by(|a, b| a.as_ref().cmp(b.as_ref()))
                    .ok_or_else(|| LakeError::Manifest(format!("no {MANIFEST} under {url}")))?;
                let m = read_manifest(store.as_ref(), &newest)
                    .await?
                    .ok_or_else(|| LakeError::Manifest(format!("no {MANIFEST} under {url}")))?;
                (newest, m)
            }
        };
        if manifest.network_passphrase != network.passphrase() {
            return Err(LakeError::WrongNetwork {
                expected: network.passphrase(),
                got: manifest.network_passphrase,
            });
        }
        if !matches!(manifest.compression.as_str(), "zstd" | "" | "none") {
            return Err(LakeError::Manifest(format!(
                "unsupported compression {:?}",
                manifest.compression
            )));
        }
        if manifest.ledgers_per_batch == 0 || manifest.batches_per_partition == 0 {
            return Err(LakeError::Manifest("batch sizes must be positive".into()));
        }
        Ok(Self {
            store,
            url: format!("{url} ({root})"),
            root,
            manifest,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Up to `count` consecutive ledgers from `start`. Stops early at the first ledger the
    /// lake does not have yet, so the result may be empty.
    pub async fn get_ledgers(
        &self,
        start: u32,
        count: u32,
    ) -> Result<Vec<LedgerCloseMeta>, LakeError> {
        let end = start.saturating_add(count.max(1) - 1);
        let mut batches = Vec::new();
        let mut b = self.manifest.batch_start(start);
        while b <= end {
            batches.push(b);
            let Some(n) = b.checked_add(self.manifest.ledgers_per_batch) else {
                break;
            };
            b = n;
        }
        let fetched: Vec<Option<LedgerCloseMetaBatch>> = futures::stream::iter(batches)
            .map(|b| self.batch(b))
            .buffered(FETCH_CONCURRENCY)
            .try_collect()
            .await?;
        let mut out = Vec::new();
        for batch in fetched {
            let Some(batch) = batch else { break };
            for (i, lcm) in batch.ledger_close_metas.into_vec().into_iter().enumerate() {
                let seq = batch.start_sequence.saturating_add(i as u32);
                if (start..=end).contains(&seq) {
                    out.push(lcm);
                }
            }
        }
        Ok(out)
    }

    /// The batch starting at `start`, or `None` if it does not exist (yet).
    async fn batch(&self, start: u32) -> Result<Option<LedgerCloseMetaBatch>, LakeError> {
        let key = self.manifest.key(start);
        let mut path = self.root.clone();
        path.extend(key.split('/'));
        let bytes = match self.store.get(&path).await {
            Ok(r) => r.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let zstd = self.manifest.compression == "zstd";
        let key2 = key.clone();
        let batch = tokio::task::spawn_blocking(move || decode_batch(&bytes, zstd))
            .await
            .map_err(|e| LakeError::Object {
                key: key.clone(),
                detail: e.to_string(),
            })?
            .map_err(|detail| LakeError::Object { key: key2, detail })?;
        // The first batch of a lake may start after its boundary (e.g. at genesis).
        let per = self.manifest.ledgers_per_batch;
        if batch.start_sequence < start
            || batch.end_sequence < batch.start_sequence
            || batch.end_sequence - start >= per
            || batch.ledger_close_metas.len() as u64
                != u64::from(batch.end_sequence - batch.start_sequence) + 1
        {
            return Err(LakeError::Object {
                key: self.manifest.key(start),
                detail: format!(
                    "batch claims ledgers {}-{} with {} entries",
                    batch.start_sequence,
                    batch.end_sequence,
                    batch.ledger_close_metas.len()
                ),
            });
        }
        Ok(Some(batch))
    }
}

/// Decompresses and decodes one batch object.
pub fn decode_batch(bytes: &[u8], zstd: bool) -> Result<LedgerCloseMetaBatch, String> {
    let raw = if zstd {
        let mut out = Vec::new();
        zstd::stream::read::Decoder::new(bytes)
            .map_err(|e| e.to_string())?
            .take(MAX_BATCH_BYTES + 1)
            .read_to_end(&mut out)
            .map_err(|e| format!("zstd: {e}"))?;
        if out.len() as u64 > MAX_BATCH_BYTES {
            return Err("batch exceeds the decompressed size limit".into());
        }
        out
    } else {
        bytes.to_vec()
    };
    LedgerCloseMetaBatch::from_xdr(
        &raw,
        Limits {
            depth: XDR_DEPTH_LIMIT,
            len: raw.len(),
        },
    )
    .map_err(|e| format!("invalid XDR: {e}"))
}

/// Encodes a batch the way Galexie writes it; for tests and local lakes.
pub fn encode_batch(batch: &LedgerCloseMetaBatch) -> Result<Vec<u8>, String> {
    use stellar_xdr::WriteXdr;
    let raw = batch.to_xdr(Limits::none()).map_err(|e| e.to_string())?;
    zstd::encode_all(raw.as_slice(), 3).map_err(|e| e.to_string())
}

async fn read_manifest(
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<Manifest>, LakeError> {
    let path = root.clone().join(MANIFEST);
    match store.get(&path).await {
        Ok(r) => {
            let bytes = r.bytes().await?;
            serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(|e| LakeError::Manifest(e.to_string()))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Builds a store for the URL. S3 and GCS read credentials from the usual environment
/// variables and fall back to unsigned requests, which public buckets accept.
fn connect(url: &str) -> Result<(Arc<dyn ObjectStore>, Path), LakeError> {
    let bad = |e: &dyn std::fmt::Display| LakeError::Url(url.to_owned(), e.to_string());
    let parsed = Url::parse(url).map_err(|e| bad(&e))?;
    let (scheme, path) = ObjectStoreScheme::parse(&parsed).map_err(|e| bad(&e))?;
    let root = Path::parse(path).map_err(|e| bad(&e))?;
    let store: Arc<dyn ObjectStore> = match scheme {
        ObjectStoreScheme::AmazonS3 => {
            use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
            let mut b = AmazonS3Builder::from_env().with_url(url);
            if b.get_config_value(&AmazonS3ConfigKey::AccessKeyId)
                .is_none()
            {
                b = b.with_skip_signature(true);
            }
            let region_set = ["AWS_REGION", "AWS_DEFAULT_REGION"]
                .iter()
                .any(|k| std::env::var_os(k).is_some());
            if !region_set && parsed.host_str() == Some("aws-public-blockchain") {
                b = b.with_region("us-east-2");
            }
            Arc::new(b.build().map_err(|e| bad(&e))?)
        }
        ObjectStoreScheme::GoogleCloudStorage => {
            use object_store::gcp::GoogleCloudStorageBuilder;
            let creds = [
                "GOOGLE_APPLICATION_CREDENTIALS",
                "GOOGLE_SERVICE_ACCOUNT",
                "GOOGLE_SERVICE_ACCOUNT_PATH",
                "GOOGLE_SERVICE_ACCOUNT_KEY",
            ]
            .iter()
            .any(|k| std::env::var_os(k).is_some());
            let b = GoogleCloudStorageBuilder::from_env()
                .with_url(url)
                .with_skip_signature(!creds);
            Arc::new(b.build().map_err(|e| bad(&e))?)
        }
        ObjectStoreScheme::Local | ObjectStoreScheme::Http => {
            let (s, _) = object_store::parse_url(&parsed).map_err(|e| bad(&e))?;
            Arc::from(s)
        }
        other => return Err(bad(&format!("unsupported scheme {other:?}"))),
    };
    Ok((store, root))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn manifest(per: u32, parts: u32) -> Manifest {
        Manifest {
            network_passphrase: String::new(),
            compression: "zstd".into(),
            ledgers_per_batch: per,
            batches_per_partition: parts,
        }
    }

    #[test]
    fn keys_match_the_galexie_layout() {
        // Real keys from the public pubnet lake.
        assert_eq!(
            manifest(1, 64000).key(65889433),
            "FC131DFF--65856000-65919999/FC129B66--65889433.xdr.zst"
        );
        assert_eq!(
            manifest(1, 64000).key(6100000),
            "FFA339FF--6080000-6143999/FFA2EBDF--6100000.xdr.zst"
        );
        assert_eq!(manifest(64, 1).key(130), "FFFFFF7F--128-191.xdr.zst");
        assert_eq!(
            manifest(10, 10).key(105),
            "FFFFFF9B--100-199/FFFFFF9B--100-109.xdr.zst"
        );
        let mut m = manifest(1, 1);
        m.compression = String::new();
        assert_eq!(m.key(5), "FFFFFFFA--5.xdr");
    }
}
