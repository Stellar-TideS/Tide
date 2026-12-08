//! Reads contract executables and specs from RPC, with a process-wide spec cache.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use stellar_xdr::{
    ContractDataDurability, ContractExecutable, ContractId, Hash, LedgerEntryData, LedgerKey,
    LedgerKeyContractCode, LedgerKeyContractData, Limits, ReadXdr, ScAddress, ScString, ScVal,
    WriteXdr,
};
use tide_core::{ContractAddress, Executable};
use tide_decode::ContractSpec;
use tide_store::Store;
use tracing::{info, warn};

use crate::IngestError;
use crate::ledger::{XDR_DEPTH_LIMIT, lossy};
use crate::rpc::RpcClient;

pub struct Resolver {
    rpc: Arc<RpcClient>,
    store: Arc<Store>,
    /// `None` caches "no spec obtainable" for this process.
    specs: Mutex<HashMap<[u8; 32], Option<Arc<ContractSpec>>>>,
}

impl Resolver {
    pub fn new(rpc: Arc<RpcClient>, store: Arc<Store>) -> Self {
        Self {
            rpc,
            store,
            specs: Mutex::new(HashMap::new()),
        }
    }

    /// The contract's current executable and the ledger its instance last changed.
    pub async fn executable(
        &self,
        contract: &ContractAddress,
    ) -> Result<(Executable, Option<u32>), IngestError> {
        let key = LedgerKey::ContractData(LedgerKeyContractData {
            contract: ScAddress::Contract(ContractId(Hash(*contract.bytes()))),
            key: ScVal::LedgerKeyContractInstance,
            durability: ContractDataDurability::Persistent,
        });
        let Some((data, modified)) = self.entry(&key).await? else {
            return Ok((Executable::Missing, None));
        };
        let LedgerEntryData::ContractData(d) = data else {
            return Err(invalid("instance key returned a non-contract-data entry"));
        };
        let ScVal::ContractInstance(inst) = d.val else {
            return Err(invalid("instance entry does not hold a contract instance"));
        };
        let exec = match inst.executable {
            ContractExecutable::Wasm(h) => Executable::Wasm { hash: h.0 },
            ContractExecutable::StellarAsset => Executable::StellarAsset,
            ContractExecutable::ExternalRef(r) => Executable::ExternalRef {
                owner: r.executable_owner.to_string(),
                tag: lossy(r.tag.as_slice()),
                hash: self.tag_hash(&r.executable_owner, &r.tag).await?,
            },
        };
        Ok((exec, Some(modified)))
    }

    /// Resolves a CAP-85 executable tag from its owner's storage.
    pub async fn tag_hash(
        &self,
        owner: &ScAddress,
        tag: &ScString,
    ) -> Result<Option<[u8; 32]>, IngestError> {
        let key = LedgerKey::ContractData(LedgerKeyContractData {
            contract: owner.clone(),
            key: ScVal::ExecutableTag(tag.clone()),
            durability: ContractDataDurability::Persistent,
        });
        Ok(match self.entry(&key).await? {
            Some((LedgerEntryData::ContractData(d), _)) => match d.val {
                ScVal::Bytes(b) => <[u8; 32]>::try_from(b.as_slice()).ok(),
                _ => None,
            },
            _ => None,
        })
    }

    /// Same as [`Resolver::tag_hash`] for an owner given as a strkey.
    pub async fn tag_hash_str(
        &self,
        owner: &str,
        tag: &str,
    ) -> Result<Option<[u8; 32]>, IngestError> {
        let owner: ScAddress = owner
            .parse()
            .map_err(|_| invalid("executable owner is not a valid address"))?;
        let tag = ScString(
            tag.as_bytes()
                .to_vec()
                .try_into()
                .map_err(|_| invalid("executable tag too long"))?,
        );
        self.tag_hash(&owner, &tag).await
    }

    /// Spec for a wasm hash from cache, database, this page's uploads, or RPC, in that order.
    /// `None` if the code cannot be found or has an unreadable spec.
    pub async fn spec(
        &self,
        hash: &[u8; 32],
        uploads: &HashMap<[u8; 32], Vec<u8>>,
    ) -> Result<Option<Arc<ContractSpec>>, IngestError> {
        // A cached miss is retried when this page uploads the code.
        if let Ok(cache) = self.specs.lock()
            && let Some(hit) = cache.get(hash)
            && (hit.is_some() || !uploads.contains_key(hash))
        {
            return Ok(hit.clone());
        }
        let spec = match self.store.wasm_spec(hash).await? {
            Some(xdr) => match ContractSpec::from_xdr(&xdr) {
                Ok(s) => Some(Arc::new(s)),
                Err(e) => {
                    warn!(wasm = %hex::encode(hash), error = %e, "stored spec unreadable");
                    None
                }
            },
            None => self.fetch_spec(hash, uploads).await?,
        };
        if let Ok(mut cache) = self.specs.lock() {
            cache.insert(*hash, spec.clone());
        }
        Ok(spec)
    }

    async fn fetch_spec(
        &self,
        hash: &[u8; 32],
        uploads: &HashMap<[u8; 32], Vec<u8>>,
    ) -> Result<Option<Arc<ContractSpec>>, IngestError> {
        let code = match uploads.get(hash) {
            Some(code) => code.clone(),
            None => {
                let key = LedgerKey::ContractCode(LedgerKeyContractCode { hash: Hash(*hash) });
                match self.entry(&key).await? {
                    Some((LedgerEntryData::ContractCode(c), _)) => c.code.to_vec(),
                    _ => {
                        warn!(wasm = %hex::encode(hash), "wasm not found via RPC; decoding without spec");
                        return Ok(None);
                    }
                }
            }
        };
        let spec = match ContractSpec::from_wasm(&code) {
            Ok(s) => s,
            Err(e) => {
                warn!(wasm = %hex::encode(hash), error = %e, "unreadable contract spec");
                return Ok(None);
            }
        };
        let xdr = spec
            .to_xdr()
            .map_err(|e| invalid(&format!("re-encode spec: {e}")))?;
        self.store
            .put_wasm_spec(hash, &xdr, spec.has_events())
            .await?;
        info!(wasm = %hex::encode(hash), entries = spec.entries().len(), events = spec.has_events(), "stored contract spec");
        Ok(Some(Arc::new(spec)))
    }

    async fn entry(&self, key: &LedgerKey) -> Result<Option<(LedgerEntryData, u32)>, IngestError> {
        let key_b64 = key
            .to_xdr_base64(Limits::none())
            .map_err(|e| invalid(&format!("encode key: {e}")))?;
        let page = self.rpc.get_ledger_entries(&[key_b64]).await?;
        let Some(e) = page.entries.into_iter().next() else {
            return Ok(None);
        };
        let data = LedgerEntryData::from_xdr_base64(
            &e.xdr,
            Limits {
                depth: XDR_DEPTH_LIMIT,
                len: e.xdr.len(),
            },
        )
        .map_err(|err| invalid(&format!("ledger entry XDR: {err}")))?;
        Ok(Some((data, e.last_modified_ledger_seq)))
    }
}

fn invalid(msg: &str) -> IngestError {
    IngestError::Rpc(crate::rpc::RpcError::Invalid(msg.to_owned()))
}
