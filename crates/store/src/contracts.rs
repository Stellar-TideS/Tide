//! Contract executables and their specs.

use sqlx::postgres::PgRow;
use sqlx::{Postgres, Row, Transaction};
use tide_core::{ContractAddress, Executable, Network, TopicFilter};

use crate::{Result, Store, StoreError, parse_contract, parse_network, to_u32};

/// A registered contract and what it currently runs.
#[derive(Debug, Clone, PartialEq)]
pub struct WatchedContract {
    pub contract: ContractAddress,
    /// `None` until first resolved.
    pub executable: Option<Executable>,
    /// Ledger at which `executable` was last observed to change.
    pub executable_ledger: Option<u32>,
    /// Only events matching one of these are indexed; empty means all.
    pub topic_filters: Vec<TopicFilter>,
}

/// A contract's executable changing at a ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutableChange {
    pub contract: ContractAddress,
    pub executable: Executable,
    pub ledger: u32,
}

const CONTRACT_COLUMNS: &str = "contract_id, executable_kind, wasm_hash, external_owner, \
     external_tag, executable_ledger, topic_filters";

impl Store {
    pub async fn watched_contracts(&self, network: Network) -> Result<Vec<WatchedContract>> {
        let sql = format!("SELECT {CONTRACT_COLUMNS} FROM contracts WHERE network = $1");
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(network.as_str())
            .fetch_all(self.pool())
            .await?;
        rows.iter().map(watched).collect()
    }

    pub async fn list_contracts(&self) -> Result<Vec<(Network, WatchedContract)>> {
        let sql = format!(
            "SELECT network, {CONTRACT_COLUMNS} FROM contracts ORDER BY network, contract_id"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(self.pool())
            .await?;
        rows.iter()
            .map(|r| {
                let n: String = r.try_get("network")?;
                Ok((parse_network(&n)?, watched(r)?))
            })
            .collect()
    }

    pub async fn contract(
        &self,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<Option<WatchedContract>> {
        let sql = format!(
            "SELECT {CONTRACT_COLUMNS} FROM contracts WHERE network = $1 AND contract_id = $2"
        );
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(network.as_str())
            .bind(contract.as_str())
            .fetch_optional(self.pool())
            .await?;
        row.as_ref().map(watched).transpose()
    }

    /// Records an executable read from current RPC state (not from ledger metadata).
    pub async fn set_executable_from_rpc(
        &self,
        network: Network,
        change: &ExecutableChange,
    ) -> Result<()> {
        let mut tx = self.pool().begin().await?;
        record_executable(&mut tx, network, change, "rpc").await?;
        tx.commit().await?;
        Ok(())
    }

    /// Executable history, oldest first.
    pub async fn executable_history(
        &self,
        network: Network,
        contract: &ContractAddress,
    ) -> Result<Vec<(u32, Executable, String)>> {
        let rows = sqlx::query(
            "SELECT ledger, kind AS executable_kind, wasm_hash, external_owner, external_tag, source
             FROM contract_executables WHERE network = $1 AND contract_id = $2 ORDER BY id",
        )
        .bind(network.as_str())
        .bind(contract.as_str())
        .fetch_all(self.pool())
        .await?;
        rows.iter()
            .map(|r| {
                let ledger = to_u32(r.try_get("ledger")?, "ledger")?;
                let exec =
                    executable(r)?.ok_or_else(|| StoreError::Corrupt("empty kind".into()))?;
                Ok((ledger, exec, r.try_get("source")?))
            })
            .collect()
    }

    /// Stores a spec by wasm hash. Specs are immutable, so an existing row is kept.
    pub async fn put_wasm_spec(
        &self,
        wasm_hash: &[u8; 32],
        spec_xdr: &[u8],
        has_events: bool,
    ) -> Result<()> {
        sqlx::query(
            "INSERT INTO wasm_specs (wasm_hash, spec_xdr, has_events) VALUES ($1, $2, $3)
             ON CONFLICT (wasm_hash) DO NOTHING",
        )
        .bind(wasm_hash.as_slice())
        .bind(spec_xdr)
        .bind(has_events)
        .execute(self.pool())
        .await?;
        Ok(())
    }

    /// Raw spec XDR for a wasm hash.
    pub async fn wasm_spec(&self, wasm_hash: &[u8; 32]) -> Result<Option<Vec<u8>>> {
        Ok(
            sqlx::query_scalar("SELECT spec_xdr FROM wasm_specs WHERE wasm_hash = $1")
                .bind(wasm_hash.as_slice())
                .fetch_optional(self.pool())
                .await?,
        )
    }
}

/// Updates the contract's current executable and appends it to the history.
pub(crate) async fn record_executable(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    c: &ExecutableChange,
    source: &str,
) -> Result<()> {
    let (owner, tag) = match &c.executable {
        Executable::ExternalRef { owner, tag, .. } => (Some(owner.as_str()), Some(tag.as_str())),
        _ => (None, None),
    };
    let hash = c.executable.wasm_hash().map(|h| h.to_vec());
    sqlx::query(
        "UPDATE contracts SET executable_kind = $3, wasm_hash = $4, external_owner = $5,
                external_tag = $6, executable_ledger = $7
         WHERE network = $1 AND contract_id = $2",
    )
    .bind(network.as_str())
    .bind(c.contract.as_str())
    .bind(c.executable.kind())
    .bind(&hash)
    .bind(owner)
    .bind(tag)
    .bind(i64::from(c.ledger))
    .execute(&mut **tx)
    .await?;
    insert_history(tx, network, c, source, false).await
}

/// Appends a change to the history without touching the current executable; skips it if
/// the same change at the same ledger is already recorded.
pub(crate) async fn record_history(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    c: &ExecutableChange,
    source: &str,
) -> Result<()> {
    insert_history(tx, network, c, source, true).await
}

async fn insert_history(
    tx: &mut Transaction<'_, Postgres>,
    network: Network,
    c: &ExecutableChange,
    source: &str,
    dedupe: bool,
) -> Result<()> {
    let (owner, tag) = match &c.executable {
        Executable::ExternalRef { owner, tag, .. } => (Some(owner.as_str()), Some(tag.as_str())),
        _ => (None, None),
    };
    let hash = c.executable.wasm_hash().map(|h| h.to_vec());
    sqlx::query(
        "INSERT INTO contract_executables
            (network, contract_id, ledger, kind, wasm_hash, external_owner, external_tag, source)
         SELECT $1, $2, $3, $4, $5, $6, $7, $8
         WHERE NOT $9 OR NOT EXISTS (
            SELECT 1 FROM contract_executables
            WHERE network = $1 AND contract_id = $2 AND ledger = $3 AND kind = $4
              AND wasm_hash IS NOT DISTINCT FROM $5
              AND external_owner IS NOT DISTINCT FROM $6
              AND external_tag IS NOT DISTINCT FROM $7)",
    )
    .bind(network.as_str())
    .bind(c.contract.as_str())
    .bind(i64::from(c.ledger))
    .bind(c.executable.kind())
    .bind(&hash)
    .bind(owner)
    .bind(tag)
    .bind(source)
    .bind(dedupe)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn watched(r: &PgRow) -> Result<WatchedContract> {
    let c: String = r.try_get("contract_id")?;
    let ledger: Option<i64> = r.try_get("executable_ledger")?;
    let filters: serde_json::Value = r.try_get("topic_filters")?;
    Ok(WatchedContract {
        contract: parse_contract(&c)?,
        executable: executable(r)?,
        executable_ledger: ledger.map(|l| to_u32(l, "executable_ledger")).transpose()?,
        topic_filters: serde_json::from_value(filters)
            .map_err(|e| StoreError::Corrupt(format!("topic_filters: {e}")))?,
    })
}

pub(crate) fn executable(r: &PgRow) -> Result<Option<Executable>> {
    let kind: Option<String> = r.try_get("executable_kind")?;
    let hash: Option<Vec<u8>> = r.try_get("wasm_hash")?;
    let hash: Option<[u8; 32]> = hash
        .map(|h| h.try_into())
        .transpose()
        .map_err(|_| StoreError::Corrupt("wasm_hash is not 32 bytes".into()))?;
    let Some(kind) = kind else { return Ok(None) };
    Ok(Some(match kind.as_str() {
        "wasm" => Executable::Wasm {
            hash: hash.ok_or_else(|| StoreError::Corrupt("wasm without hash".into()))?,
        },
        "stellar_asset" => Executable::StellarAsset,
        "external_ref" => Executable::ExternalRef {
            owner: r
                .try_get::<Option<String>, _>("external_owner")?
                .unwrap_or_default(),
            tag: r
                .try_get::<Option<String>, _>("external_tag")?
                .unwrap_or_default(),
            hash,
        },
        "missing" => Executable::Missing,
        other => {
            return Err(StoreError::Corrupt(format!(
                "unknown executable kind {other}"
            )));
        }
    }))
}
