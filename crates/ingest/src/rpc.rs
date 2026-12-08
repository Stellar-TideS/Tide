//! Minimal Stellar RPC client: only the methods ingestion needs.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Debug, thiserror::Error)]
pub enum RpcError {
    #[error("transport error: {0}")]
    Transport(#[from] reqwest::Error),
    #[error("http status {status}: {body}")]
    Status { status: u16, body: String },
    #[error("rpc error {code}: {message}")]
    Rpc { code: i64, message: String },
    #[error("invalid response: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Health {
    pub status: String,
    pub latest_ledger: u32,
    pub oldest_ledger: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NetworkInfo {
    pub passphrase: String,
    pub protocol_version: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgersPage {
    pub ledgers: Vec<LedgerInfo>,
    pub latest_ledger: u32,
    pub oldest_ledger: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerInfo {
    /// Hex ledger hash as reported by RPC; checked against the decoded header.
    pub hash: String,
    pub sequence: u32,
    /// Base64 `LedgerCloseMeta`.
    pub metadata_xdr: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerEntriesPage {
    #[serde(default)]
    pub entries: Vec<LedgerEntryResult>,
    pub latest_ledger: u32,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LedgerEntryResult {
    /// Base64 `LedgerKey`.
    pub key: String,
    /// Base64 `LedgerEntryData`.
    pub xdr: String,
    #[serde(deserialize_with = "u32_or_string")]
    pub last_modified_ledger_seq: u32,
}

/// Some RPC versions encode ledger numbers as strings.
fn u32_or_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u32, D::Error> {
    match Value::deserialize(d)? {
        Value::Number(n) => n
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| serde::de::Error::custom("ledger out of range")),
        Value::String(s) => s.parse().map_err(serde::de::Error::custom),
        _ => Err(serde::de::Error::custom("expected a ledger number")),
    }
}

#[derive(Deserialize)]
struct Envelope<T> {
    result: Option<T>,
    error: Option<ErrorBody>,
}

#[derive(Deserialize)]
struct ErrorBody {
    code: i64,
    message: String,
}

pub struct RpcClient {
    http: reqwest::Client,
    url: String,
    next_id: AtomicU64,
}

impl RpcClient {
    pub fn new(url: impl Into<String>, timeout: Duration) -> Result<Self, RpcError> {
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .user_agent(concat!("tide/", env!("CARGO_PKG_VERSION")))
            .build()?;
        Ok(Self {
            http,
            url: url.into(),
            next_id: AtomicU64::new(1),
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub async fn get_health(&self) -> Result<Health, RpcError> {
        self.call("getHealth", Value::Null).await
    }

    pub async fn get_network(&self) -> Result<NetworkInfo, RpcError> {
        self.call("getNetwork", Value::Null).await
    }

    /// Up to `limit` ledgers starting at `start`, in RPC order (validated by the caller).
    pub async fn get_ledgers(&self, start: u32, limit: u32) -> Result<LedgersPage, RpcError> {
        self.call(
            "getLedgers",
            json!({ "startLedger": start, "pagination": { "limit": limit }, "xdrFormat": "base64" }),
        )
        .await
    }

    /// Current entries for base64 `LedgerKey`s; missing entries are simply absent.
    pub async fn get_ledger_entries(&self, keys: &[String]) -> Result<LedgerEntriesPage, RpcError> {
        self.call(
            "getLedgerEntries",
            json!({ "keys": keys, "xdrFormat": "base64" }),
        )
        .await
    }

    async fn call<T: DeserializeOwned>(&self, method: &str, params: Value) -> Result<T, RpcError> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut req = json!({ "jsonrpc": "2.0", "id": id, "method": method });
        if !params.is_null() {
            req["params"] = params;
        }
        let resp = self.http.post(&self.url).json(&req).send().await?;
        let status = resp.status();
        let body = resp.bytes().await?;
        let env: Envelope<T> = match serde_json::from_slice(&body) {
            Ok(env) => env,
            Err(e) if status.is_success() => {
                return Err(RpcError::Invalid(format!("{method}: {e}")));
            }
            Err(_) => {
                return Err(RpcError::Status {
                    status: status.as_u16(),
                    body: String::from_utf8_lossy(&body).chars().take(300).collect(),
                });
            }
        };
        match (env.result, env.error) {
            (_, Some(e)) => Err(RpcError::Rpc {
                code: e.code,
                message: e.message,
            }),
            (Some(r), None) => Ok(r),
            (None, None) => Err(RpcError::Invalid(format!("{method}: no result or error"))),
        }
    }
}
