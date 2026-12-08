//! Contract registration and specs.

use axum::Json;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use tide_core::{ContractAddress, Executable, Network};
use tide_decode::ContractSpec;

use crate::AppState;
use crate::error::{ApiError, ApiResult, ErrorBody};
use crate::extract::ApiJson;
use crate::models::{
    ContractDto, ContractSpecDto, ExecutableChangeDto, ExecutableDto, RegisterContract, WasmSpecDto,
};
use crate::tenancy::Caller;

pub(crate) fn parse_network(s: &str) -> ApiResult<Network> {
    s.parse()
        .map_err(|e: tide_core::UnknownNetwork| ApiError::BadRequest(e.to_string()))
}

pub(crate) fn parse_contract(s: &str) -> ApiResult<ContractAddress> {
    s.parse()
        .map_err(|e: tide_core::InvalidContractAddress| ApiError::BadRequest(e.to_string()))
}

fn parse_hash(s: &str) -> ApiResult<[u8; 32]> {
    hex::decode(s)
        .ok()
        .and_then(|b| b.try_into().ok())
        .ok_or_else(|| ApiError::BadRequest("wasm hash must be 64 hex characters".into()))
}

/// Register a contract, or replace its topic filters.
#[utoipa::path(
    post, path = "/v1/contracts", tag = "contracts",
    request_body = RegisterContract,
    responses(
        (status = 201, description = "Registered", body = ContractDto),
        (status = 200, description = "Already registered; topic filters replaced", body = ContractDto),
        (status = 400, body = ErrorBody),
        (status = 403, description = "Plan contract limit reached", body = ErrorBody),
    ),
    security(("bearer" = []))
)]
pub async fn register(
    State(st): State<AppState>,
    c: Caller,
    ApiJson(req): ApiJson<RegisterContract>,
) -> ApiResult<(StatusCode, Json<ContractDto>)> {
    let network = parse_network(&req.network)?;
    let contract = parse_contract(&req.contract_id)?;
    for f in &req.topic_filters {
        f.validate()
            .map_err(|e| ApiError::BadRequest(e.to_string()))?;
    }
    if req.start_ledger == Some(0) {
        return Err(ApiError::BadRequest("start_ledger must be positive".into()));
    }
    if st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .is_none()
    {
        let (have, _) = st.store.tenant_counts(c.id()).await?;
        Caller::check_count("contracts", have, c.tenant.plan.max_contracts)?;
    }
    let created = st
        .store
        .register_contract(c.id(), network, &contract, &req.topic_filters)
        .await?;
    let backfill_job = match req.start_ledger {
        Some(from) => Some(
            st.store
                .create_backfill(&tide_store::NewBackfill {
                    tenant_id: c.id(),
                    network,
                    contract: contract.clone(),
                    from_ledger: from,
                    to_ledger: None,
                    deliver_webhooks: req.backfill_webhooks,
                })
                .await?
                .id,
        ),
        None => None,
    };
    let w = st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .ok_or_else(|| ApiError::NotFound("contract vanished after registration".into()))?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let mut dto = ContractDto::new(network, &w);
    dto.backfill_job = backfill_job;
    Ok((status, Json(dto)))
}

/// List registered contracts.
#[utoipa::path(
    get, path = "/v1/contracts", tag = "contracts",
    responses((status = 200, body = Vec<ContractDto>)),
    security(("bearer" = []))
)]
pub async fn list(State(st): State<AppState>, c: Caller) -> ApiResult<Json<Vec<ContractDto>>> {
    let all = st.store.tenant_contracts(c.id(), None).await?;
    Ok(Json(
        all.iter().map(|(n, w)| ContractDto::new(*n, w)).collect(),
    ))
}

/// Get a registered contract.
#[utoipa::path(
    get, path = "/v1/contracts/{network}/{contract_id}", tag = "contracts",
    params(("network" = String, Path), ("contract_id" = String, Path)),
    responses((status = 200, body = ContractDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn get(
    State(st): State<AppState>,
    c: Caller,
    Path((network, contract_id)): Path<(String, String)>,
) -> ApiResult<Json<ContractDto>> {
    let network = parse_network(&network)?;
    let contract = parse_contract(&contract_id)?;
    let w = st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("{contract} is not registered on {network}")))?;
    Ok(Json(ContractDto::new(network, &w)))
}

/// Unregister a contract. Its stored events are kept.
#[utoipa::path(
    delete, path = "/v1/contracts/{network}/{contract_id}", tag = "contracts",
    params(("network" = String, Path), ("contract_id" = String, Path)),
    responses((status = 204, description = "Removed"), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn remove(
    State(st): State<AppState>,
    c: Caller,
    Path((network, contract_id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let network = parse_network(&network)?;
    let contract = parse_contract(&contract_id)?;
    if st.store.remove_contract(c.id(), network, &contract).await? {
        Ok(StatusCode::NO_CONTENT)
    } else {
        Err(ApiError::NotFound(format!(
            "{contract} is not registered on {network}"
        )))
    }
}

/// The decoded spec of the code a contract currently runs, with its executable history.
#[utoipa::path(
    get, path = "/v1/contracts/{network}/{contract_id}/spec", tag = "contracts",
    params(("network" = String, Path), ("contract_id" = String, Path)),
    responses((status = 200, body = ContractSpecDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn spec(
    State(st): State<AppState>,
    c: Caller,
    Path((network, contract_id)): Path<(String, String)>,
) -> ApiResult<Json<ContractSpecDto>> {
    let network = parse_network(&network)?;
    let contract = parse_contract(&contract_id)?;
    let w = st
        .store
        .tenant_contract(c.id(), network, &contract)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("{contract} is not registered on {network}")))?;
    let spec = match w.executable.as_ref().and_then(Executable::wasm_hash) {
        Some(h) => load_spec(&st, &h).await?,
        None => None,
    };
    let history = st
        .store
        .executable_history(network, &contract)
        .await?
        .into_iter()
        .map(|(ledger, e, source)| ExecutableChangeDto {
            ledger,
            executable: ExecutableDto::from(&e),
            source,
        })
        .collect();
    Ok(Json(ContractSpecDto {
        network: network.to_string(),
        contract_id: contract.to_string(),
        executable: w.executable.as_ref().map(ExecutableDto::from),
        events: spec
            .as_ref()
            .map(ContractSpec::event_names)
            .unwrap_or_default(),
        spec: spec.as_ref().map(ContractSpec::to_json),
        history,
    }))
}

/// A spec by wasm hash.
#[utoipa::path(
    get, path = "/v1/specs/{wasm_hash}", tag = "contracts",
    params(("wasm_hash" = String, Path, description = "Hex wasm hash")),
    responses((status = 200, body = WasmSpecDto), (status = 404, body = ErrorBody)),
    security(("bearer" = []))
)]
pub async fn wasm_spec(
    State(st): State<AppState>,
    Path(wasm_hash): Path<String>,
) -> ApiResult<Json<WasmSpecDto>> {
    let hash = parse_hash(&wasm_hash)?;
    let spec = load_spec(&st, &hash)
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("no spec stored for {wasm_hash}")))?;
    Ok(Json(WasmSpecDto {
        wasm_hash: hex::encode(hash),
        events: spec.event_names(),
        spec: spec.to_json(),
    }))
}

async fn load_spec(st: &AppState, hash: &[u8; 32]) -> ApiResult<Option<ContractSpec>> {
    let Some(xdr) = st.store.wasm_spec(hash).await? else {
        return Ok(None);
    };
    ContractSpec::from_xdr(&xdr)
        .map(Some)
        .map_err(|e| ApiError::Store(tide_store::StoreError::Corrupt(e.to_string())))
}
