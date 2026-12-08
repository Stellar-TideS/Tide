//! `tide`: the Tide command-line entry point.

mod telemetry;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Args, Parser, Subcommand};
use serde_json::json;
use tide_api::{ApiConfig, AppState};
use tide_core::{ContractAddress, Executable, Network};
use tide_decode::ContractSpec;
use tide_ingest::rpc::RpcClient;
use tide_ingest::{Ingester, IngesterConfig};
use tide_store::Store;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

#[derive(Parser)]
#[command(name = "tide", version, about = "Soroban event indexer")]
struct Cli {
    #[arg(long, env = "TIDE_DATABASE_URL", global = true, hide_env_values = true)]
    database_url: Option<String>,

    #[arg(
        long,
        env = "TIDE_LOG_FORMAT",
        value_enum,
        default_value = "text",
        global = true
    )]
    log_format: telemetry::LogFormat,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Apply database migrations.
    Migrate,
    /// Manage indexed contracts.
    #[command(subcommand)]
    Contracts(ContractsCmd),
    /// Run live ingestion for every network with an RPC URL.
    Ingest(IngestArgs),
    /// Serve the HTTP API (queries, live SSE stream, OpenAPI at /openapi.json).
    Serve(ServeArgs),
    /// Print the OpenAPI document.
    Openapi,
    /// Print recent events as JSON lines, newest first.
    Events {
        network: Network,
        #[arg(long)]
        contract: Option<ContractAddress>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
}

#[derive(Subcommand)]
enum ContractsCmd {
    Add {
        network: Network,
        contract: ContractAddress,
    },
    Remove {
        network: Network,
        contract: ContractAddress,
    },
    /// List contracts and the code they run.
    List,
    /// Print a contract's decoded spec and executable history as JSON.
    Spec {
        network: Network,
        contract: ContractAddress,
    },
}

#[derive(Args)]
struct ServeArgs {
    #[arg(long, env = "TIDE_API_ADDR", default_value = "0.0.0.0:8080")]
    addr: SocketAddr,
    /// Comma-separated bearer tokens. Unset disables authentication.
    #[arg(
        long,
        env = "TIDE_API_TOKENS",
        value_delimiter = ',',
        hide_env_values = true
    )]
    tokens: Vec<String>,
    /// Stream re-query interval when no notification arrives.
    #[arg(long, env = "TIDE_STREAM_POLL_MS", default_value_t = 5000)]
    stream_poll_ms: u64,
    #[arg(long, env = "TIDE_API_METRICS_ADDR", default_value = "0.0.0.0:9101")]
    metrics_addr: SocketAddr,
    /// Apply migrations before starting.
    #[arg(long, env = "TIDE_MIGRATE")]
    migrate: bool,
}

#[derive(Args)]
struct IngestArgs {
    #[arg(long, env = "TIDE_TESTNET_RPC_URL")]
    testnet_rpc_url: Option<String>,
    #[arg(long, env = "TIDE_MAINNET_RPC_URL")]
    mainnet_rpc_url: Option<String>,
    /// RPC of a standalone network, e.g. quickstart `--local` (http://localhost:8000/rpc).
    #[arg(long, env = "TIDE_LOCAL_RPC_URL")]
    local_rpc_url: Option<String>,
    /// First testnet ledger when no cursor exists (default: latest).
    #[arg(long, env = "TIDE_TESTNET_START_LEDGER")]
    testnet_start_ledger: Option<u32>,
    /// First mainnet ledger when no cursor exists (default: latest).
    #[arg(long, env = "TIDE_MAINNET_START_LEDGER")]
    mainnet_start_ledger: Option<u32>,
    #[arg(long, env = "TIDE_LOCAL_START_LEDGER")]
    local_start_ledger: Option<u32>,
    #[arg(long, env = "TIDE_BATCH_SIZE", default_value_t = 10)]
    batch_size: u32,
    #[arg(long, env = "TIDE_POLL_INTERVAL_MS", default_value_t = 2000)]
    poll_interval_ms: u64,
    #[arg(long, env = "TIDE_RPC_TIMEOUT_SECS", default_value_t = 30)]
    rpc_timeout_secs: u64,
    #[arg(long, env = "TIDE_METRICS_ADDR", default_value = "0.0.0.0:9100")]
    metrics_addr: SocketAddr,
    /// Apply migrations before starting.
    #[arg(long, env = "TIDE_MIGRATE")]
    migrate: bool,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    let _guard = match telemetry::init(cli.log_format) {
        Ok(g) => g,
        Err(e) => {
            eprintln!("error: {e:#}");
            return std::process::ExitCode::FAILURE;
        }
    };
    match run(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(e) => {
            error!("{e:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> anyhow::Result<()> {
    if let Command::Openapi = cli.command {
        println!("{}", tide_api::openapi().to_pretty_json()?);
        return Ok(());
    }
    let url = cli
        .database_url
        .context("set --database-url or TIDE_DATABASE_URL")?;
    let store = Store::connect(&url, 10)
        .await
        .context("connect to database")?;

    match cli.command {
        Command::Migrate => {
            store.migrate().await?;
            info!("migrations applied");
        }
        Command::Contracts(cmd) => contracts(&store, cmd).await?,
        Command::Events {
            network,
            contract,
            limit,
        } => {
            for e in store
                .recent_events(network, contract.as_ref(), limit)
                .await?
            {
                let line = json!({
                    "id": format!("{}-{}-{}", e.ledger, e.tx_index, e.event_index),
                    "ledger": e.ledger,
                    "close_time": e.close_time,
                    "contract_id": e.contract_id,
                    "tx_hash": e.tx_hash,
                    "tx_successful": e.tx_successful,
                    "stage": e.stage,
                    "type": e.event_type,
                    "name": e.name,
                    "spec_event": e.spec_event,
                    "topics": e.topics,
                    "data": e.data,
                    "fields": e.fields,
                    "decode_mode": e.decode_mode,
                    "wasm_hash": e.wasm_hash,
                });
                println!("{line}");
            }
        }
        Command::Ingest(args) => ingest(store, args).await?,
        Command::Serve(args) => serve(store, args).await?,
        Command::Openapi => {}
    }
    Ok(())
}

async fn contracts(store: &Store, cmd: ContractsCmd) -> anyhow::Result<()> {
    match cmd {
        ContractsCmd::Add { network, contract } => {
            if store.add_contract(network, &contract).await? {
                println!("added {contract} on {network}");
            } else {
                println!("{contract} on {network} is already registered");
            }
        }
        ContractsCmd::Remove { network, contract } => {
            if store.remove_contract(network, &contract).await? {
                println!("removed {contract} on {network}");
            } else {
                println!("{contract} on {network} was not registered");
            }
        }
        ContractsCmd::List => {
            for (network, w) in store.list_contracts().await? {
                let exec = w.executable.as_ref();
                let kind = exec.map_or("unresolved", Executable::kind);
                let wasm = exec
                    .and_then(Executable::wasm_hash)
                    .map(hex::encode)
                    .unwrap_or_else(|| "-".into());
                println!("{network}\t{}\t{kind}\t{wasm}", w.contract);
            }
        }
        ContractsCmd::Spec { network, contract } => {
            let Some(w) = store.contract(network, &contract).await? else {
                bail!("{contract} is not registered on {network}");
            };
            let exec = w.executable.as_ref();
            let hash = exec.and_then(Executable::wasm_hash);
            let spec = match hash {
                Some(h) => match store.wasm_spec(&h).await? {
                    Some(xdr) => Some(ContractSpec::from_xdr(&xdr)?.to_json()),
                    None => None,
                },
                None => None,
            };
            let history: Vec<_> = store
                .executable_history(network, &contract)
                .await?
                .into_iter()
                .map(|(ledger, e, source)| {
                    json!({
                        "ledger": ledger,
                        "kind": e.kind(),
                        "wasm_hash": e.wasm_hash().map(hex::encode),
                        "source": source,
                    })
                })
                .collect();
            let out = json!({
                "network": network,
                "contract_id": contract.as_str(),
                "executable": exec.map(Executable::kind),
                "wasm_hash": hash.map(hex::encode),
                "spec": spec,
                "history": history,
            });
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
    }
    Ok(())
}

async fn ingest(store: Store, args: IngestArgs) -> anyhow::Result<()> {
    if args.migrate {
        store.migrate().await?;
    }
    let networks = [
        (
            Network::Testnet,
            args.testnet_rpc_url,
            args.testnet_start_ledger,
        ),
        (
            Network::Mainnet,
            args.mainnet_rpc_url,
            args.mainnet_start_ledger,
        ),
        (Network::Local, args.local_rpc_url, args.local_start_ledger),
    ];
    if networks.iter().all(|(_, url, _)| url.is_none()) {
        bail!(
            "no network configured: set TIDE_TESTNET_RPC_URL, TIDE_MAINNET_RPC_URL or TIDE_LOCAL_RPC_URL"
        );
    }
    telemetry::init_metrics(args.metrics_addr)?;
    info!(addr = %args.metrics_addr, "metrics at /metrics");

    let store = Arc::new(store);
    let cancel = CancellationToken::new();
    let mut tasks = JoinSet::new();
    for (network, url, start_ledger) in networks {
        let Some(url) = url else { continue };
        let rpc = RpcClient::new(url, Duration::from_secs(args.rpc_timeout_secs))?;
        let cfg = IngesterConfig {
            batch_size: args.batch_size,
            poll_interval: Duration::from_millis(args.poll_interval_ms),
            start_ledger,
            ..IngesterConfig::new(network)
        };
        let ingester = Ingester::new(cfg, Arc::new(rpc), store.clone());
        let token = cancel.child_token();
        tasks.spawn(async move { (network, ingester.run(token).await) });
    }

    let mut failed = false;
    tokio::select! {
        () = shutdown_signal() => info!("shutdown requested; finishing in-flight pages"),
        Some(joined) = tasks.join_next() => {
            failed = report(joined);
        }
    }
    cancel.cancel();
    while let Some(joined) = tasks.join_next().await {
        failed |= report(joined);
    }
    if failed {
        bail!("ingestion stopped with errors");
    }
    info!("ingestion stopped cleanly");
    Ok(())
}

async fn serve(store: Store, args: ServeArgs) -> anyhow::Result<()> {
    if args.migrate {
        store.migrate().await?;
    }
    telemetry::init_metrics(args.metrics_addr)?;
    tide_api::describe_metrics();
    let tokens: Vec<String> = args
        .tokens
        .into_iter()
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
        .collect();
    if tokens.is_empty() {
        warn!("TIDE_API_TOKENS is not set: the API accepts unauthenticated requests");
    }
    let cfg = ApiConfig {
        tokens,
        stream_poll: Duration::from_millis(args.stream_poll_ms),
    };
    let cancel = CancellationToken::new();
    let state = AppState::new(Arc::new(store), &cfg, cancel.clone());
    let listener = tokio::net::TcpListener::bind(args.addr)
        .await
        .with_context(|| format!("bind {}", args.addr))?;
    info!(addr = %args.addr, metrics = %args.metrics_addr, "serving API");
    let server = tokio::spawn(tide_api::serve(listener, state));
    shutdown_signal().await;
    info!("shutdown requested");
    cancel.cancel();
    server.await??;
    info!("API stopped");
    Ok(())
}

/// Logs a finished ingester task; returns true if it failed.
fn report(
    joined: Result<(Network, Result<(), tide_ingest::IngestError>), tokio::task::JoinError>,
) -> bool {
    match joined {
        Ok((_, Ok(()))) => false,
        Ok((network, Err(e))) => {
            error!(%network, error = %e, "ingester failed");
            true
        }
        Err(e) => {
            error!(error = %e, "ingester task panicked");
            true
        }
    }
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            warn!(error = %e, "cannot listen for ctrl-c");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(e) => {
                warn!(error = %e, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}
