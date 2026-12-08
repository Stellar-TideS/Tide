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
use tide_ingest::backfill::{BackfillConfig, Backfiller, NetworkSource};
use tide_ingest::datalake::DataLake;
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
    /// Deliver webhooks.
    Worker(WorkerArgs),
    /// Backfill jobs: index past events from the data lake.
    #[command(subcommand)]
    Backfill(BackfillCmd),
    /// Plans: quotas and limits that tenants subscribe to.
    #[command(subcommand)]
    Plans(PlansCmd),
    /// Tenants of a hosted (multi-tenant) deployment.
    #[command(subcommand)]
    Tenants(TenantsCmd),
    /// Tenant API keys.
    #[command(subcommand)]
    Keys(KeysCmd),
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
    /// Register a contract for a tenant, indexing all its events.
    Add {
        network: Network,
        contract: ContractAddress,
        #[arg(long, default_value = "default")]
        tenant: String,
    },
    /// Unregister a contract for a tenant.
    Remove {
        network: Network,
        contract: ContractAddress,
        #[arg(long, default_value = "default")]
        tenant: String,
    },
    /// List a tenant's contracts and the code they run.
    List {
        #[arg(long, default_value = "default")]
        tenant: String,
    },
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
    #[command(flatten)]
    webhooks: WebhookSecurity,
    /// Hosted mode: authenticate tenant API keys and apply plan quotas and rate limits.
    /// `TIDE_API_TOKENS` is then ignored.
    #[arg(long, env = "TIDE_MULTI_TENANT")]
    multi_tenant: bool,
    /// Apply migrations before starting.
    #[arg(long, env = "TIDE_MIGRATE")]
    migrate: bool,
}

#[derive(Args)]
struct WebhookSecurity {
    /// 32-byte key (hex or base64) that encrypts webhook secrets at rest.
    /// The API and every worker need the same key.
    #[arg(long, env = "TIDE_SECRET_KEY", hide_env_values = true)]
    secret_key: Option<String>,
    /// Refuse webhook endpoints on private, loopback and other reserved addresses.
    #[arg(long, env = "TIDE_WEBHOOK_BLOCK_PRIVATE")]
    block_private: bool,
}

impl WebhookSecurity {
    fn secrets(&self) -> anyhow::Result<Option<tide_webhooks::SecretBox>> {
        self.secret_key
            .as_deref()
            .map(tide_webhooks::SecretBox::from_text)
            .transpose()
            .context("TIDE_SECRET_KEY")
    }
}

#[derive(Args)]
struct WorkerArgs {
    #[command(flatten)]
    webhooks: WebhookSecurity,
    /// Subscriptions delivered concurrently.
    #[arg(long, env = "TIDE_WEBHOOK_CONCURRENCY", default_value_t = 32)]
    concurrency: u32,
    #[arg(long, env = "TIDE_WEBHOOK_TIMEOUT_SECS", default_value_t = 10)]
    timeout_secs: u64,
    /// Attempts per event before it is dead-lettered.
    #[arg(long, env = "TIDE_WEBHOOK_MAX_ATTEMPTS", default_value_t = 12)]
    max_attempts: u32,
    #[arg(long, env = "TIDE_WEBHOOK_BACKOFF_BASE_MS", default_value_t = 5000)]
    backoff_base_ms: u64,
    #[arg(long, env = "TIDE_WEBHOOK_BACKOFF_CAP_SECS", default_value_t = 3600)]
    backoff_cap_secs: u64,
    /// Consecutive failed attempts that disable a subscription.
    #[arg(long, env = "TIDE_WEBHOOK_DISABLE_AFTER", default_value_t = 50)]
    disable_after: u32,
    /// Days to keep delivered rows and the delivery log.
    #[arg(long, env = "TIDE_WEBHOOK_RETAIN_DAYS", default_value_t = 7)]
    retain_days: u64,
    /// Seconds in-flight deliveries may take to finish on shutdown.
    #[arg(long, env = "TIDE_WEBHOOK_DRAIN_SECS", default_value_t = 30)]
    drain_secs: u64,
    #[arg(long, env = "TIDE_WORKER_METRICS_ADDR", default_value = "0.0.0.0:9102")]
    metrics_addr: SocketAddr,
    #[arg(long, env = "TIDE_MIGRATE")]
    migrate: bool,
}

#[derive(Subcommand)]
enum BackfillCmd {
    /// Run queued jobs until stopped.
    Run(BackfillRunArgs),
    /// Queue a job for a registered contract.
    Add {
        network: Network,
        contract: ContractAddress,
        #[arg(long)]
        from: u32,
        /// Inclusive. Default: just before live ingestion picked the contract up.
        #[arg(long)]
        to: Option<u32>,
        /// Send the backfilled events to webhooks when the job is done.
        #[arg(long)]
        webhooks: bool,
        #[arg(long, default_value = "default")]
        tenant: String,
    },
    /// List jobs, newest first.
    List {
        #[arg(long)]
        network: Option<Network>,
        #[arg(long, default_value_t = 50)]
        limit: u32,
    },
    /// Cancel a pending or running job.
    Cancel { id: i64 },
    /// Resume a failed or cancelled job.
    Retry { id: i64 },
}

#[derive(Subcommand)]
enum PlansCmd {
    /// Create or replace a plan. Omitted limits are unlimited.
    Set {
        id: String,
        #[arg(long)]
        max_contracts: Option<u32>,
        #[arg(long)]
        max_webhooks: Option<u32>,
        /// Events indexed plus backfilled per calendar month (UTC).
        #[arg(long)]
        max_events_per_month: Option<u64>,
        /// API requests per second, per API process.
        #[arg(long)]
        rate_limit_per_sec: Option<u32>,
        /// Requests allowed at once (default: the per-second rate).
        #[arg(long)]
        rate_limit_burst: Option<u32>,
        /// Days of events kept and visible.
        #[arg(long)]
        retention_days: Option<u32>,
    },
    List,
}

#[derive(Subcommand)]
enum TenantsCmd {
    Create {
        name: String,
        #[arg(long, default_value = "unlimited")]
        plan: String,
        /// Overrides the plan's retention.
        #[arg(long)]
        retention_days: Option<u32>,
    },
    List,
    /// Change a tenant's plan, retention or status.
    Set {
        name: String,
        #[arg(long)]
        plan: Option<String>,
        #[arg(long, conflicts_with = "clear_retention")]
        retention_days: Option<u32>,
        /// Use the plan's retention again.
        #[arg(long)]
        clear_retention: bool,
        /// Refuse API requests and pause webhooks and backfills.
        #[arg(long, conflicts_with = "activate")]
        suspend: bool,
        #[arg(long)]
        activate: bool,
    },
    /// Usage by month, for billing.
    Usage {
        name: String,
        /// Months back from this one.
        #[arg(long, default_value_t = 3)]
        months: u32,
    },
}

#[derive(Subcommand)]
enum KeysCmd {
    /// Issue a key. It is printed once; only its hash is stored.
    Create {
        tenant: String,
        #[arg(long, default_value = "")]
        name: String,
    },
    List {
        tenant: String,
    },
    Revoke {
        id: i64,
    },
}

/// Where ledgers come from, per network.
#[derive(Args)]
struct Sources {
    #[arg(long, env = "TIDE_TESTNET_RPC_URL")]
    testnet_rpc_url: Option<String>,
    #[arg(long, env = "TIDE_MAINNET_RPC_URL")]
    mainnet_rpc_url: Option<String>,
    /// RPC of a standalone network, e.g. quickstart `--local` (http://localhost:8000/rpc).
    #[arg(long, env = "TIDE_LOCAL_RPC_URL")]
    local_rpc_url: Option<String>,
    /// Testnet data lake: `public`, or an s3://, gs://, http(s):// or file:// URL.
    #[arg(long, env = "TIDE_TESTNET_DATALAKE_URL")]
    testnet_datalake_url: Option<String>,
    /// Mainnet data lake: `public`, or an s3://, gs://, http(s):// or file:// URL.
    #[arg(long, env = "TIDE_MAINNET_DATALAKE_URL")]
    mainnet_datalake_url: Option<String>,
    #[arg(long, env = "TIDE_LOCAL_DATALAKE_URL")]
    local_datalake_url: Option<String>,
    #[arg(long, env = "TIDE_RPC_TIMEOUT_SECS", default_value_t = 30)]
    rpc_timeout_secs: u64,
}

/// One network's configured sources.
struct NetSources {
    network: Network,
    rpc: Arc<RpcClient>,
    lake: Option<Arc<DataLake>>,
}

impl Sources {
    /// Connects every network with an RPC URL; opens and checks its data lake, if any.
    async fn open(self) -> anyhow::Result<Vec<NetSources>> {
        let nets = [
            (
                Network::Testnet,
                self.testnet_rpc_url,
                self.testnet_datalake_url,
            ),
            (
                Network::Mainnet,
                self.mainnet_rpc_url,
                self.mainnet_datalake_url,
            ),
            (Network::Local, self.local_rpc_url, self.local_datalake_url),
        ];
        let mut out = Vec::new();
        for (network, rpc, lake) in nets {
            let Some(rpc) = rpc else {
                if lake.is_some() {
                    warn!(%network, "data lake configured without an RPC URL; ignored");
                }
                continue;
            };
            let rpc = RpcClient::new(rpc, Duration::from_secs(self.rpc_timeout_secs))?;
            let lake = match lake.as_deref() {
                None => None,
                Some(url) => {
                    let url = if url == "public" {
                        tide_ingest::datalake::public_url(network).with_context(|| {
                            format!("there is no public data lake for {network}")
                        })?
                    } else {
                        url
                    };
                    let lake = DataLake::open(url, network)
                        .await
                        .with_context(|| format!("open {network} data lake {url}"))?;
                    info!(%network, lake = lake.url(), "data lake ready");
                    Some(Arc::new(lake))
                }
            };
            out.push(NetSources {
                network,
                rpc: Arc::new(rpc),
                lake,
            });
        }
        if out.is_empty() {
            bail!(
                "no network configured: set TIDE_TESTNET_RPC_URL, TIDE_MAINNET_RPC_URL or TIDE_LOCAL_RPC_URL"
            );
        }
        Ok(out)
    }
}

#[derive(Args)]
struct BackfillRunArgs {
    #[command(flatten)]
    sources: Sources,
    /// Ledgers per page.
    #[arg(long, env = "TIDE_BACKFILL_BATCH_SIZE", default_value_t = 64)]
    batch_size: u32,
    #[arg(
        long,
        env = "TIDE_BACKFILL_METRICS_ADDR",
        default_value = "0.0.0.0:9103"
    )]
    metrics_addr: SocketAddr,
    #[arg(long, env = "TIDE_MIGRATE")]
    migrate: bool,
}

#[derive(Args)]
struct IngestArgs {
    #[command(flatten)]
    sources: Sources,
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
    #[arg(long, env = "TIDE_METRICS_ADDR", default_value = "0.0.0.0:9100")]
    metrics_addr: SocketAddr,
    /// Seconds between deletions of events past every tenant's retention; 0 disables.
    #[arg(long, env = "TIDE_RETENTION_INTERVAL_SECS", default_value_t = 3600)]
    retention_interval_secs: u64,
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
        Command::Worker(args) => worker(store, args).await?,
        Command::Backfill(cmd) => backfill(store, cmd).await?,
        Command::Plans(cmd) => plans(&store, cmd).await?,
        Command::Tenants(cmd) => tenants(&store, cmd).await?,
        Command::Keys(cmd) => keys(&store, cmd).await?,
        Command::Openapi => {}
    }
    Ok(())
}

async fn contracts(store: &Store, cmd: ContractsCmd) -> anyhow::Result<()> {
    match cmd {
        ContractsCmd::Add {
            network,
            contract,
            tenant,
        } => {
            let t = tenant_named(store, &tenant).await?;
            if store
                .tenant_contract(t.id, network, &contract)
                .await?
                .is_none()
            {
                let (have, _) = store.tenant_counts(t.id).await?;
                if t.plan.max_contracts.is_some_and(|m| have >= m) {
                    bail!("tenant {tenant}'s plan allows {have} contracts");
                }
            }
            if store
                .register_contract(t.id, network, &contract, &[])
                .await?
            {
                println!("added {contract} on {network}");
            } else {
                println!("{contract} on {network} is already registered");
            }
        }
        ContractsCmd::Remove {
            network,
            contract,
            tenant,
        } => {
            let t = tenant_named(store, &tenant).await?;
            if store.remove_contract(t.id, network, &contract).await? {
                println!("removed {contract} on {network}");
            } else {
                println!("{contract} on {network} was not registered");
            }
        }
        ContractsCmd::List { tenant } => {
            let t = tenant_named(store, &tenant).await?;
            for (network, w) in store.tenant_contracts(t.id, None).await? {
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
    let networks = args.sources.open().await?;
    telemetry::init_metrics(args.metrics_addr)?;
    info!(addr = %args.metrics_addr, "metrics at /metrics");

    let store = Arc::new(store);
    let cancel = CancellationToken::new();
    let mut tasks = JoinSet::new();
    for src in networks {
        let network = src.network;
        let start_ledger = match network {
            Network::Testnet => args.testnet_start_ledger,
            Network::Mainnet => args.mainnet_start_ledger,
            Network::Local => args.local_start_ledger,
        };
        let cfg = IngesterConfig {
            batch_size: args.batch_size,
            poll_interval: Duration::from_millis(args.poll_interval_ms),
            start_ledger,
            ..IngesterConfig::new(network)
        };
        let mut ingester = Ingester::new(cfg, src.rpc, store.clone());
        if let Some(lake) = src.lake {
            ingester = ingester.with_lake(lake);
        }
        let token = cancel.child_token();
        tasks.spawn(async move { (network, ingester.run(token).await) });
    }
    let retention = (args.retention_interval_secs > 0).then(|| {
        tokio::spawn(retention_loop(
            store.clone(),
            Duration::from_secs(args.retention_interval_secs),
            cancel.clone(),
        ))
    });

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
    if let Some(r) = retention {
        let _ = r.await;
    }
    if failed {
        bail!("ingestion stopped with errors");
    }
    info!("ingestion stopped cleanly");
    Ok(())
}

async fn backfill(store: Store, cmd: BackfillCmd) -> anyhow::Result<()> {
    match cmd {
        BackfillCmd::Run(args) => {
            if args.migrate {
                store.migrate().await?;
            }
            let networks = args.sources.open().await?;
            telemetry::init_metrics(args.metrics_addr)?;
            tide_ingest::describe_metrics();
            let sources = networks
                .into_iter()
                .map(|s| {
                    (
                        s.network,
                        NetworkSource {
                            rpc: s.rpc,
                            lake: s.lake,
                        },
                    )
                })
                .collect();
            let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "backfill".into());
            let cfg = BackfillConfig {
                batch_size: args.batch_size.max(1),
                ..BackfillConfig::new(format!("{host}-{}", std::process::id()))
            };
            let runner = Backfiller::new(cfg, Arc::new(store), sources);
            let cancel = CancellationToken::new();
            let task = tokio::spawn(runner.run(cancel.clone()));
            shutdown_signal().await;
            info!("shutdown requested; finishing the current page");
            cancel.cancel();
            task.await??;
        }
        BackfillCmd::Add {
            network,
            contract,
            from,
            to,
            webhooks,
            tenant,
        } => {
            let t = tenant_named(&store, &tenant).await?;
            if store
                .tenant_contract(t.id, network, &contract)
                .await?
                .is_none()
            {
                bail!("{contract} is not registered on {network} for tenant {tenant}");
            }
            if from == 0 || to.is_some_and(|t| t < from) {
                bail!("the range must start at ledger 1 or later and end at or after --from");
            }
            let job = store
                .create_backfill(&tide_store::NewBackfill {
                    tenant_id: t.id,
                    network,
                    contract,
                    from_ledger: from,
                    to_ledger: to,
                    deliver_webhooks: webhooks,
                })
                .await?;
            println!("queued backfill job {}", job.id);
        }
        BackfillCmd::List { network, limit } => {
            for j in store
                .backfills(None, network, None, limit.clamp(1, 500))
                .await?
            {
                let to = j.to_ledger.map_or("live".into(), |t| t.to_string());
                let next = j.next_ledger.map_or("-".into(), |n| n.to_string());
                println!(
                    "{}\ttenant={}\t{}\t{}\t{}-{to}\tnext={next}\t{}\tevents={}\t{}",
                    j.id,
                    j.tenant_id,
                    j.network,
                    j.contract,
                    j.from_ledger,
                    j.status.as_str(),
                    j.events_stored,
                    j.error.unwrap_or_default()
                );
            }
        }
        BackfillCmd::Cancel { id } => match store.cancel_backfill(id).await? {
            Some(j) => println!("job {id} is {}", j.status.as_str()),
            None => bail!("no backfill job {id}"),
        },
        BackfillCmd::Retry { id } => match store.retry_backfill(id).await? {
            Some(j) => println!("job {id} is {}", j.status.as_str()),
            None => bail!("no backfill job {id}"),
        },
    }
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
    if args.multi_tenant {
        if !tokens.is_empty() {
            warn!("multi-tenant mode: TIDE_API_TOKENS is ignored; use tenant API keys");
        }
    } else if tokens.is_empty() {
        warn!("TIDE_API_TOKENS is not set: the API accepts unauthenticated requests");
    }
    let secrets = args.webhooks.secrets()?;
    if secrets.is_none() {
        warn!("TIDE_SECRET_KEY is not set: webhook endpoints are unavailable");
    }
    let cfg = ApiConfig {
        tokens,
        stream_poll: Duration::from_millis(args.stream_poll_ms),
        secrets,
        block_private: args.webhooks.block_private,
        multi_tenant: args.multi_tenant,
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

async fn worker(store: Store, args: WorkerArgs) -> anyhow::Result<()> {
    if args.migrate {
        store.migrate().await?;
    }
    let secrets = args
        .webhooks
        .secrets()?
        .context("the worker needs TIDE_SECRET_KEY to decrypt webhook secrets")?;
    telemetry::init_metrics(args.metrics_addr)?;
    tide_webhooks::describe_metrics();
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "worker".into());
    let cfg = tide_webhooks::WorkerConfig {
        concurrency: args.concurrency,
        request_timeout: Duration::from_secs(args.timeout_secs),
        max_attempts: args.max_attempts.max(1),
        backoff_base: Duration::from_millis(args.backoff_base_ms),
        backoff_cap: Duration::from_secs(args.backoff_cap_secs),
        disable_after: args.disable_after.max(1),
        block_private: args.webhooks.block_private,
        retain: Duration::from_secs(args.retain_days * 24 * 3600),
        drain_timeout: Duration::from_secs(args.drain_secs),
        ..tide_webhooks::WorkerConfig::new(format!("{host}-{}", std::process::id()))
    };
    let store = Arc::new(store);
    let cancel = CancellationToken::new();
    // Reuse the API's NOTIFY listener to wake on new events.
    let wake = AppState::new(store.clone(), &ApiConfig::default(), cancel.clone());
    let rx = wake.notify.subscribe();
    let listener = tokio::spawn(tide_api::listen(wake));
    let w = tide_webhooks::Worker::new(cfg, store, secrets)?.with_wake(rx);
    let run = tokio::spawn(w.run(cancel.clone()));
    shutdown_signal().await;
    info!("shutdown requested; flushing in-flight deliveries");
    cancel.cancel();
    run.await??;
    listener.abort();
    info!("worker stopped");
    Ok(())
}

/// Deletes events past retention, in batches, every `every`.
async fn retention_loop(store: Arc<Store>, every: Duration, cancel: CancellationToken) {
    loop {
        loop {
            if cancel.is_cancelled() {
                return;
            }
            match store.apply_retention(10_000).await {
                Ok(0) => break,
                Ok(n) => {
                    metrics::counter!("tide_retention_deleted_events_total").increment(n);
                    info!(deleted = n, "deleted events past retention");
                }
                Err(e) => {
                    warn!(error = %e, "retention pass failed");
                    break;
                }
            }
        }
        tokio::select! {
            () = cancel.cancelled() => return,
            () = tokio::time::sleep(every) => {}
        }
    }
}

async fn tenant_named(store: &Store, name: &str) -> anyhow::Result<tide_store::Tenant> {
    store
        .tenant_by_name(name)
        .await?
        .with_context(|| format!("no tenant named {name}"))
}

fn limit(v: Option<impl std::fmt::Display>) -> String {
    v.map_or("unlimited".into(), |v| v.to_string())
}

async fn plans(store: &Store, cmd: PlansCmd) -> anyhow::Result<()> {
    match cmd {
        PlansCmd::Set {
            id,
            max_contracts,
            max_webhooks,
            max_events_per_month,
            rate_limit_per_sec,
            rate_limit_burst,
            retention_days,
        } => {
            store
                .upsert_plan(&tide_store::Plan {
                    id: id.clone(),
                    max_contracts,
                    max_webhooks,
                    max_events_per_month,
                    rate_limit_per_sec,
                    rate_limit_burst,
                    retention_days,
                })
                .await?;
            println!("plan {id} saved");
        }
        PlansCmd::List => {
            println!("plan\tcontracts\twebhooks\tevents/month\treq/s\tburst\tretention days");
            for p in store.plans().await? {
                println!(
                    "{}\t{}\t{}\t{}\t{}\t{}\t{}",
                    p.id,
                    limit(p.max_contracts),
                    limit(p.max_webhooks),
                    limit(p.max_events_per_month),
                    limit(p.rate_limit_per_sec),
                    limit(p.rate_limit_burst),
                    limit(p.retention_days)
                );
            }
        }
    }
    Ok(())
}

async fn tenants(store: &Store, cmd: TenantsCmd) -> anyhow::Result<()> {
    match cmd {
        TenantsCmd::Create {
            name,
            plan,
            retention_days,
        } => {
            let t = store.create_tenant(&name, &plan, retention_days).await?;
            println!("created tenant {} ({}) on plan {}", t.name, t.id, t.plan.id);
        }
        TenantsCmd::List => {
            for t in store.tenants().await? {
                println!(
                    "{}\t{}\t{}\t{}\tretention={}",
                    t.id,
                    t.name,
                    t.plan.id,
                    t.status.as_str(),
                    limit(t.retention_days())
                );
            }
        }
        TenantsCmd::Set {
            name,
            plan,
            retention_days,
            clear_retention,
            suspend,
            activate,
        } => {
            let t = tenant_named(store, &name).await?;
            let u = tide_store::TenantUpdate {
                plan: plan.as_deref(),
                retention_days: if clear_retention {
                    Some(None)
                } else {
                    retention_days.map(Some)
                },
                status: if suspend {
                    Some(tide_store::TenantStatus::Suspended)
                } else if activate {
                    Some(tide_store::TenantStatus::Active)
                } else {
                    None
                },
            };
            let t = store
                .update_tenant(t.id, &u)
                .await?
                .context("tenant vanished")?;
            println!(
                "{}: plan {}, {}, retention {}",
                t.name,
                t.plan.id,
                t.status.as_str(),
                limit(t.retention_days())
            );
        }
        TenantsCmd::Usage { name, months } => {
            let t = tenant_named(store, &name).await?;
            let to = tide_store::period_of(chrono::Utc::now());
            let from = to
                .checked_sub_months(chrono::Months::new(months))
                .unwrap_or(to);
            for (period, metric, n) in store.usage(t.id, from, to).await? {
                println!("{}\t{metric}\t{n}", period.format("%Y-%m"));
            }
        }
    }
    Ok(())
}

async fn keys(store: &Store, cmd: KeysCmd) -> anyhow::Result<()> {
    match cmd {
        KeysCmd::Create { tenant, name } => {
            let t = tenant_named(store, &tenant).await?;
            let (k, key) = store.create_api_key(t.id, &name).await?;
            eprintln!(
                "key {} for tenant {}; store it now, it is not shown again:",
                k.id, t.name
            );
            println!("{key}");
        }
        KeysCmd::List { tenant } => {
            let t = tenant_named(store, &tenant).await?;
            for k in store.api_keys(t.id).await? {
                let state = match (k.revoked_at, k.last_used_at) {
                    (Some(r), _) => format!("revoked {r}"),
                    (None, Some(u)) => format!("last used {u}"),
                    (None, None) => "never used".into(),
                };
                println!("{}\ttide_{}_…\t{}\t{state}", k.id, k.prefix, k.name);
            }
        }
        KeysCmd::Revoke { id } => {
            if store.revoke_api_key(id, None).await? {
                println!("revoked key {id}; servers stop accepting it within 30 seconds");
            } else {
                bail!("no active key {id}");
            }
        }
    }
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
