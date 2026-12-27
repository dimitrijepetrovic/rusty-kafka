use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail, ensure};
use clap::Parser;
use rusty_kafka::catalog::{Catalog, Defaults};
use rusty_kafka::cluster::{self, Cluster, parse_nodes};
use rusty_kafka::config::TopicSettings;
use rusty_kafka::groups::{Groups, Settings};
use rusty_kafka::handlers::Broker;
use rusty_kafka::metadata::Address;
use rusty_kafka::raft::NodeId;
use rusty_kafka::server;
use rusty_kafka::transactions::Transactions;
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};
use tokio::task::{JoinSet, block_in_place};
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

/// A message broker that speaks the Apache Kafka protocol.
#[derive(Parser)]
#[command(version)]
struct Args {
    /// Where topics are stored
    #[arg(long)]
    data_dir: PathBuf,
    /// Address to listen on. There is no authentication or encryption yet
    #[arg(long, default_value = "127.0.0.1:9092")]
    listen: String,
    /// host:port that clients should connect to, if different from --listen
    #[arg(long)]
    advertise: Option<String>,
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(i32).range(0..))]
    node_id: i32,
    /// The nodes of the cluster, as id=host:port,id=host:port. They use these addresses
    /// among themselves, without authentication or encryption. A new cluster consists of
    /// these, and all need the same list. Later, changes to it only matter for addresses.
    /// All nodes need the same defaults for topics
    #[arg(long, value_parser = parse_nodes)]
    cluster: Option<Nodes>,
    /// Have a node without data join a cluster that exists. --cluster has to list it and at
    /// least one of the others. Has no effect once it has joined
    #[arg(long, requires = "cluster")]
    join: bool,
    /// Address to listen on for other nodes, if different from the one in --cluster
    #[arg(long, requires = "cluster")]
    peer_listen: Option<String>,
    /// How often partitions go back to their preferred leaders, for example after a failure.
    /// 0 for never
    #[arg(long, default_value_t = 300_000)]
    leader_rebalance_interval_ms: u32,
    /// Partitions for topics created without a count
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(i32).range(1..))]
    num_partitions: i32,
    /// Nodes that keep a copy of each partition, for topics created without a number
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u16).range(1..))]
    default_replication_factor: u16,
    /// Copies that acks=all needs, counting only nodes that keep up, unless a topic says otherwise
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(i32).range(1..))]
    min_insync_replicas: i32,
    /// Create topics when clients first mention them
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    auto_create_topics: bool,
    /// Size at which a log segment is finished and a new one started
    #[arg(long, default_value_t = 1 << 30, value_parser = clap::value_parser!(i32).range(1 << 20..))]
    segment_bytes: i32,
    /// Write and read the log past the page cache, straight to and from the drive. The
    /// file system has to support it. Was slower in benchmarks
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    direct_io: bool,
    /// Largest record batch accepted
    #[arg(long, default_value_t = 1_048_588, value_parser = clap::value_parser!(i32).range(1..))]
    max_message_bytes: i32,
    /// How long records are kept, unless a topic says otherwise. -1 for ever
    #[arg(long, default_value_t = 7 * 24 * 60 * 60 * 1000, allow_negative_numbers = true,
        value_parser = clap::value_parser!(i64).range(-1..))]
    retention_ms: i64,
    /// Size beyond which a partition loses its oldest records. -1 for no limit
    #[arg(long, default_value_t = -1, allow_negative_numbers = true,
        value_parser = clap::value_parser!(i64).range(-1..))]
    retention_bytes: i64,
    /// How often to look for records to delete
    #[arg(long, default_value_t = 300_000, value_parser = clap::value_parser!(u32).range(1..))]
    retention_check_interval_ms: u32,
    /// How often to look for topics to compact
    #[arg(long, default_value_t = 15_000, value_parser = clap::value_parser!(u32).range(1..))]
    compaction_check_interval_ms: u32,
    /// How often to look for transactions that have exceeded their timeout
    #[arg(long, default_value_t = 10_000, value_parser = clap::value_parser!(u32).range(1..))]
    transaction_check_interval_ms: u32,
    /// How long a new consumer group waits for more members before it starts
    #[arg(long, default_value_t = 3000)]
    group_initial_rebalance_delay_ms: u32,
    /// How long offsets are kept once their group has no members
    #[arg(long, default_value_t = 7 * 24 * 60, value_parser = clap::value_parser!(u32).range(1..))]
    offsets_retention_minutes: u32,
}

/// An alias, because clap would take a plain map for several values.
type Nodes = std::collections::BTreeMap<NodeId, String>;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    let args = Args::parse();

    let advertise = args.advertise.as_deref().unwrap_or(&args.listen);
    let (host, port) = advertise.rsplit_once(':').context("addresses must be host:port")?;
    ensure!(
        !["0.0.0.0", "[::]", ""].contains(&host),
        "clients cannot connect to {advertise}; pass a reachable address with --advertise"
    );
    let advertised_port = port.parse().with_context(|| format!("bad port in {advertise}"))?;

    let address = Address { host: host.trim_matches(['[', ']']).to_owned(), port: advertised_port };

    rusty_kafka::disk::use_direct_io(args.direct_io);
    raise_file_limit();
    // Handlers first: a signal arriving during startup must not be lost.
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    let stop = async {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        info!("shutting down");
    };
    tokio::pin!(stop);

    let defaults = Defaults {
        partitions: args.num_partitions,
        replication: args.default_replication_factor.into(),
        settings: TopicSettings {
            segment_bytes: args.segment_bytes,
            max_message_bytes: args.max_message_bytes,
            min_insync_replicas: args.min_insync_replicas,
            retention_ms: args.retention_ms,
            retention_bytes: args.retention_bytes,
            ..TopicSettings::default()
        },
    };
    let mut cluster = JoinSet::new();
    let mut calls = Arc::default();
    let catalog = if let Some(nodes) = &args.cluster {
        let (id, nodes) = (args.node_id, nodes.clone());
        let Some(own) = nodes.get(&id) else { bail!("--cluster has no node {id}, which this is") };
        let own = args.peer_listen.as_ref().unwrap_or(own);
        let listener = TcpListener::bind(own).await.with_context(|| format!("binding {own}"))?;
        let catalog = Arc::new(Catalog::open_member(&args.data_dir, defaults, id)?);
        let rebalance = Duration::from_millis(args.leader_rebalance_interval_ms.into());
        let tick = Duration::from_millis(100);
        let config = cluster::Config { id, nodes, join: args.join, tick, rebalance };
        let member = Cluster::open(&args.data_dir, config, Arc::clone(&catalog))?;
        calls = member.calls();
        cluster.spawn(member.run(listener));
        tokio::select! {
            () = catalog.join(address.clone()) => {}
            e = failure(&mut cluster) => return Err(e),
            () = &mut stop => {
                block_in_place(|| catalog.sync());
                return Ok(());
            }
        }
        catalog
    } else {
        Arc::new(Catalog::open(&args.data_dir, defaults)?)
    };
    let settings = Settings {
        initial_rebalance_delay: Duration::from_millis(args.group_initial_rebalance_delay_ms.into()),
        offsets_retention: Duration::from_secs(60 * u64::from(args.offsets_retention_minutes)),
    };
    let groups = Groups::open(&args.data_dir, settings, &catalog)?;
    let transactions = Transactions::open(&args.data_dir, &catalog, &groups)?;
    let broker = Arc::new(Broker {
        catalog,
        groups,
        transactions,
        calls,
        node_id: args.node_id,
        advertised_host: address.host,
        advertised_port,
        auto_create_topics: args.auto_create_topics,
        retention_check_interval: Duration::from_millis(args.retention_check_interval_ms.into()),
        compaction_check_interval: Duration::from_millis(args.compaction_check_interval_ms.into()),
        transaction_check_interval: Duration::from_millis(args.transaction_check_interval_ms.into()),
    });

    let listener =
        TcpListener::bind(&args.listen).await.with_context(|| format!("binding {}", args.listen))?;
    info!("listening on {}, advertised as {advertise}", args.listen);
    let result = tokio::select! {
        () = server::serve(listener, Arc::clone(&broker)) => Ok(()),
        () = &mut stop => Ok(()),
        e = failure(&mut cluster) => Err(e),
    };
    // Others can take over at once instead of waiting until this node is missed.
    broker.catalog.leave().await;
    block_in_place(|| {
        broker.catalog.sync();
        broker.groups.sync();
        broker.transactions.sync();
    });
    result
}

/// Waits until this node cannot take part in the cluster any more.
async fn failure(cluster: &mut JoinSet<anyhow::Error>) -> anyhow::Error {
    match cluster.join_next().await {
        Some(Ok(e)) => e,
        Some(Err(e)) => e.into(),
        None => std::future::pending().await,
    }
}

/// Every segment keeps a file open, and the usual soft limit is only 1024.
fn raise_file_limit() {
    let mut limit = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
    // SAFETY: both calls only access the struct passed to them.
    let raised = unsafe {
        libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 && {
            limit.rlim_cur = limit.rlim_max;
            libc::setrlimit(libc::RLIMIT_NOFILE, &limit) == 0
        }
    };
    if !raised {
        warn!("could not raise the open file limit: {}", std::io::Error::last_os_error());
    }
}
