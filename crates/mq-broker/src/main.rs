use clap::Parser;
use mq_broker::admin;
use mq_broker::audit::AuditLog;
use mq_broker::connections::{ConsumerConnections, ProducerConnections};
use mq_broker::metrics::{serve, Metrics};
use mq_broker::server::{run, BrokerConfig};
use mq_broker::store::BrokerStore;
use mq_protocol::request_code;
use mq_protocol::RemotingCommand;
use std::error::Error;
use std::sync::Arc;

#[derive(Debug, Parser)]
#[command(
    name = "mq-broker",
    version,
    about = "MQ-rust Broker (RocketMQ 4.9 compatible subset)"
)]
struct Args {
    #[arg(long)]
    listen: Option<String>,
    #[arg(long)]
    namesrv: Option<String>,
    /// Numeric broker id in the NameServer route table (0 = master, 1+ = slave).
    #[arg(long, default_value_t = 0)]
    broker_number: u64,
    /// Broker role: async-master, sync-master or slave (4.9.8 brokerRole).
    #[arg(long)]
    broker_role: Option<String>,
    /// 4.9.8 slaveReadEnable: allow reads on a slave.
    #[arg(long, num_args = 0..=1, default_missing_value = "true")]
    slave_read_enable: Option<bool>,
    /// SubscriptionGroupConfig.whichBrokerWhenConsumeSlowly.
    #[arg(long)]
    which_broker_when_consume_slowly: Option<i64>,
    /// Comma-separated consumer groups treated as FIFO (5.x Subscription.fifo).
    #[arg(long)]
    fifo_groups: Option<String>,
    /// RocketMQ-style properties file (brokerRole, slaveReadEnable,
    /// whichBrokerWhenConsumeSlowly, flushDiskType).
    #[arg(long)]
    config_file: Option<std::path::PathBuf>,
    /// Register with the NameServer every N ms (0 disables registration).
    #[arg(long, default_value_t = 30000)]
    register_interval_ms: u64,
    #[arg(long)]
    queues: Option<i32>,
    #[arg(long)]
    store_root: Option<String>,
    #[arg(long, default_value = "127.0.0.1:9090")]
    metrics_listen: String,
    #[arg(long, default_value_t = 14_400_000)]
    tx_timeout_ms: i64,
    #[arg(long, default_value_t = 60_000)]
    tx_check_interval_ms: i64,
    #[arg(long, default_value_t = 60_000)]
    tx_check_backoff_ms: i64,
    #[arg(long, default_value_t = 15)]
    tx_check_max: u32,
    #[arg(long, default_value = "127.0.0.1:9091")]
    admin_listen: String,
    #[arg(long)]
    grpc_listen: Option<std::net::SocketAddr>,
    /// Address embedded in QueryRoute broker endpoints (defaults to grpc-listen).
    #[arg(long)]
    grpc_advertise: Option<String>,
    #[arg(long)]
    grpc_tls_cert: Option<String>,
    #[arg(long)]
    grpc_tls_key: Option<String>,
    #[arg(long)]
    grpc_tls_client_ca: Option<String>,
    #[arg(long, default_value_t = 0)]
    grpc_tls_reload_ms: u64,
    #[arg(long, default_value = "./data/audit.log")]
    audit_path: String,
    #[arg(long, default_value = "./data/inbox.log")]
    inbox_path: String,
    #[arg(long)]
    replica_listen: Option<String>,
    #[arg(long)]
    replica_of: Option<String>,
    #[arg(long)]
    promote_to: Option<String>,
    #[arg(long)]
    advertise_addr: Option<String>,
    #[arg(long, default_value_t = 1000)]
    flush_interval_ms: u64,
    #[arg(long, default_value_t = 60000)]
    metadata_compact_ms: u64,
    #[arg(long, default_value_t = 0)]
    retain_messages: usize,
    #[arg(long, default_value_t = 0)]
    retain_bytes: u64,
    #[arg(long, default_value_t = 0)]
    retain_max_age_ms: i64,
    #[arg(long, default_value_t = 60000)]
    retain_interval_ms: u64,
    /// Disable the RocketMQ IndexFile (key/time query) for throughput testing.
    #[arg(long, default_value_t = false)]
    no_index_file: bool,
    /// Disable the metadata index log (message id recovery) for throughput testing.
    #[arg(long, default_value_t = false)]
    no_index_log: bool,
    /// Write the metadata index log from a background thread.
    #[arg(long, default_value_t = true)]
    index_log_async: bool,
    #[arg(long)]
    fence_url: Option<String>,
    #[arg(long)]
    fence_token: Option<String>,
    #[arg(long)]
    admin_token: Option<String>,
    #[arg(long)]
    tls_cert: Option<String>,
    #[arg(long)]
    tls_key: Option<String>,
    #[arg(long)]
    tls_client_ca: Option<String>,
    #[arg(long, default_value_t = 0)]
    tls_reload_ms: u64,
    #[arg(long)]
    acl_access_keys: Option<String>,
    #[arg(long)]
    acl_secrets: Option<String>,
    #[arg(long)]
    acl_file: Option<String>,
    #[arg(long, default_value_t = 5000)]
    acl_reload_ms: u64,
    #[arg(long, default_value_t = 10000)]
    trace_capacity: usize,
    #[arg(long)]
    trace_path: Option<std::path::PathBuf>,
    #[arg(long, default_value_t = 67108864)]
    trace_max_bytes: u64,
    #[arg(long, default_value_t = 1)]
    trace_sample_rate: u32,
    #[arg(long, default_value_t = false, action = clap::ArgAction::Set)]
    trace_enabled: bool,
    #[arg(long)]
    trace_topic: bool,
    #[arg(long)]
    sync_replicate: bool,
    #[arg(long)]
    flush_disk_type: Option<String>,
    #[arg(long, default_value_t = 1000)]
    replica_timeout_ms: u64,
    #[arg(long, default_value_t = 1)]
    replica_quorum: usize,
    #[arg(long, default_value_t = 5000)]
    fence_interval_ms: u64,
    #[arg(long, default_value_t = 8)]
    commitlog_shards: usize,
    #[arg(long, default_value_t = 1073741824)]
    commitlog_segment_bytes: u64,
    /// CommitLog record framing: `mqrust` (`MQR1` header) or `rocketmq`
    /// (`TOTALSIZE`-first, records packed back-to-back).
    #[arg(long, default_value = "mqrust")]
    commitlog_format: String,
    /// Lazy startup: skip commitlog replay, seed queue lengths from the CQ
    /// files and read messages on demand (prototype; some admin features such
    /// as timestamp offset search are unavailable).
    #[arg(long, default_value_t = false)]
    lazy_startup: bool,
    /// Periodically write a checkpoint (snapshot + metadata) for fast restart.
    /// 0 disables it; ignored in lazy startup mode (no in-memory messages).
    #[arg(long, default_value_t = 0)]
    checkpoint_interval_secs: u64,
    #[arg(long, default_value_t = 300000)]
    cq_segment_entries: u64,
    #[arg(long, default_value_t = false)]
    group_commit: bool,
    #[arg(long)]
    tc_url: Option<String>,
    #[arg(long, default_value_t = false)]
    leader_lease: bool,
    #[arg(long)]
    broker_id: Option<String>,
    #[arg(long)]
    cluster: Option<String>,
    #[arg(long, default_value_t = 5000)]
    lease_ttl_ms: u64,
    #[arg(long)]
    advertise: Option<String>,
    #[arg(long)]
    namesrv_admin: Option<String>,
    #[arg(long)]
    controller_url: Option<String>,
    #[arg(long, default_value_t = 30000)]
    controller_heartbeat_ms: u64,
    #[arg(long)]
    raft_listen: Option<String>,
    #[arg(long, default_value_t = 1)]
    raft_id: u64,
    #[arg(long)]
    raft_peers: Option<String>,
    #[arg(long, default_value_t = 60)]
    raft_snapshot_interval_secs: u64,
    #[arg(long, default_value_t = false)]
    enable_dledger: bool,
    #[arg(long)]
    dledger_listen: Option<String>,
    #[arg(long)]
    dledger_group: Option<String>,
    #[arg(long)]
    dledger_self_id: Option<String>,
    #[arg(long)]
    dledger_peers: Option<String>,
    #[arg(long)]
    dledger_leader_id: Option<String>,
    #[arg(long)]
    dledger_leader_addr: Option<String>,
    #[arg(long, default_value_t = false)]
    dledger_auto_leader: bool,
    #[arg(long, default_value_t = 2000)]
    tc_reconcile_ms: u64,
    #[arg(long, default_value = "./data/tc-outbox.log")]
    tc_outbox_path: String,
    /// 4.9.8 `storeReplyMessageEnable`: keep a copy of 324/325 replies.
    #[arg(long, default_value_t = false)]
    store_reply_message: bool,
}

#[derive(Debug, Default)]
struct BrokerProperties {
    broker_role: Option<String>,
    slave_read_enable: Option<bool>,
    which_broker_when_consume_slowly: Option<i64>,
    fifo_groups: Option<String>,
    flush_disk_type: Option<String>,
    store_reply_message: Option<bool>,
    listen_port: Option<u16>,
    store_root: Option<String>,
    namesrv: Option<String>,
    queues: Option<i32>,
    broker_name: Option<String>,
    broker_ip: Option<String>,
    cluster: Option<String>,
    enable_dledger: Option<bool>,
    dledger_group: Option<String>,
    dledger_peers: Option<String>,
    dledger_self_id: Option<String>,
    dledger_listen_port: Option<u16>,
}

fn read_properties(path: &std::path::Path) -> Result<Vec<(String, String)>, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|err| format!("cannot read {}: {err}", path.display()))?;
    let mut entries = Vec::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        entries.push((key.trim().to_string(), value.trim().to_string()));
    }
    Ok(entries)
}

impl BrokerProperties {
    fn load(path: &std::path::Path) -> Result<Self, String> {
        let mut properties = Self::default();
        for (key, value) in read_properties(path)? {
            match key.as_str() {
                "brokerRole" => properties.broker_role = Some(value),
                "slaveReadEnable" => {
                    properties.slave_read_enable =
                        Some(value.eq_ignore_ascii_case("true") || value == "1");
                }
                "fifoGroups" | "fifoConsumerGroups" => properties.fifo_groups = Some(value),
                "whichBrokerWhenConsumeSlowly" => {
                    properties.which_broker_when_consume_slowly =
                        Some(value.parse().map_err(|_| {
                            format!("whichBrokerWhenConsumeSlowly is not a number: {value}")
                        })?);
                }
                "flushDiskType" => properties.flush_disk_type = Some(value),
                "storeReplyMessageEnable" => {
                    properties.store_reply_message =
                        Some(value.eq_ignore_ascii_case("true") || value == "1");
                }
                "listenPort" => {
                    properties.listen_port = Some(
                        value
                            .parse()
                            .map_err(|_| format!("listenPort is not a port: {value}"))?,
                    );
                }
                "storePathRootDir" => properties.store_root = Some(value),
                "brokerName" => properties.broker_name = Some(value),
                "brokerIP1" => properties.broker_ip = Some(value),
                "brokerClusterName" => properties.cluster = Some(value),
                "namesrvAddr" => properties.namesrv = Some(value),
                "enableDLegerCommitLog" | "enableDLedgerCommitLog" => {
                    properties.enable_dledger =
                        Some(value.eq_ignore_ascii_case("true") || value == "1");
                }
                "dLegerGroup" | "dledgerGroup" => properties.dledger_group = Some(value),
                "dLegerPeers" | "dledgerPeers" => properties.dledger_peers = Some(value),
                "dLegerSelfId" | "dledgerSelfId" => properties.dledger_self_id = Some(value),
                "dLegerListenPort" | "dledgerListenPort" => {
                    properties.dledger_listen_port = Some(
                        value
                            .parse()
                            .map_err(|_| format!("dLegerListenPort is not a port: {value}"))?,
                    );
                }
                "defaultTopicQueueNums" => {
                    properties.queues =
                        Some(value.parse().map_err(|_| {
                            format!("defaultTopicQueueNums is not a number: {value}")
                        })?);
                }
                _ => {}
            }
        }
        Ok(properties)
    }
}

/// CLI flags win over the properties file, which wins over built-in defaults.
fn apply_config_file(args: &mut Args) -> Result<(), String> {
    let Some(path) = args.config_file.clone() else {
        return Ok(());
    };
    let properties = BrokerProperties::load(&path)?;
    if args.broker_role.is_none() {
        args.broker_role = properties.broker_role;
    }
    if args.slave_read_enable.is_none() {
        args.slave_read_enable = properties.slave_read_enable;
    }
    if args.which_broker_when_consume_slowly.is_none() {
        args.which_broker_when_consume_slowly = properties.which_broker_when_consume_slowly;
    }
    if args.fifo_groups.is_none() {
        args.fifo_groups = properties.fifo_groups;
    }
    if args.flush_disk_type.is_none() {
        args.flush_disk_type = properties.flush_disk_type;
    }
    if !args.store_reply_message {
        args.store_reply_message = properties.store_reply_message.unwrap_or(false);
    }
    if args.listen.is_none() {
        if let Some(port) = properties.listen_port {
            args.listen = Some(format!("127.0.0.1:{port}"));
        }
    }
    if args.store_root.is_none() {
        args.store_root = properties.store_root;
    }
    if args.namesrv.is_none() {
        args.namesrv = properties.namesrv;
    }
    if args.queues.is_none() {
        args.queues = properties.queues;
    }
    if args.broker_id.is_none() {
        args.broker_id = properties.broker_name;
    }
    if args.cluster.is_none() {
        args.cluster = properties.cluster;
    }
    if args.advertise_addr.is_none() {
        if let Some(ip) = properties.broker_ip {
            // RocketMQ splits brokerIP1 and listenPort; the Remoting address
            // mq-rust advertises needs both, so reuse the effective listen port.
            let port = args
                .listen
                .as_deref()
                .and_then(|listen| listen.rsplit(':').next())
                .and_then(|port| port.parse::<u16>().ok())
                .unwrap_or(10921);
            args.advertise_addr = Some(format!("{ip}:{port}"));
        }
    }
    if !args.enable_dledger && properties.enable_dledger == Some(true) {
        args.enable_dledger = true;
    }
    if args.dledger_group.is_none() {
        args.dledger_group = properties.dledger_group;
    }
    if args.dledger_peers.is_none() {
        args.dledger_peers = properties.dledger_peers;
    }
    if args.dledger_self_id.is_none() {
        args.dledger_self_id = properties.dledger_self_id;
    }
    if args.dledger_listen.is_none() && args.enable_dledger {
        let listen_port = properties.dledger_listen_port.or_else(|| {
            args.listen
                .as_deref()
                .and_then(|listen| listen.rsplit(':').next())
                .and_then(|port| port.parse::<u16>().ok())
                .and_then(|port| port.checked_add(1))
        });
        if let Some(port) = listen_port {
            let host = args
                .advertise_addr
                .as_deref()
                .and_then(|addr| addr.rsplit_once(':').map(|(host, _)| host.to_string()))
                .unwrap_or_else(|| "127.0.0.1".to_string());
            args.dledger_listen = Some(format!("{host}:{port}"));
        }
    }
    Ok(())
}

/// Ask a peer for a DLedger VOTE at `term` (blocking).
fn dledger_request_vote(
    addr: &str,
    group: &str,
    local_id: &str,
    candidate: &str,
    term: u64,
    last_index: u64,
    last_term: u64,
) -> (bool, u64) {
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return (false, 0);
    };
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .ok();
    let mut request = RemotingCommand::request(mq_protocol::dledger_code::VOTE, 1);
    let body = serde_json::json!({
        "group": group,
        "localId": local_id,
        "remoteId": candidate,
        "candidateId": candidate,
        "term": term,
        "lastIndex": last_index,
        "lastTerm": last_term,
    });
    let Ok(bytes) = serde_json::to_vec(&body) else {
        return (false, 0);
    };
    request.body = bytes.into();
    let Ok(encoded) = request.encode() else {
        return (false, 0);
    };
    if stream.write_all(&encoded).is_err() {
        return (false, 0);
    }
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let Ok(read) = stream.read(&mut chunk) else {
            return (false, 0);
        };
        if read == 0 {
            return (false, 0);
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buffer) {
            let Ok(response) = RemotingCommand::decode(frame) else {
                return (false, 0);
            };
            let reply: serde_json::Value =
                serde_json::from_slice(&response.body).unwrap_or_default();
            let term = reply["term"].as_u64().unwrap_or(0);
            return (reply["code"] == 200 && reply["voteResult"] == "PASS", term);
        }
    }
}

/// Fetch DLedger entries from the leader endpoint (blocking).
fn dledger_get_entries(
    addr: &str,
    group: &str,
    local_id: &str,
    begin: u64,
    max: u32,
) -> Vec<(u64, u64, String)> {
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return Vec::new();
    };
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(2)))
        .ok();
    let mut request = RemotingCommand::request(mq_protocol::dledger_code::GET, 91);
    let body = serde_json::json!({
        "group": group,
        "localId": local_id,
        "beginIndex": begin,
        "maxSize": max,
    });
    request.body = match serde_json::to_vec(&body) {
        Ok(body) => body.into(),
        Err(_) => return Vec::new(),
    };
    if stream
        .write_all(&request.encode().unwrap_or_default())
        .is_err()
    {
        return Vec::new();
    }
    let mut buffer = bytes::BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let Ok(read) = stream.read(&mut chunk) else {
            return Vec::new();
        };
        if read == 0 {
            return Vec::new();
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buffer) {
            let Ok(response) = RemotingCommand::decode(frame) else {
                return Vec::new();
            };
            let reply: serde_json::Value =
                serde_json::from_slice(&response.body).unwrap_or_default();
            return reply["entries"]
                .as_array()
                .map(|entries| {
                    entries
                        .iter()
                        .filter_map(|entry| {
                            let index = entry["index"].as_u64()?;
                            let term = entry["term"].as_u64().unwrap_or(1);
                            let body = entry["body"].as_str()?.to_string();
                            Some((index, term, body))
                        })
                        .collect()
                })
                .unwrap_or_default();
        }
    }
}

fn main() -> Result<(), Box<dyn Error>> {
    // Under real concurrency (load generator, many connections) each request
    // holds a worker while it appends synchronously, so 4 workers cap the send
    // path; 8 measured about 5% higher than 4 at 48 connections while 16/32
    // added nothing. Overridable with MQ_TOKIO_WORKERS.
    let workers = std::env::var("MQ_TOKIO_WORKERS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get().min(8))
                .unwrap_or(4)
        })
        .max(1);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()?;
    runtime.block_on(async_main())
}

async fn async_main() -> Result<(), Box<dyn Error>> {
    mq_observability::init_tracing(false);
    let mut args = Args::parse();
    apply_config_file(&mut args)?;
    let listen_str = args
        .listen
        .clone()
        .unwrap_or_else(|| "127.0.0.1:10921".to_string());
    let namesrv = args
        .namesrv
        .clone()
        .unwrap_or_else(|| "127.0.0.1:9877".to_string());
    let queues = args.queues.unwrap_or(8);
    let store_root = args
        .store_root
        .clone()
        .unwrap_or_else(|| "./data/broker".to_string());
    let advertise_addr = args
        .advertise_addr
        .clone()
        .unwrap_or_else(|| "127.0.0.1:10921".to_string());
    let broker_name = args
        .broker_id
        .clone()
        .unwrap_or_else(|| "broker-a".to_string());
    let cluster = args
        .cluster
        .clone()
        .unwrap_or_else(|| "DefaultCluster".to_string());
    let listen: std::net::SocketAddr = listen_str.parse()?;
    let commitlog_format = match args.commitlog_format.to_ascii_lowercase().as_str() {
        "mqrust" => mq_store::RecordFormat::MqRust,
        "rocketmq" => mq_store::RecordFormat::RocketMq,
        other => {
            return Err(
                format!("--commitlog-format must be 'mqrust' or 'rocketmq', got '{other}'").into(),
            )
        }
    };
    let store = if args.lazy_startup {
        Arc::new(BrokerStore::open_lazy_with_options(
            &store_root,
            queues,
            args.commitlog_shards,
            args.group_commit,
            args.commitlog_segment_bytes,
            !args.no_index_file,
            !args.no_index_log,
            args.index_log_async,
            commitlog_format,
        )?)
    } else {
        Arc::new(BrokerStore::open_sharded_with_group_segment_opts_format(
            &store_root,
            queues,
            args.commitlog_shards,
            args.group_commit,
            args.commitlog_segment_bytes,
            !args.no_index_file,
            !args.no_index_log,
            args.index_log_async,
            commitlog_format,
        )?)
    };
    // RocketMQ's FlushDiskType is SYNC or ASYNC; reject anything else instead of
    // silently falling back to ASYNC.
    let flush_disk_type = args
        .flush_disk_type
        .clone()
        .unwrap_or_else(|| "async".to_string())
        .to_ascii_lowercase();
    if flush_disk_type != "sync" && flush_disk_type != "async" {
        return Err(format!(
            "flushDiskType/--flush-disk-type must be 'sync' or 'async', got '{}'",
            args.flush_disk_type.as_deref().unwrap_or("async")
        )
        .into());
    }
    let broker_role = args
        .broker_role
        .clone()
        .unwrap_or_else(|| "async-master".to_string())
        .to_ascii_lowercase();
    if !matches!(
        broker_role.as_str(),
        "async-master" | "sync-master" | "slave"
    ) {
        return Err(format!(
            "brokerRole/--broker-role must be async-master, sync-master or slave, got '{}'",
            args.broker_role.as_deref().unwrap_or("async-master")
        )
        .into());
    }
    store.set_sync_flush(flush_disk_type == "sync");
    let audit = Arc::new(AuditLog::open(&args.audit_path)?);
    let trace = Arc::new(if !args.trace_enabled {
        mq_broker::trace::TraceLog::disabled()
    } else {
        match &args.trace_path {
            Some(path) => mq_broker::trace::TraceLog::open_with_sample(
                args.trace_capacity,
                path,
                args.trace_max_bytes,
                args.trace_sample_rate,
            )?,
            None => mq_broker::trace::TraceLog::new(args.trace_capacity),
        }
    });
    if args.trace_topic {
        trace.attach_store(Arc::clone(&store));
    }
    let read_only = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let raft_leader = Arc::new(std::sync::atomic::AtomicBool::new(false));
    // True once a Raft group is running: only the leader may register with the
    // NameServer, otherwise every replica would appear as an independent broker
    // and consumers would pull the same replicated messages from each of them.
    let raft_enabled = Arc::new(std::sync::atomic::AtomicBool::new(
        args.raft_listen.is_some() && args.raft_peers.is_some(),
    ));
    if let Some(controller) = args.controller_url.clone() {
        let advertise = args
            .advertise
            .clone()
            .unwrap_or_else(|| advertise_addr.clone());
        let read_only = Arc::clone(&read_only);
        let raft_leader = Arc::clone(&raft_leader);
        let fallback_broker_id = args.raft_id.saturating_sub(1);
        let meta_path = std::path::PathBuf::from(&store_root).join(".broker.meta");
        let temp_meta = mq_broker::controller::BrokerIdentity::temp_path(&meta_path);
        let heartbeat_ms = args.controller_heartbeat_ms.max(500);
        let view_path = std::path::PathBuf::from(&store_root).join("controller-view.json");
        std::thread::spawn(move || {
            use std::io::{Read, Write};
            let addr = controller
                .trim_start_matches("http://")
                .trim_start_matches("https://")
                .trim_end_matches('/')
                .to_string();
            let mut identity = mq_broker::controller::BrokerIdentity::load(&meta_path)
                .or_else(|| mq_broker::controller::BrokerIdentity::load(&temp_meta))
                .unwrap_or_else(|| {
                    let id = fetch_next_broker_id(&controller).unwrap_or(fallback_broker_id);
                    let identity = mq_broker::controller::BrokerIdentity::new(id);
                    identity.save(&temp_meta);
                    identity
                });
            for attempt in 0..5 {
                if apply_broker_id(
                    &controller,
                    &advertise,
                    identity.broker_id,
                    &identity.register_code,
                ) {
                    if temp_meta.exists() {
                        let _ =
                            mq_broker::controller::BrokerIdentity::promote(&temp_meta, &meta_path);
                    }
                    break;
                }
                if attempt == 4 {
                    break;
                }
                let _ = std::fs::remove_file(&temp_meta);
                let next = fetch_next_broker_id(&controller)
                    .unwrap_or_else(|| identity.broker_id.saturating_add(1));
                identity = mq_broker::controller::BrokerIdentity::new(next);
                identity.save(&temp_meta);
            }
            loop {
                if let Ok(mut stream) = std::net::TcpStream::connect(&addr) {
                    let _ = stream.set_read_timeout(Some(std::time::Duration::from_millis(1500)));
                    let req = format!(
                        "POST /controller/heartbeat?addr={advertise}&leader={} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        raft_leader.load(std::sync::atomic::Ordering::Relaxed)
                    );
                    if stream.write_all(req.as_bytes()).is_ok() {
                        let mut buf = [0u8; 4096];
                        if let Ok(n) = stream.read(&mut buf) {
                            let text = String::from_utf8_lossy(&buf[..n]);
                            if text.contains("\"fenced\":") {
                                read_only.store(
                                    text.contains("\"fenced\":true"),
                                    std::sync::atomic::Ordering::Relaxed,
                                );
                            }
                            if let Some(body) = text.split_once("\r\n\r\n").map(|(_, b)| b) {
                                let tmp = view_path.with_extension("tmp");
                                if std::fs::write(&tmp, body).is_ok() {
                                    let _ = std::fs::rename(&tmp, &view_path);
                                }
                            }
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(heartbeat_ms));
            }
        });
    }
    let acl_secrets = Arc::new(
        args.acl_secrets
            .as_deref()
            .map(|s| {
                s.split(',')
                    .filter_map(|pair| pair.split_once(':'))
                    .map(|(key, secret)| (key.trim().to_string(), secret.trim().to_string()))
                    .collect::<std::collections::HashMap<_, _>>()
            })
            .unwrap_or_default(),
    );
    let acl_runtime_path = std::path::Path::new(&store_root).join("acl-runtime.json");
    let acl_policy = match &args.acl_file {
        Some(path) => Some(Arc::new(std::sync::RwLock::new(
            mq_broker::acl::AclPolicy::load_with_runtime(path, &acl_runtime_path)
                .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidInput, err))?,
        ))),
        None => None,
    };
    if let (Some(path), Some(policy)) = (&args.acl_file, &acl_policy) {
        let path = path.clone();
        let policy = Arc::clone(policy);
        let runtime_path = acl_runtime_path.clone();
        let interval = args.acl_reload_ms.max(500);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_millis(interval));
            if let Ok(next) = mq_broker::acl::AclPolicy::load_with_runtime(&path, &runtime_path) {
                *policy.write().unwrap() = next;
                tracing::info!("acl policy reloaded");
            }
        });
    }
    let acl_keys = Arc::new(
        args.acl_access_keys
            .as_deref()
            .map(|s| {
                s.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default(),
    );
    if let Some(admin) = args.fence_url.clone() {
        let read_only = Arc::clone(&read_only);
        let advertise = advertise_addr.clone();
        let interval = args.fence_interval_ms.max(500);
        let epoch_path = std::path::Path::new(&store_root).join("fence_epoch");
        let fence_token = args.fence_token.clone();
        std::thread::spawn(move || {
            let mut last_epoch = std::fs::read_to_string(&epoch_path)
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok())
                .unwrap_or(0);
            let mut was = false;
            loop {
                if let Some((route, epoch)) = namesrv_route(&admin, fence_token.as_deref()) {
                    let fenced = route != advertise || epoch < last_epoch;
                    if fenced != was {
                        tracing::warn!(%route, epoch, last_epoch, fenced, "broker fence state changed");
                        was = fenced;
                    }
                    if epoch > last_epoch {
                        last_epoch = epoch;
                        let _ = std::fs::write(&epoch_path, last_epoch.to_string());
                    }
                    read_only.store(fenced, std::sync::atomic::Ordering::Relaxed);
                }
                std::thread::sleep(std::time::Duration::from_millis(interval));
            }
        });
    }
    store.set_cq_segment_entries(args.cq_segment_entries);
    store.set_sync_replicate(args.sync_replicate, args.replica_timeout_ms);
    store.set_replica_quorum(args.replica_quorum);
    if args.replica_listen.is_some() {
        let (tx, rx) = std::sync::mpsc::channel();
        store.set_replica_writer(tx);
        std::thread::spawn(move || mq_broker::store::run_replica_writer(rx));
    }
    if let Some(addr) = args.replica_listen.clone() {
        let store = Arc::clone(&store);
        std::thread::spawn(move || {
            let listener = std::net::TcpListener::bind(&addr).expect("bind replica listener");
            tracing::info!(%addr, "replica listener started");
            for stream in listener.incoming().flatten() {
                store.add_replica(stream);
            }
        });
    }
    if let Some(addr) = args.replica_of.clone() {
        let store = Arc::clone(&store);
        let promote_to = args.promote_to.clone();
        let advertise = advertise_addr.clone();
        std::thread::spawn(move || loop {
            match std::net::TcpStream::connect(&addr) {
                Ok(mut stream) => {
                    tracing::info!(%addr, "connected to replica master");
                    // Announce the physical offset already persisted so the
                    // master resumes from there instead of replaying everything.
                    let resume = store.replica_position() as u64;
                    let _ = std::io::Write::write_all(&mut stream, &resume.to_be_bytes());
                    loop {
                        let mut len = [0u8; 4];
                        if std::io::Read::read_exact(&mut stream, &mut len).is_err() {
                            break;
                        }
                        let mut payload = vec![0u8; u32::from_be_bytes(len) as usize];
                        if std::io::Read::read_exact(&mut stream, &mut payload).is_err() {
                            break;
                        }
                        if let Ok((msg, _)) = mq_protocol::message::StoredMessage::decode(&payload)
                        {
                            if store.append(msg).is_ok() {
                                // Ack the offset, not a frame count: quorum is
                                // evaluated against the appended position.
                                let position = store.replica_position() as u64;
                                let _ =
                                    std::io::Write::write_all(&mut stream, &position.to_be_bytes());
                            }
                        }
                    }
                    if let Some(admin) = &promote_to {
                        promote(admin, &advertise);
                        // Fencing: once promoted, stop replicating from the
                        // old master to avoid divergent stores.
                        return;
                    }
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_secs(1)),
            }
        });
    }
    let tc_client = args
        .tc_url
        .as_deref()
        .map(|url| Arc::new(mq_broker::tc::TcClient::new(url)));
    let tc = tc_client.as_ref().map(|client| {
        Arc::new(mq_broker::tc_outbox::TcOutbox::start(
            Arc::clone(client),
            Some(std::path::Path::new(&args.tc_outbox_path)),
        ))
    });
    let flush_store = Arc::clone(&store);
    let flush_interval = args.flush_interval_ms.max(1);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(flush_interval)).await;
            if let Err(err) = flush_store.sync() {
                tracing::warn!(%err, "background flush failed");
            }
        }
    });
    if args.metadata_compact_ms > 0 {
        let compact_store = Arc::clone(&store);
        let compact_interval = args.metadata_compact_ms;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(compact_interval)).await;
                if let Err(err) = compact_store.compact_metadata() {
                    tracing::warn!(%err, "metadata compaction failed");
                }
            }
        });
    }
    if args.retain_messages > 0 || args.retain_bytes > 0 || args.retain_max_age_ms > 0 {
        let retain_store = Arc::clone(&store);
        let retain_max = args.retain_messages;
        let retain_max_bytes = args.retain_bytes;
        let retain_max_age = args.retain_max_age_ms;
        let retain_interval = args.retain_interval_ms.max(1000);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(retain_interval)).await;
                if let Err(err) = retain_store.retain(retain_max, retain_max_bytes, retain_max_age)
                {
                    tracing::warn!(%err, "message retention failed");
                }
            }
        });
    }
    let admin_addr: std::net::SocketAddr = args.admin_listen.parse()?;
    let raft_slot = Arc::new(std::sync::OnceLock::new());
    let inbox = Arc::new(mq_broker::inbox::Inbox::open(&args.inbox_path)?);
    if args.checkpoint_interval_secs > 0 {
        if args.lazy_startup {
            tracing::warn!(
                "--checkpoint-interval-secs ignored in lazy startup mode (no in-memory messages)"
            );
        } else {
            let checkpoint_store = Arc::clone(&store);
            let interval = std::time::Duration::from_secs(args.checkpoint_interval_secs);
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    if let Err(err) = checkpoint_store.checkpoint() {
                        tracing::warn!(%err, "periodic checkpoint failed");
                    }
                }
            });
        }
    }
    tokio::spawn(admin::serve(
        Arc::clone(&store),
        Arc::clone(&audit),
        Some(inbox),
        admin_addr,
        Arc::clone(&read_only),
        advertise_addr.clone(),
        args.fence_token.clone(),
        args.admin_token.clone(),
        Arc::clone(&trace),
        Arc::clone(&raft_slot),
        store_root.clone(),
    ));
    let metrics = Arc::new(Metrics::new());
    metrics.tx_pending.store(
        store.pending_half_count() as i64,
        std::sync::atomic::Ordering::Relaxed,
    );
    let producers = Arc::new(ProducerConnections::default());
    let consumers = Arc::new(ConsumerConnections::default());
    let metrics_addr: std::net::SocketAddr = args.metrics_listen.parse()?;
    tokio::spawn(serve(Arc::clone(&metrics), metrics_addr));
    // Shared with the topic-create/delete handlers so the namesrv sees the new
    // topic immediately instead of on the next 30s registration tick.
    // DLedger mode only registers the leader with namesrv.
    let dledger_leader = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let register_kick = Arc::new(tokio::sync::Notify::new());
    if args.register_interval_ms > 0 {
        // RocketMQ brokers re-register every 30s; the same request acts as the
        // NameServer heartbeat (there is no separate heartbeat to namesrv).
        // `--namesrv` accepts a comma-separated list so one broker can register
        // with every namesrv in the cluster.
        let namesrvs: Vec<String> = namesrv
            .split(',')
            .map(str::trim)
            .filter(|entry| !entry.is_empty())
            .map(str::to_string)
            .collect();
        let cluster = cluster.clone();
        let broker_name = broker_name.clone();
        let advertise = args
            .advertise
            .clone()
            .unwrap_or_else(|| advertise_addr.clone());
        let broker_number = args.broker_number;
        let interval = args.register_interval_ms;
        let topic_store = Arc::clone(&store);
        let register_kick = Arc::clone(&register_kick);
        let leader_only_mode =
            raft_enabled.load(std::sync::atomic::Ordering::Relaxed) || args.enable_dledger;
        let leadership = if args.enable_dledger {
            Arc::clone(&dledger_leader)
        } else {
            Arc::clone(&raft_leader)
        };
        tokio::spawn(async move {
            let mut was_leader = true;
            loop {
                let topics = topic_store.topic_names();
                let is_leader =
                    !leader_only_mode || leadership.load(std::sync::atomic::Ordering::Relaxed);
                if was_leader && !is_leader {
                    for namesrv in &namesrvs {
                        if let Err(err) =
                            unregister_broker(namesrv, &cluster, &broker_name, broker_number).await
                        {
                            tracing::warn!(%namesrv, %err, "namesrv unregister failed");
                        }
                    }
                }
                was_leader = is_leader;
                if !is_leader {
                    tokio::select! {
                        _ = tokio::time::sleep(std::time::Duration::from_millis(interval)) => {}
                        _ = register_kick.notified() => {}
                    }
                    continue;
                }
                for namesrv in &namesrvs {
                    match register_broker(
                        namesrv,
                        &cluster,
                        &broker_name,
                        broker_number,
                        &advertise,
                        &topics,
                        queues,
                    )
                    .await
                    {
                        Ok(0) => {
                            tracing::debug!(%namesrv, %advertise, "broker registered with namesrv")
                        }
                        Ok(code) => {
                            tracing::warn!(%namesrv, code, "namesrv rejected broker registration")
                        }
                        Err(err) => {
                            tracing::warn!(%namesrv, %err, "namesrv registration failed")
                        }
                    }
                }
                // Topic create/delete asks for an immediate re-registration so the
                // namesrv topic list matches the broker without waiting 30s.
                tokio::select! {
                    _ = tokio::time::sleep(std::time::Duration::from_millis(interval)) => {}
                    _ = register_kick.notified() => {}
                }
            }
        });
    }
    {
        let stats_store = Arc::clone(&store);
        let stats_metrics = Arc::clone(&metrics);
        let stats_acl = acl_policy.clone();
        tokio::spawn(async move {
            loop {
                let (topics, queues, messages, body_bytes) = stats_store.stats();
                use std::sync::atomic::Ordering::Relaxed;
                stats_metrics.store_topics.store(topics as u64, Relaxed);
                stats_metrics.store_queues.store(queues as u64, Relaxed);
                stats_metrics.store_messages.store(messages as u64, Relaxed);
                stats_metrics.store_body_bytes.store(body_bytes, Relaxed);
                stats_metrics
                    .retained_dropped_total
                    .store(stats_store.retained_dropped(), Relaxed);
                stats_metrics
                    .commitlog_bytes
                    .store(stats_store.commitlog_bytes(), Relaxed);
                stats_metrics
                    .kv_entries
                    .store(mq_broker::server::broker_kv_count(), Relaxed);
                let accounts = stats_acl
                    .as_ref()
                    .map(|policy| policy.read().unwrap().account_count() as u64)
                    .unwrap_or(0);
                stats_metrics.acl_accounts.store(accounts, Relaxed);
                tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            }
        });
    }

    let checker_store = Arc::clone(&store);
    let checker_producers = Arc::clone(&producers);
    let checker_metrics = Arc::clone(&metrics);
    let checker_audit = Arc::clone(&audit);
    let check_interval_ms = args.tx_check_interval_ms.max(500);
    let check_backoff_ms = args.tx_check_backoff_ms.max(500);
    let check_max = args.tx_check_max.max(1);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(check_interval_ms as u64)).await;
            for msg in checker_store.due_half(check_interval_ms, check_backoff_ms, check_max) {
                let group = mq_protocol::message::property_value(&msg.properties, "PGROUP")
                    .unwrap_or_default();
                if group.is_empty() {
                    continue;
                }
                let mut cmd = RemotingCommand::request(request_code::CHECK_TRANSACTION_STATE, 1);
                cmd.put_ext("transactionId", msg.msg_id.clone());
                cmd.put_ext("commitLogOffset", "0");
                cmd.put_ext("msgId", msg.msg_id.clone());
                cmd.put_ext("tranStateTableOffset", "0");
                cmd.put_ext("producerGroup", group.clone());
                cmd.put_ext("fromTransactionCheck", "true");
                cmd.put_ext("topic", msg.topic.clone());
                cmd.put_ext("queueId", msg.queue_id.to_string());
                cmd.body = bytes::Bytes::from(msg.encode());
                if checker_producers.send(&group, cmd) {
                    checker_store.mark_checked(&msg.msg_id);
                    checker_metrics
                        .tx_check_total
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    checker_audit.write(
                        "tx.check",
                        serde_json::json!({"tx_id": msg.msg_id, "group": group}),
                    );
                    tracing::info!(group, tx_id = %msg.msg_id, "check-back sent");
                }
            }
            let exhausted = checker_store.expire_exhausted(check_max);
            if !exhausted.is_empty() {
                checker_metrics
                    .tx_timeout_total
                    .fetch_add(exhausted.len() as u64, std::sync::atomic::Ordering::Relaxed);
                checker_metrics
                    .tx_pending
                    .fetch_sub(exhausted.len() as i64, std::sync::atomic::Ordering::Relaxed);
                for tx_id in &exhausted {
                    checker_audit.write(
                        "tx.exhausted",
                        serde_json::json!({"tx_id": tx_id, "action": "rollback"}),
                    );
                }
                tracing::warn!(?exhausted, "transactions exhausted check-back, rolled back");
            }
        }
    });

    let expiry_store = Arc::clone(&store);
    let expiry_metrics = Arc::clone(&metrics);
    let expiry_audit = Arc::clone(&audit);
    let tx_timeout_ms = args.tx_timeout_ms;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            let expired = expiry_store.expire_half(tx_timeout_ms);
            if !expired.is_empty() {
                expiry_metrics
                    .tx_timeout_total
                    .fetch_add(expired.len() as u64, std::sync::atomic::Ordering::Relaxed);
                expiry_metrics
                    .tx_pending
                    .fetch_sub(expired.len() as i64, std::sync::atomic::Ordering::Relaxed);
                for tx_id in &expired {
                    expiry_audit.write(
                        "tx.timeout",
                        serde_json::json!({"tx_id": tx_id, "action": "rollback"}),
                    );
                }
                tracing::info!(?expired, "expired half transactions rolled back");
            }
        }
    });

    let delay_store = Arc::clone(&store);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            let now_ms = mq_common::now_ms();
            let due = delay_store.due_delayed(now_ms);
            let delivered = due.len() as u64;
            for msg in due {
                if let Err(err) = delay_store.append(msg) {
                    tracing::warn!(%err, "delayed message append failed");
                }
            }
            mq_broker::server::record_timer_checkpoint(now_ms, delivered);
        }
    });

    let raft = match (&args.raft_listen, &args.raft_peers) {
        (Some(listen_addr), Some(peer_spec)) => {
            let peers = peer_spec
                .split(',')
                .filter_map(|item| {
                    let (id, addr) = item.trim().split_once('@')?;
                    Some((id.parse::<u64>().ok()?, addr.to_string()))
                })
                .collect::<Vec<_>>();
            let target = std::sync::Arc::clone(&store);
            let batch_target = std::sync::Arc::clone(&store);
            let store_port = listen.port();
            let marker = std::path::Path::new(&store_root).join(".raft-initialized");
            let initialize = !marker.exists() && args.raft_id == 1;
            let batch_applier: mq_raft::BatchApplier = std::sync::Arc::new(move |cmds| {
                let started = std::time::Instant::now();
                let count = cmds.len();
                let msgs: Vec<_> = cmds
                    .into_iter()
                    .map(|cmd| stored_from_command(cmd, store_port))
                    .collect();
                if let Err(err) = batch_target.append_batch(msgs) {
                    tracing::warn!(%err, "raft batch apply failed");
                }
                mq_broker::server::record_raft_apply(count, started.elapsed().as_micros() as u64);
            });
            let applier: mq_raft::Applier = std::sync::Arc::new(move |cmd| {
                let deliver_at = cmd.deliver_at_ms;
                let tx_id = cmd.tx_id.clone();
                let tx_kind = cmd.tx_kind.clone();
                let msg = stored_from_command(cmd, store_port);
                let msg_id = msg.msg_id.clone();
                let result = match (tx_kind.as_deref(), deliver_at) {
                    (Some("half"), _) => target.prepare_half(msg).map(|_| ()),
                    (Some("commit"), _) => tx_id
                        .as_deref()
                        .map(|id| target.commit_half(id, &msg_id).map(|_| ()))
                        .unwrap_or(Ok(())),
                    (Some("rollback"), _) => {
                        if let Some(id) = tx_id.as_deref() {
                            target.rollback_half(id, &msg_id);
                        }
                        Ok(())
                    }
                    (_, Some(at)) => {
                        target.schedule_delay(msg, at as i64);
                        Ok(())
                    }
                    _ => target.append(msg).map(|_| ()),
                };
                if let Err(err) = result {
                    tracing::warn!(%err, "raft apply failed");
                }
            });
            let raft_log = std::path::Path::new(&store_root).join("raft.log");
            let raft_snapshot = std::path::Path::new(&store_root).join("raft.snapshot");
            std::env::set_var(
                "MQ_RAFT_SNAPSHOT_INTERVAL_SECS",
                args.raft_snapshot_interval_secs.to_string(),
            );
            let raft = mq_raft::MessageRaft::start_with_appliers_snapshot(
                args.raft_id,
                listen_addr,
                peers,
                applier,
                batch_applier,
                initialize,
                raft_log,
                raft_snapshot,
            )
            .await?;
            if initialize {
                let _ = std::fs::write(&marker, b"1");
            }
            let raft = std::sync::Arc::new(raft);
            let _ = raft_slot.set(std::sync::Arc::clone(&raft));
            Some(raft)
        }
        _ => None,
    };
    // Coalesce concurrent plain sends into one RaftCommand::Batch so a single
    // log fsync covers the whole batch. Window and batch size are tunable via
    // MQ_RAFT_BATCH_WINDOW_US / MQ_RAFT_BATCH_MAX.
    let raft_batcher = if std::env::var("MQ_RAFT_COALESCE").as_deref() == Ok("1") {
        if let Some(raft) = &raft {
            let raft = std::sync::Arc::clone(raft);
            let window_us = std::env::var("MQ_RAFT_BATCH_WINDOW_US")
                .ok()
                .and_then(|value| value.parse::<u64>().ok())
                .filter(|value| *value > 0)
                .unwrap_or(300);
            let max_batch = std::env::var("MQ_RAFT_BATCH_MAX")
                .ok()
                .and_then(|value| value.parse::<usize>().ok())
                .filter(|value| *value > 1)
                .unwrap_or(64);
            let (tx, mut rx) = tokio::sync::mpsc::channel::<mq_broker::server::RaftPending>(8192);
            tokio::spawn(async move {
                let window = std::time::Duration::from_micros(window_us);
                while let Some(first) = rx.recv().await {
                    let mut batch = vec![first];
                    let deadline = tokio::time::Instant::now() + window;
                    while batch.len() < max_batch {
                        match tokio::time::timeout_at(deadline, rx.recv()).await {
                            Ok(Some(item)) => batch.push(item),
                            _ => break,
                        }
                    }
                    let commands: Vec<_> = batch
                        .iter()
                        .map(|pending| pending.command.clone())
                        .collect();
                    let result = raft
                        .write_batch(commands)
                        .await
                        .map_err(|err| err.to_string());
                    for pending in batch {
                        let _ = pending.reply.send(result.clone());
                    }
                }
            });
            Some(tx)
        } else {
            None
        }
    } else {
        None
    };
    if let Some(raft) = &raft {
        raft_enabled.store(true, std::sync::atomic::Ordering::Relaxed);
        let raft = std::sync::Arc::clone(raft);
        let flag = std::sync::Arc::clone(&raft_leader);
        let kick = std::sync::Arc::clone(&register_kick);
        std::thread::spawn(move || {
            let mut was_leader = false;
            loop {
                let leader = raft.leader();
                let now_leader = raft.is_leader();
                flag.store(now_leader, std::sync::atomic::Ordering::Relaxed);
                if now_leader != was_leader {
                    was_leader = now_leader;
                    // Re-register (or unregister) promptly on leader change so the
                    // NameServer route follows the Raft leader.
                    kick.notify_one();
                }
                mq_broker::server::record_raft_leader(leader);
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
        });
    }
    if let (Some(raft), Some(admin)) = (&raft, &args.namesrv_admin) {
        let advertise = args
            .advertise
            .clone()
            .unwrap_or_else(|| format!("127.0.0.1:{}", listen.port()));
        mq_broker::server::spawn_raft_route(std::sync::Arc::clone(raft), admin.clone(), advertise);
    }
    let shutdown_raft = raft.clone();
    let delivery_notify = Arc::new(tokio::sync::Notify::new());
    let fifo_groups: Arc<Vec<String>> = Arc::new(
        args.fifo_groups
            .as_deref()
            .map(|value| {
                value
                    .split(',')
                    .map(str::trim)
                    .filter(|group| !group.is_empty())
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
    );
    let auto_leader = if args.enable_dledger && args.dledger_auto_leader {
        Some(Arc::new(std::sync::Mutex::new(None)))
    } else {
        None
    };
    let config = BrokerConfig {
        listen,
        store: Arc::clone(&store),
        store_port: listen.port(),
        broker_name: broker_name.clone(),
        cluster: cluster.clone(),
        metrics,
        producers,
        audit,
        tc,
        tc_client,
        tc_reconcile_ms: args.tc_reconcile_ms,
        read_only,
        acl_keys,
        acl_secrets,
        acl_policy,
        acl_runtime_path: Some(acl_runtime_path.clone()),
        dledger_append: args.dledger_listen.clone().filter(|_| args.enable_dledger),
        dledger_leader_addr: args.dledger_leader_addr.clone(),
        dledger_leader_id: args.dledger_leader_id.clone(),
        dledger_auto_leader: auto_leader.clone(),
        dledger_group: args
            .dledger_group
            .clone()
            .unwrap_or_else(|| "mq-rust-dledger".to_string()),
        dledger_self_id: args
            .dledger_self_id
            .clone()
            .unwrap_or_else(|| broker_name.clone()),
        cold_data_flow_ctr: Arc::new(std::sync::RwLock::new(serde_json::json!({}))),
        commitlog_read_mode: Arc::new(std::sync::RwLock::new("memory".to_string())),
        trace,
        tls_cert: args.tls_cert.clone(),
        tls_key: args.tls_key.clone(),
        tls_client_ca: args.tls_client_ca.clone(),
        tls_reload_ms: args.tls_reload_ms,
        raft,
        raft_batcher,
        broker_is_slave: broker_role == "slave",
        slave_read_enable: args.slave_read_enable.unwrap_or(false),
        which_broker_when_consume_slowly: args.which_broker_when_consume_slowly.unwrap_or(1),
        rebalance_locks: mq_broker::server::new_rebalance_locks(),
        consumers,
        delivery_notify: Arc::clone(&delivery_notify),
        register_kick: Arc::clone(&register_kick),
        store_reply_message: args.store_reply_message,
    };
    // R752: restore broker KV entries persisted by PUT_KV_CONFIG.
    mq_broker::server::load_broker_kv(config.store.root());
    tracing::info!(namesrv = %namesrv, "broker configured (static route in R1)");
    if args.leader_lease {
        if let Some(tc_url) = &args.tc_url {
            let urls = tc_url
                .split(',')
                .map(str::trim)
                .filter(|url| !url.is_empty())
                .map(str::to_string)
                .collect::<Vec<_>>();
            let advertise = args
                .advertise
                .clone()
                .unwrap_or_else(|| format!("127.0.0.1:{}", listen.port()));
            let route_admin = args
                .namesrv_admin
                .as_ref()
                .map(|admin| (admin.clone(), advertise));
            mq_broker::server::spawn_leader_lease(
                urls,
                broker_name.clone(),
                std::sync::Arc::clone(&config.read_only),
                args.lease_ttl_ms.max(1000),
                route_admin,
            );
        }
    }
    if let Some(addr) = args.grpc_listen {
        let advertise = args
            .grpc_advertise
            .clone()
            .unwrap_or_else(|| addr.to_string());
        let store = std::sync::Arc::clone(&config.store);
        let metrics = std::sync::Arc::clone(&config.metrics);
        let tls = match (&args.grpc_tls_cert, &args.grpc_tls_key) {
            (Some(cert), Some(key)) => Some(mq_broker::grpc::GrpcTls {
                cert: cert.clone(),
                key: key.clone(),
                client_ca: args.grpc_tls_client_ca.clone(),
                reload_ms: args.grpc_tls_reload_ms,
            }),
            _ => None,
        };
        tokio::spawn(async move {
            let advertise = std::sync::Arc::new(advertise);
            let auth = match mq_broker::grpc_auth::GrpcAuth::from_env() {
                Ok(auth) => auth,
                Err(err) => {
                    tracing::error!(%err, "gRPC ACL file is invalid");
                    None
                }
            };
            if let Err(err) = mq_broker::grpc::serve(
                addr,
                store,
                metrics,
                tls,
                advertise,
                auth,
                delivery_notify,
                fifo_groups,
            )
            .await
            {
                // An explicitly configured listener that cannot bind must not
                // leave a half-working broker (tests and operators would talk
                // to a stranger on the port).
                tracing::error!(%addr, error = %err, "grpc admin server stopped");
                std::process::exit(1);
            }
        });
    }
    let auto_pull = auto_leader.clone();
    let dledger_service_handle: Arc<
        std::sync::Mutex<Option<Arc<std::sync::Mutex<mq_controller::ControllerService>>>>,
    > = Arc::new(std::sync::Mutex::new(None));
    if args.enable_dledger {
        if args.raft_listen.is_some() {
            eprintln!("--enable-dledger and --raft-listen are mutually exclusive");
            std::process::exit(2);
        }
        if args.dledger_listen.is_none() {
            eprintln!("--enable-dledger requires --dledger-listen");
            std::process::exit(2);
        }
        if let (Some(peers), Some(self_id)) = (&args.dledger_peers, &args.dledger_self_id) {
            let present = peers.split(';').any(|pair| {
                pair.starts_with(&format!("{self_id}@")) || pair.starts_with(&format!("{self_id}-"))
            });
            if !present {
                eprintln!("--dledger-self-id {self_id} is not present in --dledger-peers");
                std::process::exit(2);
            }
        }
        if let Some(listen) = args.dledger_listen.clone() {
            let addr: std::net::SocketAddr = listen.parse().map_err(|err| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("invalid --dledger-listen: {err}"),
                )
            })?;
            let group = args
                .dledger_group
                .clone()
                .unwrap_or_else(|| "mq-rust-dledger".to_string());
            let self_id = args
                .dledger_self_id
                .clone()
                .unwrap_or_else(|| broker_name.clone());
            let peers = args.dledger_peers.clone().unwrap_or_default();
            let leader_id = args.dledger_leader_id.clone();
            let dledger_leader = Arc::clone(&dledger_leader);
            let auto_leader = auto_leader.clone();
            let service_handle = Arc::clone(&dledger_service_handle);
            let apply_store = Arc::clone(&store);
            std::thread::spawn(move || {
                let listener = match std::net::TcpListener::bind(addr) {
                    Ok(listener) => listener,
                    Err(err) => {
                        eprintln!("cannot bind DLedger endpoint {addr}: {err}");
                        return;
                    }
                };
                let state_group: String = group
                    .chars()
                    .map(|ch| if ch.is_ascii_alphanumeric() { ch } else { '_' })
                    .collect();
                let state_path = apply_store
                    .root()
                    .join(format!("dledger-{state_group}.json"));
                let mut service = mq_controller::ControllerService::persistent(&state_path);
                let register =
                    serde_json::json!({"cluster": group, "broker": self_id.clone()}).to_string();
                service.handle("POST", "/register", &register);
                service.update_config(&serde_json::json!({
                    "peers": peers,
                    "selfId": self_id,
                    "push": "0"
                }));
                let service = Arc::new(std::sync::Mutex::new(service));
                *service_handle.lock().unwrap() = Some(Arc::clone(&service));
                if let Some(auto) = auto_leader {
                    let election_service = Arc::clone(&service);
                    let election_group = group.clone();
                    let election_self = self_id.clone();
                    let election_peers = peers.clone();
                    let election_leader = Arc::clone(&dledger_leader);
                    std::thread::spawn(move || {
                        let mut tick = 0u64;
                        let peer_list: Vec<(String, String)> = election_peers
                            .split(';')
                            .filter_map(|pair| {
                                pair.split_once('@')
                                    .or_else(|| pair.split_once('-'))
                                    .map(|(id, addr)| (id.to_string(), addr.to_string()))
                            })
                            .collect();
                        loop {
                            let mut alive: Vec<(String, String)> = Vec::new();
                            for (id, addr) in &peer_list {
                                let reachable = addr
                                    .parse::<std::net::SocketAddr>()
                                    .ok()
                                    .map(|target| {
                                        std::net::TcpStream::connect_timeout(
                                            &target,
                                            std::time::Duration::from_millis(1000),
                                        )
                                        .is_ok()
                                    })
                                    .unwrap_or(false);
                                if reachable {
                                    alive.push((id.clone(), addr.clone()));
                                }
                            }
                            alive.sort_by(|a, b| a.0.cmp(&b.0));
                            let quorum = peer_list.len() / 2 + 1;
                            if alive.len() < quorum {
                                let mut guard = election_service.lock().unwrap();
                                let current = guard
                                    .state()
                                    .leader()
                                    .map(|leader| leader.broker_name.clone());
                                if let Some(current) = current {
                                    guard.set_role(&election_group, &current, false);
                                }
                                guard.update_config(&serde_json::json!({
                                    "peers": election_peers,
                                    "selfId": election_self,
                                    "push": "0",
                                    "leaseMs": "1500"
                                }));
                                guard.renew_leader_lease(0);
                                election_leader.store(false, std::sync::atomic::Ordering::Relaxed);
                                *auto.lock().unwrap() = None;
                            } else if let Some((lowest, address)) = alive.first() {
                                eprintln!(
                                    "DLedger candidate self={} alive={:?} quorum={}",
                                    election_self, alive, quorum
                                );
                                if lowest == &election_self {
                                    let mut term = {
                                        let guard = election_service.lock().unwrap();
                                        guard.state().epoch().max(guard.dledger_term()) + 1
                                    };
                                    let (last_index, last_term) = {
                                        let guard = election_service.lock().unwrap();
                                        let raft = guard.raft();
                                        let index = raft.last_index();
                                        let term =
                                            raft.entry(index).map(|entry| entry.term).unwrap_or(0);
                                        (index, term)
                                    };
                                    let mut elected = false;
                                    for _ in 0..5 {
                                        let mut grants = 1usize;
                                        let mut max_term = term;
                                        for (_peer_id, peer_addr) in alive.iter().skip(1) {
                                            let (pass, seen_term) = dledger_request_vote(
                                                peer_addr,
                                                &election_group,
                                                &election_self,
                                                &election_self,
                                                term,
                                                last_index,
                                                last_term,
                                            );
                                            if pass {
                                                grants += 1;
                                            }
                                            if seen_term > max_term {
                                                max_term = seen_term;
                                            }
                                        }
                                        if grants >= quorum {
                                            elected = true;
                                            break;
                                        }
                                        if max_term >= term {
                                            term = max_term + 1;
                                        } else {
                                            break;
                                        }
                                    }
                                    if !elected {
                                        std::thread::sleep(std::time::Duration::from_millis(300));
                                        continue;
                                    }
                                }
                                let mut guard = election_service.lock().unwrap();
                                let current = guard
                                    .state()
                                    .leader()
                                    .map(|leader| leader.broker_name.clone());
                                if current.as_deref() != Some(lowest.as_str()) {
                                    let register = serde_json::json!({
                                        "cluster": election_group,
                                        "broker": lowest
                                    })
                                    .to_string();
                                    guard.handle("POST", "/register", &register);
                                    let next_epoch = guard.state().epoch() + 1;
                                    let elect = serde_json::json!({
                                        "cluster": election_group,
                                        "broker": lowest,
                                        "epoch": next_epoch
                                    })
                                    .to_string();
                                    guard.handle("POST", "/elect", &elect);
                                    guard.dledger_set_term(next_epoch);
                                }
                                let is_self = lowest == &election_self;
                                guard.update_config(&serde_json::json!({
                                    "peers": election_peers,
                                    "selfId": election_self,
                                    "push": if is_self { "1" } else { "0" },
                                    "leaseMs": "1500"
                                }));
                                let now_ms = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .map(|duration| duration.as_millis() as u64)
                                    .unwrap_or(0);
                                guard.renew_leader_lease(if is_self { now_ms + 1500 } else { 0 });
                                election_leader
                                    .store(is_self, std::sync::atomic::Ordering::Relaxed);
                                *auto.lock().unwrap() = if is_self {
                                    None
                                } else {
                                    Some((lowest.clone(), address.clone()))
                                };
                            }
                            tick = tick.wrapping_add(1);
                            let jitter = (election_self
                                .bytes()
                                .map(u64::from)
                                .sum::<u64>()
                                .wrapping_add(tick))
                                % 200;
                            std::thread::sleep(std::time::Duration::from_millis(300 + jitter));
                        }
                    });
                } else {
                    let is_leader = leader_id.as_deref().is_none_or(|leader| leader == self_id);
                    let elect_id = leader_id
                        .filter(|leader| leader != &self_id)
                        .unwrap_or_else(|| self_id.clone());
                    let mut guard = service.lock().unwrap();
                    if elect_id != self_id {
                        let register = serde_json::json!({
                            "cluster": group,
                            "broker": elect_id
                        })
                        .to_string();
                        guard.handle("POST", "/register", &register);
                    }
                    let elect = serde_json::json!({
                        "cluster": group,
                        "broker": elect_id,
                        "epoch": 1
                    })
                    .to_string();
                    guard.handle("POST", "/elect", &elect);
                    guard.update_config(&serde_json::json!({
                        "peers": peers,
                        "selfId": self_id,
                        "push": if is_leader { "1" } else { "0" }
                    }));
                    if guard
                        .state()
                        .leader()
                        .map(|leader| leader.broker_name.as_str())
                        == Some(self_id.as_str())
                    {
                        dledger_leader.store(true, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                eprintln!("DLedger endpoint listening on {addr}");
                let applier: Arc<dyn Fn(Vec<u8>) + Send + Sync> = Arc::new(move |payload| {
                    use base64::Engine;
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(&payload)
                        .unwrap_or(payload);
                    if let Ok((message, _)) = mq_protocol::message::StoredMessage::decode(&bytes) {
                        if let Err(err) = apply_store.append(message) {
                            eprintln!("DLedger apply append failed: {err}");
                        }
                    }
                });
                if let Err(err) =
                    mq_controller::remoting::serve_remoting_with_applier(listener, service, applier)
                {
                    eprintln!("DLedger endpoint stopped: {err}");
                }
            });
        } else {
            eprintln!("--enable-dledger requires --dledger-listen");
        }
        if let Some(auto) = auto_pull {
            let pull_store = Arc::clone(&store);
            let pull_service = Arc::clone(&dledger_service_handle);
            let group = args
                .dledger_group
                .clone()
                .unwrap_or_else(|| "mq-rust-dledger".to_string());
            std::thread::spawn(move || loop {
                let current = auto.lock().unwrap().clone();
                if let Some((leader_id, address)) = current {
                    let next = match pull_service.lock().unwrap().clone() {
                        Some(service) => service.lock().unwrap().raft().last_index() + 1,
                        None => 1,
                    };
                    let entries = dledger_get_entries(&address, &group, &leader_id, next, 32);
                    for (index, term, body) in entries {
                        if index < next {
                            continue;
                        }
                        if let Some(service) = pull_service.lock().unwrap().clone() {
                            let mut guard = service.lock().unwrap();
                            if index > guard.raft().last_index() {
                                let prev = index.saturating_sub(1);
                                let prev_term = guard
                                    .raft()
                                    .entry(prev)
                                    .map(|entry| entry.term)
                                    .unwrap_or(0);
                                let _ = guard.raft_mut().append_entries(
                                    term,
                                    &leader_id,
                                    prev,
                                    prev_term,
                                    vec![mq_controller::raft::LogEntry {
                                        index,
                                        term,
                                        command: body.clone(),
                                    }],
                                    index,
                                );
                                guard.persist_now();
                            }
                        }
                        use base64::Engine;
                        let bytes = base64::engine::general_purpose::STANDARD
                            .decode(&body)
                            .unwrap_or_default();
                        if let Ok((message, _)) =
                            mq_protocol::message::StoredMessage::decode(&bytes)
                        {
                            let _ = pull_store.append(message);
                        }
                    }
                }
                std::thread::sleep(std::time::Duration::from_millis(300));
            });
        }
        if let (Some(leader_addr), Some(leader_id)) = (
            args.dledger_leader_addr.clone(),
            args.dledger_leader_id.clone(),
        ) {
            let self_id = args
                .dledger_self_id
                .clone()
                .unwrap_or_else(|| broker_name.clone());
            if leader_id != self_id {
                let group = args
                    .dledger_group
                    .clone()
                    .unwrap_or_else(|| "mq-rust-dledger".to_string());
                let pull_store = Arc::clone(&store);
                std::thread::spawn(move || {
                    let mut next = 1u64;
                    loop {
                        let entries =
                            dledger_get_entries(&leader_addr, &group, &leader_id, next, 32);
                        for (index, _term, body) in entries {
                            if index < next {
                                continue;
                            }
                            use base64::Engine;
                            let bytes = base64::engine::general_purpose::STANDARD
                                .decode(&body)
                                .unwrap_or_default();
                            if let Ok((message, _)) =
                                mq_protocol::message::StoredMessage::decode(&bytes)
                            {
                                let _ = pull_store.append(message);
                            }
                            next = index + 1;
                        }
                        std::thread::sleep(std::time::Duration::from_millis(200));
                    }
                });
            }
        }
    }
    tokio::select! {
        result = run(config) => result?,
        _ = shutdown_signal() => {
            tracing::info!("shutdown signal received");
            if let Some(raft) = shutdown_raft {
                match raft.snapshot_now().await {
                    Ok(()) => tracing::info!("snapshot persisted on shutdown"),
                    Err(err) => tracing::warn!(error = %err, "snapshot on shutdown failed"),
                }
            }
        }
    }
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(_) => {
                    let _ = tokio::signal::ctrl_c().await;
                    return;
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn stored_from_command(
    cmd: mq_raft::MessageCommand,
    store_port: u16,
) -> mq_protocol::message::StoredMessage {
    mq_protocol::message::StoredMessage {
        msg_id: cmd.msg_id,
        topic: cmd.topic,
        queue_id: cmd.queue_id,
        queue_offset: 0,
        physical_offset: 0,
        sys_flag: 0,
        flag: 0,
        born_timestamp: mq_common::now_ms(),
        born_host: [127, 0, 0, 1],
        born_port: 0,
        store_timestamp: mq_common::now_ms(),
        store_host: [127, 0, 0, 1],
        store_port,
        reconsume_times: 0,
        prepared_transaction_offset: 0,
        body: cmd.body.into(),
        properties: cmd.properties,
    }
}

fn namesrv_route(admin: &str, token: Option<&str>) -> Option<(String, u64)> {
    use std::io::{Read, Write};
    let mut stream = std::net::TcpStream::connect(admin).ok()?;
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    let req = format!("GET / HTTP/1.1\r\nHost: {admin}\r\n{auth}Connection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).ok()?;
    let mut buf = [0u8; 512];
    let n = stream.read(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf[..n]);
    let start = text.find("\"broker_addr\":\"")? + "\"broker_addr\":\"".len();
    let rest = &text[start..];
    let end = rest.find('"')?;
    let route = rest[..end].to_string();
    let epoch = text
        .split("\"epoch\":")
        .nth(1)
        .and_then(|s| {
            s.chars()
                .take_while(|c| c.is_ascii_digit())
                .collect::<String>()
                .parse::<u64>()
                .ok()
        })
        .unwrap_or(0);
    Some((route, epoch))
}

fn apply_broker_id(controller: &str, advertise: &str, broker_id: u64, code: &str) -> bool {
    use std::io::{Read, Write};
    let addr = controller
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/');
    let Ok(mut stream) = std::net::TcpStream::connect(addr) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(std::time::Duration::from_millis(1500)));
    let req = format!(
        "POST /controller/applyBrokerId?brokerId={broker_id}&addr={advertise}&registerCode={code} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 1024];
    let Ok(n) = stream.read(&mut buf) else {
        return false;
    };
    String::from_utf8_lossy(&buf[..n]).starts_with("HTTP/1.1 200")
}

fn fetch_next_broker_id(controller: &str) -> Option<u64> {
    use std::io::{Read, Write};
    let addr = controller
        .trim_start_matches("http://")
        .trim_start_matches("https://")
        .trim_end_matches('/');
    let mut stream = std::net::TcpStream::connect(addr).ok()?;
    stream
        .set_read_timeout(Some(std::time::Duration::from_millis(1500)))
        .ok()?;
    let req = format!(
        "POST /controller/getNextBrokerId HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).ok()?;
    let mut buf = [0u8; 1024];
    let n = stream.read(&mut buf).ok()?;
    let text = String::from_utf8_lossy(&buf[..n]);
    let start = text.find("\"brokerId\":")? + "\"brokerId\":".len();
    let digits: String = text[start..]
        .chars()
        .skip_while(|c| c.is_whitespace())
        .take_while(|c| c.is_ascii_digit())
        .collect();
    digits.parse().ok()
}

fn promote(admin: &str, advertise: &str) {
    use std::io::{Read, Write};
    let Ok(mut stream) = std::net::TcpStream::connect(admin) else {
        return;
    };
    let req = format!("GET / HTTP/1.1\r\nHost: {admin}\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        return;
    }
    let mut buf = [0u8; 512];
    let Ok(n) = stream.read(&mut buf) else {
        return;
    };
    let current = String::from_utf8_lossy(&buf[..n]);
    if current.contains(advertise) {
        tracing::warn!(advertise, "namesrv already points to this replica");
        return;
    }

    let Ok(mut stream) = std::net::TcpStream::connect(admin) else {
        return;
    };
    let req = format!(
        "POST /broker/{advertise} HTTP/1.1\r\nHost: {admin}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    if stream.write_all(req.as_bytes()).is_ok() {
        let mut buf = [0u8; 256];
        let _ = stream.read(&mut buf);
        tracing::warn!(advertise, "replica promoted in namesrv");
    }
}

/// Remove this broker from the NameServer route table (`UNREGISTER_BROKER`).
async fn unregister_broker(
    namesrv: &str,
    cluster: &str,
    broker_name: &str,
    broker_id: u64,
) -> Result<(), String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(namesrv)
        .await
        .map_err(|err| format!("connect {namesrv}: {err}"))?;
    let mut cmd =
        mq_protocol::RemotingCommand::request(mq_protocol::request_code::UNREGISTER_BROKER, 2);
    cmd.put_ext("clusterName", cluster);
    cmd.put_ext("brokerName", broker_name);
    cmd.put_ext("brokerId", broker_id.to_string());
    let bytes = cmd.encode().map_err(|err| err.to_string())?;
    stream
        .write_all(&bytes)
        .await
        .map_err(|err| format!("write unregister: {err}"))?;
    let mut buf = bytes::BytesMut::new();
    let mut chunk = [0u8; 1024];
    loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|err| format!("read unregister response: {err}"))?;
        if read == 0 {
            return Err("namesrv closed the connection".into());
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Ok(Some(frame)) = mq_protocol::decode_frame(&mut buf) {
            let response =
                mq_protocol::RemotingCommand::decode(frame).map_err(|err| err.to_string())?;
            if response.code != 0 {
                return Err(format!("namesrv responded {}", response.code));
            }
            return Ok(());
        }
    }
}

/// Send one `REGISTER_BROKER` to the NameServer and return its response code.
///
/// RocketMQ brokers call `registerBrokerAll` every 30s; that request doubles as
/// the namesrv heartbeat, so a broker that stops registering is eventually
/// pruned from the route table. The body carries the broker's topic list in the
/// `topicConfigTable` shape so the namesrv can answer topic-scoped routes.
async fn register_broker(
    namesrv: &str,
    cluster: &str,
    broker_name: &str,
    broker_id: u64,
    addr: &str,
    topics: &[String],
    queues: i32,
) -> Result<i32, String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(namesrv)
        .await
        .map_err(|err| format!("connect {namesrv}: {err}"))?;
    let mut cmd =
        mq_protocol::RemotingCommand::request(mq_protocol::request_code::REGISTER_BROKER, 1);
    cmd.put_ext("clusterName", cluster);
    cmd.put_ext("brokerName", broker_name);
    cmd.put_ext("brokerId", broker_id.to_string());
    cmd.put_ext("brokerAddr", addr);
    cmd.put_ext("defaultTopicQueueNums", queues.to_string());
    if !topics.is_empty() {
        let table: serde_json::Map<String, serde_json::Value> = topics
            .iter()
            .map(|topic| {
                (
                    topic.clone(),
                    serde_json::json!({
                        "topicName": topic,
                        "readQueueNums": queues,
                        "writeQueueNums": queues,
                        "perm": 6,
                    }),
                )
            })
            .collect();
        let body = serde_json::json!({
            "topicConfigTable": table,
            "filterServerList": [],
        });
        cmd.body = bytes::Bytes::from(body.to_string());
    }
    let bytes = cmd.encode().map_err(|err| err.to_string())?;
    stream
        .write_all(&bytes)
        .await
        .map_err(|err| format!("write registration: {err}"))?;
    let mut buf = bytes::BytesMut::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = stream
            .read(&mut chunk)
            .await
            .map_err(|err| format!("read registration response: {err}"))?;
        if read == 0 {
            return Err("namesrv closed the connection".into());
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Some(frame) = mq_protocol::decode_frame(&mut buf).map_err(|err| err.to_string())? {
            let resp =
                mq_protocol::RemotingCommand::decode(frame).map_err(|err| err.to_string())?;
            return Ok(resp.code);
        }
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;

    fn write_config(dir: &std::path::Path, name: &str, text: &str) -> std::path::PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, text).unwrap();
        path
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "mq-config-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn fifo_groups_load_from_config_file() {
        let dir = temp_dir("fifo-groups");
        let path = write_config(&dir, "broker.properties", "fifoGroups=group-a,group-b\n");
        let mut args = Args::parse_from(["mq-broker", "--config-file", path.to_str().unwrap()]);
        apply_config_file(&mut args).unwrap();
        assert_eq!(args.fifo_groups.as_deref(), Some("group-a,group-b"));
        // CLI wins over the file.
        let mut args = Args::parse_from([
            "mq-broker",
            "--config-file",
            path.to_str().unwrap(),
            "--fifo-groups",
            "cli-group",
        ]);
        apply_config_file(&mut args).unwrap();
        assert_eq!(args.fifo_groups.as_deref(), Some("cli-group"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn properties_enable_dledger_commitlog() {
        let dir = temp_dir("dledger-props");
        let path = write_config(
            &dir,
            "broker.properties",
            "listenPort=10911\nbrokerIP1=10.0.0.9\n\
             enableDLegerCommitLog=true\ndLegerGroup=dg\n\
             dLegerPeers=n1@10.0.0.9:10912\ndLegerSelfId=n1\n",
        );
        let mut args = Args::parse_from(["mq-broker", "--config-file", path.to_str().unwrap()]);
        apply_config_file(&mut args).unwrap();
        assert!(args.enable_dledger);
        assert_eq!(args.dledger_group.as_deref(), Some("dg"));
        assert_eq!(args.dledger_peers.as_deref(), Some("n1@10.0.0.9:10912"));
        assert_eq!(args.dledger_self_id.as_deref(), Some("n1"));
        assert_eq!(args.dledger_listen.as_deref(), Some("10.0.0.9:10912"));
    }

    #[test]
    fn properties_parser_skips_comments_and_unknown_keys() {
        let dir = temp_dir("parse");
        let path = write_config(
            &dir,
            "broker.properties",
            "# comment\n! also a comment\n\nbrokerRole=slave\nslaveReadEnable=true\nwhichBrokerWhenConsumeSlowly=2\nunknownKey=whatever\n",
        );
        let properties = BrokerProperties::load(&path).unwrap();
        assert_eq!(properties.broker_role.as_deref(), Some("slave"));
        assert_eq!(properties.slave_read_enable, Some(true));
        assert_eq!(properties.which_broker_when_consume_slowly, Some(2));
        assert_eq!(properties.flush_disk_type, None);
        let entries = read_properties(&path).unwrap();
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[3].0, "unknownKey");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn cli_flags_override_the_config_file() {
        let dir = temp_dir("override");
        let path = write_config(
            &dir,
            "broker.properties",
            "brokerRole=slave\nslaveReadEnable=false\nflushDiskType=sync\n",
        );
        let mut args = Args::parse_from([
            "mq-broker",
            "--config-file",
            path.to_str().unwrap(),
            "--broker-role",
            "async-master",
            "--slave-read-enable",
        ]);
        apply_config_file(&mut args).unwrap();
        assert_eq!(args.broker_role.as_deref(), Some("async-master"));
        assert_eq!(args.slave_read_enable, Some(true));
        // flushDiskType has no CLI override here, so the file value applies.
        assert_eq!(args.flush_disk_type.as_deref(), Some("sync"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn properties_file_supplies_listen_store_namesrv_and_queues() {
        let dir = temp_dir("endpoint");
        let path = write_config(
            &dir,
            "broker.properties",
            "listenPort=12345\nstorePathRootDir=/tmp/mq-store-r620\nnamesrvAddr=1.2.3.4:9876\ndefaultTopicQueueNums=2\n",
        );
        let mut args = Args::parse_from(["mq-broker", "--config-file", path.to_str().unwrap()]);
        apply_config_file(&mut args).unwrap();
        assert_eq!(args.listen.as_deref(), Some("127.0.0.1:12345"));
        assert_eq!(args.store_root.as_deref(), Some("/tmp/mq-store-r620"));
        assert_eq!(args.namesrv.as_deref(), Some("1.2.3.4:9876"));
        assert_eq!(args.queues, Some(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn properties_file_supplies_broker_identity() {
        let dir = temp_dir("identity");
        let path = write_config(
            &dir,
            "broker.properties",
            "listenPort=12345\nbrokerName=cfg-broker\nbrokerClusterName=cfg-cluster\nbrokerIP1=10.0.0.9\n",
        );
        let mut args = Args::parse_from(["mq-broker", "--config-file", path.to_str().unwrap()]);
        apply_config_file(&mut args).unwrap();
        assert_eq!(args.broker_id.as_deref(), Some("cfg-broker"));
        assert_eq!(args.cluster.as_deref(), Some("cfg-cluster"));
        assert_eq!(args.advertise_addr.as_deref(), Some("10.0.0.9:12345"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
