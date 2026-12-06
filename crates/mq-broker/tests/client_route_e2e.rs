//! End-to-end through NameServer route discovery: an in-process NameServer, a
//! real `mq-broker` process registering into it, and `mq-client` configured
//! with nothing but the NameServer address.

use std::collections::HashSet;
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use mq_client::{Consumer, Producer};
use mq_common::Message;
use mq_namesrv::server::NameServerConfig;
use mq_namesrv::RouteTable;
use mq_protocol::request_code;
use mq_protocol::response_code;
use mq_protocol::route::TopicRouteData;
use mq_protocol::RemotingCommand;

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn spawn_broker(dir: &std::path::Path, port: u16, namesrv: &str) -> Child {
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--namesrv")
        .arg(namesrv)
        .arg("--register-interval-ms")
        .arg("300")
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{}", free_port()))
        .arg("--queues")
        .arg("4")
        .arg("--trace-enabled")
        .arg("false")
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn mq-broker");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return child;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("broker did not start listening on {port}");
}

fn wait_for_broker_route(runtime: &tokio::runtime::Runtime, namesrv: &str, topic: &str) -> bool {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, 7);
        cmd.put_ext("topic", topic);
        if let Ok(resp) = runtime.block_on(mq_client::invoke(namesrv, cmd)) {
            if resp.code == response_code::SUCCESS {
                if let Ok(route) = serde_json::from_slice::<TopicRouteData>(&resp.body) {
                    let live = route
                        .broker_datas
                        .iter()
                        .any(|broker| broker.broker_addrs.values().any(|addr| !addr.is_empty()));
                    if live {
                        return true;
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    false
}

fn namesrv_config(listen: std::net::SocketAddr, dir: &std::path::Path) -> NameServerConfig {
    NameServerConfig {
        listen,
        cluster: "DefaultCluster".to_string(),
        broker_name: "broker-a".to_string(),
        broker_addr: Arc::new(RwLock::new(String::new())),
        queues: 4,
        topics: Arc::new(RwLock::new(HashSet::new())),
        routes: Arc::new(RouteTable::default()),
        admin_listen: None,
        broker_epoch: Arc::new(RwLock::new(0)),
        fence_notify: Arc::new(Vec::new()),
        fence_token: None,
        admin_token: None,
        route_file: None,
        broker_ttl_ms: 120_000,
        controller_file: dir.join("controller.json"),
        controller_ttl_ms: 30_000,
        tls_cert: None,
        tls_key: None,
        tls_client_ca: None,
        overrides: Arc::new(RwLock::new(std::collections::BTreeMap::new())),
    }
}

#[test]
fn client_resolves_route_and_round_trips_through_namesrv() {
    let dir = temp_dir("client-route-e2e");
    std::fs::create_dir_all(&dir).unwrap();
    let namesrv_port = free_port();
    let namesrv_addr = format!("127.0.0.1:{namesrv_port}");

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let config = namesrv_config(format!("127.0.0.1:{namesrv_port}").parse().unwrap(), &dir);
    let namesrv_task = runtime.spawn(mq_namesrv::server::run(config));

    let broker_port = free_port();
    let mut broker = spawn_broker(&dir.join("broker"), broker_port, &namesrv_addr);

    let topic = "route-e2e-topic";
    assert!(
        wait_for_broker_route(&runtime, &namesrv_addr, topic),
        "broker never registered into the namesrv"
    );

    // Producer/consumer are configured with the NameServer only: the broker
    // address must come from GET_ROUTEINFO_BY_TOPIC.
    let producer = Producer::new("route-producer", vec![namesrv_addr.clone()]);
    let mut sent = Vec::new();
    for seq in 0..3 {
        let body = format!("routed-{seq}");
        let result = runtime
            .block_on(producer.send(Message::new(topic, body.clone())))
            .unwrap_or_else(|err| panic!("send through route failed: {err}"));
        assert!(!result.msg_id.is_empty());
        sent.push(body);
    }

    let consumer = Consumer::new("route-consumer", vec![namesrv_addr]);
    let deadline = Instant::now() + Duration::from_secs(10);
    let messages = loop {
        let result = runtime
            .block_on(consumer.pull(topic, 0, 0, 32))
            .expect("pull through route");
        if result.messages.len() >= sent.len() {
            break result.messages;
        }
        assert!(
            Instant::now() < deadline,
            "expected {} messages, got {}",
            sent.len(),
            result.messages.len()
        );
        std::thread::sleep(Duration::from_millis(100));
    };
    let bodies: Vec<String> = messages
        .iter()
        .map(|message| String::from_utf8_lossy(&message.body).to_string())
        .collect();
    assert_eq!(bodies, sent);

    let _ = broker.kill();
    let _ = broker.wait();
    namesrv_task.abort();
    let _ = std::fs::remove_dir_all(&dir);
}
