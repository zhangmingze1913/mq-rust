//! End-to-end route test for the NameServer: two brokers register over the
//! Remoting protocol, the route table answers both, survives a restart through
//! `--route-file`, and shrinks after UNREGISTER_BROKER.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct NameServer {
    child: Child,
    dir: PathBuf,
}

impl Drop for NameServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn start(dir: &std::path::Path, port: u16, route_file: &std::path::Path) -> NameServer {
    let admin = free_port();
    let log = std::fs::File::create(dir.join(format!("namesrv-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_mq-namesrv"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--route-file")
        .arg(route_file)
        .arg("--broker-ttl-ms")
        .arg("120000")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err))
        .spawn()
        .expect("spawn mq-namesrv");
    NameServer {
        child,
        dir: dir.to_path_buf(),
    }
}

fn wait_ready(port: u16) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return stream;
        }
        assert!(
            Instant::now() < deadline,
            "namesrv on port {port} did not accept connections"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "namesrv closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(frame) = decode_frame(&mut buf).unwrap() {
            return RemotingCommand::decode(frame).unwrap();
        }
    }
}

fn register(stream: &mut TcpStream, broker: &str, addr: &str, topic: &str) {
    let mut cmd = RemotingCommand::request(request_code::REGISTER_BROKER, 1);
    cmd.put_ext("clusterName", "DefaultCluster");
    cmd.put_ext("brokerName", broker);
    cmd.put_ext("brokerId", "0");
    cmd.put_ext("brokerAddr", addr);
    cmd.body = bytes::Bytes::from(
        serde_json::json!({ "topicConfigTable": { topic: { "topicName": topic } } }).to_string(),
    );
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "register {broker}: {:?}", resp.remark);
}

fn unregister(stream: &mut TcpStream, broker: &str) {
    let mut cmd = RemotingCommand::request(request_code::UNREGISTER_BROKER, 2);
    cmd.put_ext("clusterName", "DefaultCluster");
    cmd.put_ext("brokerName", broker);
    cmd.put_ext("brokerId", "0");
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "unregister {broker}: {:?}", resp.remark);
}

fn route_brokers(stream: &mut TcpStream, topic: &str) -> Vec<String> {
    let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, 3);
    cmd.put_ext("topic", topic);
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "route lookup: {:?}", resp.remark);
    let value: serde_json::Value = serde_json::from_slice(&resp.body).expect("route json");
    value["brokerDatas"]
        .as_array()
        .expect("brokerDatas array")
        .iter()
        .map(|entry| {
            entry["brokerName"]
                .as_str()
                .expect("brokerName")
                .to_string()
        })
        .collect()
}

#[test]
fn registered_brokers_survive_restart_and_unregister() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-route-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let route_file = dir.join("route.json");

    let port = free_port();
    let mut namesrv = start(&dir, port, &route_file);
    {
        let mut stream = wait_ready(port);
        register(&mut stream, "broker-a", "127.0.0.1:10911", "orders");
        register(&mut stream, "broker-b", "127.0.0.1:10921", "payments");
        // Topic-scoped routing: each topic resolves to its owner only.
        assert_eq!(route_brokers(&mut stream, "orders"), vec!["broker-a"]);
        assert_eq!(route_brokers(&mut stream, "payments"), vec!["broker-b"]);
        // An unknown topic (auto-create) sees every broker.
        let all = route_brokers(&mut stream, "brand-new-topic");
        assert_eq!(all.len(), 2, "expected two brokers, got {all:?}");
    }

    // SIGKILL, then restart on the same route file: the registry is reloaded.
    namesrv.child.kill().unwrap();
    let _ = namesrv.child.wait();
    let port2 = free_port();
    let mut restarted = start(&dir, port2, &route_file);
    {
        let mut stream = wait_ready(port2);
        // Both the registration and its topic list survive the restart.
        assert_eq!(route_brokers(&mut stream, "orders"), vec!["broker-a"]);
        assert_eq!(route_brokers(&mut stream, "payments"), vec!["broker-b"]);

        unregister(&mut stream, "broker-b");
        assert_eq!(route_brokers(&mut stream, "orders"), vec!["broker-a"]);
        let remaining = route_brokers(&mut stream, "brand-new-topic");
        assert_eq!(remaining, vec!["broker-a"]);
    }
    restarted.child.kill().unwrap();
    let _ = restarted.child.wait();
    let _ = std::fs::remove_dir_all(&namesrv.dir);
}

#[test]
fn namesrv_config_get_and_update_round_trip() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-nsconfig-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let route_file = dir.join("route.json");
    let port = free_port();
    let mut namesrv = start(&dir, port, &route_file);
    let mut stream = wait_ready(port);

    let mut update = RemotingCommand::request(request_code::UPDATE_NAMESRV_CONFIG, 10);
    update.body = bytes::Bytes::from(
        serde_json::json!({ "config": { "traceOn": "true", "timerPrecisionMs": 1000 } })
            .to_string(),
    );
    let response = call(&mut stream, update);
    assert_eq!(response.code, 0, "update: {:?}", response.remark);

    let response = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_NAMESRV_CONFIG, 11),
    );
    assert_eq!(response.code, 0, "get: {:?}", response.remark);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("config json");
    assert_eq!(body["config"]["traceOn"], "true");
    assert_eq!(body["config"]["timerPrecisionMs"], "1000");
    assert!(body["config"]["listenAddr"].is_string());

    let _ = namesrv.child.kill();
    let _ = namesrv.child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn namesrv_config_overrides_survive_restart() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-nsconfig-persist-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let route_file = dir.join("route.json");

    let port = free_port();
    {
        let mut namesrv = start(&dir, port, &route_file);
        let mut stream = wait_ready(port);
        let mut update = RemotingCommand::request(request_code::UPDATE_NAMESRV_CONFIG, 10);
        update.body = bytes::Bytes::from(
            serde_json::json!({ "config": { "persistedFlag": "kept" } }).to_string(),
        );
        assert_eq!(call(&mut stream, update).code, 0);
        let _ = namesrv.child.kill();
        let _ = namesrv.child.wait();
    }

    let port = free_port();
    let mut namesrv = start(&dir, port, &route_file);
    let mut stream = wait_ready(port);
    let response = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_NAMESRV_CONFIG, 11),
    );
    assert_eq!(response.code, 0);
    let body: serde_json::Value = serde_json::from_slice(&response.body).expect("config json");
    assert_eq!(
        body["config"]["persistedFlag"], "kept",
        "override should be restored from disk"
    );
    let _ = namesrv.child.kill();
    let _ = namesrv.child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
