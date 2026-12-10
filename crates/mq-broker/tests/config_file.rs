//! R620: broker.properties subset. brokerRole/slaveReadEnable
//! (whichBrokerWhenConsumeSlowly is unit-tested in main.rs) drive the same
//! behavior as the CLI flags, and explicit CLI flags win over the file.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        // Keep the directory: start() may retry on a fresh port and the store
        // root must survive; scenario() removes it at the end.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn start(
    dir: &std::path::Path,
    config: &str,
    extra_args: &[&str],
    port: u16,
    pass_listen: bool,
) -> (Broker, u16) {
    let config_path = dir.join("broker.properties");
    std::fs::write(&config_path, config).unwrap();
    for _ in 0..5 {
        let metrics = free_port();
        let admin = free_port();
        std::fs::create_dir_all(dir).expect("recreate store dir");
        let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
        let err = log.try_clone().unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mq-broker"));
        if pass_listen {
            command
                .arg("--listen")
                .arg(format!("127.0.0.1:{port}"))
                .arg("--advertise-addr")
                .arg(format!("127.0.0.1:{port}"));
        }
        command
            .arg("--store-root")
            .arg(dir)
            .arg("--queues")
            .arg("1")
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{metrics}"))
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{admin}"))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .arg("--config-file")
            .arg(&config_path)
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err));
        for arg in extra_args {
            command.arg(arg);
        }
        let log_path = dir.join(format!("broker-{port}.log"));
        let mut broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            // A concurrent test may have taken the same ephemeral port; the
            // child then exits with AddrInUse. Only accept the listener after
            // *our* broker logged its startup line, otherwise the connect can
            // land on somebody else's broker.
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            let started = std::fs::read_to_string(&log_path)
                .map(|log| log.contains("mq-broker listening"))
                .unwrap_or(false);
            if started && TcpStream::connect(("127.0.0.1", port)).is_ok() {
                return (broker, port);
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = broker.child.kill();
        let _ = broker.child.wait();
        let _ = std::fs::write(&config_path, config);
    }
    panic!("could not start a broker");
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        if let Some(frame) = decode_frame(&mut buf).unwrap() {
            return RemotingCommand::decode(frame).unwrap();
        }
    }
}

fn send(stream: &mut TcpStream) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    cmd.put_ext("producerGroup", "cfg-producer");
    cmd.put_ext("topic", "cfg-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from_static(b"cfg-payload");
    call(stream, cmd)
}

fn pull(stream: &mut TcpStream) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 2);
    cmd.put_ext("consumerGroup", "cfg-group");
    cmd.put_ext("topic", "cfg-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", "0");
    cmd.put_ext("maxMsgNums", "8");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    cmd.put_ext("subscription", "*");
    cmd.put_ext("subVersion", "0");
    cmd.put_ext("expressionType", "TAG");
    call(stream, cmd)
}

fn create_topic(stream: &mut TcpStream, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(17, 4);
    cmd.put_ext("topic", topic);
    cmd.put_ext("perm", "6");
    call(stream, cmd)
}

fn scenario(
    config: &str,
    extra_args: &[&str],
    expect_send: i32,
    expect_pull: i32,
    pass_listen: bool,
) {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cfg-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let config = if pass_listen {
        config.to_string()
    } else {
        format!("listenPort={port}\n{config}")
    };
    let (broker, port) = start(&dir, &config, extra_args, port, pass_listen);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let sent = send(&mut stream);
    assert_eq!(sent.code, expect_send, "send: {:?}", sent.remark);
    // Pull on a missing topic now answers TOPIC_NOT_EXIST (matching 4.9.8), so
    // create it before exercising the slave read semantics.
    let created = create_topic(&mut stream, "cfg-topic");
    assert_eq!(created.code, 0, "create topic: {:?}", created.remark);
    let pulled = pull(&mut stream);
    assert_eq!(pulled.code, expect_pull, "pull: {:?}", pulled.remark);

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn config_file_slave_role_rejects_writes_and_pulls() {
    scenario("brokerRole=slave\n", &[], 11, 20, true);
}

#[test]
fn config_file_slave_read_enable_allows_reads() {
    scenario(
        "brokerRole=slave\nslaveReadEnable=true\n",
        &[],
        11,
        19,
        true,
    );
}

#[test]
fn cli_role_overrides_config_file() {
    scenario(
        "brokerRole=slave\n",
        &["--broker-role", "async-master"],
        0,
        0,
        true,
    );
}

#[test]
fn config_file_listen_port_is_used_without_cli_flag() {
    scenario("defaultTopicQueueNums=2\n", &[], 0, 0, false);
}

#[test]
fn config_file_provides_broker_identity() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-cfg-identity-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let config = format!(
        "listenPort={port}\nbrokerName=cfg-broker\nbrokerClusterName=cfg-cluster\nbrokerIP1=127.0.0.1\n"
    );
    let (broker, port) = start(&dir, &config, &[], port, false);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let response = call(
        &mut stream,
        RemotingCommand::request(request_code::GET_BROKER_CONFIG, 7),
    );
    assert_eq!(response.code, 0, "GET_BROKER_CONFIG: {:?}", response.remark);
    let body = String::from_utf8_lossy(&response.body);
    assert!(body.contains("brokerName=cfg-broker"), "body: {body}");
    assert!(body.contains("clusterName=cfg-cluster"), "body: {body}");
    assert!(body.contains("brokerIP1=127.0.0.1"), "body: {body}");
    assert!(body.contains(&format!("listenPort={port}")), "body: {body}");

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
