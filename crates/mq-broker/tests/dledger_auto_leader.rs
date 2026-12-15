//! Automatic leader election by peer priority with a majority quorum.

use bytes::BytesMut;
use mq_protocol::{decode_frame, dledger_code, response_code, RemotingCommand};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn spawn(dir: &std::path::Path, port: u16, extra: &[&str]) -> Broker {
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    Broker {
        child: Command::new(env!("CARGO_BIN_EXE_mq-broker"))
            .arg("--listen")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--advertise-addr")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--store-root")
            .arg(dir)
            .arg("--queues")
            .arg("1")
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .args(extra)
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
    }
}

fn as_refs(args: &[String]) -> Vec<&str> {
    args.iter().map(String::as_str).collect()
}

fn send(port: u16, topic: &str) -> bool {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let producer =
        mq_client::Producer::new("auto-leader", vec![]).with_broker(format!("127.0.0.1:{port}"));
    runtime
        .block_on(producer.send(mq_common::Message::new(topic, "auto")))
        .is_ok()
}

#[test]
fn auto_leader_fails_over_to_next_peer() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-auto-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    for name in ["a", "b", "c"] {
        std::fs::create_dir_all(dir.join(name)).unwrap();
    }
    let port_a = free_port();
    let port_b = free_port();
    let port_c = free_port();
    let listen_a = format!("127.0.0.1:{}", free_port());
    let listen_b = format!("127.0.0.1:{}", free_port());
    let listen_c = format!("127.0.0.1:{}", free_port());
    let peers = format!("a@{listen_a};b@{listen_b};c@{listen_c}");
    let extra = |listen: &str, id: &str| {
        vec![
            "--enable-dledger".to_string(),
            "--dledger-auto-leader".to_string(),
            "--dledger-self-id".to_string(),
            id.to_string(),
            "--dledger-listen".to_string(),
            listen.to_string(),
            "--dledger-peers".to_string(),
            peers.clone(),
        ]
    };
    let args_a = extra(&listen_a, "a");
    let args_b = extra(&listen_b, "b");
    let args_c = extra(&listen_c, "c");
    let a = spawn(&dir.join("a"), port_a, &as_refs(&args_a));
    let _b = spawn(&dir.join("b"), port_b, &as_refs(&args_b));
    let _c = spawn(&dir.join("c"), port_c, &as_refs(&args_c));

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut sent = false;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port_c)).is_ok() && send(port_c, "auto-before") {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(sent, "follower was not able to send to the elected leader");

    drop(a);
    // Give the remaining peers time to observe the dead port and elect b.
    std::thread::sleep(Duration::from_secs(2));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut failed_over = false;
    while Instant::now() < deadline {
        if send(port_c, "auto-after") {
            failed_over = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(300));
    }
    assert!(failed_over, "follower did not take over after leader exit");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn auto_leader_requires_a_quorum() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-quorum-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    for name in ["a", "b"] {
        std::fs::create_dir_all(dir.join(name)).unwrap();
    }
    let port_a = free_port();
    let port_b = free_port();
    let listen_a = format!("127.0.0.1:{}", free_port());
    let listen_b = format!("127.0.0.1:{}", free_port());
    let peers = format!("a@{listen_a};b@{listen_b}");
    let spawn_peer = |name: &str, port: u16, listen: &str| {
        spawn(
            &dir.join(name),
            port,
            &[
                "--enable-dledger",
                "--dledger-auto-leader",
                "--dledger-self-id",
                name,
                "--dledger-listen",
                listen,
                "--dledger-peers",
                &peers,
            ],
        )
    };
    let a = spawn_peer("a", port_a, &listen_a);
    let _b = spawn_peer("b", port_b, &listen_b);

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut sent = false;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port_b)).is_ok() && send(port_b, "quorum-before") {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(sent, "follower could not send with both peers alive");

    drop(a);
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        !send(port_b, "quorum-after"),
        "a 2-node cluster must not elect a leader without a majority"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn spawn_with_admin(dir: &std::path::Path, port: u16, admin: u16, extra: &[&str]) -> Broker {
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    Broker {
        child: Command::new(env!("CARGO_BIN_EXE_mq-broker"))
            .arg("--listen")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--advertise-addr")
            .arg(format!("127.0.0.1:{port}"))
            .arg("--store-root")
            .arg(dir)
            .arg("--queues")
            .arg("1")
            .arg("--admin-listen")
            .arg(format!("127.0.0.1:{admin}"))
            .arg("--metrics-listen")
            .arg(format!("127.0.0.1:{}", free_port()))
            .arg("--audit-path")
            .arg(dir.join("audit.log"))
            .arg("--inbox-path")
            .arg(dir.join("inbox.log"))
            .args(extra)
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn mq-broker"),
    }
}

#[test]
fn late_auto_follower_catches_up_from_leader() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-catchup-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    for name in ["a", "b", "c"] {
        std::fs::create_dir_all(dir.join(name)).unwrap();
    }
    let port_a = free_port();
    let port_b = free_port();
    let port_c = free_port();
    let listen_a = format!("127.0.0.1:{}", free_port());
    let listen_b = format!("127.0.0.1:{}", free_port());
    let listen_c = format!("127.0.0.1:{}", free_port());
    let peers = format!("a@{listen_a};b@{listen_b};c@{listen_c}");
    let args_for = |id: &str, listen: &str| {
        vec![
            "--enable-dledger".to_string(),
            "--dledger-auto-leader".to_string(),
            "--dledger-self-id".to_string(),
            id.to_string(),
            "--dledger-listen".to_string(),
            listen.to_string(),
            "--dledger-peers".to_string(),
            peers.clone(),
        ]
    };
    let args_a = args_for("a", &listen_a);
    let args_b = args_for("b", &listen_b);
    let args_c = args_for("c", &listen_c);
    let _a = spawn(&dir.join("a"), port_a, &as_refs(&args_a));
    let _b = spawn(&dir.join("b"), port_b, &as_refs(&args_b));
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut sent = false;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port_b)).is_ok() && send(port_b, "catchup-topic") {
            sent = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(sent, "send before the late follower started failed");

    let admin_c = free_port();
    let c_broker = spawn_with_admin(&dir.join("c"), port_c, admin_c, &as_refs(&args_c));
    use std::io::{Read, Write};
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut caught_up = false;
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", admin_c)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request = "GET /stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            if stream.write_all(request.as_bytes()).is_ok() {
                let mut response = String::new();
                if stream.read_to_string(&mut response).is_ok()
                    && response.contains("catchup-topic")
                {
                    caught_up = true;
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(
        caught_up,
        "late follower did not catch up from the leader log"
    );
    let dl_port: u16 = listen_c
        .rsplit(':')
        .next()
        .and_then(|port| port.parse().ok())
        .unwrap();
    let entries_before = dledger_entries(dl_port);
    assert!(
        entries_before >= 1,
        "late follower Raft log was not updated by catch-up"
    );

    // The local Raft log is the catch-up cursor: restart keeps the entry count.
    drop(c_broker);
    std::thread::sleep(Duration::from_secs(1));
    let _restarted = spawn_with_admin(&dir.join("c"), port_c, admin_c, &as_refs(&args_c));
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut restored = 0;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", dl_port)).is_ok() {
            restored = dledger_entries(dl_port);
            if restored >= entries_before {
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert_eq!(
        restored, entries_before,
        "restart should not duplicate or lose catch-up entries"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

fn dledger_entries(port: u16) -> usize {
    use std::io::{Read, Write};
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let mut get = RemotingCommand::request(dledger_code::GET, 9);
    get.body = br#"{"group":"mq-rust-dledger","localId":"c","beginIndex":1,"maxSize":32}"#
        .to_vec()
        .into();
    stream.write_all(&get.encode().unwrap()).unwrap();
    let mut buffer = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let read = stream.read(&mut chunk).unwrap();
        assert!(read > 0);
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(frame) = decode_frame(&mut buffer).unwrap() {
            let reply = RemotingCommand::decode(frame).unwrap();
            assert_eq!(reply.code, response_code::SUCCESS);
            let body: serde_json::Value = serde_json::from_slice(&reply.body).unwrap();
            return body["entries"].as_array().map(Vec::len).unwrap_or(0);
        }
    }
}
