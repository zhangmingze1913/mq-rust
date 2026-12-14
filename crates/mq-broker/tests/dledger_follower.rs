//! DLedger follower forwards SEND to the configured leader endpoint.

use std::io::{Read, Write};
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

fn spawn(dir: &std::path::Path, port: u16, admin: u16, metrics: u16, extra: &[&str]) -> Broker {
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
            .arg(format!("127.0.0.1:{metrics}"))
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
fn follower_send_forwards_to_leader_endpoint() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-dledger-follower-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let leader_port = free_port();
    let follower_port = free_port();
    let leader_listen = format!("127.0.0.1:{}", free_port());
    let follower_listen = format!("127.0.0.1:{}", free_port());
    let leader_admin = free_port();
    let follower_admin = free_port();
    let peers = format!("leader@{leader_listen};follower@{follower_listen}");
    std::fs::create_dir_all(dir.join("leader")).unwrap();
    std::fs::create_dir_all(dir.join("follower")).unwrap();
    let _leader = spawn(
        &dir.join("leader"),
        leader_port,
        leader_admin,
        free_port(),
        &[
            "--enable-dledger",
            "--dledger-self-id",
            "leader",
            "--dledger-listen",
            &leader_listen,
            "--dledger-peers",
            &format!("leader@{leader_listen}"),
        ],
    );
    let _follower = spawn(
        &dir.join("follower"),
        follower_port,
        follower_admin,
        free_port(),
        &[
            "--enable-dledger",
            "--dledger-self-id",
            "follower",
            "--dledger-listen",
            &follower_listen,
            "--dledger-peers",
            &peers,
            "--dledger-leader-id",
            "leader",
            "--dledger-leader-addr",
            &leader_listen,
        ],
    );

    let deadline = Instant::now() + Duration::from_secs(15);
    let mut sent = false;
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", follower_port)).is_ok() {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            let producer = mq_client::Producer::new("dl-follower", vec![])
                .with_broker(format!("127.0.0.1:{follower_port}"));
            if runtime
                .block_on(producer.send(mq_common::Message::new("dl-topic", "forwarded")))
                .is_ok()
            {
                sent = true;
                break;
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(sent, "follower did not forward through leader endpoint");

    // The leader endpoint applied the forwarded entry to its own store.
    let mut stream = TcpStream::connect(("127.0.0.1", leader_admin)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let request = "GET /stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    stream.write_all(request.as_bytes()).unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(
        response.contains("dl-topic"),
        "leader store missing topic: {response}"
    );

    // A message sent directly to the leader is pulled by the follower.
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let producer = mq_client::Producer::new("dl-leader", vec![])
        .with_broker(format!("127.0.0.1:{leader_port}"));
    runtime
        .block_on(producer.send(mq_common::Message::new("dl-direct", "leader-only")))
        .expect("send to leader");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut replicated = false;
    while Instant::now() < deadline {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", follower_admin)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let request = "GET /stats HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
            if stream.write_all(request.as_bytes()).is_ok() {
                let mut response = String::new();
                if stream.read_to_string(&mut response).is_ok() && response.contains("dl-direct") {
                    replicated = true;
                    break;
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(replicated, "follower did not pull the leader message");
    let _ = std::fs::remove_dir_all(&dir);
}
