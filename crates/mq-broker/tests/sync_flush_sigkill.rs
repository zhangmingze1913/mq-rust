//! M1 acceptance: a SYNC-flush broker must not lose acknowledged messages when
//! the process is killed with SIGKILL (no graceful shutdown, no fsync-on-exit).
//!
//! The test starts the real `mq-broker` binary with `--flush-disk-type sync`,
//! sends N messages over the Remoting protocol, kills the process, restarts it
//! on the same store root, and asserts the recovered max offset is N.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

const MESSAGES: usize = 50;

struct Broker {
    child: Child,
    dir: std::path::PathBuf,
}

impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

fn spawn_broker(dir: &std::path::Path, port: u16, flush: &str) -> Broker {
    let metrics = free_port();
    let admin = free_port();
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    let child = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--queues")
        .arg("1")
        .arg("--flush-disk-type")
        .arg(flush)
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .arg("--metadata-compact-ms")
        .arg("0")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err))
        .spawn()
        .expect("spawn mq-broker");
    Broker {
        child,
        dir: dir.to_path_buf(),
    }
}

fn wait_ready_opt(port: u16, timeout: Duration) -> Option<TcpStream> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return Some(stream);
        }
        if Instant::now() >= deadline {
            return None;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

fn wait_ready(port: u16) -> TcpStream {
    wait_ready_opt(port, Duration::from_secs(30))
        .unwrap_or_else(|| panic!("broker on port {port} did not accept connections"))
}

/// Start a broker, retrying on another ephemeral port when the OS hands the
/// first choice to a parallel test between `free_port()` and the bind.
fn start_broker(dir: &std::path::Path, flush: &str) -> (Broker, u16) {
    for _ in 0..3 {
        let port = free_port();
        let broker = spawn_broker(dir, port, flush);
        if wait_ready_opt(port, Duration::from_secs(10)).is_some() {
            return (broker, port);
        }
    }
    panic!("could not start a broker on an ephemeral port");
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

fn send_message(stream: &mut TcpStream, seq: usize) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, seq as i32);
    cmd.put_ext("producerGroup", "sigkill-producer");
    cmd.put_ext("topic", "sigkill");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from(format!("payload-{seq}"));
    call(stream, cmd)
}

fn max_offset(stream: &mut TcpStream) -> i64 {
    let mut cmd = RemotingCommand::request(request_code::GET_MAX_OFFSET, 7_777);
    cmd.put_ext("topic", "sigkill");
    cmd.put_ext("queueId", "0");
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "GET_MAX_OFFSET failed: {:?}", resp.remark);
    resp.ext("offset")
        .expect("offset ext field")
        .parse()
        .expect("offset is numeric")
}

#[test]
fn sync_flush_ack_survives_sigkill() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-sigkill-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let (mut broker, port) = start_broker(&dir, "sync");
    {
        let mut stream = wait_ready(port);
        for seq in 0..MESSAGES {
            let resp = send_message(&mut stream, seq);
            assert_eq!(resp.code, 0, "SYNC send {seq} failed: {:?}", resp.remark);
        }
        assert_eq!(max_offset(&mut stream), MESSAGES as i64);
    }

    // Simulate a crash: SIGKILL, no Drop, no graceful flush.
    broker.child.kill().expect("kill broker");
    let status = broker.child.wait().unwrap();
    assert!(
        !status.success(),
        "broker should have been killed, got {status:?}"
    );

    // Restart on the same store root and verify the acknowledged messages.
    let (mut restarted, port2) = start_broker(&dir, "sync");
    {
        let mut stream = wait_ready(port2);
        assert_eq!(
            max_offset(&mut stream),
            MESSAGES as i64,
            "acknowledged SYNC messages were lost after SIGKILL"
        );
    }
    restarted.child.kill().unwrap();
    let _ = restarted.child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
