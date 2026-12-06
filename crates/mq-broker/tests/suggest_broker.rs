//! M4/G6: `suggestWhichBrokerId` read diffusion. With `MQ_SLAVE_READ_ENABLE=1`
//! a master with a backlog tells the consumer to read from the slow-consumer
//! broker (id 1 by default); once caught up it points back at the master (0).
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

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

fn spawn_broker(dir: &std::path::Path, port: u16, extra_args: &[&str]) -> Broker {
    let metrics = free_port();
    let admin = free_port();
    let log = std::fs::File::create(dir.join(format!("broker-{port}.log"))).unwrap();
    let err = log.try_clone().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_mq-broker"));
    command
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--queues")
        .arg("1")
        .arg("--flush-disk-type")
        .arg("async")
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    for arg in extra_args {
        command.arg(arg);
    }
    Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.to_path_buf(),
    }
}

fn wait_ready(port: u16) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(10)))
                .unwrap();
            return stream;
        }
        if Instant::now() >= deadline {
            panic!("broker on port {port} did not accept connections");
        }
        std::thread::sleep(Duration::from_millis(100));
    }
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

fn send(stream: &mut TcpStream, seq: usize) {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, seq as i32);
    cmd.put_ext("producerGroup", "suggest-producer");
    cmd.put_ext("topic", "suggest-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from(format!("payload-{seq}"));
    let resp = call(stream, cmd);
    assert_eq!(resp.code, 0, "SEND_MESSAGE failed: {:?}", resp.remark);
}

fn pull(stream: &mut TcpStream, offset: i64) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 77);
    cmd.put_ext("consumerGroup", "suggest-group");
    cmd.put_ext("topic", "suggest-topic");
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", offset.to_string());
    cmd.put_ext("maxMsgNums", "1");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    cmd.put_ext("subscription", "*");
    cmd.put_ext("subVersion", "0");
    cmd.put_ext("expressionType", "TAG");
    call(stream, cmd)
}

fn run_scenario(extra_args: &[&str], expect_backlog_suggest: i64) {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-suggest-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let broker = spawn_broker(&dir, port, extra_args);
    let mut stream = wait_ready(port);

    send(&mut stream, 0);
    send(&mut stream, 1);

    // One message left in the backlog after this pull.
    let response = pull(&mut stream, 0);
    assert_eq!(response.code, 0, "pull failed: {:?}", response.remark);
    assert_eq!(
        response.ext("suggestWhichBrokerId"),
        Some(expect_backlog_suggest.to_string().as_str()),
        "backlog pull suggest"
    );

    // Caught up: offset == maxOffset. Retry briefly so a store-visibility lag
    // under a loaded test binary does not turn this into a flake.
    let mut suggest = None;
    for _ in 0..10 {
        let response = pull(&mut stream, 2);
        suggest = response.ext("suggestWhichBrokerId").map(str::to_string);
        if suggest.as_deref() == Some("0") {
            break;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(suggest.as_deref(), Some("0"));

    drop(broker);
}

#[test]
fn suggest_which_broker_id_redirects_to_slow_consumer_broker() {
    run_scenario(&["--slave-read-enable"], 1);
}

#[test]
fn suggest_which_broker_id_stays_on_master_without_slave_read() {
    run_scenario(&[], 0);
}
