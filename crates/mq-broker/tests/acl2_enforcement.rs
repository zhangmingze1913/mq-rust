//! ACL 2.0 enforcement: signed SEND is evaluated against MQ_ACL2_FILE.

use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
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
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn start(dir: &std::path::Path, acl: &std::path::Path, acl2: &std::path::Path) -> (Broker, u16) {
    let port = free_port();
    let admin = free_port();
    let metrics = free_port();
    let log = std::fs::File::create(dir.join("broker.log")).unwrap();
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
        .arg("--acl-file")
        .arg(acl)
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .env("MQ_ACL2_FILE", acl2)
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return (broker, port);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "broker did not start: {:?}",
        std::fs::read_to_string(dir.join("broker.log"))
    );
}

fn call(stream: &mut TcpStream, cmd: RemotingCommand) -> RemotingCommand {
    let opaque = cmd.opaque;
    stream.write_all(&cmd.encode().unwrap()).unwrap();
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).expect("read response");
        assert!(n > 0, "broker closed the connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = decode_frame(&mut buf).unwrap() {
            let response = RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}

fn signed_send(access_key: &str, secret: &str, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
    cmd.put_ext("AccessKey", access_key);
    cmd.put_ext("producerGroup", "acl2-producer");
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    cmd.put_ext("flag", "0");
    cmd.body = bytes::Bytes::from_static(b"acl2-payload");
    let mut fields: Vec<(&String, &String)> = cmd.ext_fields.as_ref().unwrap().iter().collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let values: String = fields
        .into_iter()
        .map(|(_, value)| value.as_str())
        .collect();
    let signature = mq_broker::hmac::rocketmq_signature(secret, &values, &cmd.body);
    cmd.put_ext("Signature", &signature);
    cmd
}

fn signed_pull(access_key: &str, secret: &str, group: &str, topic: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, 2);
    cmd.put_ext("AccessKey", access_key);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("queueOffset", "0");
    cmd.put_ext("maxMsgNums", "1");
    cmd.put_ext("sysFlag", "0");
    cmd.put_ext("commitOffset", "0");
    cmd.put_ext("suspendTimeoutMillis", "0");
    let mut fields: Vec<(&String, &String)> = cmd.ext_fields.as_ref().unwrap().iter().collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let values: String = fields
        .into_iter()
        .map(|(_, value)| value.as_str())
        .collect();
    let signature = mq_broker::hmac::rocketmq_signature(secret, &values, &cmd.body);
    cmd.put_ext("Signature", &signature);
    cmd
}

fn signed_admin(access_key: &str, secret: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::GET_TIMER_METRICS, 3);
    cmd.put_ext("AccessKey", access_key);
    let mut fields: Vec<(&String, &String)> = cmd.ext_fields.as_ref().unwrap().iter().collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let values: String = fields
        .into_iter()
        .map(|(_, value)| value.as_str())
        .collect();
    let signature = mq_broker::hmac::rocketmq_signature(secret, &values, &cmd.body);
    cmd.put_ext("Signature", &signature);
    cmd
}

#[test]
fn acl2_denies_topic_outside_policy() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl2-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let acl = dir.join("acl.yml");
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n    defaultGroupPerm: ANY\n",
    )
    .unwrap();
    let acl2 = dir.join("acl2.json");
    std::fs::write(
        &acl2,
        r#"{"policies":[{"subject":"user-key","entries":[
            {"resource":{"topic":"acl2-allowed"},"actions":["Publish","Subscribe"],"effect":"Allow"},
            {"resource":{"group":"allowed-group"},"actions":["Subscribe"],"effect":"Allow"},
            {"resource":{"group":"blocked-group"},"actions":["Subscribe"],"effect":"Deny"},
            {"resource":{"cluster":true},"actions":["Admin"],"effect":"Deny"}]}]}"#,
    )
    .unwrap();
    let (_broker, port) = start(&dir, &acl, &acl2);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let allowed = call(
        &mut stream,
        signed_send("user-key", "user-secret", "acl2-allowed"),
    );
    assert_eq!(allowed.code, response_code::SUCCESS, "{allowed:?}");

    let denied = call(
        &mut stream,
        signed_send("user-key", "user-secret", "acl2-denied"),
    );
    assert_eq!(denied.code, response_code::NO_PERMISSION, "{denied:?}");
    assert!(denied
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("ACL 2.0 denied"));

    // Group-level subscribe: allowed-group passes ACL2, blocked-group is denied.
    let allowed_pull = call(
        &mut stream,
        signed_pull("user-key", "user-secret", "allowed-group", "acl2-allowed"),
    );
    assert_ne!(
        allowed_pull.code,
        response_code::NO_PERMISSION,
        "{allowed_pull:?}"
    );
    let blocked_pull = call(
        &mut stream,
        signed_pull("user-key", "user-secret", "blocked-group", "acl2-allowed"),
    );
    assert_eq!(
        blocked_pull.code,
        response_code::NO_PERMISSION,
        "{blocked_pull:?}"
    );
    let admin = call(&mut stream, signed_admin("user-key", "user-secret"));
    assert_eq!(admin.code, response_code::NO_PERMISSION, "{admin:?}");
    assert!(admin
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("ACL 2.0 denied"));

}
