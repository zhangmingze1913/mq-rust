//! R656: admin-only broker commands require a 4.9.8 `admin: true` account.
use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Broker {
    child: Child,
}

impl Drop for Broker {
    fn drop(&mut self) {
        // Important: do NOT delete the directory here. The start() helper can
        // drop a failed attempt and retry with the same dir; deleting it would
        // remove the plain_acl.yml that the next attempt needs (observed as
        // "No such file or directory" when starting the broker). Tests remove
        // the directory explicitly when they are done.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn free_port() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
    listener.local_addr().unwrap().port()
}

/// Confirm the broker on `port` answers a Remoting request (any response counts,
/// ACL will reject an unsigned 46 with NO_PERMISSION).
fn probe(port: u16) -> bool {
    let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    let request = RemotingCommand::request(46, 0);
    if stream.write_all(&request.encode().unwrap()).is_err() {
        return false;
    }
    let mut buf = [0u8; 1024];
    matches!(stream.read(&mut buf), Ok(n) if n > 0)
}

fn start(dir: &std::path::Path, acl: &std::path::Path) -> (Broker, u16) {
    for _ in 0..5 {
        let port = free_port();
        let metrics = free_port();
        let admin = free_port();
        std::fs::create_dir_all(dir).expect("recreate store dir");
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
            .arg("--acl-file")
            .arg(acl)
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
        let mut broker = Broker {
            child: command.spawn().expect("spawn mq-broker"),
        };
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if broker.child.try_wait().ok().flatten().is_some() {
                break;
            }
            if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                // A port free_port() handed out can still be taken by another
                // test between the probe and the bind; the child then exits and
                // the connection resets. Require a real Remoting answer before
                // handing the broker to the test.
                std::thread::sleep(Duration::from_millis(50));
                if broker.child.try_wait().ok().flatten().is_none() && probe(port) {
                    return (broker, port);
                }
                break;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = broker.child.kill();
        let _ = broker.child.wait();
    }
    panic!("could not start a broker");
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

fn signed_extra(
    code: i32,
    opaque: i32,
    access_key: &str,
    secret: &str,
    extras: &[(&str, &str)],
) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(code, opaque);
    cmd.put_ext("AccessKey", access_key);
    for (name, value) in extras {
        cmd.put_ext(*name, *value);
    }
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

fn signed(code: i32, opaque: i32, access_key: &str, secret: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(code, opaque);
    cmd.put_ext("AccessKey", access_key);
    cmd.put_ext("topic", "acl-admin-topic");
    cmd.put_ext("queueId", "0");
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
fn admin_commands_require_an_admin_account() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-admin-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let acl = dir.join("plain_acl.yml");
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n    defaultGroupPerm: ANY\n  - accessKey: admin-key\n    secretKey: admin-secret\n    admin: true\n",
    )
    .unwrap();

    let (broker, port) = start(&dir, &acl);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Non-admin: create/delete topic-style commands are rejected.
    let denied = call(&mut stream, signed(215, 1, "user-key", "user-secret"));
    assert_eq!(
        denied.code,
        response_code::NO_PERMISSION,
        "denied: {denied:?}"
    );
    assert!(
        denied
            .remark
            .as_deref()
            .unwrap_or_default()
            .contains("admin permission required"),
        "remark: {}",
        denied.remark.as_deref().unwrap_or_default()
    );

    // Admin: the same command is accepted (topic does not exist, still SUCCESS).
    let allowed = call(&mut stream, signed(215, 2, "admin-key", "admin-secret"));
    assert_eq!(allowed.code, response_code::SUCCESS, "allowed: {allowed:?}");

    // Auth write: create/list/delete a runtime user.
    let created = call(
        &mut stream,
        signed_extra(
            3001,
            10,
            "admin-key",
            "admin-secret",
            &[("accessKey", "new-key"), ("secretKey", "new-secret")],
        ),
    );
    assert_eq!(created.code, response_code::SUCCESS, "created: {created:?}");
    let listed = call(&mut stream, signed(3005, 11, "admin-key", "admin-secret"));
    assert_eq!(listed.code, response_code::SUCCESS, "listed: {listed:?}");
    assert!(String::from_utf8_lossy(&listed.body).contains("new-key"));
    let deleted = call(
        &mut stream,
        signed_extra(
            3003,
            12,
            "admin-key",
            "admin-secret",
            &[("accessKey", "new-key")],
        ),
    );
    assert_eq!(deleted.code, response_code::SUCCESS, "deleted: {deleted:?}");
    let listed = call(&mut stream, signed(3005, 13, "admin-key", "admin-secret"));
    assert!(!String::from_utf8_lossy(&listed.body).contains("new-key"));

    // ACL create/delete for an existing user.
    let acl = call(
        &mut stream,
        signed_extra(
            3006,
            14,
            "admin-key",
            "admin-secret",
            &[
                ("accessKey", "user-key"),
                ("topic", "acl-topic"),
                ("group", "*"),
                ("perm", "R"),
            ],
        ),
    );
    assert_eq!(acl.code, response_code::SUCCESS, "acl: {acl:?}");
    let acl = call(
        &mut stream,
        signed_extra(
            3008,
            15,
            "admin-key",
            "admin-secret",
            &[("accessKey", "user-key")],
        ),
    );
    assert_eq!(acl.code, response_code::SUCCESS, "acl delete: {acl:?}");

    // Heartbeat (34) must not be admin-gated: consumers/producers use it.
    let beat = call(&mut stream, signed(34, 20, "user-key", "user-secret"));
    assert_eq!(beat.code, response_code::SUCCESS, "heartbeat: {beat:?}");

    // Other management commands are admin-gated too (26/220/315/328).
    for (opaque, code) in [(10, 26), (11, 220), (12, 315), (13, 328)] {
        let denied = call(&mut stream, signed(code, opaque, "user-key", "user-secret"));
        assert_eq!(
            denied.code,
            response_code::NO_PERMISSION,
            "code {code} must be admin-only: {denied:?}"
        );
        assert!(denied
            .remark
            .as_deref()
            .unwrap_or_default()
            .contains("admin permission required"));
    }

    // Admin-only gating does not block regular writes.
    let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 3);
    send.put_ext("AccessKey", "user-key");
    send.put_ext("producerGroup", "acl-producer");
    send.put_ext("topic", "acl-admin-topic");
    send.put_ext("queueId", "0");
    send.put_ext("sysFlag", "0");
    send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
    send.put_ext("flag", "0");
    send.body = bytes::Bytes::from_static(b"payload");
    let mut fields: Vec<(&String, &String)> = send.ext_fields.as_ref().unwrap().iter().collect();
    fields.sort_by(|a, b| a.0.cmp(b.0));
    let values: String = fields
        .into_iter()
        .map(|(_, value)| value.as_str())
        .collect();
    let signature = mq_broker::hmac::rocketmq_signature("user-secret", &values, &send.body);
    send.put_ext("Signature", &signature);
    assert_eq!(call(&mut stream, send).code, response_code::SUCCESS);

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn acl_info_lists_accounts() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-info-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let acl = dir.join("plain_acl.yml");
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n  - accessKey: admin-key\n    secretKey: admin-secret\n    admin: true\n",
    )
    .unwrap();
    let (broker, port) = start(&dir, &acl);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    let info = call(&mut stream, signed(52, 1, "admin-key", "admin-secret"));
    assert_eq!(info.code, response_code::SUCCESS, "{info:?}");
    assert_eq!(
        info.ext_fields
            .as_ref()
            .and_then(|fields| fields.get("brokerName"))
            .map(String::as_str),
        Some("broker-a")
    );
    let body: serde_json::Value = serde_json::from_slice(&info.body).expect("acl json");
    let accounts = body["accounts"].as_array().expect("accounts");
    let keys: Vec<&str> = accounts
        .iter()
        .filter_map(|account| account["accessKey"].as_str())
        .collect();
    assert!(keys.contains(&"admin-key"), "keys: {keys:?}");
    assert!(keys.contains(&"user-key"), "keys: {keys:?}");

    // 50 without accessKey/secretKey is rejected; the real runtime update path
    // is covered by acl_runtime_updates.rs.
    let update = call(&mut stream, signed(50, 2, "admin-key", "admin-secret"));
    assert_eq!(update.code, response_code::SYSTEM_ERROR, "{update:?}");
    assert!(update
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("required"));

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
