//! R732: the broker reloads plain_acl.yml at runtime (admin account appears).
use bytes::BytesMut;
use mq_protocol::{decode_frame, response_code, RemotingCommand};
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
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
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

fn signed(code: i32, opaque: i32, access_key: &str, secret: &str) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(code, opaque);
    cmd.put_ext("AccessKey", access_key);
    cmd.put_ext("topic", "acl-reload-topic");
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

fn signed_with(
    code: i32,
    opaque: i32,
    access_key: &str,
    secret: &str,
    extra: &[(&str, &str)],
) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(code, opaque);
    cmd.put_ext("AccessKey", access_key);
    for (key, value) in extra {
        cmd.put_ext(*key, *value);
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

#[test]
fn runtime_accounts_survive_acl_reload() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-reload-runtime-{}-{}",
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
        "accounts:\n  - accessKey: admin-key\n    secretKey: admin-secret\n    admin: true\n",
    )
    .unwrap();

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
        .arg(&dir)
        .arg("--queues")
        .arg("1")
        .arg("--acl-file")
        .arg(&acl)
        .arg("--acl-reload-ms")
        .arg("500")
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.clone(),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Add a runtime admin account.
    let created = call(
        &mut stream,
        signed_with(
            50,
            1,
            "admin-key",
            "admin-secret",
            &[
                ("accessKey", "runtime-key"),
                ("secretKey", "runtime-secret"),
                ("admin", "true"),
            ],
        ),
    );
    assert_eq!(created.code, response_code::SUCCESS, "{created:?}");
    assert_eq!(
        call(&mut stream, signed(52, 2, "runtime-key", "runtime-secret")).code,
        response_code::SUCCESS
    );

    // Touch the acl file, wait for at least one reload, then check again.
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: admin-key\n    secretKey: admin-secret\n    admin: true\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n",
    )
    .unwrap();
    std::thread::sleep(Duration::from_millis(1500));
    let after_reload = call(&mut stream, signed(52, 3, "runtime-key", "runtime-secret"));
    assert_eq!(
        after_reload.code,
        response_code::SUCCESS,
        "runtime account lost after acl reload: {after_reload:?}"
    );

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn acl_file_is_hot_reloaded() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-reload-{}-{}",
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
        "accounts:\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n",
    )
    .unwrap();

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
        .arg(&dir)
        .arg("--queues")
        .arg("1")
        .arg("--acl-file")
        .arg(&acl)
        .arg("--acl-reload-ms")
        .arg("500")
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.clone(),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }

    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();

    // Before the reload there is no admin account.
    let denied = call(&mut stream, signed(52, 1, "user-key", "user-secret"));
    assert_eq!(denied.code, response_code::NO_PERMISSION, "{denied:?}");

    // Add an admin account and wait for the reloader.
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: user-key\n    secretKey: user-secret\n    defaultTopicPerm: ANY\n  - accessKey: admin-key\n    secretKey: admin-secret\n    admin: true\n",
    )
    .unwrap();
    let mut allowed = None;
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let response = call(&mut stream, signed(52, 2, "admin-key", "admin-secret"));
        if response.code == response_code::SUCCESS {
            allowed = Some(response);
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    let allowed = allowed.expect("admin account was not hot-reloaded");
    let body: serde_json::Value = serde_json::from_slice(&allowed.body).expect("acl json");
    assert!(body["accounts"].is_array());

    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
