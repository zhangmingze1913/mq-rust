//! R755: UPDATE_AND_CREATE_ACL_CONFIG / DELETE_ACL_CONFIG change enforcement
//! at runtime.
use bytes::BytesMut;
use mq_protocol::{decode_frame, response_code, RemotingCommand};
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
        // Keep the store: the test restarts on it and cleans up at the end.
    }
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .unwrap()
        .port()
}

fn start(dir: &std::path::Path, acl: &std::path::Path) -> (Broker, u16) {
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
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
    };
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (broker, port)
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

fn signed(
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
fn acl_runtime_account_updates_take_effect() {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-acl-runtime-{}-{}",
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

    // Add a temporary admin account through 50.
    let created = call(
        &mut stream,
        signed(
            50,
            1,
            "admin-key",
            "admin-secret",
            &[
                ("accessKey", "temp-key"),
                ("secretKey", "temp-secret"),
                ("admin", "true"),
            ],
        ),
    );
    assert_eq!(created.code, response_code::SUCCESS, "{created:?}");
    assert!(created
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("applied at runtime"));

    // The new account can use an admin-only command right away.
    let allowed = call(&mut stream, signed(52, 2, "temp-key", "temp-secret", &[]));
    assert_eq!(allowed.code, response_code::SUCCESS, "{allowed:?}");

    // R758: the runtime account survives a restart through acl-runtime.json.
    drop(stream);
    drop(broker);
    let (broker, port) = start(&dir, &acl);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect after restart");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let restored = call(&mut stream, signed(52, 5, "temp-key", "temp-secret", &[]));
    assert_eq!(
        restored.code,
        response_code::SUCCESS,
        "runtime account was not restored: {restored:?}"
    );

    // Remove it through 51 and the same call is now rejected.
    let deleted = call(
        &mut stream,
        signed(
            51,
            6,
            "admin-key",
            "admin-secret",
            &[("accessKey", "temp-key")],
        ),
    );
    assert_eq!(deleted.code, response_code::SUCCESS, "{deleted:?}");
    let denied = call(&mut stream, signed(52, 7, "temp-key", "temp-secret", &[]));
    assert_eq!(denied.code, response_code::NO_PERMISSION, "{denied:?}");

    // The deletion is persisted too: another restart keeps temp-key out.
    drop(stream);
    drop(broker);
    let (broker, port) = start(&dir, &acl);
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect after delete");
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    let still_denied = call(&mut stream, signed(52, 8, "temp-key", "temp-secret", &[]));
    assert_eq!(
        still_denied.code,
        response_code::NO_PERMISSION,
        "deleted account came back: {still_denied:?}"
    );

    drop(stream);
    drop(broker);
    let _ = std::fs::remove_dir_all(&dir);
}
