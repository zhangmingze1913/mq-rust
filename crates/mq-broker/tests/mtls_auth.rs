//! mTLS authentication: a verified client certificate becomes the ACL2 subject.

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use mq_protocol::{decode_frame, request_code, response_code, RemotingCommand};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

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

fn openssl(args: &[&str], dir: &std::path::Path) {
    let status = Command::new("openssl")
        .args(args)
        .current_dir(dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("openssl");
    assert!(status.success(), "openssl {args:?} failed");
}

fn make_certs(dir: &std::path::Path) {
    openssl(
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-keyout",
            "ca.key",
            "-out",
            "ca.crt",
            "-days",
            "2",
            "-subj",
            "/CN=MQTestCA",
        ],
        dir,
    );
    for name in ["server", "client"] {
        openssl(
            &[
                "req",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-keyout",
                &format!("{name}.key"),
                "-out",
                &format!("{name}.csr"),
                "-subj",
                &format!("/CN={name}"),
            ],
            dir,
        );
        std::fs::write(
            dir.join(format!("{name}.ext")),
            "subjectAltName=DNS:localhost,IP:127.0.0.1\n",
        )
        .unwrap();
        openssl(
            &[
                "x509",
                "-req",
                "-in",
                &format!("{name}.csr"),
                "-CA",
                "ca.crt",
                "-CAkey",
                "ca.key",
                "-CAcreateserial",
                "-out",
                &format!("{name}.crt"),
                "-days",
                "2",
                "-extfile",
                &format!("{name}.ext"),
            ],
            dir,
        );
    }
}

fn load_certs(path: &std::path::Path) -> Vec<CertificateDer<'static>> {
    let mut reader = std::io::BufReader::new(std::fs::File::open(path).unwrap());
    rustls_pemfile::certs(&mut reader)
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

fn client_fingerprint(dir: &std::path::Path) -> String {
    let cert = &load_certs(&dir.join("client.crt"))[0];
    let digest = Sha256::digest(cert.as_ref());
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn start_broker(
    dir: &std::path::Path,
    acl: &std::path::Path,
    acl2: &std::path::Path,
) -> (Broker, u16) {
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
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics}"))
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .arg("--tls-cert")
        .arg(dir.join("server.crt"))
        .arg("--tls-key")
        .arg(dir.join("server.key"))
        .arg("--tls-client-ca")
        .arg(dir.join("ca.crt"))
        .arg("--acl-file")
        .arg(acl)
        .env("MQ_ACL2_FILE", acl2)
        .env("MQ_ACL2_MTLS", "1")
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(err));
    let broker = Broker {
        child: command.spawn().expect("spawn mq-broker"),
        dir: dir.to_path_buf(),
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok()
            && TcpStream::connect(("127.0.0.1", admin)).is_ok()
        {
            return (broker, port);
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!(
        "broker did not start: {:?}",
        std::fs::read_to_string(dir.join("broker.log"))
    );
}

#[test]
fn mtls_certificate_authorizes_topic_publish() {
    if Command::new("openssl").arg("version").output().is_err() {
        eprintln!("openssl unavailable; skipping mTLS test");
        return;
    }
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-mtls-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    make_certs(&dir);
    let fingerprint = client_fingerprint(&dir);
    let acl = dir.join("acl.yml");
    std::fs::write(
        &acl,
        "accounts:\n  - accessKey: mtls-dummy\n    secretKey: dummy-secret\n    defaultTopicPerm: ANY\n    defaultGroupPerm: ANY\n",
    )
    .unwrap();
    let acl2 = dir.join("acl2.json");
    std::fs::write(
        &acl2,
        format!(
            r#"{{"policies":[{{"subject":"mtls:{fingerprint}","entries":[
                {{"resource":{{"topic":"mtls-topic"}},"actions":["Publish"],"effect":"Allow"}}]}}]}}"#
        ),
    )
    .unwrap();
    let (_broker, port) = start_broker(&dir, &acl, &acl2);

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async move {
        let _ = tokio_rustls::rustls::crypto::aws_lc_rs::default_provider().install_default();
        let mut roots = RootCertStore::empty();
        for cert in load_certs(&dir.join("ca.crt")) {
            roots.add(cert).unwrap();
        }
        let client_cert = load_certs(&dir.join("client.crt")).remove(0);
        let mut key_reader =
            std::io::BufReader::new(std::fs::File::open(dir.join("client.key")).unwrap());
        let key = rustls_pemfile::private_key(&mut key_reader)
            .unwrap()
            .unwrap();
        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![client_cert], key)
            .unwrap();
        let connector = TlsConnector::from(Arc::new(config));
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let mut tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .expect("tls handshake");

        let mut send = RemotingCommand::request(request_code::SEND_MESSAGE, 1);
        send.put_ext("producerGroup", "mtls-producer");
        send.put_ext("topic", "mtls-topic");
        send.put_ext("queueId", "0");
        send.put_ext("sysFlag", "0");
        send.put_ext("bornTimestamp", mq_common::now_ms().to_string());
        send.put_ext("flag", "0");
        send.body = bytes::Bytes::from_static(b"payload");
        tls.write_all(&send.encode().unwrap()).await.unwrap();

        let response = read_response(&mut tls, 1).await;
        assert_eq!(response.code, response_code::SUCCESS, "{response:?}");

        // Without an explicit Cluster/Admin allow, mTLS cannot run admin commands.
        let admin = RemotingCommand::request(request_code::GET_TIMER_METRICS, 2);
        tls.write_all(&admin.encode().unwrap()).await.unwrap();
        let denied = read_response(&mut tls, 2).await;
        assert_eq!(denied.code, response_code::NO_PERMISSION, "{denied:?}");
    });
}

async fn read_response<S>(stream: &mut S, opaque: i32) -> RemotingCommand
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut buf = BytesMut::new();
    let mut chunk = [0u8; 16 * 1024];
    loop {
        let n = stream.read(&mut chunk).await.unwrap();
        assert!(n > 0, "broker closed the TLS connection");
        buf.extend_from_slice(&chunk[..n]);
        while let Some(frame) = decode_frame(&mut buf).unwrap() {
            let response = RemotingCommand::decode(frame).unwrap();
            if response.is_response() && response.opaque == opaque {
                return response;
            }
        }
    }
}
