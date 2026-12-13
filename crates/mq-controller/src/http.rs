//! Minimal blocking HTTP transport for `ControllerService`.
//! `ControllerService` 的最小阻塞式 HTTP 传输。
//!
//! One thread per connection, `Content-Length` bodies, JSON responses. This is a
//! reference transport for the controller facade; the real 5.x controller uses the
//! DLedger Raft protocol, which is still pending.
//! 每连接一个线程、按 Content-Length 读体、JSON 响应。这是 controller 门面的参考
//! 传输；5.x 真实 controller 使用 DLedger Raft 协议，尚未实现。

use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

use crate::service::ControllerService;

/// Serve controller requests forever on `listener`.
/// 在 `listener` 上持续提供 controller 请求。
/// Drive `ControllerService::tick` on a background thread. The caller supplies
/// the peer endpoints, cluster size, tick interval and election timeout.
/// 在后台线程周期调用 `ControllerService::tick`；调用方提供 peer、集群大小、
/// tick 间隔与选举超时。
pub fn spawn_tick(
    service: Arc<Mutex<ControllerService>>,
    peers: Vec<String>,
    cluster_size: usize,
    tick_interval: std::time::Duration,
    election_timeout: std::time::Duration,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || loop {
        std::thread::sleep(tick_interval);
        if let Ok(mut service) = service.lock() {
            service.tick(&peers, cluster_size, election_timeout);
        }
    })
}

pub fn serve(listener: TcpListener, service: Arc<Mutex<ControllerService>>) -> io::Result<()> {
    for stream in listener.incoming() {
        let stream = stream?;
        let service = Arc::clone(&service);
        std::thread::spawn(move || {
            if let Err(err) = handle_connection(stream, &service) {
                eprintln!("controller connection error: {err}");
            }
        });
    }
    Ok(())
}

fn handle_connection(
    mut stream: TcpStream,
    service: &Arc<Mutex<ControllerService>>,
) -> io::Result<()> {
    let request = read_request(&mut stream)?;
    let Some((method, path, body)) = parse_request(&request) else {
        return write_response(&mut stream, 400, "{\"error\":\"bad request\"}");
    };
    let (status, json) = service
        .lock()
        .expect("controller service lock")
        .handle(method, path, body);
    let payload = json.to_string();
    write_response(&mut stream, status, &payload)
}

fn read_request(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut data = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let read = stream.read(&mut chunk)?;
        if read == 0 {
            break;
        }
        data.extend_from_slice(&chunk[..read]);
        if let Some(header_end) = find_header_end(&data) {
            let headers = String::from_utf8_lossy(&data[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if data.len() >= header_end + 4 + content_length {
                break;
            }
        }
    }
    Ok(data)
}

fn find_header_end(data: &[u8]) -> Option<usize> {
    data.windows(4).position(|window| window == b"\r\n\r\n")
}

fn parse_request(data: &[u8]) -> Option<(&str, &str, &str)> {
    let header_end = find_header_end(data)?;
    let head = std::str::from_utf8(&data[..header_end]).ok()?;
    let mut lines = head.lines();
    let request_line = lines.next()?;
    let mut parts = request_line.split_whitespace();
    let method = parts.next()?;
    let path = parts.next()?;
    let content_length = lines
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    let body_end = body_start.checked_add(content_length)?;
    let body = std::str::from_utf8(data.get(body_start..body_end)?).ok()?;
    Some((method, path, body))
}

fn write_response(stream: &mut TcpStream, status: u16, body: &str) -> io::Result<()> {
    let reason = match status {
        200 => "OK",
        400 => "Bad Request",
        404 => "Not Found",
        409 => "Conflict",
        _ => "Internal Server Error",
    };
    write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    stream.flush()
}

#[cfg(test)]
mod tests {
    use super::serve;
    use crate::service::ControllerService;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    fn request(
        addr: std::net::SocketAddr,
        method: &str,
        path: &str,
        body: &str,
    ) -> (String, String) {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .unwrap();
        let mut raw = String::new();
        stream.read_to_string(&mut raw).unwrap();
        let (head, body) = raw.split_once("\r\n\r\n").unwrap_or((&raw, ""));
        (
            head.lines().next().unwrap_or("").to_string(),
            body.to_string(),
        )
    }

    #[test]
    fn http_transport_registers_elects_and_reads_leader() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let service = Arc::new(Mutex::new(ControllerService::new()));
        std::thread::spawn(move || {
            let _ = serve(listener, service);
        });

        let (status, body) = request(
            addr,
            "POST",
            "/register",
            r#"{"cluster":"c","broker":"b1"}"#,
        );
        assert!(status.contains("200"), "{status} {body}");

        let (status, body) = request(
            addr,
            "POST",
            "/elect",
            r#"{"cluster":"c","broker":"b1","epoch":1}"#,
        );
        assert!(status.contains("200"), "{status} {body}");

        let (status, body) = request(addr, "GET", "/leader", "");
        assert!(status.contains("200"), "{status} {body}");
        assert!(body.contains("\"broker_name\":\"b1\""), "{body}");

        let (status, body) = request(
            addr,
            "POST",
            "/elect",
            r#"{"cluster":"c","broker":"b1","epoch":1}"#,
        );
        assert!(status.contains("409"), "{status} {body}");
    }
}
