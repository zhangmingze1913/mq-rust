//! Minimal blocking HTTP client for Raft peer RPC.
//! Raft 对等 RPC 的最小阻塞 HTTP 客户端。

use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

/// One peer endpoint (`host:port` or `http://host:port`).
#[derive(Clone, Debug)]
pub struct RaftPeer {
    pub base: String,
}

impl RaftPeer {
    pub fn new(base: &str) -> Self {
        Self {
            base: base.trim_start_matches("http://").to_string(),
        }
    }

    pub fn request_vote(
        &self,
        term: u64,
        candidate: &str,
        last_log_index: u64,
        last_log_term: u64,
    ) -> Result<(u64, bool), String> {
        let body = serde_json::json!({
            "term": term,
            "candidate": candidate,
            "last_log_index": last_log_index,
            "last_log_term": last_log_term,
        });
        let response = self.post("/raft/vote", &body.to_string())?;
        Ok((
            response.get("term").and_then(Value::as_u64).unwrap_or(term),
            response
                .get("granted")
                .and_then(Value::as_bool)
                .unwrap_or(false),
        ))
    }

    pub fn append_entries(
        &self,
        term: u64,
        leader: &str,
        prev_index: u64,
        prev_term: u64,
        entries: Value,
        leader_commit: u64,
    ) -> Result<(u64, bool, u64), String> {
        let body = serde_json::json!({
            "term": term,
            "leader": leader,
            "prev_index": prev_index,
            "prev_term": prev_term,
            "entries": entries,
            "leader_commit": leader_commit,
        });
        let response = self.post("/raft/append", &body.to_string())?;
        Ok((
            response.get("term").and_then(Value::as_u64).unwrap_or(term),
            response
                .get("success")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            response
                .get("match_index")
                .and_then(Value::as_u64)
                .unwrap_or(0),
        ))
    }

    pub fn status(&self) -> Result<Value, String> {
        let mut stream = TcpStream::connect(&self.base).map_err(|err| err.to_string())?;
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .map_err(|err| err.to_string())?;
        write!(
            stream,
            "GET /raft/status HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            self.base
        )
        .map_err(|err| err.to_string())?;
        read_json(&mut stream)
    }

    fn post(&self, path: &str, body: &str) -> Result<Value, String> {
        let mut stream = TcpStream::connect(&self.base).map_err(|err| err.to_string())?;
        stream
            .set_read_timeout(Some(Duration::from_secs(3)))
            .map_err(|err| err.to_string())?;
        write!(
            stream,
            "POST {path} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            self.base,
            body.len()
        )
        .map_err(|err| err.to_string())?;
        read_json(&mut stream)
    }
}

fn read_json(stream: &mut TcpStream) -> Result<Value, String> {
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| err.to_string())?;
    let text = String::from_utf8_lossy(&raw);
    let (head, body) = text.split_once("\r\n\r\n").unwrap_or((&text, ""));
    if !head.starts_with("HTTP/1.1 200") && !head.starts_with("HTTP/1.0 200") {
        return Err(format!(
            "peer returned {}",
            head.lines().next().unwrap_or("")
        ));
    }
    serde_json::from_str(body).map_err(|err| err.to_string())
}
