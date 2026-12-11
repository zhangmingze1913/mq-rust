//! RocketMQ 4.9.8 remoting client: producer send + pull consumer.
//! RocketMQ 4.9.8 Remoting 客户端：生产者发送与拉取消费者。
//!
//! The wire format is the standard length-prefixed `RemotingCommand` frame from
//! `mq-protocol`, so this client talks to a real RocketMQ 4.9.8 broker/namesrv
//! as well as to mq-rust itself.
//! 线格式为 `mq-protocol` 的标准 `RemotingCommand` 长度前缀帧，可与真实
//! RocketMQ 4.9.8 broker/namesrv 以及 mq-rust 互通。

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use bytes::BytesMut;
use mq_common::{Message, MqError, Result};
use mq_protocol::header::PullMessageRequest;
use mq_protocol::message::StoredMessage;
use mq_protocol::request_code;
use mq_protocol::response_code;
use mq_protocol::route::TopicRouteData;
use mq_protocol::{decode_frame, RemotingCommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// Default remoting timeout for one request/response round trip.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

/// Total send attempts (RocketMQ defaults to `retryTimesWhenSendFailed = 2`).
pub const SEND_ATTEMPTS: usize = 3;

fn opaque() -> i32 {
    static NEXT: AtomicI32 = AtomicI32::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

fn io_timeout() -> MqError {
    MqError::Io(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        "remoting timeout",
    ))
}

async fn read_command(stream: &mut TcpStream) -> Result<RemotingCommand> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = i32::from_be_bytes(len_buf);
    if !(0..=64 * 1024 * 1024).contains(&len) {
        return Err(MqError::Protocol(format!(
            "invalid remoting frame length: {len}"
        )));
    }
    let mut buf = BytesMut::with_capacity(4 + len as usize);
    buf.extend_from_slice(&len_buf);
    buf.resize(4 + len as usize, 0);
    stream.read_exact(&mut buf[4..]).await?;
    let frame = decode_frame(&mut buf)?
        .ok_or_else(|| MqError::Protocol("incomplete remoting frame".into()))?;
    RemotingCommand::decode(frame)
}

/// One request/response round trip on a fresh connection.
pub async fn invoke(addr: &str, command: RemotingCommand) -> Result<RemotingCommand> {
    let fut = async {
        let mut stream = TcpStream::connect(addr).await?;
        let frame = command.encode()?;
        stream.write_all(&frame).await?;
        stream.flush().await?;
        read_command(&mut stream).await
    };
    tokio::time::timeout(DEFAULT_TIMEOUT, fut)
        .await
        .map_err(|_| io_timeout())?
}

fn properties_of(message: &Message, msg_id: &str) -> String {
    let mut pairs: Vec<(String, String)> = message
        .properties
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if let Some(keys) = &message.keys {
        pairs.push(("KEYS".to_string(), keys.clone()));
    }
    if let Some(tags) = &message.tags {
        pairs.push(("TAGS".to_string(), tags.clone()));
    }
    pairs.push(("UNIQ_KEY".to_string(), msg_id.to_string()));
    let mut out = String::new();
    for (key, value) in pairs {
        out.push_str(&key);
        out.push('\u{1}');
        out.push_str(&value);
        out.push('\u{2}');
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendResult {
    pub msg_id: String,
    pub queue_id: i32,
    pub queue_offset: i64,
}

#[derive(Debug, Clone)]
pub struct PulledMessage {
    pub msg_id: String,
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub body: Vec<u8>,
    pub properties: String,
}

#[derive(Debug, Clone, Default)]
pub struct PullResult {
    pub next_offset: i64,
    pub min_offset: i64,
    pub max_offset: i64,
    pub messages: Vec<PulledMessage>,
}

fn route_of(route: &TopicRouteData) -> Option<(String, i32)> {
    let queue = route.queue_datas.first()?;
    let queues = queue.write_queue_nums.max(0);
    let addr = route
        .broker_datas
        .iter()
        .find(|broker| broker.broker_name == queue.broker_name)
        .or_else(|| route.broker_datas.first())?;
    let addr = addr
        .broker_addrs
        .get("0")
        .or_else(|| addr.broker_addrs.values().next())?
        .clone();
    Some((addr, queues))
}

/// Producer that resolves the topic route from a NameServer and sends
/// `SEND_MESSAGE_V2` (code 310) requests.
pub struct Producer {
    group: String,
    namesrv: Vec<String>,
    broker_override: Option<String>,
    route: Mutex<Option<TopicRouteData>>,
    cursor: AtomicI32,
}

impl std::fmt::Debug for Producer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Producer")
            .field("group", &self.group)
            .field("namesrv", &self.namesrv)
            .finish()
    }
}

impl Producer {
    pub fn new(group: impl Into<String>, namesrv: Vec<String>) -> Self {
        Self {
            group: group.into(),
            namesrv,
            broker_override: None,
            route: Mutex::new(None),
            cursor: AtomicI32::new(0),
        }
    }

    /// Skip route lookup and talk to this broker directly (tests, single node).
    pub fn with_broker(mut self, addr: impl Into<String>) -> Self {
        self.broker_override = Some(addr.into());
        self
    }

    /// Fetch and cache `TopicRouteData` from the first reachable NameServer.
    pub async fn route(&self, topic: &str) -> Result<TopicRouteData> {
        if let Some(route) = self.route.lock().unwrap().clone() {
            return Ok(route);
        }
        let mut last = None;
        for addr in &self.namesrv {
            let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, opaque());
            cmd.put_ext("topic", topic);
            match invoke(addr, cmd).await {
                Ok(resp) if resp.code == response_code::SUCCESS => {
                    let route: TopicRouteData = serde_json::from_slice(&resp.body)
                        .map_err(|e| MqError::Protocol(format!("decode route: {e}")))?;
                    *self.route.lock().unwrap() = Some(route.clone());
                    return Ok(route);
                }
                Ok(resp) => {
                    last = Some(MqError::Protocol(format!(
                        "route lookup failed: code={} remark={:?}",
                        resp.code, resp.remark
                    )))
                }
                Err(err) => last = Some(err),
            }
        }
        Err(last.unwrap_or_else(|| MqError::Config("no namesrv configured".into())))
    }

    pub async fn send(&self, message: Message) -> Result<SendResult> {
        // RocketMQ producers retry `retryTimesWhenSendFailed` (default 2) times
        // on a different queue/broker. A failed attempt drops the cached route
        // so the next one re-queries the NameServer. The client message id is
        // generated once and reused: brokers deduplicate by UNIQ_KEY, so a
        // retry cannot store the same message twice.
        let msg_id = mq_protocol::message::new_msg_id();
        let mut last = None;
        for _ in 0..SEND_ATTEMPTS {
            match self.try_send(&message, &msg_id).await {
                Ok(result) => return Ok(result),
                Err(err) => {
                    if matches!(err, MqError::Invalid(_) | MqError::Config(_)) {
                        return Err(err);
                    }
                    *self.route.lock().unwrap() = None;
                    last = Some(err);
                }
            }
        }
        Err(last.expect("at least one send attempt"))
    }

    async fn try_send(&self, message: &Message, msg_id: &str) -> Result<SendResult> {
        let (broker, queues) = match &self.broker_override {
            Some(addr) => (addr.clone(), 1),
            None => {
                let route = self.route(&message.topic).await?;
                route_of(&route).ok_or_else(|| {
                    MqError::NotFound(format!("no writable broker for {}", message.topic))
                })?
            }
        };
        let queue_id = if message.queue_id >= 0 {
            message.queue_id
        } else {
            self.cursor.fetch_add(1, Ordering::Relaxed) % queues.max(1)
        };
        let properties = properties_of(message, msg_id);
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, opaque());
        cmd.put_ext("a", self.group.clone());
        cmd.put_ext("b", message.topic.clone());
        cmd.put_ext("c", "TBW102");
        cmd.put_ext("d", "4");
        cmd.put_ext("e", queue_id.to_string());
        cmd.put_ext("f", message.sys_flag.to_string());
        cmd.put_ext("g", message.born_timestamp.to_string());
        cmd.put_ext("h", message.flag.to_string());
        cmd.put_ext("i", properties);
        cmd.put_ext("j", "0");
        cmd.put_ext("k", "false");
        cmd.put_ext("m", "false");
        cmd.body = message.body.clone();
        let resp = invoke(&broker, cmd).await?;
        if resp.code != response_code::SUCCESS {
            return Err(MqError::Protocol(format!(
                "send rejected: code={} remark={:?}",
                resp.code, resp.remark
            )));
        }
        Ok(SendResult {
            msg_id: resp.ext("msgId").unwrap_or_default().to_string(),
            queue_id: resp
                .ext("queueId")
                .and_then(|v| v.parse().ok())
                .unwrap_or(queue_id),
            queue_offset: resp
                .ext("queueOffset")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
        })
    }
}

/// Pull consumer: one queue at a time, caller owns the offset.
pub struct Consumer {
    group: String,
    namesrv: Vec<String>,
    broker_override: Option<String>,
    route: Mutex<Option<TopicRouteData>>,
}

impl Consumer {
    pub fn new(group: impl Into<String>, namesrv: Vec<String>) -> Self {
        Self {
            group: group.into(),
            namesrv,
            broker_override: None,
            route: Mutex::new(None),
        }
    }

    pub fn with_broker(mut self, addr: impl Into<String>) -> Self {
        self.broker_override = Some(addr.into());
        self
    }

    pub async fn route(&self, topic: &str) -> Result<TopicRouteData> {
        if let Some(route) = self.route.lock().unwrap().clone() {
            return Ok(route);
        }
        let mut last = None;
        for addr in &self.namesrv {
            let mut cmd = RemotingCommand::request(request_code::GET_ROUTEINFO_BY_TOPIC, opaque());
            cmd.put_ext("topic", topic);
            match invoke(addr, cmd).await {
                Ok(resp) if resp.code == response_code::SUCCESS => {
                    let route: TopicRouteData = serde_json::from_slice(&resp.body)
                        .map_err(|e| MqError::Protocol(format!("decode route: {e}")))?;
                    *self.route.lock().unwrap() = Some(route.clone());
                    return Ok(route);
                }
                Ok(resp) => {
                    last = Some(MqError::Protocol(format!(
                        "route lookup failed: code={} remark={:?}",
                        resp.code, resp.remark
                    )))
                }
                Err(err) => last = Some(err),
            }
        }
        Err(last.unwrap_or_else(|| MqError::Config("no namesrv configured".into())))
    }

    pub async fn pull(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max: i32,
    ) -> Result<PullResult> {
        let broker = match &self.broker_override {
            Some(addr) => addr.clone(),
            None => {
                route_of(&self.route(topic).await?)
                    .ok_or_else(|| MqError::NotFound(format!("no broker for {topic}")))?
                    .0
            }
        };
        let request = PullMessageRequest {
            consumer_group: self.group.clone(),
            topic: topic.to_string(),
            queue_id,
            queue_offset: offset,
            max_msg_nums: max,
            sys_flag: 0,
            commit_offset: -1,
            suspend_timeout_millis: 0,
            subscription: None,
            sub_version: 0,
            expression_type: None,
        };
        let mut cmd = RemotingCommand::request(request_code::PULL_MESSAGE, opaque());
        cmd.put_ext("consumerGroup", request.consumer_group);
        cmd.put_ext("topic", request.topic);
        cmd.put_ext("queueId", request.queue_id.to_string());
        cmd.put_ext("queueOffset", request.queue_offset.to_string());
        cmd.put_ext("maxMsgNums", request.max_msg_nums.to_string());
        cmd.put_ext("sysFlag", request.sys_flag.to_string());
        cmd.put_ext("commitOffset", request.commit_offset.to_string());
        cmd.put_ext(
            "suspendTimeoutMillis",
            request.suspend_timeout_millis.to_string(),
        );
        let resp = invoke(&broker, cmd).await?;
        if resp.code != response_code::SUCCESS {
            // PULL_NOT_FOUND / OFFSET_MOVED still carry offsets in the header.
            return Ok(PullResult {
                next_offset: resp
                    .ext("nextBeginOffset")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(offset),
                min_offset: resp
                    .ext("minOffset")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                max_offset: resp
                    .ext("maxOffset")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                messages: Vec::new(),
            });
        }
        let mut messages = Vec::new();
        let mut rest: &[u8] = &resp.body;
        while !rest.is_empty() {
            let (stored, used) = StoredMessage::decode(rest)?;
            messages.push(PulledMessage {
                msg_id: stored.msg_id,
                topic: stored.topic,
                queue_id: stored.queue_id,
                queue_offset: stored.queue_offset,
                body: stored.body.to_vec(),
                properties: stored.properties,
            });
            rest = &rest[used..];
        }
        Ok(PullResult {
            next_offset: resp
                .ext("nextBeginOffset")
                .and_then(|v| v.parse().ok())
                .unwrap_or(offset),
            min_offset: resp
                .ext("minOffset")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            max_offset: resp
                .ext("maxOffset")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            messages,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::net::TcpListener;

    type Handler = dyn Fn(RemotingCommand) -> RemotingCommand + Send + Sync;

    async fn spawn_server(handler: Arc<Handler>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    while let Ok(request) = read_command(&mut stream).await {
                        let response = handler(request);
                        let Ok(frame) = response.encode() else { break };
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        addr
    }

    fn ok_response(opaque: i32) -> RemotingCommand {
        RemotingCommand::response(response_code::SUCCESS, opaque)
    }

    #[tokio::test]
    async fn producer_sends_v2_request() {
        let seen = Arc::new(Mutex::new(None::<RemotingCommand>));
        let captured = Arc::clone(&seen);
        let addr = spawn_server(Arc::new(move |request: RemotingCommand| {
            *captured.lock().unwrap() = Some(request.clone());
            let mut resp = ok_response(request.opaque);
            resp.put_ext("msgId", "fake-msg-id");
            resp.put_ext("queueId", "2");
            resp.put_ext("queueOffset", "7");
            resp
        }))
        .await;

        let producer = Producer::new("test-group", vec![]).with_broker(addr);
        let mut message = Message::new("demo-topic", "hello");
        message.queue_id = 2;
        message.keys = Some("k1".into());
        message.tags = Some("tag1".into());
        let result = producer.send(message).await.unwrap();
        assert_eq!(
            result,
            SendResult {
                msg_id: "fake-msg-id".into(),
                queue_id: 2,
                queue_offset: 7,
            }
        );

        let request = seen.lock().unwrap().clone().unwrap();
        assert_eq!(request.code, request_code::SEND_MESSAGE_V2);
        let ext = request.ext_fields.as_ref().unwrap();
        assert_eq!(ext.get("a").unwrap(), "test-group");
        assert_eq!(ext.get("b").unwrap(), "demo-topic");
        assert_eq!(ext.get("e").unwrap(), "2");
        assert!(ext.get("i").unwrap().contains("KEYS\u{1}k1"));
        assert!(ext.get("i").unwrap().contains("TAGS\u{1}tag1"));
        assert_eq!(&request.body[..], b"hello");
    }

    #[tokio::test]
    async fn producer_resolves_route_from_namesrv() {
        let broker_addr = spawn_server(Arc::new(|request: RemotingCommand| {
            let mut resp = ok_response(request.opaque);
            resp.put_ext("msgId", "routed-id");
            resp.put_ext("queueId", "0");
            resp.put_ext("queueOffset", "1");
            resp
        }))
        .await;
        let route = TopicRouteData::single_broker("DefaultCluster", "broker-a", broker_addr, 4);
        let route_body = route.to_json().unwrap();
        let namesrv_addr = spawn_server(Arc::new(move |request: RemotingCommand| {
            assert_eq!(request.code, request_code::GET_ROUTEINFO_BY_TOPIC);
            ok_response(request.opaque).with_body(route_body.clone())
        }))
        .await;

        let producer = Producer::new("g", vec![namesrv_addr]);
        let result = producer
            .send(Message::new("routed-topic", "x"))
            .await
            .unwrap();
        assert_eq!(result.msg_id, "routed-id");
        assert_eq!(result.queue_offset, 1);
    }

    #[tokio::test]
    async fn consumer_pulls_and_decodes_messages() {
        let first = StoredMessage {
            msg_id: "m1".into(),
            topic: "pull-topic".into(),
            queue_id: 0,
            queue_offset: 0,
            physical_offset: 0,
            sys_flag: 0,
            flag: 0,
            born_timestamp: 1,
            born_host: [127, 0, 0, 1],
            born_port: 0,
            store_timestamp: 1,
            store_host: [127, 0, 0, 1],
            store_port: 10911,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
            body: bytes::Bytes::from_static(b"one"),
            properties: String::new(),
        };
        let second = StoredMessage {
            msg_id: "m2".into(),
            queue_offset: 1,
            body: bytes::Bytes::from_static(b"two"),
            ..first.clone()
        };
        let mut body = first.encode();
        body.extend_from_slice(&second.encode());
        let addr = spawn_server(Arc::new(move |request: RemotingCommand| {
            assert_eq!(request.code, request_code::PULL_MESSAGE);
            let mut resp = ok_response(request.opaque);
            resp.put_ext("nextBeginOffset", "2");
            resp.put_ext("minOffset", "0");
            resp.put_ext("maxOffset", "2");
            resp.with_body(body.clone())
        }))
        .await;

        let consumer = Consumer::new("cg", vec![]).with_broker(addr);
        let result = consumer.pull("pull-topic", 0, 0, 32).await.unwrap();
        assert_eq!(result.next_offset, 2);
        assert_eq!(result.max_offset, 2);
        assert_eq!(result.messages.len(), 2);
        assert_eq!(result.messages[0].msg_id, "m1");
        assert_eq!(result.messages[0].body, b"one");
        assert_eq!(result.messages[1].body, b"two");
    }

    /// An endpoint that accepts and immediately closes connections: the port
    /// stays reserved, so a parallel test cannot bind it and turn the "dead"
    /// route into a live one.
    fn dead_addr() -> (String, std::thread::JoinHandle<()>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = std::thread::spawn(move || {
            for stream in listener.incoming() {
                drop(stream);
            }
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn send_retries_after_route_refresh() {
        let broker_addr = spawn_server(Arc::new(|request: RemotingCommand| {
            let mut resp = ok_response(request.opaque);
            resp.put_ext("msgId", "retried-id");
            resp
        }))
        .await;
        let (dead, _dead_guard) = dead_addr();
        let dead_route = TopicRouteData::single_broker("c", "b", dead, 1)
            .to_json()
            .unwrap();
        let live_route = TopicRouteData::single_broker("c", "b", broker_addr, 1)
            .to_json()
            .unwrap();
        let queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&queries);
        let namesrv = spawn_server(Arc::new(move |request: RemotingCommand| {
            assert_eq!(request.code, request_code::GET_ROUTEINFO_BY_TOPIC);
            let attempt = counter.fetch_add(1, Ordering::Relaxed);
            let body = if attempt == 0 {
                dead_route.clone()
            } else {
                live_route.clone()
            };
            ok_response(request.opaque).with_body(body)
        }))
        .await;

        let producer = Producer::new("g", vec![namesrv]);
        let result = producer
            .send(Message::new("retry-topic", "x"))
            .await
            .unwrap();
        assert_eq!(result.msg_id, "retried-id");
        assert!(
            queries.load(Ordering::Relaxed) >= 2,
            "the dead route must be dropped and re-queried"
        );
    }

    #[tokio::test]
    async fn send_retries_reuse_the_same_message_id() {
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let captured = Arc::clone(&seen);
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let addr = spawn_server(Arc::new(move |request: RemotingCommand| {
            let properties = request
                .ext_fields
                .as_ref()
                .and_then(|fields| fields.get("i"))
                .cloned()
                .unwrap_or_default();
            captured.lock().unwrap().push(properties);
            let attempt = counter.fetch_add(1, Ordering::Relaxed);
            if attempt == 0 {
                RemotingCommand::response(response_code::SYSTEM_BUSY, request.opaque)
            } else {
                let mut resp = ok_response(request.opaque);
                resp.put_ext("msgId", "same-id");
                resp
            }
        }))
        .await;

        let producer = Producer::new("g", vec![]).with_broker(addr);
        let result = producer.send(Message::new("dup-topic", "x")).await.unwrap();
        assert_eq!(result.msg_id, "same-id");

        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2, "one rejected attempt plus one retry");
        let uniq_key = |properties: &str| {
            properties
                .split('\u{2}')
                .find(|pair| pair.starts_with("UNIQ_KEY\u{1}"))
                .map(str::to_string)
        };
        assert!(uniq_key(&seen[0]).is_some());
        assert_eq!(
            uniq_key(&seen[0]),
            uniq_key(&seen[1]),
            "a retry must keep the client-generated message id so the broker can dedup"
        );
    }

    #[tokio::test]
    async fn send_fails_after_all_attempts() {
        let (dead, _dead_guard) = dead_addr();
        let dead_route = TopicRouteData::single_broker("c", "b", dead, 1)
            .to_json()
            .unwrap();
        let queries = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = Arc::clone(&queries);
        let namesrv = spawn_server(Arc::new(move |request: RemotingCommand| {
            counter.fetch_add(1, Ordering::Relaxed);
            ok_response(request.opaque).with_body(dead_route.clone())
        }))
        .await;

        let producer = Producer::new("g", vec![namesrv]);
        assert!(producer
            .send(Message::new("dead-topic", "x"))
            .await
            .is_err());
        assert_eq!(
            queries.load(Ordering::Relaxed),
            SEND_ATTEMPTS,
            "one route lookup per attempt"
        );
    }
}
