//! End-to-end Remoting POP: real broker binary, send then POP/ACK/ChangeInvisible.

use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use mq_client::{invoke, Producer};
use mq_common::Message;
use mq_protocol::message::StoredMessage;
use mq_protocol::{request_code, response_code, RemotingCommand};

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "mq-rust-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn spawn_broker(dir: &std::path::Path, port: u16) -> Child {
    // Hold the admin/metrics sockets until the child is spawned so the kernel
    // cannot hand the same port to both (or to the broker port).
    // 在子进程启动前持有 admin/metrics socket，避免内核把同一端口分配给两者。
    let admin_listener = loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        if listener.local_addr().unwrap().port() != port {
            break listener;
        }
    };
    let admin_port = admin_listener.local_addr().unwrap().port();
    let metrics_listener = loop {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let candidate = listener.local_addr().unwrap().port();
        if candidate != port && candidate != admin_port {
            break listener;
        }
    };
    let metrics_port = metrics_listener.local_addr().unwrap().port();
    // Release the reservations before the child binds them.
    // 子进程绑定前释放端口预留。
    drop(admin_listener);
    drop(metrics_listener);
    let mut child = Command::new(env!("CARGO_BIN_EXE_mq-broker"))
        .arg("--listen")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--store-root")
        .arg(dir)
        .arg("--advertise-addr")
        .arg(format!("127.0.0.1:{port}"))
        .arg("--admin-listen")
        .arg(format!("127.0.0.1:{admin_port}"))
        .arg("--metrics-listen")
        .arg(format!("127.0.0.1:{metrics_port}"))
        .arg("--queues")
        .arg("18")
        .arg("--register-interval-ms")
        .arg("0")
        .arg("--trace-enabled")
        .arg("false")
        .arg("--audit-path")
        .arg(dir.join("audit.log"))
        .arg("--inbox-path")
        .arg(dir.join("inbox.log"))
        .env("MQ_POP_MAX_ATTEMPTS", "2")
        .stdout(Stdio::from(
            std::fs::File::create(dir.join("broker.out")).unwrap(),
        ))
        .stderr(Stdio::from(
            std::fs::File::create(dir.join("broker.err")).unwrap(),
        ))
        .spawn()
        .expect("spawn mq-broker");
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return child;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    let stderr = std::fs::read_to_string(dir.join("broker.err")).unwrap_or_default();
    let stdout = std::fs::read_to_string(dir.join("broker.out")).unwrap_or_default();
    panic!("broker did not start listening on {port}\nstdout:\n{stdout}\nstderr:\n{stderr}");
}

fn pop_request(group: &str, topic: &str, max: i32) -> RemotingCommand {
    pop_request_with_order(group, topic, max, false)
}

fn pop_request_with_invisible(
    group: &str,
    topic: &str,
    max: i32,
    invisible_ms: i64,
) -> RemotingCommand {
    let mut cmd = pop_request(group, topic, max);
    cmd.put_ext("invisibleTime", invisible_ms.to_string());
    cmd
}

fn pop_request_with_order(group: &str, topic: &str, max: i32, ordered: bool) -> RemotingCommand {
    let mut cmd = RemotingCommand::request(request_code::POP_MESSAGE, 1);
    cmd.put_ext("consumerGroup", group);
    cmd.put_ext("topic", topic);
    cmd.put_ext("queueId", "0");
    cmd.put_ext("maxMsgNums", max.to_string());
    cmd.put_ext("invisibleTime", "60000");
    cmd.put_ext("pollTime", "0");
    cmd.put_ext("attemptId", "");
    if ordered {
        cmd.put_ext("order", "true");
    }
    cmd
}

fn decode_messages(body: &[u8]) -> Vec<StoredMessage> {
    let mut out = Vec::new();
    let mut rest = body;
    while !rest.is_empty() {
        let (message, used) = StoredMessage::decode(rest).expect("decode pop body");
        out.push(message);
        rest = &rest[used..];
    }
    out
}

fn extra_info(message: &StoredMessage) -> String {
    let mut parts: Vec<String> = message
        .properties
        .split('\u{2}')
        .map(str::to_string)
        .collect();
    parts.retain(|part| !part.is_empty());
    for part in parts {
        if let Some((key, value)) = part.split_once('\u{1}') {
            if key == "POP_CK" {
                return value.to_string();
            }
        }
    }
    panic!("POP_CK missing from properties");
}

#[test]
fn remoting_pop_ack_and_change_invisible() {
    let dir = temp_dir("pop-e2e");
    std::fs::create_dir_all(&dir).unwrap();
    let port = free_port();
    let mut child = spawn_broker(&dir, port);
    let addr = format!("127.0.0.1:{port}");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let topic = "pop-e2e-topic";
    let producer = Producer::new("pop-e2e-producer", vec![]).with_broker(addr.clone());
    for seq in 0..3 {
        runtime
            .block_on(producer.send(Message::new(topic, format!("pop-{seq}"))))
            .unwrap();
    }

    let response = runtime
        .block_on(invoke(&addr, pop_request("pop-group", topic, 2)))
        .expect("pop");
    assert_eq!(response.code, response_code::SUCCESS);
    assert!(response
        .ext_fields
        .as_ref()
        .is_some_and(|f| f.contains_key("popTime")));
    let messages = decode_messages(&response.body);
    assert_eq!(messages.len(), 2, "POP batch should honour maxMsgNums");
    let receipt = extra_info(&messages[0]);
    assert_eq!(receipt.split(' ').count(), 8, "extraInfo fields");

    // ACK the first message.
    let mut ack = RemotingCommand::request(request_code::ACK_MESSAGE, 2);
    ack.put_ext("consumerGroup", "pop-group");
    ack.put_ext("topic", topic);
    ack.put_ext("queueId", "0");
    ack.put_ext("extraInfo", receipt);
    let ack_response = runtime.block_on(invoke(&addr, ack)).expect("ack");
    assert_eq!(ack_response.code, response_code::SUCCESS);

    // Extend the second message's invisible window and ensure it is not handed
    // out again while the third message is.
    let second = extra_info(&messages[1]);
    let mut change = RemotingCommand::request(request_code::CHANGE_MESSAGE_INVISIBLE_TIME, 3);
    change.put_ext("consumerGroup", "pop-group");
    change.put_ext("topic", topic);
    change.put_ext("queueId", "0");
    change.put_ext("extraInfo", second);
    change.put_ext("invisibleTime", "120000");
    let change_response = runtime.block_on(invoke(&addr, change)).expect("change");
    assert_eq!(change_response.code, response_code::SUCCESS);

    let response = runtime
        .block_on(invoke(&addr, pop_request("pop-group", topic, 2)))
        .expect("pop again");
    let messages = decode_messages(&response.body);
    assert_eq!(
        messages.len(),
        1,
        "only the third message should be visible"
    );
    assert_eq!(messages[0].queue_offset, 2);

    // Ordered POP must not skip the in-flight head message.
    // 顺序 POP 不得越过仍在途的队头消息。
    let ordered_topic = "pop-order-topic";
    for seq in 0..2 {
        runtime
            .block_on(producer.send(Message::new(ordered_topic, format!("ordered-{seq}"))))
            .unwrap();
    }
    let first = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_order("pop-order-group", ordered_topic, 1, true),
        ))
        .expect("ordered pop");
    let first_messages = decode_messages(&first.body);
    assert_eq!(first_messages.len(), 1);
    assert_eq!(first_messages[0].queue_offset, 0);

    let blocked = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_order("pop-order-group", ordered_topic, 1, true),
        ))
        .expect("ordered pop blocked");
    assert!(
        decode_messages(&blocked.body).is_empty(),
        "ordered POP must block behind the in-flight head"
    );

    let mut ack = RemotingCommand::request(request_code::ACK_MESSAGE, 4);
    ack.put_ext("consumerGroup", "pop-order-group");
    ack.put_ext("topic", ordered_topic);
    ack.put_ext("queueId", "0");
    ack.put_ext("extraInfo", extra_info(&first_messages[0]));
    let ack_response = runtime.block_on(invoke(&addr, ack)).expect("ack ordered");
    assert_eq!(ack_response.code, response_code::SUCCESS);

    let next = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_order("pop-order-group", ordered_topic, 1, true),
        ))
        .expect("ordered pop next");
    let next_messages = decode_messages(&next.body);
    assert_eq!(next_messages.len(), 1);
    assert_eq!(next_messages[0].queue_offset, 1);

    // POP retry/DLQ: two failed attempts hit MQ_POP_MAX_ATTEMPTS=2 and the
    // message moves to %DLQ%<group>.
    // POP 重试/DLQ：两次未 ack 达到 MQ_POP_MAX_ATTEMPTS=2，消息进入 %DLQ%<group>。
    use mq_client::Consumer;
    let dlq_topic = "pop-dlq-topic";
    let dlq_group = "pop-dlq-group";
    runtime
        .block_on(producer.send(Message::new(dlq_topic, "dlq-body")))
        .unwrap();
    let first = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_invisible(dlq_group, dlq_topic, 1, 50),
        ))
        .expect("pop first attempt");
    assert_eq!(decode_messages(&first.body).len(), 1);
    std::thread::sleep(Duration::from_millis(120));
    let second = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_invisible(dlq_group, dlq_topic, 1, 50),
        ))
        .expect("pop second attempt");
    assert_eq!(decode_messages(&second.body).len(), 1);
    // No further POP: the background reviver (1s interval) must move the
    // exhausted lease to the DLQ on its own.
    // 不再发起 POP：后台 reviver（1s 间隔）应自行把超限消息移入 DLQ。
    std::thread::sleep(Duration::from_millis(1_300));
    let consumer = Consumer::new("pop-dlq-probe", vec![]).with_broker(addr.clone());
    let dlq_messages = runtime
        .block_on(consumer.pull(&format!("%DLQ%{dlq_group}"), 0, 0, 10))
        .expect("pull dlq");
    assert_eq!(dlq_messages.messages.len(), 1);
    assert_eq!(
        String::from_utf8_lossy(&dlq_messages.messages[0].body),
        "dlq-body"
    );

    let exhausted = runtime
        .block_on(invoke(
            &addr,
            pop_request_with_invisible(dlq_group, dlq_topic, 1, 50),
        ))
        .expect("pop exhausted");
    assert!(
        decode_messages(&exhausted.body).is_empty(),
        "message at the attempt limit must leave the main queue"
    );

    // setConsumeMode admin: set POP for (topic, group) then read it back.
    // setConsumeMode 管理：设置 (topic, group) 为 POP 并读回。
    let mut create_group = RemotingCommand::request(225, 4);
    create_group.body = serde_json::to_vec(&serde_json::json!({
        "groupConfigList": [{"groupName": "pop-group"}],
    }))
    .unwrap()
    .into();
    let created = runtime
        .block_on(invoke(&addr, create_group))
        .expect("create pop group");
    assert_eq!(created.code, response_code::SUCCESS);
    let mut set_mode = RemotingCommand::request(request_code::SET_MESSAGE_REQUEST_MODE, 5);
    set_mode.body = serde_json::to_vec(&serde_json::json!({
        "topic": topic,
        "consumerGroup": "pop-group",
        "mode": "POP",
        "popShareQueueNum": 2,
    }))
    .unwrap()
    .into();
    let set_response = runtime.block_on(invoke(&addr, set_mode)).expect("set mode");
    assert_eq!(set_response.code, response_code::SUCCESS);

    let get_response = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_ALL_MESSAGE_REQUEST_MODE, 6),
        ))
        .expect("get modes");
    assert_eq!(get_response.code, response_code::SUCCESS);
    let modes: serde_json::Value = serde_json::from_slice(&get_response.body).unwrap();
    let modes = modes.as_array().expect("mode array");
    assert!(modes.iter().any(|entry| {
        entry.get("consumerGroup").and_then(|v| v.as_str()) == Some("pop-group")
            && entry.get("mode").and_then(|v| v.as_str()) == Some("POP")
    }));

    let mut retry = RemotingCommand::request(request_code::SET_MESSAGE_REQUEST_MODE, 7);
    retry.body = serde_json::to_vec(&serde_json::json!({
        "topic": "%RETRY%pop-group",
        "consumerGroup": "pop-group",
        "mode": "POP",
    }))
    .unwrap()
    .into();
    let retry_response = runtime.block_on(invoke(&addr, retry)).expect("retry topic");
    assert_eq!(retry_response.code, response_code::NO_PERMISSION);

    // GET_LITE_CLIENT_INFO reads the snapshot recorded from the ctl clientId.
    // GET_LITE_CLIENT_INFO 读取 ctl 中 clientId 记录的订阅快照。
    let mut ctl = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 30);
    ctl.body = serde_json::to_vec(&serde_json::json!({
        "subscriptionSet": [{
            "action": "COMPLETE_ADD",
            "clientId": "client-1",
            "group": "lite-client-group",
            "topic": topic,
            "liteTopicSet": ["c-lite"],
        }]
    }))
    .unwrap()
    .into();
    runtime.block_on(invoke(&addr, ctl)).expect("client ctl");
    let mut info = RemotingCommand::request(request_code::GET_LITE_CLIENT_INFO, 31);
    info.body = serde_json::to_vec(&serde_json::json!({"clientId": "client-1"}))
        .unwrap()
        .into();
    let info = runtime.block_on(invoke(&addr, info)).expect("client info");
    assert_eq!(info.code, response_code::SUCCESS);
    let info: serde_json::Value = serde_json::from_slice(&info.body).unwrap();
    assert_eq!(
        info.get("group").unwrap().as_str(),
        Some("lite-client-group")
    );
    assert_eq!(
        info.get("liteTopicSet").unwrap().as_array().unwrap(),
        &vec![serde_json::json!("c-lite")]
    );

    // LiteTopic subscription control: COMPLETE_ADD replaces the set, PARTIAL_REMOVE
    // drops one entry, COMPLETE_REMOVE clears the group.
    // LiteTopic 订阅控制：COMPLETE_ADD 替换集合、PARTIAL_REMOVE 删除单个、COMPLETE_REMOVE 清空。
    let lite_ctl = |action: &str, topics: &[&str]| -> RemotingCommand {
        let mut cmd = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 9);
        cmd.body = serde_json::to_vec(&serde_json::json!({
            "subscriptionSet": [{
                "action": action,
                "group": "lite-group",
                "topic": topic,
                "liteTopicSet": topics,
            }]
        }))
        .unwrap()
        .into();
        cmd
    };

    let ctl = runtime
        .block_on(invoke(&addr, lite_ctl("COMPLETE_ADD", &["a", "b"])))
        .expect("lite complete add");
    assert_eq!(ctl.code, response_code::SUCCESS);
    let info = runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::GET_LITE_GROUP_INFO, 10);
            cmd.body = serde_json::to_vec(&serde_json::json!({"group": "lite-group"}))
                .unwrap()
                .into();
            cmd
        }))
        .expect("lite info");
    let info: serde_json::Value = serde_json::from_slice(&info.body).unwrap();
    assert_eq!(
        info.get("liteTopicSet").unwrap().as_array().unwrap().len(),
        2
    );

    runtime
        .block_on(invoke(&addr, lite_ctl("PARTIAL_REMOVE", &["a"])))
        .expect("lite partial remove");
    let info = runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::GET_LITE_GROUP_INFO, 11);
            cmd.body = serde_json::to_vec(&serde_json::json!({"group": "lite-group"}))
                .unwrap()
                .into();
            cmd
        }))
        .expect("lite info after remove");
    let info: serde_json::Value = serde_json::from_slice(&info.body).unwrap();
    assert_eq!(
        info.get("liteTopicSet").unwrap().as_array().unwrap(),
        &vec![serde_json::json!("b")]
    );

    runtime
        .block_on(invoke(&addr, lite_ctl("COMPLETE_REMOVE", &[])))
        .expect("lite complete remove");
    let info = runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::GET_LITE_GROUP_INFO, 12);
            cmd.body = serde_json::to_vec(&serde_json::json!({"group": "lite-group"}))
                .unwrap()
                .into();
            cmd
        }))
        .expect("lite info after clear");
    let info: serde_json::Value = serde_json::from_slice(&info.body).unwrap();
    assert!(info
        .get("liteTopicSet")
        .unwrap()
        .as_array()
        .unwrap()
        .is_empty());

    // POP_LITE_MESSAGE: fan out over the group's subscribed lite topics.
    // POP_LITE_MESSAGE：按组订阅的 lite topic 展开投递。
    let lite_bind_topic = "pop-e2e-lite-topic";
    let mut create_lite = RemotingCommand::request(17, 40);
    create_lite.put_ext("topic", lite_bind_topic);
    create_lite.put_ext("perm", "6");
    create_lite.put_ext("attributes", "+message.type=LITE");
    let created = runtime
        .block_on(invoke(&addr, create_lite))
        .expect("create lite topic");
    assert_eq!(created.code, response_code::SUCCESS);
    runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 20);
            cmd.body = serde_json::to_vec(&serde_json::json!({
                "subscriptionSet": [{
                    "action": "COMPLETE_ADD",
                    "group": "lite-pop-group",
                    "topic": lite_bind_topic,
                    "liteTopicSet": ["lite-pop-a"],
                }]
            }))
            .unwrap()
            .into();
            cmd
        }))
        .expect("lite pop subscribe");
    let mut lite_pop_message = Message::new(lite_bind_topic, "lite-pop-body");
    lite_pop_message
        .properties
        .insert("__LITE_TOPIC".into(), "lite-pop-a".into());
    runtime
        .block_on(producer.send(lite_pop_message))
        .unwrap();
    let mut pop_lite = RemotingCommand::request(request_code::POP_LITE_MESSAGE, 21);
    pop_lite.put_ext("clientId", "lite-client");
    pop_lite.put_ext("consumerGroup", "lite-pop-group");
    pop_lite.put_ext("topic", lite_bind_topic);
    pop_lite.put_ext("maxMsgNum", "10");
    pop_lite.put_ext("invisibleTime", "60000");
    pop_lite.put_ext("pollTime", "0");
    pop_lite.put_ext("attemptId", "");
    let popped = runtime.block_on(invoke(&addr, pop_lite)).expect("pop lite");
    assert_eq!(popped.code, response_code::SUCCESS);
    let lite_messages = decode_messages(&popped.body);
    assert_eq!(lite_messages.len(), 1);
    assert_eq!(lite_messages[0].body.as_ref(), b"lite-pop-body");
    let lite_receipt = extra_info(&lite_messages[0]);
    let mut ack_lite = RemotingCommand::request(request_code::ACK_LITE_MESSAGE, 34);
    ack_lite.put_ext("consumerGroup", "lite-pop-group");
    ack_lite.put_ext("topic", lite_bind_topic);
    ack_lite.put_ext("liteTopic", "lite-pop-a");
    ack_lite.put_ext("extraInfo", lite_receipt);
    ack_lite.put_ext("attemptId", "");
    let ack_lite = runtime.block_on(invoke(&addr, ack_lite)).expect("ack lite");
    assert_eq!(ack_lite.code, response_code::SUCCESS);
    let mut after_ack = RemotingCommand::request(request_code::POP_LITE_MESSAGE, 35);
    after_ack.put_ext("consumerGroup", "lite-pop-group");
    after_ack.put_ext("topic", lite_bind_topic);
    after_ack.put_ext("maxMsgNum", "1");
    after_ack.put_ext("invisibleTime", "60000");
    after_ack.put_ext("pollTime", "0");
    after_ack.put_ext("attemptId", "");
    let after_ack = runtime
        .block_on(invoke(&addr, after_ack))
        .expect("pop lite after ack");
    assert!(
        decode_messages(&after_ack.body).is_empty(),
        "acked lite message must not be redelivered"
    );

    // Cross-lite merge: candidates from both lite topics are merged by store time,
    // so one busy topic cannot starve the other.
    // 跨 lite 合并：两个 lite topic 的候选按存储时间合并，避免单 topic 饥饿。
    runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 22);
            cmd.body = serde_json::to_vec(&serde_json::json!({
                "subscriptionSet": [{
                    "action": "COMPLETE_ADD",
                    "group": "lite-pop-merge",
                    "topic": lite_bind_topic,
                    "liteTopicSet": ["lite-merge-a", "lite-merge-b"],
                }]
            }))
            .unwrap()
            .into();
            cmd
        }))
        .expect("lite merge subscribe");
    let mut merge_a = Message::new(lite_bind_topic, "merge-a");
    merge_a
        .properties
        .insert("__LITE_TOPIC".into(), "lite-merge-a".into());
    runtime.block_on(producer.send(merge_a)).unwrap();
    let mut merge_b = Message::new(lite_bind_topic, "merge-b");
    merge_b
        .properties
        .insert("__LITE_TOPIC".into(), "lite-merge-b".into());
    runtime.block_on(producer.send(merge_b)).unwrap();
    let mut merge_pop = RemotingCommand::request(request_code::POP_LITE_MESSAGE, 23);
    merge_pop.put_ext("consumerGroup", "lite-pop-merge");
    merge_pop.put_ext("topic", lite_bind_topic);
    merge_pop.put_ext("maxMsgNum", "2");
    merge_pop.put_ext("invisibleTime", "60000");
    merge_pop.put_ext("pollTime", "0");
    merge_pop.put_ext("attemptId", "");
    let merged = runtime
        .block_on(invoke(&addr, merge_pop))
        .expect("merged pop lite");
    let merged_messages = decode_messages(&merged.body);
    assert_eq!(merged_messages.len(), 2);
    let bodies: Vec<String> = merged_messages
        .iter()
        .map(|message| String::from_utf8_lossy(&message.body).to_string())
        .collect();
    assert!(bodies.contains(&"merge-a".to_string()));
    assert!(bodies.contains(&"merge-b".to_string()));

    // Remoting LiteSubscriptionCtl offsetOption: PARTIAL_ADD with OFFSET=1
    // starts the LMQ group offset at 1, so only the second message is popped.
    runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 50);
            cmd.body = serde_json::to_vec(&serde_json::json!({
                "subscriptionSet": [{
                    "action": "PARTIAL_ADD",
                    "clientId": "lite-offset-client",
                    "group": "lite-offset-group",
                    "topic": lite_bind_topic,
                    "liteTopicSet": ["lite-offset-a"],
                    "offsetOption": {"type": "OFFSET", "value": 1},
                }]
            }))
            .unwrap()
            .into();
            cmd
        }))
        .expect("lite offset subscribe");
    for (index, body) in [(0, "offset-0"), (1, "offset-1")] {
        let mut message = Message::new(lite_bind_topic, body);
        message
            .properties
            .insert("__LITE_TOPIC".into(), "lite-offset-a".into());
        let _ = index;
        runtime.block_on(producer.send(message)).unwrap();
    }
    let mut offset_pop = RemotingCommand::request(request_code::POP_LITE_MESSAGE, 51);
    offset_pop.put_ext("consumerGroup", "lite-offset-group");
    offset_pop.put_ext("topic", lite_bind_topic);
    offset_pop.put_ext("maxMsgNum", "1");
    offset_pop.put_ext("invisibleTime", "60000");
    offset_pop.put_ext("pollTime", "0");
    offset_pop.put_ext("attemptId", "");
    let offset_popped = runtime
        .block_on(invoke(&addr, offset_pop))
        .expect("pop lite offset");
    let offset_messages = decode_messages(&offset_popped.body);
    assert_eq!(offset_messages.len(), 1);
    assert_eq!(offset_messages[0].body.as_ref(), b"offset-1");

    // Remoting SEND_BATCH_MESSAGE with __LITE_TOPIC: every message must also be
    // multi-dispatched to its LiteTopic LMQ queue.
    runtime
        .block_on(invoke(&addr, {
            let mut cmd = RemotingCommand::request(request_code::LITE_SUBSCRIPTION_CTL, 60);
            cmd.body = serde_json::to_vec(&serde_json::json!({
                "subscriptionSet": [{
                    "action": "COMPLETE_ADD",
                    "clientId": "lite-batch-client",
                    "group": "lite-batch-group",
                    "topic": lite_bind_topic,
                    "liteTopicSet": ["lite-batch-a"],
                }]
            }))
            .unwrap()
            .into();
            cmd
        }))
        .expect("lite batch subscribe");
    let mut batch_body = Vec::new();
    for (index, body) in ["batch-0", "batch-1"].iter().enumerate() {
        let properties = format!("__LITE_TOPIC\u{1}lite-batch-a\u{2}UNIQ_KEY\u{1}batch-lite-{index}\u{2}");
        let props = properties.as_bytes();
        let total = 22 + body.len() + props.len();
        batch_body.extend_from_slice(&(total as i32).to_be_bytes());
        batch_body.extend_from_slice(&0i32.to_be_bytes());
        batch_body.extend_from_slice(&0i32.to_be_bytes());
        batch_body.extend_from_slice(&0i32.to_be_bytes());
        batch_body.extend_from_slice(&(body.len() as i32).to_be_bytes());
        batch_body.extend_from_slice(body.as_bytes());
        batch_body.extend_from_slice(&(props.len() as i16).to_be_bytes());
        batch_body.extend_from_slice(props);
    }
    let mut batch = RemotingCommand::request(request_code::SEND_BATCH_MESSAGE, 61);
    batch.put_ext("a", "lite-batch-producer");
    batch.put_ext("b", lite_bind_topic);
    batch.put_ext("c", "TBW102");
    batch.put_ext("d", "4");
    batch.put_ext("e", "0");
    batch.put_ext("f", "0");
    batch.put_ext("g", mq_common::now_ms().to_string());
    batch.put_ext("h", "0");
    batch.put_ext("i", "");
    batch.put_ext("j", "0");
    batch.put_ext("k", "false");
    batch.put_ext("l", "0");
    batch.put_ext("m", "true");
    batch.body = bytes::Bytes::from(batch_body);
    let batch_response = runtime
        .block_on(invoke(&addr, batch))
        .expect("batch send lite");
    assert_eq!(
        batch_response.code,
        response_code::SUCCESS,
        "{:?}",
        batch_response.remark
    );
    let mut batch_pop = RemotingCommand::request(request_code::POP_LITE_MESSAGE, 62);
    batch_pop.put_ext("consumerGroup", "lite-batch-group");
    batch_pop.put_ext("topic", lite_bind_topic);
    batch_pop.put_ext("maxMsgNum", "2");
    batch_pop.put_ext("invisibleTime", "60000");
    batch_pop.put_ext("pollTime", "0");
    batch_pop.put_ext("attemptId", "");
    let batch_popped = runtime
        .block_on(invoke(&addr, batch_pop))
        .expect("pop lite batch");
    let batch_messages = decode_messages(&batch_popped.body);
    assert_eq!(batch_messages.len(), 2);
    let batch_bodies: Vec<String> = batch_messages
        .iter()
        .map(|message| String::from_utf8_lossy(&message.body).to_string())
        .collect();
    assert!(batch_bodies.contains(&"batch-0".to_string()));
    assert!(batch_bodies.contains(&"batch-1".to_string()));

    // 200074/200076: broker-wide lite info and topic -> groups reverse lookup.
    // 200074/200076：broker 级 lite 信息与 topic→groups 反查。
    let broker_info = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_BROKER_LITE_INFO, 32),
        ))
        .expect("broker lite info");
    assert_eq!(broker_info.code, response_code::SUCCESS);
    let broker_info: serde_json::Value = serde_json::from_slice(&broker_info.body).unwrap();
    assert!(broker_info
        .get("groups")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .any(|entry| entry.get("group").and_then(|v| v.as_str()) == Some("lite-client-group")));

    let mut topic_info = RemotingCommand::request(request_code::GET_LITE_TOPIC_INFO, 33);
    topic_info.body = serde_json::to_vec(&serde_json::json!({"topic": "c-lite"}))
        .unwrap()
        .into();
    let topic_info = runtime
        .block_on(invoke(&addr, topic_info))
        .expect("lite topic info");
    let topic_info: serde_json::Value = serde_json::from_slice(&topic_info.body).unwrap();
    assert!(topic_info
        .get("groups")
        .unwrap()
        .as_array()
        .unwrap()
        .iter()
        .any(|group| group.as_str() == Some("lite-client-group")));

    // LMQ storage/read: a write to %LMQ%<name> is visible through the dedicated
    // LITE_PULL_MESSAGE code (same header layout as PULL_MESSAGE).
    // LMQ 存取：写入 %LMQ%<name> 后可通过 LITE_PULL_MESSAGE 读取（头部与 PULL 相同）。
    let lmq_topic = "%LMQ%lite-a";
    runtime
        .block_on(producer.send(Message::new(lmq_topic, "lmq-body")))
        .unwrap();
    let mut lite_pull = RemotingCommand::request(request_code::LITE_PULL_MESSAGE, 14);
    lite_pull.put_ext("consumerGroup", "lite-pull-group");
    lite_pull.put_ext("topic", lmq_topic);
    lite_pull.put_ext("queueId", "0");
    lite_pull.put_ext("queueOffset", "0");
    lite_pull.put_ext("maxMsgNums", "10");
    lite_pull.put_ext("sysFlag", "0");
    lite_pull.put_ext("commitOffset", "0");
    lite_pull.put_ext("suspendTimeoutMillis", "0");
    lite_pull.put_ext("subscription", "*");
    lite_pull.put_ext("expressionType", "TAG");
    let pulled = runtime
        .block_on(invoke(&addr, lite_pull))
        .expect("lite pull");
    assert_eq!(pulled.code, response_code::SUCCESS);
    let lmq_messages = decode_messages(&pulled.body);
    assert_eq!(lmq_messages.len(), 1);
    assert_eq!(lmq_messages[0].body.as_ref(), b"lmq-body");

    // Timer admin: checkpoint is the 56-byte TimerCheckpoint layout and metrics
    // are JSON counters fed by the delayed-delivery loop.
    // 定时器管理：checkpoint 为 56 字节 TimerCheckpoint 布局，metrics 为 JSON 计数。
    let checkpoint = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_TIMER_CHECK_POINT, 24),
        ))
        .expect("timer checkpoint");
    assert_eq!(checkpoint.code, response_code::SUCCESS);
    assert_eq!(checkpoint.body.len(), 56);
    let metrics = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_TIMER_METRICS, 25),
        ))
        .expect("timer metrics");
    assert_eq!(metrics.code, response_code::SUCCESS);
    let metrics: serde_json::Value = serde_json::from_slice(&metrics.body).unwrap();
    assert!(metrics.get("timerDeliverTotal").is_some());
    assert!(metrics.get("lastReadTimeMs").is_some());
    assert_eq!(metrics.get("engine").and_then(|v| v.as_str()), Some("F"));

    // SWITCH_TIMER_ENGINE: F is the implemented engine, R is unavailable.
    let mut switch = RemotingCommand::request(request_code::SWITCH_TIMER_ENGINE, 28);
    switch.put_ext("E_T", "F");
    let switched = runtime.block_on(invoke(&addr, switch)).expect("switch F");
    assert_eq!(switched.code, response_code::SUCCESS);
    let mut switch = RemotingCommand::request(request_code::SWITCH_TIMER_ENGINE, 29);
    switch.put_ext("E_T", "R");
    let rejected = runtime.block_on(invoke(&addr, switch)).expect("switch R");
    assert_ne!(rejected.code, response_code::SUCCESS);
    assert!(rejected
        .remark
        .as_deref()
        .unwrap_or_default()
        .contains("timerRocksDBEnable"));

    // Delayed delivery: a message with __STARTDELIVERTIME is invisible until due,
    // then the delayed loop appends it and the metric advances.
    // 延迟投递：带 __STARTDELIVERTIME 的消息到期前不可见，到期后由延迟循环写入。
    let delay_topic = "pop-delay-topic";
    let mut delayed = Message::new(delay_topic, "delayed-body");
    delayed.properties.insert(
        "__STARTDELIVERTIME".to_string(),
        (mq_common::now_ms() + 300).to_string(),
    );
    runtime
        .block_on(producer.send(delayed))
        .expect("delay send");
    let delay_consumer = Consumer::new("pop-delay-probe", vec![]).with_broker(addr.clone());
    let before = runtime
        .block_on(delay_consumer.pull(delay_topic, 0, 0, 10))
        .expect("pull before due");
    assert!(
        before.messages.is_empty(),
        "delayed message must be invisible"
    );
    std::thread::sleep(Duration::from_millis(700));
    let after = runtime
        .block_on(delay_consumer.pull(delay_topic, 0, 0, 10))
        .expect("pull after due");
    assert_eq!(after.messages.len(), 1);
    assert_eq!(after.messages[0].body, b"delayed-body");
    let metrics = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_TIMER_METRICS, 27),
        ))
        .expect("timer metrics after delivery");
    let metrics: serde_json::Value = serde_json::from_slice(&metrics.body).unwrap();
    assert!(
        metrics
            .get("timerDeliverTotal")
            .and_then(|value| value.as_u64())
            .unwrap_or(0)
            >= 1
    );

    // RECALL_MESSAGE cancels a pending delayed message through its v1 handle.
    // RECALL_MESSAGE 通过 v1 句柄取消尚未到期的延迟消息。
    use base64::Engine;
    let recall_topic = "pop-recall-topic";
    let deliver_at = mq_common::now_ms() + 2_000;
    let mut delayed = Message::new(recall_topic, "recall-body");
    delayed
        .properties
        .insert("__STARTDELIVERTIME".to_string(), deliver_at.to_string());
    let sent = runtime
        .block_on(producer.send(delayed))
        .expect("delayed send");
    let raw_handle = format!("v1 {recall_topic} mq-broker {deliver_at} {}", sent.msg_id);
    let recall_handle = base64::engine::general_purpose::URL_SAFE.encode(raw_handle.as_bytes());
    let mut recall = RemotingCommand::request(request_code::RECALL_MESSAGE, 26);
    recall.put_ext("producerGroup", "pop-recall-producer");
    recall.put_ext("topic", recall_topic);
    recall.put_ext("recallHandle", recall_handle);
    let recalled = runtime.block_on(invoke(&addr, recall)).expect("recall");
    assert_eq!(recalled.code, response_code::SUCCESS);
    std::thread::sleep(Duration::from_millis(2_200));
    let consumer = Consumer::new("pop-recall-probe", vec![]).with_broker(addr.clone());
    let after = runtime
        .block_on(consumer.pull(recall_topic, 0, 0, 10))
        .expect("pull recall topic");
    assert!(
        after.messages.is_empty(),
        "recalled delayed message must not be delivered"
    );

    // 343/345: consumer topic/subscription queries.
    let mut topics = RemotingCommand::request(request_code::QUERY_TOPICS_BY_CONSUMER, 74);
    topics.put_ext("consumerGroup", "pop-group");
    let topics = runtime.block_on(invoke(&addr, topics)).expect("query topics");
    assert_eq!(topics.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&topics.body).contains("topicList"));
    let mut sub = RemotingCommand::request(request_code::QUERY_SUBSCRIPTION_BY_CONSUMER, 75);
    sub.put_ext("consumerGroup", "pop-group");
    sub.put_ext("topic", "pop-topic");
    let sub = runtime.block_on(invoke(&addr, sub)).expect("query subscription");
    assert_eq!(sub.code, response_code::SUBSCRIPTION_GROUP_NOT_EXIST);

    // 200056: POP rollback is a no-op FS transfer in this broker.
    let rollback = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::POP_ROLLBACK, 91),
        ))
        .expect("pop rollback");
    assert_eq!(rollback.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&rollback.body).contains("backend"));

    // 200052/200075: peek a stored message and lite parent topic info.
    let mut peek = RemotingCommand::request(request_code::PEEK_MESSAGE, 89);
    peek.put_ext("topic", "pop-e2e-topic");
    peek.put_ext("queueId", "0");
    peek.put_ext("queueOffset", "0");
    let peek = runtime.block_on(invoke(&addr, peek)).expect("peek message");
    assert_eq!(peek.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&peek.body).contains("msgId"));
    let mut parent = RemotingCommand::request(request_code::GET_PARENT_TOPIC_INFO, 90);
    parent.put_ext("bindTopic", "parent-topic");
    parent.put_ext("liteTopic", "lite-a");
    let parent = runtime.block_on(invoke(&addr, parent)).expect("parent topic");
    assert_eq!(parent.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&parent.body).contains("parentTopic"));

    // 200073/200079: lite unsubscribe and dispatch trigger.
    let mut unsubscribe = RemotingCommand::request(request_code::NOTIFY_UNSUBSCRIBE_LITE, 87);
    unsubscribe.put_ext("group", "lite-group");
    unsubscribe.put_ext("bindTopic", "lite-bind");
    unsubscribe.put_ext("liteTopic", "lite-a");
    assert_eq!(
        runtime.block_on(invoke(&addr, unsubscribe)).expect("lite unsubscribe").code,
        response_code::SUCCESS
    );
    let mut trigger = RemotingCommand::request(request_code::TRIGGER_LITE_DISPATCH, 88);
    trigger.put_ext("group", "lite-group");
    trigger.put_ext("bindTopic", "lite-bind");
    let trigger = runtime.block_on(invoke(&addr, trigger)).expect("lite trigger");
    assert_eq!(trigger.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&trigger.body).contains("liteTopics"));

    // 354/355: RocksDB backend status is explicitly disabled.
    let progress = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::CHECK_ROCKSDB_CQ_WRITE_PROGRESS, 85),
        ))
        .expect("rocksdb progress");
    assert_eq!(progress.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&progress.body).contains("rocksdbCQEnable"));
    let exported = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::EXPORT_ROCKSDB_CONFIG_TO_JSON, 86),
        ))
        .expect("rocksdb config");
    assert_eq!(exported.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&exported.body).contains("file"));

    // 2001/2003/2004: cold-data flow control and commitlog read mode.
    let mut update = RemotingCommand::request(request_code::UPDATE_COLD_DATA_FLOW_CTR_CONFIG, 82);
    update.body = bytes::Bytes::from_static(b"{\"threshold\":123}");
    assert_eq!(
        runtime.block_on(invoke(&addr, update)).expect("cold update").code,
        response_code::SUCCESS
    );
    let info = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_COLD_DATA_FLOW_CTR_INFO, 83),
        ))
        .expect("cold info");
    assert_eq!(info.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&info.body).contains("123"));
    let mut mode = RemotingCommand::request(request_code::SET_COMMITLOG_READ_MODE, 84);
    mode.put_ext("mode", "file");
    assert_eq!(
        runtime.block_on(invoke(&addr, mode)).expect("read mode").code,
        response_code::SUCCESS
    );

    // 1004/1005: controller replica and metadata info.
    let replicas = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::CONTROLLER_GET_REPLICA_INFO, 80),
        ))
        .expect("controller replicas");
    assert_eq!(replicas.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&replicas.body).contains("epoch"));
    let metadata = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::CONTROLLER_GET_METADATA_INFO, 81),
        ))
        .expect("controller metadata");
    assert_eq!(metadata.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&metadata.body).contains("brokerName"));

    // 901/907: broker member group and HA status.
    let member = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_BROKER_MEMBER_GROUP, 77),
        ))
        .expect("broker member group");
    assert_eq!(member.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&member.body).contains("brokerName"));
    let ha = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_BROKER_HA_STATUS, 78),
        ))
        .expect("broker ha status");
    assert_eq!(ha.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&ha.body).contains("role"));

    // 3005: read-only auth user listing (no ACL policy -> empty accounts).
    let users = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::AUTH_LIST_USER, 76),
        ))
        .expect("auth list users");
    assert_eq!(users.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&users.body).contains("accounts"));
    let acls = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::AUTH_LIST_ACL, 79),
        ))
        .expect("auth list acl");
    assert_eq!(acls.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&acls.body).contains("accounts"));

    // 351/352: topic and subscription-group config are queryable.
    let mut topic_cfg = RemotingCommand::request(request_code::GET_TOPIC_CONFIG, 72);
    topic_cfg.put_ext("topic", "pop-topic");
    let topic_cfg = runtime.block_on(invoke(&addr, topic_cfg)).expect("topic config");
    assert_eq!(topic_cfg.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&topic_cfg.body).contains("topicName"));
    let mut group_cfg = RemotingCommand::request(request_code::GET_SUBSCRIPTIONGROUP_CONFIG, 73);
    group_cfg.put_ext("consumerGroup", "pop-group");
    let group_cfg = runtime.block_on(invoke(&addr, group_cfg)).expect("group config");
    assert_eq!(group_cfg.code, response_code::SUCCESS);
    assert!(String::from_utf8_lossy(&group_cfg.body).contains("groupName"));

    // BATCH_ACK_MESSAGE: ack three POP offsets with one word (bits 0..2).
    // BATCH_ACK_MESSAGE：用一个 word 的 bit0..2 批量确认 3 个 POP 位点。
    let batch_topic = "batch-ack-topic";
    for seq in 0..3 {
        runtime
            .block_on(producer.send(Message::new(batch_topic, format!("batch-{seq}"))))
            .unwrap();
    }
    let popped = runtime
        .block_on(invoke(
            &addr,
            pop_request("batch-ack-group", batch_topic, 3),
        ))
        .expect("batch pop");
    assert_eq!(decode_messages(&popped.body).len(), 3);
    let mut batch = RemotingCommand::request(request_code::BATCH_ACK_MESSAGE, 40);
    batch.body = serde_json::to_vec(&serde_json::json!({
        "brokerName": "mq-broker",
        "acks": [{
            "consumerGroup": "batch-ack-group",
            "topic": batch_topic,
            "queueId": 0,
            "startOffset": 0,
            "bitSet": {"words": [7u64]},
        }]
    }))
    .unwrap()
    .into();
    let batch = runtime.block_on(invoke(&addr, batch)).expect("batch ack");
    assert_eq!(batch.code, response_code::SUCCESS);
    let after = runtime
        .block_on(invoke(
            &addr,
            pop_request("batch-ack-group", batch_topic, 3),
        ))
        .expect("pop after batch ack");
    assert!(
        decode_messages(&after.body).is_empty(),
        "batch acked offsets must not be redelivered"
    );

    // Restart the broker on the same store root: the mode must be reloaded from
    // broker-kv.json.
    // 使用同一存储目录重启 broker：模式应从 broker-kv.json 恢复。
    let _ = child.kill();
    let _ = child.wait();
    child = spawn_broker(&dir, port);
    let reloaded = runtime
        .block_on(invoke(
            &addr,
            RemotingCommand::request(request_code::GET_ALL_MESSAGE_REQUEST_MODE, 8),
        ))
        .expect("get modes after restart");
    assert_eq!(reloaded.code, response_code::SUCCESS);
    let modes: serde_json::Value = serde_json::from_slice(&reloaded.body).unwrap();
    assert!(
        modes.as_array().expect("mode array").iter().any(|entry| {
            entry.get("consumerGroup").and_then(|v| v.as_str()) == Some("pop-group")
                && entry.get("mode").and_then(|v| v.as_str()) == Some("POP")
        }),
        "consume mode must survive a broker restart"
    );

    let _ = child.kill();
    let _ = child.wait();
    let _ = std::fs::remove_dir_all(&dir);
}
