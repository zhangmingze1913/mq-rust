//! Typed views over RocketMQ Remoting `extFields`.
//!
//! RocketMQ sends request headers as a flat map of strings inside the JSON
//! header. V1 uses human-readable names; V2 (`SEND_MESSAGE_V2`, code 310) uses
//! single-letter aliases to save bytes. Both are supported here.

use mq_common::{MqError, Result};
use std::collections::BTreeMap;

type Ext<'a> = Option<&'a BTreeMap<String, String>>;

fn get<'a>(ext: Ext<'a>, key: &str) -> Result<&'a str> {
    ext.and_then(|m| m.get(key))
        .map(String::as_str)
        .ok_or_else(|| MqError::Protocol(format!("missing ext field {key}")))
}

fn opt<'a>(ext: Ext<'a>, key: &str) -> Option<&'a str> {
    ext.and_then(|m| m.get(key)).map(String::as_str)
}

fn get_i32(ext: Ext<'_>, key: &str) -> Result<i32> {
    get(ext, key)?
        .parse()
        .map_err(|e| MqError::Protocol(format!("bad i32 {key}: {e}")))
}

fn get_i64(ext: Ext<'_>, key: &str) -> Result<i64> {
    get(ext, key)?
        .parse()
        .map_err(|e| MqError::Protocol(format!("bad i64 {key}: {e}")))
}

fn opt_i32(ext: Ext<'_>, key: &str) -> Result<Option<i32>> {
    match opt(ext, key) {
        Some(v) if !v.is_empty() => v
            .parse()
            .map(Some)
            .map_err(|e| MqError::Protocol(format!("bad i32 {key}: {e}"))),
        _ => Ok(None),
    }
}

fn get_bool(ext: Ext<'_>, key: &str) -> bool {
    matches!(opt(ext, key), Some("true") | Some("1"))
}

#[derive(Clone, Debug)]
pub struct SendMessageRequest {
    pub producer_group: String,
    pub topic: String,
    pub default_topic: String,
    pub default_topic_queue_nums: i32,
    pub queue_id: i32,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub flag: i32,
    pub properties: String,
    pub reconsume_times: i32,
    pub unit_mode: bool,
    pub batch: bool,
    pub max_reconsume_times: Option<i32>,
    pub broker_name: Option<String>,
}

impl SendMessageRequest {
    /// `v2 = true` for code 310; `false` for code 10.
    pub fn from_ext(ext: Ext<'_>, v2: bool) -> Result<Self> {
        if v2 {
            Ok(Self {
                producer_group: get(ext, "a")?.to_string(),
                topic: get(ext, "b")?.to_string(),
                default_topic: opt(ext, "c").unwrap_or_default().to_string(),
                default_topic_queue_nums: opt_i32(ext, "d")?.unwrap_or(0),
                queue_id: get_i32(ext, "e")?,
                sys_flag: get_i32(ext, "f")?,
                born_timestamp: get_i64(ext, "g")?,
                flag: get_i32(ext, "h")?,
                properties: opt(ext, "i").unwrap_or_default().to_string(),
                reconsume_times: opt_i32(ext, "j")?.unwrap_or(0),
                unit_mode: get_bool(ext, "k"),
                batch: get_bool(ext, "m"),
                max_reconsume_times: opt_i32(ext, "l")?,
                broker_name: opt(ext, "n").map(str::to_string),
            })
        } else {
            Ok(Self {
                producer_group: get(ext, "producerGroup")?.to_string(),
                topic: get(ext, "topic")?.to_string(),
                default_topic: opt(ext, "defaultTopic").unwrap_or_default().to_string(),
                default_topic_queue_nums: opt_i32(ext, "defaultTopicQueueNums")?.unwrap_or(0),
                queue_id: get_i32(ext, "queueId")?,
                sys_flag: get_i32(ext, "sysFlag")?,
                born_timestamp: get_i64(ext, "bornTimestamp")?,
                flag: get_i32(ext, "flag")?,
                properties: opt(ext, "properties").unwrap_or_default().to_string(),
                reconsume_times: opt_i32(ext, "reconsumeTimes")?.unwrap_or(0),
                unit_mode: get_bool(ext, "unitMode"),
                batch: get_bool(ext, "batch"),
                max_reconsume_times: opt_i32(ext, "maxReconsumeTimes")?,
                broker_name: opt(ext, "bname").map(str::to_string),
            })
        }
    }
}

/// Minimal SEND fields consumed by the broker hot path. Numeric/required
/// fields are validated exactly like [`SendMessageRequest::from_ext`], but
/// unused producer/default-topic/broker metadata is not cloned per message.
#[derive(Clone, Debug)]
pub struct SendMessageFields {
    pub topic: String,
    pub queue_id: i32,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub flag: i32,
    pub properties: String,
    pub reconsume_times: i32,
}

impl SendMessageFields {
    pub fn from_ext(ext: Ext<'_>, v2: bool) -> Result<Self> {
        if v2 {
            let _producer_group = get(ext, "a")?;
            let _default_topic_queues = opt_i32(ext, "d")?;
            let _max_reconsume_times = opt_i32(ext, "l")?;
            Ok(Self {
                topic: get(ext, "b")?.to_string(),
                queue_id: get_i32(ext, "e")?,
                sys_flag: get_i32(ext, "f")?,
                born_timestamp: get_i64(ext, "g")?,
                flag: get_i32(ext, "h")?,
                properties: opt(ext, "i").unwrap_or_default().to_string(),
                reconsume_times: opt_i32(ext, "j")?.unwrap_or(0),
            })
        } else {
            let _producer_group = get(ext, "producerGroup")?;
            let _default_topic_queues = opt_i32(ext, "defaultTopicQueueNums")?;
            let _max_reconsume_times = opt_i32(ext, "maxReconsumeTimes")?;
            Ok(Self {
                topic: get(ext, "topic")?.to_string(),
                queue_id: get_i32(ext, "queueId")?,
                sys_flag: get_i32(ext, "sysFlag")?,
                born_timestamp: get_i64(ext, "bornTimestamp")?,
                flag: get_i32(ext, "flag")?,
                properties: opt(ext, "properties").unwrap_or_default().to_string(),
                reconsume_times: opt_i32(ext, "reconsumeTimes")?.unwrap_or(0),
            })
        }
    }

    /// Owned fast path: validate exactly like `from_ext`, then move topic and
    /// properties out of the decoded extFields map instead of cloning them.
    pub fn from_ext_owned(
        ext: &mut Option<BTreeMap<String, String>>,
        v2: bool,
    ) -> Result<Self> {
        if v2 {
            let (queue_id, sys_flag, born_timestamp, flag, reconsume_times) = {
                let fields: &BTreeMap<String, String> = ext
                    .as_ref()
                    .ok_or_else(|| MqError::Protocol("missing ext field a".into()))?;
                let fields = Some(fields);
                let _producer_group = get(fields, "a")?;
                let _default_topic_queues = opt_i32(fields, "d")?;
                let _max_reconsume_times = opt_i32(fields, "l")?;
                let _topic = get(fields, "b")?;
                let queue_id = get_i32(fields, "e")?;
                let sys_flag = get_i32(fields, "f")?;
                let born_timestamp = get_i64(fields, "g")?;
                let flag = get_i32(fields, "h")?;
                let reconsume_times = opt_i32(fields, "j")?.unwrap_or(0);
                (queue_id, sys_flag, born_timestamp, flag, reconsume_times)
            };
            let fields = ext.as_mut().expect("validated non-empty extFields");
            let topic = fields
                .remove("b")
                .ok_or_else(|| MqError::Protocol("missing ext field b".into()))?;
            Ok(Self {
                topic,
                queue_id,
                sys_flag,
                born_timestamp,
                flag,
                properties: fields.remove("i").unwrap_or_default(),
                reconsume_times,
            })
        } else {
            let (queue_id, sys_flag, born_timestamp, flag, reconsume_times) = {
                let fields: &BTreeMap<String, String> = ext
                    .as_ref()
                    .ok_or_else(|| {
                        MqError::Protocol("missing ext field producerGroup".into())
                    })?;
                let fields = Some(fields);
                let _producer_group = get(fields, "producerGroup")?;
                let _default_topic_queues = opt_i32(fields, "defaultTopicQueueNums")?;
                let _max_reconsume_times = opt_i32(fields, "maxReconsumeTimes")?;
                let _topic = get(fields, "topic")?;
                let queue_id = get_i32(fields, "queueId")?;
                let sys_flag = get_i32(fields, "sysFlag")?;
                let born_timestamp = get_i64(fields, "bornTimestamp")?;
                let flag = get_i32(fields, "flag")?;
                let reconsume_times = opt_i32(fields, "reconsumeTimes")?.unwrap_or(0);
                (queue_id, sys_flag, born_timestamp, flag, reconsume_times)
            };
            let fields = ext.as_mut().expect("validated non-empty extFields");
            let topic = fields
                .remove("topic")
                .ok_or_else(|| MqError::Protocol("missing ext field topic".into()))?;
            Ok(Self {
                topic,
                queue_id,
                sys_flag,
                born_timestamp,
                flag,
                properties: fields.remove("properties").unwrap_or_default(),
                reconsume_times,
            })
        }
    }
}

#[derive(Clone, Debug)]
pub struct SendMessageResponse {
    pub msg_id: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub transaction_id: Option<String>,
}

impl SendMessageResponse {
    pub fn apply(&self, cmd: &mut super::RemotingCommand) {
        cmd.put_ext("msgId", self.msg_id.clone());
        cmd.put_ext("queueId", self.queue_id.to_string());
        cmd.put_ext("queueOffset", self.queue_offset.to_string());
        if let Some(tx) = &self.transaction_id {
            cmd.put_ext("transactionId", tx.clone());
        }
    }

    /// Consume the response, moving `msg_id`/`transaction_id` into the ext map
    /// instead of cloning them on the SEND hot path.
    pub fn apply_owned(self, cmd: &mut super::RemotingCommand) {
        let Self {
            msg_id,
            queue_id,
            queue_offset,
            transaction_id,
        } = self;
        let ext = &mut cmd.fast_response_ext;
        ext.reserve(3 + usize::from(transaction_id.is_some()));
        ext.push(("msgId", msg_id));
        ext.push(("queueId", queue_id.to_string()));
        ext.push(("queueOffset", queue_offset.to_string()));
        if let Some(tx) = transaction_id {
            ext.push(("transactionId", tx));
        }
    }
}

#[derive(Clone, Debug)]
pub struct PullMessageRequest {
    pub consumer_group: String,
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub max_msg_nums: i32,
    pub sys_flag: i32,
    pub commit_offset: i64,
    pub suspend_timeout_millis: i64,
    pub subscription: Option<String>,
    pub sub_version: i64,
    pub expression_type: Option<String>,
}

impl PullMessageRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            consumer_group: get(ext, "consumerGroup")?.to_string(),
            topic: get(ext, "topic")?.to_string(),
            queue_id: get_i32(ext, "queueId")?,
            queue_offset: get_i64(ext, "queueOffset")?,
            max_msg_nums: get_i32(ext, "maxMsgNums")?,
            sys_flag: get_i32(ext, "sysFlag")?,
            commit_offset: get_i64(ext, "commitOffset").unwrap_or(0),
            suspend_timeout_millis: get_i64(ext, "suspendTimeoutMillis").unwrap_or(0),
            subscription: opt(ext, "subscription").map(str::to_string),
            sub_version: get_i64(ext, "subVersion").unwrap_or(0),
            expression_type: opt(ext, "expressionType").map(str::to_string),
        })
    }
}

#[derive(Clone, Debug)]
pub struct PullMessageResponse {
    pub suggest_which_broker_id: i64,
    pub next_begin_offset: i64,
    pub min_offset: i64,
    pub max_offset: i64,
}

impl PullMessageResponse {
    pub fn apply(&self, cmd: &mut super::RemotingCommand) {
        cmd.put_ext(
            "suggestWhichBrokerId",
            self.suggest_which_broker_id.to_string(),
        );
        cmd.put_ext("nextBeginOffset", self.next_begin_offset.to_string());
        cmd.put_ext("minOffset", self.min_offset.to_string());
        cmd.put_ext("maxOffset", self.max_offset.to_string());
    }
}

#[derive(Clone, Debug)]
pub struct QueryMessageRequest {
    pub topic: String,
    pub key: String,
    pub max_num: i32,
    pub begin_timestamp: i64,
    pub end_timestamp: i64,
}

impl QueryMessageRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            topic: get(ext, "topic")?.to_string(),
            key: opt(ext, "key").unwrap_or("").to_string(),
            max_num: get_i32(ext, "maxNum").unwrap_or(32),
            begin_timestamp: get_i64(ext, "beginTimestamp").unwrap_or(0),
            end_timestamp: get_i64(ext, "endTimestamp").unwrap_or(0),
        })
    }
}

#[derive(Clone, Debug, Default)]
pub struct QueryMessageResponse {
    pub index_last_update_phy_offset: i64,
    pub index_last_update_timestamp: i64,
}

impl QueryMessageResponse {
    pub fn apply(&self, cmd: &mut super::RemotingCommand) {
        cmd.put_ext(
            "indexLastUpdatePhyoffset",
            self.index_last_update_phy_offset.to_string(),
        );
        cmd.put_ext(
            "indexLastUpdateTimestamp",
            self.index_last_update_timestamp.to_string(),
        );
    }
}

#[derive(Clone, Debug)]
pub struct QueryConsumerOffsetRequest {
    pub consumer_group: String,
    pub topic: String,
    pub queue_id: i32,
}

impl QueryConsumerOffsetRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            consumer_group: get(ext, "consumerGroup")?.to_string(),
            topic: get(ext, "topic")?.to_string(),
            queue_id: get_i32(ext, "queueId")?,
        })
    }
}

#[derive(Clone, Debug)]
pub struct GetMaxOffsetRequest {
    pub topic: String,
    pub queue_id: i32,
}

impl GetMaxOffsetRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            topic: get(ext, "topic")?.to_string(),
            queue_id: get_i32(ext, "queueId")?,
        })
    }
}

/// `SEARCH_OFFSET_BY_TIMESTAMP` (29) request header (RocketMQ
/// `SearchOffsetRequestHeader`).
#[derive(Clone, Debug)]
pub struct SearchOffsetRequest {
    pub topic: String,
    pub queue_id: i32,
    pub timestamp: i64,
}

impl SearchOffsetRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            topic: get(ext, "topic")?.to_string(),
            queue_id: get_i32(ext, "queueId")?,
            timestamp: get_i64(ext, "timestamp")?,
        })
    }
}

/// `SEARCH_OFFSET_BY_TIMESTAMP` response header: the queue offset of the first
/// message whose store time is >= the requested timestamp.
#[derive(Clone, Debug, Default)]
pub struct SearchOffsetResponse {
    pub offset: i64,
}

impl SearchOffsetResponse {
    pub fn apply(&self, cmd: &mut super::RemotingCommand) {
        cmd.put_ext("offset", self.offset.to_string());
    }
}

/// `GET_EARLIEST_MSG_STORETIME` (32) request header.
#[derive(Clone, Debug)]
pub struct EarliestStoreTimeRequest {
    pub topic: String,
    pub queue_id: i32,
}

impl EarliestStoreTimeRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            topic: get(ext, "topic")?.to_string(),
            queue_id: get_i32(ext, "queueId")?,
        })
    }
}

/// `GET_EARLIEST_MSG_STORETIME` response header; `-1` means "no message".
#[derive(Clone, Debug, Default)]
pub struct EarliestStoreTimeResponse {
    pub timestamp: i64,
}

impl EarliestStoreTimeResponse {
    pub fn apply(&self, cmd: &mut super::RemotingCommand) {
        cmd.put_ext("timestamp", self.timestamp.to_string());
    }
}

/// `VIEW_MESSAGE_BY_ID` (33) request header. 4.9.x sends the message's physical
/// commitlog offset (`MixAll.decodeMessageId` of the offset msgId).
#[derive(Clone, Debug)]
pub struct ViewMessageRequest {
    pub offset: i64,
}

impl ViewMessageRequest {
    pub fn from_ext(ext: Ext<'_>) -> Result<Self> {
        Ok(Self {
            offset: get_i64(ext, "offset")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{response_code, RemotingCommand};

    fn v2_map() -> BTreeMap<String, String> {
        [
            ("a", "producer-group"),
            ("b", "orders"),
            ("c", "TBW102"),
            ("d", "8"),
            ("e", "3"),
            ("f", "0"),
            ("g", "1700000000000"),
            ("h", "0"),
            ("i", "KEYS\u{1}order-1\u{2}"),
            ("j", "0"),
            ("k", "false"),
            ("m", "false"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
    }

    #[test]
    fn parses_send_message_v2() {
        let m = v2_map();
        let req = SendMessageRequest::from_ext(Some(&m), true).unwrap();
        assert_eq!(req.topic, "orders");
        assert_eq!(req.queue_id, 3);
        assert_eq!(req.properties, "KEYS\u{1}order-1\u{2}");
    }

    #[test]
    fn parses_send_message_v1() {
        let m: BTreeMap<String, String> = [
            ("producerGroup", "g"),
            ("topic", "orders"),
            ("queueId", "1"),
            ("sysFlag", "0"),
            ("bornTimestamp", "1"),
            ("flag", "0"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
        let req = SendMessageRequest::from_ext(Some(&m), false).unwrap();
        assert_eq!(req.topic, "orders");
        assert_eq!(req.queue_id, 1);
    }

    #[test]
    fn lightweight_send_fields_match_full_parser_and_validation() {
        let m = v2_map();
        let full = SendMessageRequest::from_ext(Some(&m), true).unwrap();
        let light = SendMessageFields::from_ext(Some(&m), true).unwrap();
        assert_eq!(light.topic, full.topic);
        assert_eq!(light.queue_id, full.queue_id);
        assert_eq!(light.sys_flag, full.sys_flag);
        assert_eq!(light.born_timestamp, full.born_timestamp);
        assert_eq!(light.flag, full.flag);
        assert_eq!(light.properties, full.properties);
        assert_eq!(light.reconsume_times, full.reconsume_times);

        let mut bad = m.clone();
        bad.insert("d".to_string(), "not-an-int".to_string());
        assert!(SendMessageRequest::from_ext(Some(&bad), true).is_err());
        assert!(SendMessageFields::from_ext(Some(&bad), true).is_err());

        let mut missing_group = m;
        missing_group.remove("a");
        assert!(SendMessageRequest::from_ext(Some(&missing_group), true).is_err());
        assert!(SendMessageFields::from_ext(Some(&missing_group), true).is_err());
    }

    #[test]
    fn owned_send_fields_match_full_parser_and_move_strings() {
        let m = v2_map();
        let full = SendMessageRequest::from_ext(Some(&m), true).unwrap();
        let mut owned = Some(m);
        let light = SendMessageFields::from_ext_owned(&mut owned, true).unwrap();
        assert_eq!(light.topic, full.topic);
        assert_eq!(light.queue_id, full.queue_id);
        assert_eq!(light.sys_flag, full.sys_flag);
        assert_eq!(light.born_timestamp, full.born_timestamp);
        assert_eq!(light.flag, full.flag);
        assert_eq!(light.properties, full.properties);
        assert_eq!(light.reconsume_times, full.reconsume_times);
        let remaining = owned.unwrap();
        assert!(!remaining.contains_key("b"));
        assert!(!remaining.contains_key("i"));
        assert!(remaining.contains_key("a"));
    }

    fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn parses_search_offset_request() {
        let m = map(&[
            ("topic", "orders"),
            ("queueId", "3"),
            ("timestamp", "1700000000123"),
        ]);
        let req = SearchOffsetRequest::from_ext(Some(&m)).unwrap();
        assert_eq!(req.topic, "orders");
        assert_eq!(req.queue_id, 3);
        assert_eq!(req.timestamp, 1_700_000_000_123);
        let mut cmd = RemotingCommand::response(response_code::SUCCESS, 7);
        SearchOffsetResponse { offset: 42 }.apply(&mut cmd);
        assert_eq!(cmd.ext("offset"), Some("42"));
    }

    #[test]
    fn parses_earliest_store_time_and_view_message() {
        let m = map(&[("topic", "orders"), ("queueId", "0")]);
        let req = EarliestStoreTimeRequest::from_ext(Some(&m)).unwrap();
        assert_eq!((req.topic.as_str(), req.queue_id), ("orders", 0));
        let mut cmd = RemotingCommand::response(response_code::SUCCESS, 1);
        EarliestStoreTimeResponse { timestamp: -1 }.apply(&mut cmd);
        assert_eq!(cmd.ext("timestamp"), Some("-1"));

        let m = map(&[("offset", "1234567890")]);
        assert_eq!(
            ViewMessageRequest::from_ext(Some(&m)).unwrap().offset,
            1_234_567_890
        );
    }
}
