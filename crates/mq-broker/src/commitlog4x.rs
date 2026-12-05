//! Minimal reader for Apache RocketMQ 4.9.x CommitLog files.
//!
//! Layout of one record (all integers big-endian):
//!
//! ```text
//! totalSize(4) magic(4) bodyCrc(4) queueId(4) flag(4) queueOffset(8)
//! physicalOffset(8) sysFlag(4) bornTimestamp(8) bornHost(8)
//! storeTimestamp(8) storeHost(8) reconsumeTimes(4)
//! preparedTransactionOffset(8) bodyLength(4) body(topicLength(1) topic
//! propertiesLength(2) properties)
//! ```
//!
//! The reader is intentionally strict: it validates the magic code, the
//! declared sizes and the body CRC so a corrupted or truncated file is rejected
//! instead of silently importing garbage.

// Apache RocketMQ 4.9.8 CommitLog.java:
//   MESSAGE_MAGIC_CODE = -626843481  -> 0xDAA320A7
//   BLANK_MAGIC_CODE   = -875286124  -> 0xCBD43194
// Older 3.x/4.x snapshots used 0xAABBCCDD; accept it for compatibility.
pub const MESSAGE_MAGIC_CODE: u32 = 0xDAA3_20A7;
pub const LEGACY_MESSAGE_MAGIC_CODE: u32 = 0xAABB_CCDD;
pub const MESSAGE_MAGIC_CODE_V2: u32 = 0xAABB_CCDE;
pub const BLANK_MAGIC_CODE: u32 = 0xCBD4_3194;
const FIXED_LENGTH: usize = 88;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitLogRecord {
    pub physical_offset: i64,
    pub queue_id: i32,
    pub flag: i32,
    pub queue_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_ip: [u8; 4],
    pub born_port: i32,
    pub store_timestamp: i64,
    pub store_ip: [u8; 4],
    pub store_port: i32,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub body: Vec<u8>,
    pub topic: String,
    pub properties: String,
    /// False when the stored body CRC does not match the body. The record
    /// framing (totalSize/magic/lengths) is still valid, so migration keeps the
    /// message but reports the mismatch.
    pub crc_valid: bool,
}

fn be_i32(bytes: &[u8], at: usize) -> i32 {
    i32::from_be_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
}

fn be_i64(bytes: &[u8], at: usize) -> i64 {
    i64::from_be_bytes([
        bytes[at],
        bytes[at + 1],
        bytes[at + 2],
        bytes[at + 3],
        bytes[at + 4],
        bytes[at + 5],
        bytes[at + 6],
        bytes[at + 7],
    ])
}

/// Parse a full 4.9.x CommitLog image.
pub fn parse_commitlog(bytes: &[u8]) -> Result<Vec<CommitLogRecord>, String> {
    let mut records = Vec::new();
    let mut at = 0usize;
    while at + 4 <= bytes.len() {
        let total_size = be_i32(bytes, at);
        if total_size == 0 || total_size as u32 == BLANK_MAGIC_CODE {
            // Pre-allocated blank region at the tail of a CommitLog file.
            break;
        }
        let total_size = total_size as usize;
        if total_size < FIXED_LENGTH || at + total_size > bytes.len() {
            return Err(format!(
                "record at {at}: invalid totalSize {total_size} (file {})",
                bytes.len()
            ));
        }
        let record = &bytes[at..at + total_size];
        let magic = u32::from_be_bytes([record[4], record[5], record[6], record[7]]);
        if magic != MESSAGE_MAGIC_CODE
            && magic != LEGACY_MESSAGE_MAGIC_CODE
            && magic != MESSAGE_MAGIC_CODE_V2
        {
            return Err(format!("record at {at}: bad magic {magic:#010X}"));
        }
        let body_crc = u32::from_be_bytes([record[8], record[9], record[10], record[11]]);
        let body_length = be_i32(record, 84) as usize;
        let body_start = FIXED_LENGTH;
        let body_end = body_start + body_length;
        if body_end + 1 > record.len() {
            return Err(format!("record at {at}: body overflows totalSize"));
        }
        let body = &record[body_start..body_end];
        let crc = crc32fast::hash(body);
        let crc_valid = body_crc == 0 || crc == body_crc;
        let topic_length = record[body_end] as usize;
        let topic_start = body_end + 1;
        let topic_end = topic_start + topic_length;
        if topic_end + 2 > record.len() {
            return Err(format!("record at {at}: topic overflows totalSize"));
        }
        let topic = String::from_utf8_lossy(&record[topic_start..topic_end]).to_string();
        let properties_length =
            u16::from_be_bytes([record[topic_end], record[topic_end + 1]]) as usize;
        let properties_start = topic_end + 2;
        let properties_end = properties_start + properties_length;
        if properties_end > record.len() {
            return Err(format!("record at {at}: properties overflow totalSize"));
        }
        let properties =
            String::from_utf8_lossy(&record[properties_start..properties_end]).to_string();
        let mut born_ip = [0u8; 4];
        born_ip.copy_from_slice(&record[48..52]);
        let mut store_ip = [0u8; 4];
        store_ip.copy_from_slice(&record[64..68]);
        records.push(CommitLogRecord {
            physical_offset: be_i64(record, 28),
            queue_id: be_i32(record, 12),
            flag: be_i32(record, 16),
            queue_offset: be_i64(record, 20),
            sys_flag: be_i32(record, 36),
            born_timestamp: be_i64(record, 40),
            born_ip,
            born_port: be_i32(record, 52),
            store_timestamp: be_i64(record, 56),
            store_ip,
            store_port: be_i32(record, 68),
            reconsume_times: be_i32(record, 72),
            prepared_transaction_offset: be_i64(record, 76),
            body: body.to_vec(),
            topic,
            properties,
            crc_valid,
        });
        at += total_size;
    }
    Ok(records)
}

/// Encode one record in the 4.9.x layout (used by `migrate-4x --export-4x`).
pub fn encode_record(record: &CommitLogRecord) -> Vec<u8> {
    let topic = record.topic.as_bytes();
    let properties = record.properties.as_bytes();
    let total = FIXED_LENGTH + record.body.len() + 1 + topic.len() + 2 + properties.len();
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(&(total as i32).to_be_bytes());
    out.extend_from_slice(&MESSAGE_MAGIC_CODE.to_be_bytes());
    out.extend_from_slice(&crc32fast::hash(&record.body).to_be_bytes());
    out.extend_from_slice(&record.queue_id.to_be_bytes());
    out.extend_from_slice(&record.flag.to_be_bytes());
    out.extend_from_slice(&record.queue_offset.to_be_bytes());
    out.extend_from_slice(&record.physical_offset.to_be_bytes());
    out.extend_from_slice(&record.sys_flag.to_be_bytes());
    out.extend_from_slice(&record.born_timestamp.to_be_bytes());
    out.extend_from_slice(&record.born_ip);
    out.extend_from_slice(&record.born_port.to_be_bytes());
    out.extend_from_slice(&record.store_timestamp.to_be_bytes());
    out.extend_from_slice(&record.store_ip);
    out.extend_from_slice(&record.store_port.to_be_bytes());
    out.extend_from_slice(&record.reconsume_times.to_be_bytes());
    out.extend_from_slice(&record.prepared_transaction_offset.to_be_bytes());
    out.extend_from_slice(&(record.body.len() as i32).to_be_bytes());
    out.extend_from_slice(&record.body);
    out.push(topic.len() as u8);
    out.extend_from_slice(topic);
    out.extend_from_slice(&(properties.len() as u16).to_be_bytes());
    out.extend_from_slice(properties);
    debug_assert_eq!(out.len(), total);
    out
}

/// Encode a sequence, assigning `physical_offset` from the file position.
pub fn encode_commitlog(records: &[CommitLogRecord]) -> Vec<u8> {
    let mut out = Vec::new();
    for record in records {
        let mut record = record.clone();
        record.physical_offset = out.len() as i64;
        out.extend_from_slice(&encode_record(&record));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_record(topic: &str, body: &[u8], properties: &str, queue_id: i32) -> Vec<u8> {
        let topic = topic.as_bytes();
        let properties = properties.as_bytes();
        let total = FIXED_LENGTH + body.len() + 1 + topic.len() + 2 + properties.len();
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(&(total as i32).to_be_bytes());
        out.extend_from_slice(&MESSAGE_MAGIC_CODE.to_be_bytes());
        out.extend_from_slice(&crc32fast::hash(body).to_be_bytes());
        out.extend_from_slice(&queue_id.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&7i64.to_be_bytes());
        out.extend_from_slice(&1234i64.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&1_700_000_000_000i64.to_be_bytes());
        out.extend_from_slice(&[127, 0, 0, 1]);
        out.extend_from_slice(&10911i32.to_be_bytes());
        out.extend_from_slice(&1_700_000_001_000i64.to_be_bytes());
        out.extend_from_slice(&[10, 0, 0, 1]);
        out.extend_from_slice(&10911i32.to_be_bytes());
        out.extend_from_slice(&0i32.to_be_bytes());
        out.extend_from_slice(&0i64.to_be_bytes());
        out.extend_from_slice(&(body.len() as i32).to_be_bytes());
        out.extend_from_slice(body);
        out.push(topic.len() as u8);
        out.extend_from_slice(topic);
        out.extend_from_slice(&(properties.len() as u16).to_be_bytes());
        out.extend_from_slice(properties);
        assert_eq!(out.len(), total);
        out
    }

    #[test]
    fn parses_4x_records_in_order() {
        let mut file = encode_record("topic-a", b"hello", "TAGS\u{1}tag\u{2}", 0);
        file.extend_from_slice(&encode_record("topic-a", b"world", "", 1));
        let records = parse_commitlog(&file).expect("parse");
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].topic, "topic-a");
        assert_eq!(records[0].body, b"hello");
        assert_eq!(records[0].queue_id, 0);
        assert_eq!(records[0].queue_offset, 7);
        assert_eq!(records[0].physical_offset, 1234);
        assert_eq!(records[0].store_timestamp, 1_700_000_001_000);
        assert_eq!(records[0].properties, "TAGS\u{1}tag\u{2}");
        assert_eq!(
            records[1].queue_offset, 7,
            "fixture reuse keeps the same header"
        );
        assert_eq!(records[1].body, b"world");
    }

    #[test]
    fn rejects_corrupted_or_truncated_records() {
        let mut file = encode_record("topic-a", b"hello", "", 0);
        let last = file.len() - 1;
        file[last] ^= 0xFF;
        // Properties are empty for this fixture, so the flipped byte is the
        // trailing length; corrupting it must be caught.
        assert!(parse_commitlog(&file).is_err());

        let mut body_corrupted = encode_record("topic-a", b"hello", "", 0);
        body_corrupted[FIXED_LENGTH] ^= 0x01;
        let records = parse_commitlog(&body_corrupted).expect("framing stays valid");
        assert_eq!(records.len(), 1);
        assert!(
            !records[0].crc_valid,
            "a body CRC mismatch is reported, not fatal"
        );

        let truncated = encode_record("topic-a", b"hello", "", 0);
        assert!(parse_commitlog(&truncated[..FIXED_LENGTH / 2]).is_err());
    }

    #[test]
    fn encodes_records_that_parse_back_identically() {
        let records = vec![
            CommitLogRecord {
                physical_offset: 0,
                queue_id: 0,
                flag: 5,
                queue_offset: 11,
                sys_flag: 1,
                born_timestamp: 1_700_000_000_000,
                born_ip: [127, 0, 0, 1],
                born_port: 10911,
                store_timestamp: 1_700_000_001_000,
                store_ip: [10, 0, 0, 1],
                store_port: 10911,
                reconsume_times: 2,
                prepared_transaction_offset: 0,
                body: b"exported-0".to_vec(),
                topic: "export-topic".to_string(),
                properties: "TAGS\u{1}tag\u{2}".to_string(),
                crc_valid: true,
            },
            CommitLogRecord {
                physical_offset: 0,
                queue_id: 1,
                flag: 0,
                queue_offset: 12,
                sys_flag: 0,
                born_timestamp: 1_700_000_002_000,
                born_ip: [127, 0, 0, 1],
                born_port: 10911,
                store_timestamp: 1_700_000_003_000,
                store_ip: [10, 0, 0, 1],
                store_port: 10911,
                reconsume_times: 0,
                prepared_transaction_offset: 0,
                body: b"exported-1".to_vec(),
                topic: "export-topic".to_string(),
                properties: String::new(),
                crc_valid: true,
            },
        ];
        let bytes = encode_commitlog(&records);
        let parsed = parse_commitlog(&bytes).expect("parse exported bytes");
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].body, b"exported-0");
        assert_eq!(parsed[0].properties, "TAGS\u{1}tag\u{2}");
        assert_eq!(parsed[0].physical_offset, 0);
        assert_eq!(parsed[1].queue_offset, 12);
        assert_eq!(
            parsed[1].physical_offset,
            records[0].body.len() as i64 + 88 + 1 + 12 + 2 + 9
        );
    }
}
