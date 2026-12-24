//! RocketMQ Remoting wire protocol and gRPC bindings.
//! RocketMQ Remoting 线协议与 gRPC 绑定。
//!
//! Frame layout (all integers big-endian):
//! 帧格式（整数均为大端）：
//!
//! Frame layout (all integers big-endian):
//!
//! ```text
//! +----------------+----------------+----------------+----------------+
//! | total_len i32  | header_len i32 | header JSON    | body           |
//! +----------------+----------------+----------------+----------------+
//! total_len = 4 + header_len + body_len   (it does NOT include its own 4 bytes)
//! ```
//!
//! This matches RocketMQ 4.9.x `RemotingCommand.encodeHeader()`: the length
//! field covers the header-length field, the header and the body. Netty's
//! `LengthFieldBasedFrameDecoder` adds the 4-byte length field back when it
//! slices a frame.

use bytes::{Buf, BufMut, Bytes, BytesMut};
use mq_common::{MqError, Result};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::collections::BTreeMap;

pub mod header;
pub mod message;
pub mod route;

pub const MIN_FRAME_LEN: usize = 4;
pub const MAX_FRAME_LEN: usize = 64 * 1024 * 1024;

pub const FLAG_RESPONSE: i32 = 1;
pub const FLAG_ONEWAY: i32 = 2;

/// A decoded Remoting frame: opaque header + opaque body.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RemotingFrame {
    pub header: Bytes,
    pub body: Bytes,
    /// 0 = JSON, 1 = RocketMQ binary (`FastCodesHeader`).
    pub serialize_type: u8,
}

pub fn encode_frame(header: &[u8], body: &[u8]) -> BytesMut {
    encode_frame_with_type(header, body, 0)
}

pub fn encode_frame_with_type(header: &[u8], body: &[u8], serialize_type: u8) -> BytesMut {
    let header_len = header.len() as i32;
    // The length field covers: header-length field (4) + header + body.
    let total_len = 4 + header_len + body.len() as i32;
    let mut out = BytesMut::with_capacity(4 + total_len as usize);
    out.put_i32(total_len);
    out.put_i32((((serialize_type as i32) & 0xFF) << 24) | (header_len & 0x00FF_FFFF));
    out.put_slice(header);
    out.put_slice(body);
    out
}

/// Try to decode one frame from `src`.
///
/// Returns `Ok(None)` when more bytes are needed. On success the consumed bytes
/// are removed from `src`, allowing a connection task to loop over a buffer.
pub fn decode_frame(src: &mut BytesMut) -> Result<Option<RemotingFrame>> {
    if src.len() < 4 {
        return Ok(None);
    }
    let total_len = i32::from_be_bytes([src[0], src[1], src[2], src[3]]);
    if total_len < MIN_FRAME_LEN as i32 || total_len as usize > MAX_FRAME_LEN {
        return Err(MqError::Protocol(format!(
            "invalid remoting frame length: {total_len}"
        )));
    }
    let total_len = total_len as usize;
    // `total_len` excludes its own 4-byte field.
    if src.len() < 4 + total_len {
        return Ok(None);
    }

    let mut frame = src.split_to(4 + total_len);
    frame.advance(4);
    let raw_header_len = frame.get_i32();
    let serialize_type = ((raw_header_len >> 24) & 0xFF) as u8;
    let header_len = raw_header_len & 0x00FF_FFFF;
    if serialize_type > 1 {
        return Err(MqError::Protocol(format!(
            "unsupported remoting serialize type: {serialize_type}"
        )));
    }
    if header_len < 0 || header_len as usize > total_len - 4 {
        return Err(MqError::Protocol(format!(
            "invalid remoting header length: {header_len}"
        )));
    }
    let header_len = header_len as usize;
    let header = frame.split_to(header_len).freeze();
    let body = frame.freeze();
    Ok(Some(RemotingFrame {
        header,
        body,
        serialize_type,
    }))
}

/// The JSON header of a Remoting command.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemotingCommand {
    pub code: i32,
    #[serde(default = "default_language")]
    pub language: Cow<'static, str>,
    #[serde(default)]
    pub version: i32,
    #[serde(default)]
    pub opaque: i32,
    #[serde(default)]
    pub flag: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remark: Option<String>,
    #[serde(rename = "extFields", default, skip_serializing_if = "Option::is_none")]
    pub ext_fields: Option<BTreeMap<String, String>>,
    #[serde(skip)]
    pub body: Bytes,
    #[serde(skip)]
    pub serialize_type: u8,
    /// Broker-only decoded SEND fields (never populated by public decode).
    #[serde(skip)]
    pub fast_send: Option<crate::header::SendMessageFields>,
    /// Broker-only ordered response ext fields with static keys.
    #[serde(skip)]
    pub fast_response_ext: Vec<(&'static str, String)>,
}

fn default_language() -> Cow<'static, str> {
    Cow::Borrowed("RUST")
}

impl RemotingCommand {
    pub fn request(code: i32, opaque: i32) -> Self {
        Self {
            code,
            language: default_language(),
            version: 0,
            opaque,
            flag: 0,
            remark: None,
            ext_fields: Some(BTreeMap::new()),
            body: Bytes::new(),
            serialize_type: 0,
            fast_send: None,
            fast_response_ext: Vec::new(),
        }
    }

    pub fn response(code: i32, opaque: i32) -> Self {
        Self {
            code,
            language: default_language(),
            version: 0,
            opaque,
            flag: FLAG_RESPONSE,
            remark: None,
            ext_fields: Some(BTreeMap::new()),
            body: Bytes::new(),
            // Server responses use the binary header (supported by RocketMQ
            // clients); avoids serde_json allocation/serialization per reply.
            serialize_type: 1,
            fast_send: None,
            fast_response_ext: Vec::new(),
        }
    }

    pub fn with_body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    pub fn with_remark(mut self, remark: impl Into<String>) -> Self {
        self.remark = Some(remark.into());
        self
    }

    pub fn put_ext(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.ext_fields
            .get_or_insert_with(BTreeMap::new)
            .insert(key.into(), value.into());
    }

    pub fn ext(&self, key: &str) -> Option<&str> {
        if let Some((_, value)) = self.fast_response_ext.iter().find(|(name, _)| *name == key) {
            return Some(value.as_str());
        }
        self.ext_fields
            .as_ref()
            .and_then(|m| m.get(key))
            .map(String::as_str)
    }

    pub fn is_response(&self) -> bool {
        self.flag & FLAG_RESPONSE != 0
    }

    pub fn is_oneway(&self) -> bool {
        self.flag & FLAG_ONEWAY != 0
    }

    pub fn take_fast_send(&mut self) -> Option<crate::header::SendMessageFields> {
        self.fast_send.take()
    }

    pub fn fast_send_ref(&self) -> Option<&crate::header::SendMessageFields> {
        self.fast_send.as_ref()
    }

    pub fn encode(&self) -> Result<BytesMut> {
        if self.serialize_type == 1 {
            return encode_binary_frame(self);
        }
        let header = serde_json::to_vec(self)
            .map_err(|e| MqError::Protocol(format!("encode remoting header: {e}")))?;
        Ok(encode_frame_with_type(
            &header,
            &self.body,
            self.serialize_type,
        ))
    }

    pub fn decode(frame: RemotingFrame) -> Result<Self> {
        Self::decode_for_server(frame, false)
    }

    /// Server decode entry. When `allow_fast_send` is true, binary SEND
    /// frames bypass the generic extFields map and are parsed directly into
    /// `fast_send`; malformed/missing fields fall back to the normal decoder
    /// so command error handling is unchanged.
    pub fn decode_for_server(frame: RemotingFrame, allow_fast_send: bool) -> Result<Self> {
        let mut cmd = if frame.serialize_type == 1 {
            if allow_fast_send {
                decode_binary_header_fast(&frame.header)?
            } else {
                decode_binary_header(&frame.header)?
            }
        } else if allow_fast_send && json_may_be_send(&frame.header) {
            match decode_json_send_fast(&frame.header) {
                Some(cmd) => cmd,
                None => serde_json::from_slice(&frame.header)
                    .map_err(|e| MqError::Protocol(format!("decode remoting header: {e}")))?,
            }
        } else {
            serde_json::from_slice(&frame.header)
                .map_err(|e| MqError::Protocol(format!("decode remoting header: {e}")))?
        };
        cmd.body = frame.body;
        cmd.serialize_type = frame.serialize_type;
        Ok(cmd)
    }
}

fn language_code(language: &str) -> u8 {
    match language {
        "CPP" => 1,
        "DOTNET" => 2,
        "PYTHON" => 3,
        "DELPHI" => 4,
        "ERLANG" => 5,
        "RUBY" => 6,
        "OTHER" => 7,
        "HTTP" => 8,
        "GO" => 9,
        "PHP" => 10,
        "OMS" => 11,
        "RUST" => 12,
        _ => 0,
    }
}

fn language_name(code: u8) -> &'static str {
    match code {
        1 => "CPP",
        2 => "DOTNET",
        3 => "PYTHON",
        4 => "DELPHI",
        5 => "ERLANG",
        6 => "RUBY",
        7 => "OTHER",
        8 => "HTTP",
        9 => "GO",
        10 => "PHP",
        11 => "OMS",
        12 => "RUST",
        _ => "JAVA",
    }
}

fn encode_binary_frame(cmd: &RemotingCommand) -> Result<BytesMut> {
    // Reserve total-length, header-length/type, and extFields length slots so
    // the complete response frame is built in a single buffer with no
    // intermediate header Vec or final header copy.
    let mut out = BytesMut::with_capacity(256 + cmd.body.len());
    out.put_i32(0);
    out.put_i32(0);
    out.extend_from_slice(&(cmd.code as i16).to_be_bytes());
    out.put_u8(language_code(&cmd.language));
    out.extend_from_slice(&(cmd.version as i16).to_be_bytes());
    out.extend_from_slice(&cmd.opaque.to_be_bytes());
    out.extend_from_slice(&cmd.flag.to_be_bytes());
    let remark = cmd.remark.as_deref().unwrap_or("");
    out.extend_from_slice(&(remark.len() as i32).to_be_bytes());
    out.extend_from_slice(remark.as_bytes());

    let ext_len_pos = out.len();
    out.extend_from_slice(&0i32.to_be_bytes());
    let mut write_ext_field = |k: &str, v: &str| -> Result<()> {
        let kb = k.as_bytes();
        let vb = v.as_bytes();
        if kb.len() > u16::MAX as usize || vb.len() > i32::MAX as usize {
            return Err(MqError::Protocol("ext field too large".into()));
        }
        out.extend_from_slice(&(kb.len() as u16).to_be_bytes());
        out.extend_from_slice(kb);
        out.extend_from_slice(&(vb.len() as i32).to_be_bytes());
        out.extend_from_slice(vb);
        Ok(())
    };
    if !cmd.fast_response_ext.is_empty() {
        for (k, v) in &cmd.fast_response_ext {
            write_ext_field(k, v)?;
        }
    } else if let Some(fields) = &cmd.ext_fields {
        for (k, v) in fields {
            write_ext_field(k, v)?;
        }
    }
    let ext_len = i32::try_from(out.len() - ext_len_pos - 4)
        .map_err(|_| MqError::Protocol("ext field too large".into()))?;
    out[ext_len_pos..ext_len_pos + 4].copy_from_slice(&ext_len.to_be_bytes());
    let header_len = i32::try_from(out.len() - 8)
        .map_err(|_| MqError::Protocol("header too large".into()))?;
    let header_field =
        (((cmd.serialize_type as i32) & 0xFF) << 24) | (header_len & 0x00FF_FFFF);
    out[4..8].copy_from_slice(&header_field.to_be_bytes());
    out.extend_from_slice(&cmd.body);
    let total_len = i32::try_from(out.len() - 4)
        .map_err(|_| MqError::Protocol("frame too large".into()))?;
    out[0..4].copy_from_slice(&total_len.to_be_bytes());
    Ok(out)
}

fn decode_binary_header(header: &[u8]) -> Result<RemotingCommand> {
    let mut cur = 0usize;
    let take = |cur: &mut usize, n: usize| -> Result<&[u8]> {
        if *cur + n > header.len() {
            return Err(MqError::Protocol("truncated binary remoting header".into()));
        }
        let s = &header[*cur..*cur + n];
        *cur += n;
        Ok(s)
    };
    let code = i16::from_be_bytes(take(&mut cur, 2)?.try_into().unwrap()) as i32;
    let language = Cow::Borrowed(language_name(take(&mut cur, 1)?[0]));
    let version = i16::from_be_bytes(take(&mut cur, 2)?.try_into().unwrap()) as i32;
    let opaque = i32::from_be_bytes(take(&mut cur, 4)?.try_into().unwrap());
    let flag = i32::from_be_bytes(take(&mut cur, 4)?.try_into().unwrap());
    let remark_len = i32::from_be_bytes(take(&mut cur, 4)?.try_into().unwrap());
    if remark_len < 0 {
        return Err(MqError::Protocol("negative remark length".into()));
    }
    let remark = if remark_len > 0 {
        Some(String::from_utf8_lossy(take(&mut cur, remark_len as usize)?).into_owned())
    } else {
        None
    };
    let ext_len = i32::from_be_bytes(take(&mut cur, 4)?.try_into().unwrap());
    if ext_len < 0 {
        return Err(MqError::Protocol("negative extFields length".into()));
    }
    let mut ext_fields = BTreeMap::new();
    let end = cur + ext_len as usize;
    if end > header.len() {
        return Err(MqError::Protocol("extFields exceeds header".into()));
    }
    while cur < end {
        let klen = u16::from_be_bytes(take(&mut cur, 2)?.try_into().unwrap()) as usize;
        let key = String::from_utf8_lossy(take(&mut cur, klen)?).into_owned();
        let vlen = i32::from_be_bytes(take(&mut cur, 4)?.try_into().unwrap());
        if vlen < 0 {
            return Err(MqError::Protocol("negative ext field value length".into()));
        }
        let value = String::from_utf8_lossy(take(&mut cur, vlen as usize)?).into_owned();
        ext_fields.insert(key, value);
    }
    Ok(RemotingCommand {
        code,
        language,
        version,
        opaque,
        flag,
        remark,
        ext_fields: Some(ext_fields),
        body: Bytes::new(),
        serialize_type: 1,
        fast_send: None,
        fast_response_ext: Vec::new(),
    })
}

fn decode_binary_header_fast(header: &[u8]) -> Result<RemotingCommand> {
    // Only SEND_MESSAGE (10) and SEND_MESSAGE_V2 (310) have a broker fast
    // path. Everything else uses the exact generic decoder.
    if header.len() < 2 {
        return decode_binary_header(header);
    }
    let peek_code = i16::from_be_bytes([header[0], header[1]]) as i32;
    if peek_code != 10 && peek_code != 310 {
        return decode_binary_header(header);
    }
    let mut cur = 0usize;
    let take = |cur: &mut usize, n: usize| -> Result<&[u8]> {
        if *cur + n > header.len() {
            return Err(MqError::Protocol("truncated binary remoting header".into()));
        }
        let s = &header[*cur..*cur + n];
        *cur += n;
        Ok(s)
    };
    let code = i16::from_be_bytes(take(&mut cur, 2)?.try_into().unwrap()) as i32;
    let language = Cow::Borrowed(language_name(take(&mut cur, 1)?[0]));
    let version = i16::from_be_bytes(take(&mut cur, 2)?.try_into().unwrap()) as i32;
    let opaque = take(&mut cur, 4)?;
    let opaque = i32::from_be_bytes(opaque.try_into().unwrap());
    let flag = take(&mut cur, 4)?;
    let flag = i32::from_be_bytes(flag.try_into().unwrap());
    let remark_len_bytes = take(&mut cur, 4)?;
    let remark_len = i32::from_be_bytes(remark_len_bytes.try_into().unwrap());
    if remark_len < 0 {
        return Err(MqError::Protocol("negative remark length".into()));
    }
    let remark = if remark_len > 0 {
        Some(String::from_utf8_lossy(take(&mut cur, remark_len as usize)?).into_owned())
    } else {
        None
    };
    let ext_len_bytes = take(&mut cur, 4)?;
    let ext_len = i32::from_be_bytes(ext_len_bytes.try_into().unwrap());
    if ext_len < 0 {
        return Err(MqError::Protocol("negative extFields length".into()));
    }
    let end = cur + ext_len as usize;
    if end > header.len() {
        return Err(MqError::Protocol("extFields exceeds header".into()));
    }
    let v2 = code == 310;
    let mut producer = false;
    let mut topic: Option<String> = None;
    let mut properties: Option<String> = None;
    let mut queue_id: Option<i32> = None;
    let mut sys_flag: Option<i32> = None;
    let mut born_timestamp: Option<i64> = None;
    let mut message_flag: Option<i32> = None;
    let mut reconsume_times: Option<i32> = None;
    let mut fast_ok = true;
    let parse_i32 = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.parse::<i32>().ok())
    };
    let parse_i64 = |bytes: &[u8]| {
        std::str::from_utf8(bytes)
            .ok()
            .and_then(|s| s.parse::<i64>().ok())
    };

    while cur < end && fast_ok {
        let klen_bytes = take(&mut cur, 2)?;
        let klen = u16::from_be_bytes(klen_bytes.try_into().unwrap()) as usize;
        let key = take(&mut cur, klen)?;
        let vlen_bytes = take(&mut cur, 4)?;
        let vlen = i32::from_be_bytes(vlen_bytes.try_into().unwrap());
        if vlen < 0 {
            return Err(MqError::Protocol("negative ext field value length".into()));
        }
        let value = take(&mut cur, vlen as usize)?;
        if v2 {
            match key {
                b"a" => producer = true,
                b"b" => match String::from_utf8(value.to_vec()) {
                    Ok(s) => topic = Some(s),
                    Err(_) => fast_ok = false,
                },
                b"d" | b"l" => {
                    if !value.is_empty() && parse_i32(value).is_none() {
                        fast_ok = false;
                    }
                }
                b"e" => queue_id = parse_i32(value),
                b"f" => sys_flag = parse_i32(value),
                b"g" => born_timestamp = parse_i64(value),
                b"h" => message_flag = parse_i32(value),
                b"i" => match String::from_utf8(value.to_vec()) {
                    Ok(s) => properties = Some(s),
                    Err(_) => fast_ok = false,
                },
                b"j" => {
                    let parsed = if value.is_empty() {
                        Some(0)
                    } else {
                        parse_i32(value)
                    };
                    match parsed {
                        Some(v) => reconsume_times = Some(v),
                        None => fast_ok = false,
                    }
                }
                _ => {}
            }
        } else {
            match key {
                b"producerGroup" => producer = true,
                b"topic" => match String::from_utf8(value.to_vec()) {
                    Ok(s) => topic = Some(s),
                    Err(_) => fast_ok = false,
                },
                b"defaultTopicQueueNums" | b"maxReconsumeTimes" => {
                    if !value.is_empty() && parse_i32(value).is_none() {
                        fast_ok = false;
                    }
                }
                b"queueId" => queue_id = parse_i32(value),
                b"sysFlag" => sys_flag = parse_i32(value),
                b"bornTimestamp" => born_timestamp = parse_i64(value),
                b"flag" => message_flag = parse_i32(value),
                b"properties" => match String::from_utf8(value.to_vec()) {
                    Ok(s) => properties = Some(s),
                    Err(_) => fast_ok = false,
                },
                b"reconsumeTimes" => {
                    let parsed = if value.is_empty() {
                        Some(0)
                    } else {
                        parse_i32(value)
                    };
                    match parsed {
                        Some(v) => reconsume_times = Some(v),
                        None => fast_ok = false,
                    }
                }
                _ => {}
            }
        }
    }
    let (Some(topic), Some(queue_id), Some(sys_flag), Some(born_timestamp), Some(message_flag)) =
        (topic, queue_id, sys_flag, born_timestamp, message_flag)
    else {
        return decode_binary_header(header);
    };
    if !fast_ok || !producer {
        return decode_binary_header(header);
    }
    Ok(RemotingCommand {
        code,
        language,
        version,
        opaque,
        flag,
        remark,
        ext_fields: Some(BTreeMap::new()),
        body: Bytes::new(),
        serialize_type: 1,
        fast_send: Some(crate::header::SendMessageFields {
            topic,
            queue_id,
            sys_flag,
            born_timestamp,
            flag: message_flag,
            properties: properties.unwrap_or_default(),
            reconsume_times: reconsume_times.unwrap_or(0),
        }),
        fast_response_ext: Vec::new(),
    })
}

fn json_may_be_send(header: &[u8]) -> bool {
    const NEEDLE: &[u8] = b"\"code\"";
    let Some(pos) = header.windows(NEEDLE.len()).position(|w| w == NEEDLE) else {
        return false;
    };
    let mut i = pos + NEEDLE.len();
    while i < header.len() && matches!(header[i], b' ' | b'\t' | b'\r' | b'\n') {
        i += 1;
    }
    if header.get(i) != Some(&b':') {
        return false;
    }
    i += 1;
    while i < header.len() && matches!(header[i], b' ' | b'\t' | b'\r' | b'\n') {
        i += 1;
    }
    let tail = &header[i..];
    let next_is_delim = |n: usize| {
        tail.get(n)
            .is_some_and(|b| matches!(b, b',' | b'}' | b' ' | b'\t' | b'\r' | b'\n'))
    };
    (tail.starts_with(b"310") && next_is_delim(3)) || (tail.starts_with(b"10") && next_is_delim(2))
}

struct BorrowedExtFields<'a> {
    entries: Vec<(&'a str, Cow<'a, str>)>,
}

impl<'a> BorrowedExtFields<'a> {
    fn get(&self, key: &str) -> Option<&Cow<'a, str>> {
        self.entries
            .iter()
            .find(|(name, _)| *name == key)
            .map(|(_, value)| value)
    }
}

impl<'de: 'a, 'a> Deserialize<'de> for BorrowedExtFields<'a> {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct ExtVisitor<'a>(std::marker::PhantomData<&'a ()>);
        impl<'de: 'a, 'a> serde::de::Visitor<'de> for ExtVisitor<'a> {
            type Value = BorrowedExtFields<'a>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("an extFields object")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut entries = Vec::with_capacity(map.size_hint().unwrap_or(0).min(32));
                while let Some(key) = map.next_key::<&'a str>()? {
                    let value = map.next_value::<Cow<'a, str>>()?;
                    entries.push((key, value));
                }
                Ok(BorrowedExtFields { entries })
            }
        }
        deserializer.deserialize_map(ExtVisitor(std::marker::PhantomData))
    }
}

#[derive(Deserialize)]
struct BorrowedSendJsonHeader<'a> {
    code: i32,
    #[serde(default, borrow)]
    language: Option<&'a str>,
    #[serde(default)]
    version: i32,
    #[serde(default)]
    opaque: i32,
    #[serde(default)]
    flag: i32,
    #[serde(default, borrow)]
    remark: Option<&'a str>,
    #[serde(rename = "extFields", default, borrow)]
    ext_fields: Option<BorrowedExtFields<'a>>,
}

fn language_cow(language: &str) -> Cow<'static, str> {
    match language {
        "CPP" | "DOTNET" | "PYTHON" | "DELPHI" | "ERLANG" | "RUBY" | "OTHER" | "HTTP"
        | "GO" | "PHP" | "OMS" | "RUST" | "JAVA" => Cow::Borrowed(match language {
            "CPP" => "CPP",
            "DOTNET" => "DOTNET",
            "PYTHON" => "PYTHON",
            "DELPHI" => "DELPHI",
            "ERLANG" => "ERLANG",
            "RUBY" => "RUBY",
            "OTHER" => "OTHER",
            "HTTP" => "HTTP",
            "GO" => "GO",
            "PHP" => "PHP",
            "OMS" => "OMS",
            "RUST" => "RUST",
            _ => "JAVA",
        }),
        other => Cow::Owned(other.to_string()),
    }
}

fn send_fields_from_borrowed_map(
    fields: &BorrowedExtFields<'_>,
    v2: bool,
) -> Option<crate::header::SendMessageFields> {
    let optional_i32_ok = |key: &str| -> bool {
        fields
            .get(key)
            .is_none_or(|value| value.is_empty() || value.parse::<i32>().is_ok())
    };
    if v2 {
        fields.get("a")?;
        for key in ["d", "l"] {
            if !optional_i32_ok(key) {
                return None;
            }
        }
        let topic = fields.get("b")?.as_ref().to_string();
        let queue_id = fields.get("e")?.parse::<i32>().ok()?;
        let sys_flag = fields.get("f")?.parse::<i32>().ok()?;
        let born_timestamp = fields.get("g")?.parse::<i64>().ok()?;
        let flag = fields.get("h")?.parse::<i32>().ok()?;
        let properties = fields
            .get("i")
            .map(|value| value.as_ref().to_string())
            .unwrap_or_default();
        let j = fields.get("j").map(|value| value.as_ref()).unwrap_or_default();
        if !j.is_empty() && j.parse::<i32>().is_err() {
            return None;
        }
        let reconsume_times = if j.is_empty() { 0 } else { j.parse::<i32>().ok()? };
        Some(crate::header::SendMessageFields {
            topic,
            queue_id,
            sys_flag,
            born_timestamp,
            flag,
            properties,
            reconsume_times,
        })
    } else {
        fields.get("producerGroup")?;
        for key in ["defaultTopicQueueNums", "maxReconsumeTimes"] {
            if !optional_i32_ok(key) {
                return None;
            }
        }
        let topic = fields.get("topic")?.as_ref().to_string();
        let queue_id = fields.get("queueId")?.parse::<i32>().ok()?;
        let sys_flag = fields.get("sysFlag")?.parse::<i32>().ok()?;
        let born_timestamp = fields.get("bornTimestamp")?.parse::<i64>().ok()?;
        let flag = fields.get("flag")?.parse::<i32>().ok()?;
        let properties = fields
            .get("properties")
            .map(|value| value.as_ref().to_string())
            .unwrap_or_default();
        let j = fields
            .get("reconsumeTimes")
            .map(|value| value.as_ref())
            .unwrap_or_default();
        if !j.is_empty() && j.parse::<i32>().is_err() {
            return None;
        }
        let reconsume_times = if j.is_empty() { 0 } else { j.parse::<i32>().ok()? };
        Some(crate::header::SendMessageFields {
            topic,
            queue_id,
            sys_flag,
            born_timestamp,
            flag,
            properties,
            reconsume_times,
        })
    }
}

fn decode_json_send_fast(header: &[u8]) -> Option<RemotingCommand> {
    let parsed: BorrowedSendJsonHeader<'_> = serde_json::from_slice(header).ok()?;
    if parsed.code != 10 && parsed.code != 310 {
        return None;
    }
    let fields = send_fields_from_borrowed_map(parsed.ext_fields.as_ref()?, parsed.code == 310)?;
    Some(RemotingCommand {
        code: parsed.code,
        language: language_cow(parsed.language.unwrap_or("RUST")),
        version: parsed.version,
        opaque: parsed.opaque,
        flag: parsed.flag,
        remark: parsed.remark.map(str::to_owned),
        ext_fields: Some(BTreeMap::new()),
        body: Bytes::new(),
        serialize_type: 0,
        fast_send: Some(fields),
        fast_response_ext: Vec::new(),
    })
}

/// Request codes copied from RocketMQ 4.9.x `RequestCode`.
/// DLedger 0.3.1.2 request codes (RocketMQ Remoting framing).
/// DLedger 0.3.1.2 请求码（RocketMQ Remoting 帧）。
pub mod dledger_code {
    pub const UNKNOWN: i32 = -1;
    pub const METADATA: i32 = 50000;
    pub const APPEND: i32 = 50001;
    pub const GET: i32 = 50002;
    pub const VOTE: i32 = 51001;
    pub const HEART_BEAT: i32 = 51002;
    pub const PULL: i32 = 51003;
    pub const PUSH: i32 = 51004;
    pub const LEADERSHIP_TRANSFER: i32 = 51005;
}

/// Request codes copied from RocketMQ 4.9.x `RequestCode`.
pub mod request_code {
    pub const SEND_MESSAGE: i32 = 10;
    // RocketMQ 5.x POP (proxy/Remoting) request codes.
    // RocketMQ 5.x POP（Proxy/Remoting）请求码。
    pub const POP_MESSAGE: i32 = 200050;
    pub const ACK_MESSAGE: i32 = 200051;
    pub const CHANGE_MESSAGE_INVISIBLE_TIME: i32 = 200053;
    pub const NOTIFICATION: i32 = 200054;
    pub const POLLING_INFO: i32 = 200055;
    pub const BATCH_ACK_MESSAGE: i32 = 200151;
    // 5.x consume-mode admin (PULL/POP) request codes.
    // 5.x 消费模式管理（PULL/POP）请求码。
    pub const SET_MESSAGE_REQUEST_MODE: i32 = 401;
    pub const GET_ALL_MESSAGE_REQUEST_MODE: i32 = 402;
    // 5.x LiteTopic subscription control / info.
    // 5.x LiteTopic 订阅控制/查询。
    pub const LITE_SUBSCRIPTION_CTL: i32 = 200071;
    // 5.x lite pull shares the PULL_MESSAGE layout on a dedicated code.
    // 5.x lite pull 使用独立请求码，头部与 PULL_MESSAGE 相同。
    pub const LITE_PULL_MESSAGE: i32 = 361;
    // 5.x timer admin: checkpoint and metrics.
    // 5.x 定时器管理：checkpoint 与 metrics。
    pub const GET_TIMER_CHECK_POINT: i32 = 60;
    pub const GET_TIMER_METRICS: i32 = 61;
    // 5.x timer engine switch: ext `E_T` = F (file wheel) or R (RocksDB).
    // 5.x 定时引擎切换：ext `E_T` = F（文件时间轮）或 R（RocksDB）。
    pub const SWITCH_TIMER_ENGINE: i32 = 5001;
    // 5.x lite POP: no queueId, the broker fans out over the group's lite topics.
    // 5.x lite POP：无 queueId，broker 按该组订阅的 lite topic 展开。
    pub const POP_LITE_MESSAGE: i32 = 200070;
    pub const ACK_LITE_MESSAGE: i32 = 200072;
    // 5.x recall of a scheduled message (v1 handle).
    // 5.x 定时消息撤回（v1 handle）。
    pub const RECALL_MESSAGE: i32 = 370;
    pub const GET_LITE_GROUP_INFO: i32 = 200078;
    pub const GET_LITE_CLIENT_INFO: i32 = 200077;
    pub const GET_BROKER_LITE_INFO: i32 = 200074;
    pub const GET_LITE_TOPIC_INFO: i32 = 200076;
    pub const SEND_MESSAGE_V2: i32 = 310;
    pub const SEND_BATCH_MESSAGE: i32 = 320;
    pub const PULL_MESSAGE: i32 = 11;
    pub const QUERY_MESSAGE: i32 = 12;
    pub const QUERY_BROKER_OFFSET: i32 = 13;
    pub const RESET_CONSUMER_OFFSET_IN_CONSUMER: i32 = 211;
    pub const ADJUST_CONSUMER_THREAD_POOL: i32 = 213;
    pub const ADD_WRITE_PERM_OF_BROKER: i32 = 327;
    pub const GET_NAMESRV_CONFIG: i32 = 318;
    pub const UPDATE_NAMESRV_CONFIG: i32 = 319;
    pub const QUERY_CONSUMER_OFFSET: i32 = 14;
    pub const UPDATE_CONSUMER_OFFSET: i32 = 15;
    pub const GET_MAX_OFFSET: i32 = 30;
    pub const GET_MIN_OFFSET: i32 = 31;
    pub const GET_BROKER_RUNTIME_INFO: i32 = 28;
    /// RocketMQ 4.9.8 `RequestCode.SEARCH_OFFSET_BY_TIMESTAMP` is **29**.
    /// (The old value 32 belongs to `GET_EARLIEST_MSG_STORETIME`.)
    pub const SEARCH_OFFSET_BY_TIMESTAMP: i32 = 29;
    pub const GET_EARLIEST_MSG_STORETIME: i32 = 32;
    pub const VIEW_MESSAGE_BY_ID: i32 = 33;
    pub const HEART_BEAT: i32 = 34;
    pub const UNREGISTER_CLIENT: i32 = 35;
    pub const CONSUMER_SEND_MSG_BACK: i32 = 36;
    pub const END_TRANSACTION: i32 = 37;
    pub const GET_CONSUMER_LIST_BY_GROUP: i32 = 38;
    pub const CHECK_TRANSACTION_STATE: i32 = 39;
    pub const NOTIFY_CONSUMER_IDS_CHANGED: i32 = 40;
    pub const LOCK_BATCH_MQ: i32 = 41;
    pub const UNLOCK_BATCH_MQ: i32 = 42;
    pub const CHECK_CLIENT_CONFIG: i32 = 46;
    pub const GET_ALL_DELAY_OFFSET: i32 = 45;
    pub const UPDATE_BROKER_CONFIG: i32 = 25;
    pub const WIPE_WRITE_PERM_OF_BROKER: i32 = 205;
    pub const SUSPEND_CONSUMER: i32 = 209;
    pub const RESUME_CONSUMER: i32 = 210;
    pub const WHO_CONSUME_THE_MESSAGE: i32 = 214;
    pub const GET_KVLIST_BY_NAMESPACE: i32 = 219;
    pub const QUERY_DATA_VERSION: i32 = 322;
    pub const RESUME_CHECK_HALF_MESSAGE: i32 = 323;
    pub const PUT_KV_CONFIG: i32 = 100;
    pub const GET_KV_CONFIG: i32 = 101;
    pub const DELETE_KV_CONFIG: i32 = 102;
    pub const UPDATE_AND_CREATE_ACL_CONFIG: i32 = 50;
    pub const DELETE_ACL_CONFIG: i32 = 51;
    pub const GET_BROKER_CLUSTER_ACL_INFO: i32 = 52;
    pub const UPDATE_GLOBAL_WHITE_ADDRS_CONFIG: i32 = 53;
    pub const GET_UNIT_TOPIC_LIST: i32 = 311;
    pub const REGISTER_MESSAGE_FILTER_CLASS: i32 = 302;
    pub const CLONE_GROUP_OFFSET: i32 = 314;
    pub const QUERY_TOPIC_CONSUME_BY_WHO: i32 = 300;
    pub const CONSUME_MESSAGE_DIRECTLY: i32 = 309;
    pub const GET_CONSUMER_STATUS_FROM_CLIENT: i32 = 221;
    pub const INVOKE_BROKER_TO_RESET_OFFSET: i32 = 222;
    pub const RESET_CONSUMER_CLIENT_OFFSET: i32 = 220;
    pub const INVOKE_BROKER_TO_GET_CONSUMER_STATUS: i32 = 223;
    pub const GET_HAS_UNIT_SUB_TOPIC_LIST: i32 = 312;
    pub const GET_HAS_UNIT_SUB_UNUNIT_TOPIC_LIST: i32 = 313;
    pub const GET_ALL_CONSUMER_OFFSET: i32 = 43;
    pub const GET_TOPIC_STATS_INFO: i32 = 202;
    pub const GET_CONSUMER_CONNECTION_LIST: i32 = 203;
    pub const GET_PRODUCER_CONNECTION_LIST: i32 = 204;
    pub const CLEAN_EXPIRED_CONSUMEQUEUE: i32 = 306;
    pub const QUERY_CORRECTION_OFFSET: i32 = 308;
    pub const GET_ALL_TOPIC_LIST_FROM_NAMESERVER: i32 = 206;
    pub const GET_CONSUME_STATS: i32 = 208;
    pub const GET_ROUTEINFO_BY_TOPIC: i32 = 105;
    pub const GET_BROKER_CLUSTER_INFO: i32 = 106;
    pub const GET_SYSTEM_TOPIC_LIST_FROM_BROKER: i32 = 305;
    pub const GET_SYSTEM_TOPIC_LIST_FROM_NS: i32 = 304;
    pub const GET_BROKER_CONFIG: i32 = 26;
    pub const TRIGGER_DELETE_FILES: i32 = 27;
    pub const GET_ALL_TOPIC_CONFIG: i32 = 21;
    pub const GET_TOPIC_CONFIG_LIST: i32 = 22;
    pub const GET_TOPIC_NAME_LIST: i32 = 23;
    pub const GET_TOPICS_BY_CLUSTER: i32 = 224;
    pub const QUERY_CONSUME_TIME_SPAN: i32 = 303;
    pub const QUERY_CONSUME_QUEUE: i32 = 321;
    pub const VIEW_BROKER_STATS_DATA: i32 = 315;
    pub const GET_ALL_PRODUCER_INFO: i32 = 328;
    pub const DELETE_EXPIRED_COMMITLOG: i32 = 329;
    pub const GET_BROKER_CONSUME_STATS: i32 = 317;
    pub const GET_CONSUMER_RUNNING_INFO: i32 = 307;
    pub const REGISTER_BROKER: i32 = 103;
    pub const UNREGISTER_BROKER: i32 = 104;
    // Additional 5.5.1 request codes (controller, auth, cold data, HA, pop).
    pub const UPDATE_AND_CREATE_TOPIC: i32 = 17;
    pub const UPDATE_AND_CREATE_TOPIC_LIST: i32 = 18;
    pub const GET_CLIENT_CONFIG: i32 = 47;
    pub const UPDATE_AND_CREATE_SUBSCRIPTIONGROUP: i32 = 200;
    pub const GET_ALL_SUBSCRIPTIONGROUP_CONFIG: i32 = 201;
    pub const DELETE_SUBSCRIPTIONGROUP: i32 = 207;
    pub const RESET_CONSUMER_OFFSET_IN_BROKER: i32 = 212;
    pub const DELETE_TOPIC_IN_BROKER: i32 = 215;
    pub const DELETE_TOPIC_IN_NAMESRV: i32 = 216;
    pub const REGISTER_TOPIC_IN_NAMESRV: i32 = 217;
    pub const UPDATE_AND_CREATE_SUBSCRIPTIONGROUP_LIST: i32 = 225;
    pub const REGISTER_FILTER_SERVER: i32 = 301;
    pub const CLEAN_UNUSED_TOPIC: i32 = 316;
    pub const SEND_REPLY_MESSAGE: i32 = 324;
    pub const SEND_REPLY_MESSAGE_V2: i32 = 325;
    pub const PUSH_REPLY_MESSAGE_TO_CLIENT: i32 = 326;
    pub const QUERY_TOPICS_BY_CONSUMER: i32 = 343;
    pub const QUERY_SUBSCRIPTION_BY_CONSUMER: i32 = 345;
    pub const GET_TOPIC_CONFIG: i32 = 351;
    pub const GET_SUBSCRIPTIONGROUP_CONFIG: i32 = 352;
    pub const UPDATE_AND_GET_GROUP_FORBIDDEN: i32 = 353;
    pub const CHECK_ROCKSDB_CQ_WRITE_PROGRESS: i32 = 354;
    pub const EXPORT_ROCKSDB_CONFIG_TO_JSON: i32 = 355;
    pub const QUERY_ASSIGNMENT: i32 = 400;
    pub const UPDATE_AND_CREATE_STATIC_TOPIC: i32 = 513;
    pub const GET_BROKER_MEMBER_GROUP: i32 = 901;
    pub const ADD_BROKER: i32 = 902;
    pub const REMOVE_BROKER: i32 = 903;
    pub const BROKER_HEARTBEAT: i32 = 904;
    pub const NOTIFY_MIN_BROKER_ID_CHANGE: i32 = 905;
    pub const EXCHANGE_BROKER_HA_INFO: i32 = 906;
    pub const GET_BROKER_HA_STATUS: i32 = 907;
    pub const RESET_MASTER_FLUSH_OFFSET: i32 = 908;
    pub const CONTROLLER_ALTER_SYNC_STATE_SET: i32 = 1001;
    pub const CONTROLLER_ELECT_MASTER: i32 = 1002;
    pub const CONTROLLER_REGISTER_BROKER: i32 = 1003;
    pub const CONTROLLER_GET_REPLICA_INFO: i32 = 1004;
    pub const CONTROLLER_GET_METADATA_INFO: i32 = 1005;
    pub const CONTROLLER_GET_SYNC_STATE_DATA: i32 = 1006;
    pub const GET_BROKER_EPOCH_CACHE: i32 = 1007;
    pub const NOTIFY_BROKER_ROLE_CHANGED: i32 = 1008;
    pub const UPDATE_CONTROLLER_CONFIG: i32 = 1009;
    pub const GET_CONTROLLER_CONFIG: i32 = 1010;
    pub const CLEAN_BROKER_DATA: i32 = 1011;
    pub const CONTROLLER_GET_NEXT_BROKER_ID: i32 = 1012;
    pub const CONTROLLER_APPLY_BROKER_ID: i32 = 1013;
    pub const UPDATE_COLD_DATA_FLOW_CTR_CONFIG: i32 = 2001;
    pub const REMOVE_COLD_DATA_FLOW_CTR_CONFIG: i32 = 2002;
    pub const GET_COLD_DATA_FLOW_CTR_INFO: i32 = 2003;
    pub const SET_COMMITLOG_READ_MODE: i32 = 2004;
    pub const AUTH_CREATE_USER: i32 = 3001;
    pub const AUTH_UPDATE_USER: i32 = 3002;
    pub const AUTH_DELETE_USER: i32 = 3003;
    pub const AUTH_GET_USER: i32 = 3004;
    pub const AUTH_LIST_USER: i32 = 3005;
    pub const AUTH_CREATE_ACL: i32 = 3006;
    pub const AUTH_UPDATE_ACL: i32 = 3007;
    pub const AUTH_DELETE_ACL: i32 = 3008;
    pub const AUTH_GET_ACL: i32 = 3009;
    pub const AUTH_LIST_ACL: i32 = 3010;
    pub const DELETE_TOPIC_IN_BROKER_LIST: i32 = 5002;
    pub const DELETE_SUBSCRIPTION_GROUP_LIST: i32 = 5003;
    pub const PEEK_MESSAGE: i32 = 200052;
    pub const CHANGE_MESSAGE_INVISIBLETIME: i32 = 200053;
    pub const POP_ROLLBACK: i32 = 200056;
    pub const NOTIFY_UNSUBSCRIBE_LITE: i32 = 200073;
    pub const GET_PARENT_TOPIC_INFO: i32 = 200075;
    pub const TRIGGER_LITE_DISPATCH: i32 = 200079;
}

/// Response codes copied from RocketMQ 4.9.x `ResponseCode`.
pub mod response_code {
    pub const SUCCESS: i32 = 0;
    pub const SYSTEM_ERROR: i32 = 1;
    pub const SYSTEM_BUSY: i32 = 2;
    pub const REQUEST_CODE_NOT_SUPPORTED: i32 = 3;
    pub const TRANSACTION_FAILED: i32 = 4;
    pub const FLUSH_DISK_TIMEOUT: i32 = 10;
    pub const SLAVE_NOT_AVAILABLE: i32 = 11;
    pub const FLUSH_SLAVE_TIMEOUT: i32 = 12;
    pub const MESSAGE_ILLEGAL: i32 = 13;
    pub const SERVICE_NOT_AVAILABLE: i32 = 14;
    pub const VERSION_NOT_SUPPORTED: i32 = 15;
    pub const NO_PERMISSION: i32 = 16;
    pub const CONSUMER_NOT_ONLINE: i32 = 206;
    pub const TOPIC_NOT_EXIST: i32 = 17;
    pub const TOPIC_EXIST_ALREADY: i32 = 18;
    pub const PULL_NOT_FOUND: i32 = 19;
    pub const PULL_RETRY_IMMEDIATELY: i32 = 20;
    pub const PULL_OFFSET_MOVED: i32 = 21;
    /// `ResponseCode.QUERY_NOT_FOUND` (22): the requested consumer offset has
    /// never been committed. The client must then pick `CONSUME_FROM_LAST_OFFSET`
    /// (or `CONSUME_FROM_FIRST_OFFSET`) instead of replaying from 0.
    pub const QUERY_NOT_FOUND: i32 = 22;
    pub const SUBSCRIPTION_GROUP_NOT_EXIST: i32 = 26;
    pub const BROKER_NOT_EXIST: i32 = 204;
    pub const TRANSACTION_SHOULD_COMMIT: i32 = 200;
    pub const TRANSACTION_SHOULD_ROLLBACK: i32 = 201;
    pub const TRANSACTION_STATE_UNKNOW: i32 = 202;
    /// `ResponseCode.ILLEGAL_OPERATION` (604), e.g. consume disabled.
    pub const ILLEGAL_OPERATION: i32 = 604;
    /// `ResponseCode.LITE_SUBSCRIPTION_QUOTA_EXCEEDED` (2018).
    pub const LITE_SUBSCRIPTION_QUOTA_EXCEEDED: i32 = 2018;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_roundtrip() {
        let header = br#"{"code":10}"#;
        let body = b"hello";
        let mut buf = encode_frame(header, body);
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(&frame.header[..], header);
        assert_eq!(&frame.body[..], body);
        assert!(buf.is_empty());
    }

    #[test]
    fn frame_length_excludes_its_own_field() {
        let header = b"{}";
        let body = b"body";
        let buf = encode_frame(header, body);
        // 4 (length field) + header_len(4) + 2 + 4 = 14 bytes on the wire;
        // the length value itself is 10.
        assert_eq!(buf.len(), 14);
        assert_eq!(i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]), 10);
    }

    #[test]
    fn partial_frame_returns_none() {
        let mut buf = encode_frame(b"{}", b"body");
        buf.truncate(5);
        assert!(decode_frame(&mut buf).unwrap().is_none());
    }

    #[test]
    fn invalid_length_is_rejected() {
        let mut buf = BytesMut::from(&b"\x00\x00\x00\x01"[..]);
        assert!(decode_frame(&mut buf).is_err());
    }

    #[test]
    fn command_roundtrip_keeps_ext_fields() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 42);
        cmd.put_ext("topic", "orders");
        cmd.body = Bytes::from_static(b"payload");
        let encoded = cmd.encode().unwrap();
        let mut buf = encoded;
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let decoded = RemotingCommand::decode(frame).unwrap();
        assert_eq!(decoded.code, request_code::SEND_MESSAGE);
        assert_eq!(decoded.opaque, 42);
        assert_eq!(decoded.ext("topic"), Some("orders"));
        assert_eq!(&decoded.body[..], b"payload");
    }

    #[test]
    fn response_flag_is_set() {
        let cmd = RemotingCommand::response(response_code::SUCCESS, 1);
        assert!(cmd.is_response());
        assert!(!cmd.is_oneway());
    }

    #[test]
    fn decode_java_4_9_8_golden_frame() {
        // Produced by tools/java/FrameGolden.java against RocketMQ 4.9.8:
        // SEND_MESSAGE (10), opaque=42, language=JAVA, body=[1,2,3].
        const HEX: &str = "000000660000005f7b22636f6465223a31302c22666c6167223a302c226c616e6775616765223a224a415641222c226f7061717565223a34322c2273657269616c697a655479706543757272656e74525043223a224a534f4e222c2276657273696f6e223a307d010203";
        let bytes: Vec<u8> = (0..HEX.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&HEX[i..i + 2], 16).unwrap())
            .collect();
        let mut buf = BytesMut::from(&bytes[..]);
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        assert!(buf.is_empty());
        let cmd = RemotingCommand::decode(frame).unwrap();
        assert_eq!(cmd.code, request_code::SEND_MESSAGE);
        assert_eq!(cmd.opaque, 42);
        assert_eq!(cmd.language, "JAVA");
        assert_eq!(&cmd.body[..], &[1, 2, 3]);
    }

    #[test]
    fn binary_header_roundtrip() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 7);
        cmd.serialize_type = 1;
        cmd.put_ext("b", "orders");
        cmd.body = Bytes::from_static(b"body");
        let encoded = cmd.encode().unwrap();
        let mut buf = encoded;
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        assert_eq!(frame.serialize_type, 1);
        let decoded = RemotingCommand::decode(frame).unwrap();
        assert_eq!(decoded.code, request_code::SEND_MESSAGE_V2);
        assert_eq!(decoded.opaque, 7);
        assert_eq!(decoded.ext("b"), Some("orders"));
        assert_eq!(&decoded.body[..], b"body");
    }

    #[test]
    fn fast_response_ext_applies_and_encodes_like_map_fields() {
        let mut response = RemotingCommand::response(response_code::SUCCESS, 55);
        crate::header::SendMessageResponse {
            msg_id: "MSG-FAST-1".to_string(),
            queue_id: 3,
            queue_offset: 123456,
            transaction_id: None,
        }
        .apply_owned(&mut response);
        assert_eq!(response.ext("msgId"), Some("MSG-FAST-1"));
        assert_eq!(response.ext("queueId"), Some("3"));
        assert_eq!(response.ext("queueOffset"), Some("123456"));
        assert!(response.ext_fields.as_ref().unwrap().is_empty());
        let mut buf = response.encode().unwrap();
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let decoded = RemotingCommand::decode(frame).unwrap();
        assert_eq!(decoded.ext("msgId"), Some("MSG-FAST-1"));
        assert_eq!(decoded.ext("queueId"), Some("3"));
        assert_eq!(decoded.ext("queueOffset"), Some("123456"));
    }

    #[test]
    fn fast_send_v2_decode_matches_regular_parser() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 7);
        cmd.serialize_type = 1;
        for (k, v) in [
            ("a", "producer"),
            ("b", "orders"),
            ("c", "orders"),
            ("d", "4"),
            ("e", "3"),
            ("f", "0"),
            ("g", "1700000000123"),
            ("h", "1"),
            ("i", "UNIQ_KEY\u{1}ID1\u{2}TAGS\u{1}TagA\u{2}"),
            ("j", "2"),
            ("k", "false"),
            ("l", "3"),
            ("m", "false"),
            ("n", "broker-a"),
        ] {
            cmd.put_ext(k, v);
        }
        cmd.body = Bytes::from_static(b"body");
        let encoded = cmd.encode().unwrap();
        let mut normal_buf = encoded.clone();
        let normal_frame = decode_frame(&mut normal_buf).unwrap().unwrap();
        let normal = RemotingCommand::decode(normal_frame).unwrap();
        let expected =
            crate::header::SendMessageFields::from_ext(normal.ext_fields.as_ref(), true).unwrap();
        let mut fast_buf = encoded;
        let fast_frame = decode_frame(&mut fast_buf).unwrap().unwrap();
        let mut fast = RemotingCommand::decode_for_server(fast_frame, true).unwrap();
        let actual = fast.take_fast_send().expect("fast SEND fields");
        assert_eq!(actual.topic, expected.topic);
        assert_eq!(actual.queue_id, expected.queue_id);
        assert_eq!(actual.sys_flag, expected.sys_flag);
        assert_eq!(actual.born_timestamp, expected.born_timestamp);
        assert_eq!(actual.flag, expected.flag);
        assert_eq!(actual.properties, expected.properties);
        assert_eq!(actual.reconsume_times, expected.reconsume_times);
        assert_eq!(&fast.body[..], b"body");
        assert!(fast.ext_fields.as_ref().unwrap().is_empty());
    }

    #[test]
    fn fast_send_decode_falls_back_for_malformed_fields() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 8);
        cmd.serialize_type = 1;
        cmd.put_ext("a", "producer");
        cmd.put_ext("b", "orders");
        cmd.put_ext("e", "not-an-int");
        let mut buf = cmd.encode().unwrap();
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let mut decoded = RemotingCommand::decode_for_server(frame, true).unwrap();
        assert!(decoded.take_fast_send().is_none());
        assert_eq!(decoded.ext("b"), Some("orders"));
        assert_eq!(decoded.ext("e"), Some("not-an-int"));
    }

    #[test]
    fn fast_send_v1_decode_handles_long_field_names() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 9);
        cmd.serialize_type = 1;
        cmd.put_ext("producerGroup", "producer");
        cmd.put_ext("topic", "orders");
        cmd.put_ext("queueId", "2");
        cmd.put_ext("sysFlag", "0");
        cmd.put_ext("bornTimestamp", "1700000000456");
        cmd.put_ext("flag", "0");
        cmd.put_ext("properties", "UNIQ_KEY\u{1}ID2\u{2}");
        cmd.put_ext("reconsumeTimes", "1");
        let mut buf = cmd.encode().unwrap();
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let mut decoded = RemotingCommand::decode_for_server(frame, true).unwrap();
        let fields = decoded.take_fast_send().expect("fast v1 SEND fields");
        assert_eq!(fields.topic, "orders");
        assert_eq!(fields.queue_id, 2);
        assert_eq!(fields.born_timestamp, 1_700_000_000_456);
        assert_eq!(fields.properties, "UNIQ_KEY\u{1}ID2\u{2}");
        assert_eq!(fields.reconsume_times, 1);
    }

    #[test]
    fn fast_json_send_v2_decode_matches_regular_parser() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 17);
        for (k, v) in [
            ("a", "producer"),
            ("b", "JsonOrders"),
            ("e", "3"),
            ("f", "0"),
            ("g", "1700000000789"),
            ("h", "1"),
            ("i", "UNIQ_KEY\u{1}ID3\u{2}TAGS\u{1}TagJ\u{2}"),
            ("j", "0"),
            ("d", "4"),
            ("l", "3"),
        ] {
            cmd.put_ext(k, v);
        }
        let encoded = cmd.encode().unwrap();
        let mut normal_buf = encoded.clone();
        let normal_frame = decode_frame(&mut normal_buf).unwrap().unwrap();
        assert_eq!(normal_frame.serialize_type, 0);
        let normal = RemotingCommand::decode(normal_frame).unwrap();
        let expected =
            crate::header::SendMessageFields::from_ext(normal.ext_fields.as_ref(), true).unwrap();
        let mut fast_buf = encoded;
        let fast_frame = decode_frame(&mut fast_buf).unwrap().unwrap();
        let mut fast = RemotingCommand::decode_for_server(fast_frame, true).unwrap();
        let actual = fast.take_fast_send().expect("JSON fast SEND fields");
        assert_eq!(actual.topic, expected.topic);
        assert_eq!(actual.queue_id, expected.queue_id);
        assert_eq!(actual.sys_flag, expected.sys_flag);
        assert_eq!(actual.born_timestamp, expected.born_timestamp);
        assert_eq!(actual.flag, expected.flag);
        assert_eq!(actual.properties, expected.properties);
        assert_eq!(actual.reconsume_times, expected.reconsume_times);
        assert!(fast.ext_fields.as_ref().unwrap().is_empty());
    }

    #[test]
    fn fast_json_send_v1_handles_absent_optional_fields() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE, 18);
        for (k, v) in [
            ("producerGroup", "producer"),
            ("topic", "JsonOrdersV1"),
            ("queueId", "1"),
            ("sysFlag", "0"),
            ("bornTimestamp", "1700000000999"),
            ("flag", "0"),
        ] {
            cmd.put_ext(k, v);
        }
        let mut buf = cmd.encode().unwrap();
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let mut fast = RemotingCommand::decode_for_server(frame, true).unwrap();
        let fields = fast.take_fast_send().expect("JSON fast v1 fields");
        assert_eq!(fields.topic, "JsonOrdersV1");
        assert_eq!(fields.queue_id, 1);
        assert!(fields.properties.is_empty());
        assert_eq!(fields.reconsume_times, 0);
    }

    #[test]
    fn fast_json_send_decode_falls_back_for_invalid_numeric() {
        let mut cmd = RemotingCommand::request(request_code::SEND_MESSAGE_V2, 19);
        cmd.put_ext("a", "producer");
        cmd.put_ext("b", "JsonOrders");
        cmd.put_ext("e", "bad");
        let mut buf = cmd.encode().unwrap();
        let frame = decode_frame(&mut buf).unwrap().unwrap();
        let mut decoded = RemotingCommand::decode_for_server(frame, true).unwrap();
        assert!(decoded.take_fast_send().is_none());
        assert_eq!(decoded.ext("b"), Some("JsonOrders"));
        assert_eq!(decoded.ext("e"), Some("bad"));
    }

    /// The constant table is part of the wire contract: a wrong number silently
    /// routes a request to the wrong handler. These values are copied from
    /// RocketMQ 4.9.8 `RequestCode` / `ResponseCode`.
    #[test]
    fn codes_match_rocketmq_4_9_8() {
        assert_eq!(request_code::SEND_MESSAGE, 10);
        assert_eq!(request_code::SEND_MESSAGE_V2, 310);
        assert_eq!(request_code::SEND_BATCH_MESSAGE, 320);
        assert_eq!(request_code::PULL_MESSAGE, 11);
        assert_eq!(request_code::QUERY_MESSAGE, 12);
        assert_eq!(request_code::QUERY_CONSUMER_OFFSET, 14);
        assert_eq!(request_code::UPDATE_CONSUMER_OFFSET, 15);
        assert_eq!(request_code::GET_MAX_OFFSET, 30);
        assert_eq!(request_code::GET_MIN_OFFSET, 31);
        assert_eq!(request_code::SEARCH_OFFSET_BY_TIMESTAMP, 29);
        assert_eq!(request_code::GET_EARLIEST_MSG_STORETIME, 32);
        assert_eq!(request_code::VIEW_MESSAGE_BY_ID, 33);
        assert_eq!(request_code::GET_CONSUMER_LIST_BY_GROUP, 38);
        assert_eq!(request_code::CHECK_TRANSACTION_STATE, 39);
        assert_eq!(request_code::GET_ROUTEINFO_BY_TOPIC, 105);
        assert_eq!(request_code::REGISTER_BROKER, 103);
        assert_eq!(request_code::UNREGISTER_BROKER, 104);

        assert_eq!(response_code::SUCCESS, 0);
        assert_eq!(response_code::REQUEST_CODE_NOT_SUPPORTED, 3);
        assert_eq!(response_code::TRANSACTION_FAILED, 4);
        assert_eq!(response_code::FLUSH_DISK_TIMEOUT, 10);
        assert_eq!(response_code::VERSION_NOT_SUPPORTED, 15);
        assert_eq!(response_code::TOPIC_NOT_EXIST, 17);
        assert_eq!(response_code::TOPIC_EXIST_ALREADY, 18);
        assert_eq!(response_code::PULL_OFFSET_MOVED, 21);
        assert_eq!(response_code::QUERY_NOT_FOUND, 22);
        assert_eq!(response_code::SUBSCRIPTION_GROUP_NOT_EXIST, 26);
        assert_eq!(response_code::TRANSACTION_SHOULD_COMMIT, 200);
        assert_eq!(response_code::TRANSACTION_SHOULD_ROLLBACK, 201);
        assert_eq!(response_code::TRANSACTION_STATE_UNKNOW, 202);
    }
}

#[cfg(test)]
mod request_code_5x_tests {
    use super::request_code;

    #[test]
    fn includes_the_remaining_5_5_1_request_codes() {
        assert_eq!(request_code::UPDATE_AND_CREATE_TOPIC, 17);
        assert_eq!(request_code::GET_TOPIC_CONFIG, 351);
        assert_eq!(request_code::CONTROLLER_REGISTER_BROKER, 1003);
        assert_eq!(request_code::AUTH_CREATE_USER, 3001);
        assert_eq!(request_code::POP_ROLLBACK, 200056);
        assert_eq!(request_code::NOTIFY_UNSUBSCRIBE_LITE, 200073);
    }
}

#[cfg(test)]
mod dledger_code_tests {
    #[test]
    fn codes_match_dledger_0_3_1_2() {
        assert_eq!(crate::dledger_code::METADATA, 50000);
        assert_eq!(crate::dledger_code::APPEND, 50001);
        assert_eq!(crate::dledger_code::GET, 50002);
        assert_eq!(crate::dledger_code::VOTE, 51001);
        assert_eq!(crate::dledger_code::HEART_BEAT, 51002);
        assert_eq!(crate::dledger_code::PULL, 51003);
        assert_eq!(crate::dledger_code::PUSH, 51004);
        assert_eq!(crate::dledger_code::LEADERSHIP_TRANSFER, 51005);
    }
}
