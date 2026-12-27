use bytes::Bytes;
use hmac::{Hmac, Mac};
use serde_json::{Map, Value, to_vec};
use sha2::Sha256;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

const DELIMITER: &[u8] = b"<IDS|MSG>";
type HmacSha256 = Hmac<Sha256>;

/// Format `t` as an RFC 3339 UTC timestamp (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
pub fn rfc3339(t: SystemTime) -> String {
    let dur = t.duration_since(UNIX_EPOCH).unwrap_or_default();
    let secs = dur.as_secs();
    let micros = dur.subsec_micros();
    let (days, rem) = (secs / 86_400, secs % 86_400);
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Howard Hinnant's civil_from_days algorithm.
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + u64::from(mo <= 2);
    format!("{y:04}-{mo:02}-{d:02}T{h:02}:{m:02}:{s:02}.{micros:06}Z")
}

#[derive(Debug)]
pub enum WireError { MissingDelimiter, MissingParts, BadSignature, DuplicateSignature, Json(serde_json::Error) }

impl std::fmt::Display for WireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingDelimiter => write!(f, "missing <IDS|MSG> delimiter"), Self::MissingParts => write!(f, "insufficient Jupyter message parts"),
            Self::BadSignature => write!(f, "invalid message signature"), Self::DuplicateSignature => write!(f, "duplicate message signature"),
            Self::Json(error) => write!(f, "invalid message JSON: {error}")
        }
    }
}

impl std::error::Error for WireError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { match self { Self::Json(error) => Some(error), _ => None } }
}

impl From<serde_json::Error> for WireError { fn from(error: serde_json::Error) -> Self { Self::Json(error) } }

#[derive(Clone, Debug, Default)]
pub struct Message {
    pub identities: Vec<Bytes>, pub header: Map<String, Value>, pub parent_header: Map<String, Value>, pub metadata: Map<String, Value>, pub content: Value,
    pub buffers: Vec<Bytes>
}

fn field<'a>(map: &'a Map<String, Value>, key: &str) -> Option<&'a str> { map.get(key).and_then(Value::as_str).filter(|s| !s.is_empty()) }

impl Message {
    pub fn msg_type(&self) -> &str { field(&self.header, "msg_type").unwrap_or("") }
    pub fn msg_id(&self) -> &str { field(&self.header, "msg_id").unwrap_or("") }
    pub fn session(&self) -> Option<&str> { field(&self.header, "session") }
    pub fn subshell_id(&self) -> Option<&str> { field(&self.header, "subshell_id") }
    pub fn parent_id(&self) -> Option<&str> { field(&self.parent_header, "msg_id") }
    pub fn parent_session(&self) -> Option<&str> { field(&self.parent_header, "session") }
}

#[derive(Clone)]
pub struct Session { key: Arc<Vec<u8>>, seen: Arc<Mutex<HashSet<Vec<u8>>>>, session: Arc<String>, username: Arc<String> }

impl Session {
    pub fn new(key: impl Into<Vec<u8>>, username: impl Into<String>) -> Self {
        Self { key: Arc::new(key.into()), seen: Arc::new(Mutex::new(HashSet::new())), session: Arc::new(uuid::Uuid::new_v4().to_string()),
            username: Arc::new(username.into()) }
    }

    pub fn id(&self) -> &str { &self.session }

    fn signature(&self, json_parts: &[Bytes]) -> Vec<u8> {
        if self.key.is_empty() { return vec![]; }
        let mut mac = HmacSha256::new_from_slice(&self.key).expect("HMAC accepts arbitrary key sizes");
        for part in json_parts { mac.update(part); }
        hex::encode(mac.finalize().into_bytes()).into_bytes()
    }

    pub fn decode(&self, frames: Vec<Bytes>) -> Result<Message, WireError> {
        let at = frames.iter().position(|part| &part[..] == DELIMITER).ok_or(WireError::MissingDelimiter)?;
        let [_, signature, header, parent_header, metadata, content, buffers @ ..] = &frames[at..] else { return Err(WireError::MissingParts) };
        if !self.key.is_empty() {
            if self.signature(&frames[at + 2..at + 6]) != signature.as_ref() { return Err(WireError::BadSignature); }
            let mut seen = self.seen.lock().expect("wire replay lock poisoned");
            if !seen.insert(signature.to_vec()) { return Err(WireError::DuplicateSignature); }
        }
        Ok(Message { identities: frames[..at].to_vec(), header: serde_json::from_slice(header)?, parent_header: serde_json::from_slice(parent_header)?,
            metadata: serde_json::from_slice(metadata)?, content: serde_json::from_slice(content)?, buffers: buffers.to_vec() })
    }

    pub fn encode(&self, message: &Message) -> Result<Vec<Bytes>, WireError> {
        let Message { identities, header, parent_header, metadata, content, buffers } = message;
        let json = [to_vec(header)?, to_vec(parent_header)?, to_vec(metadata)?, to_vec(content)?].map(Bytes::from);
        let prefix = [Bytes::from_static(DELIMITER), self.signature(&json).into()];
        Ok([identities, &prefix[..], &json, buffers].concat())
    }

    pub fn message(&self, msg_type: &str, content: Value, parent: Option<&Message>) -> Message {
        let header = [
            ("msg_id", uuid::Uuid::new_v4().to_string()), ("session", self.session.to_string()), ("username", self.username.to_string()),
            ("date", rfc3339(SystemTime::now())), ("msg_type", msg_type.into()), ("version", "5.3".into()),
        ].map(|(key, value)| (key.to_owned(), value.into()));
        Message { header: Map::from_iter(header), parent_header: parent.map(|message| message.header.clone()).unwrap_or_default(), content, ..Default::default()
        }
    }

    pub fn reply(&self, request: &Message, msg_type: &str, content: Value) -> Message { self.message(msg_type, content, Some(request)) }
}
