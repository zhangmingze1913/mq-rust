//! gRPC authentication: verifies the `x-mq-authorization` metadata header.
//!
//! 5.x clients sign the header as
//! `MQv2-HMAC-SHA1 Credential=<accessKey>, SignedContent=<base64>, Signature=<base64>`
//! where Signature is HMAC-SHA1(secret, SignedContent bytes). The ACL file is
//! the same one the Remoting path uses (`MQ_GRPC_ACL_FILE`, ACL JSON schema).
//!
//! Scope: this layer authenticates every RPC. Topic/group-level authorization
//! remains enforced on the Remoting path; gRPC handlers do not yet apply the
//! per-account permission list.

#![allow(clippy::result_large_err)]

use std::sync::Arc;

use tonic::Status;

use crate::acl::AclPolicy;
use crate::hmac::{base64, hmac_sha1};

/// Access key verified by the interceptor, carried in request extensions so
/// handlers can apply topic/group permissions.
#[derive(Clone, Debug)]
pub struct AccessKey(pub String);

struct AclState {
    policy: AclPolicy,
    mtime: Option<std::time::SystemTime>,
    checked: std::time::Instant,
}

#[derive(Debug)]
pub struct GrpcAuth {
    path: Option<std::path::PathBuf>,
    state: std::sync::RwLock<AclState>,
}

impl std::fmt::Debug for AclState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AclState")
            .field("mtime", &self.mtime)
            .finish_non_exhaustive()
    }
}

impl GrpcAuth {
    const RELOAD_INTERVAL: std::time::Duration = std::time::Duration::from_millis(500);

    pub fn from_env() -> Result<Option<Arc<Self>>, String> {
        let Some(path) = std::env::var("MQ_GRPC_ACL_FILE").ok() else {
            return Ok(None);
        };
        if path.trim().is_empty() {
            return Ok(None);
        }
        let policy = AclPolicy::load(&path)?;
        if policy.is_empty() {
            return Ok(None);
        }
        let mtime = std::fs::metadata(&path)
            .and_then(|metadata| metadata.modified())
            .ok();
        tracing::info!(%path, "gRPC authentication enabled");
        Ok(Some(Arc::new(Self {
            path: Some(std::path::PathBuf::from(path)),
            state: std::sync::RwLock::new(AclState {
                policy,
                mtime,
                checked: std::time::Instant::now(),
            }),
        })))
    }

    pub fn new(policy: AclPolicy) -> Arc<Self> {
        Arc::new(Self {
            path: None,
            state: std::sync::RwLock::new(AclState {
                policy,
                mtime: None,
                checked: std::time::Instant::now(),
            }),
        })
    }

    /// Reload the ACL file when its mtime changes (checked at most every
    /// `RELOAD_INTERVAL`). A failed reload keeps the previous policy.
    fn refresh(&self) {
        let Some(path) = &self.path else {
            return;
        };
        {
            let state = self.state.read().unwrap();
            if state.checked.elapsed() < Self::RELOAD_INTERVAL {
                return;
            }
        }
        let mtime = std::fs::metadata(path)
            .and_then(|metadata| metadata.modified())
            .ok();
        let mut state = self.state.write().unwrap();
        state.checked = std::time::Instant::now();
        if mtime == state.mtime {
            return;
        }
        match AclPolicy::load(path.to_str().unwrap_or_default()) {
            Ok(policy) => {
                state.policy = policy;
                state.mtime = mtime;
                tracing::info!(path = %path.display(), "gRPC ACL reloaded");
            }
            Err(err) => {
                tracing::warn!(%err, path = %path.display(), "gRPC ACL reload failed");
            }
        }
    }

    /// Validate the authorization header and return the access key.
    #[allow(clippy::result_large_err)]
    pub fn verify(&self, header: Option<&str>) -> Result<String, Status> {
        let header = header
            .ok_or_else(|| Status::unauthenticated("x-mq-authorization metadata is missing"))?;
        let rest = header
            .strip_prefix("MQv2-HMAC-SHA1 ")
            .ok_or_else(|| Status::unauthenticated("unsupported authorization algorithm"))?;
        let mut access_key = None;
        let mut signed_content = None;
        let mut signature = None;
        for part in rest.split(',') {
            let part = part.trim();
            if let Some(value) = part.strip_prefix("Credential=") {
                access_key = Some(value.to_string());
            } else if let Some(value) = part.strip_prefix("SignedContent=") {
                signed_content = Some(value.to_string());
            } else if let Some(value) = part.strip_prefix("Signature=") {
                signature = Some(value.to_string());
            }
        }
        let (Some(access_key), Some(signed_content), Some(signature)) =
            (access_key, signed_content, signature)
        else {
            return Err(Status::unauthenticated(
                "authorization header is missing Credential, SignedContent or Signature",
            ));
        };
        self.refresh();
        let secret = {
            let state = self.state.read().unwrap();
            state
                .policy
                .secret(&access_key)
                .map(str::to_string)
                .ok_or_else(|| Status::unauthenticated("unknown access key"))?
        };
        let content = decode_base64(&signed_content)
            .ok_or_else(|| Status::unauthenticated("SignedContent is not valid base64"))?;
        let expected = base64(&hmac_sha1(secret.as_bytes(), &content));
        if !constant_time_eq(expected.as_bytes(), signature.as_bytes()) {
            return Err(Status::unauthenticated("signature mismatch"));
        }
        Ok(access_key)
    }

    /// Topic-scoped authorization for an authenticated access key.
    pub fn allows(&self, access_key: &str, topic: &str, action: &str) -> bool {
        self.refresh();
        self.state
            .read()
            .unwrap()
            .policy
            .allows(access_key, topic, action, "")
    }

    /// Group-scoped authorization for an authenticated access key.
    pub fn allows_group(&self, access_key: &str, topic: &str, group: &str, action: &str) -> bool {
        self.refresh();
        self.state
            .read()
            .unwrap()
            .policy
            .allows_group(access_key, topic, group, action, "")
    }

    /// Administrative keys are accounts with an `ANY`/`ALL` permission on `*`.
    pub fn is_admin(&self, access_key: &str) -> bool {
        self.refresh();
        self.state
            .read()
            .unwrap()
            .policy
            .allows(access_key, "*", "ANY", "")
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |acc, (a, b)| acc | (a ^ b))
        == 0
}

fn decode_base64(text: &str) -> Option<Vec<u8>> {
    const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let bytes = text.trim().as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    let mut buffer = 0u32;
    let mut bits = 0u32;
    for &byte in bytes {
        if byte == b'=' || byte == b'\n' || byte == b'\r' {
            continue;
        }
        let value = ALPHABET.iter().position(|&candidate| candidate == byte)? as u32;
        buffer = (buffer << 6) | value;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buffer >> bits) as u8);
            buffer &= (1 << bits) - 1;
        }
    }
    Some(out)
}

/// Interceptor validating the authorization header for one gRPC service.
pub fn interceptor(
    auth: Option<Arc<GrpcAuth>>,
) -> impl FnMut(tonic::Request<()>) -> Result<tonic::Request<()>, Status> + Clone {
    move |mut request: tonic::Request<()>| {
        if let Some(auth) = &auth {
            let header = request
                .metadata()
                .get("x-mq-authorization")
                .and_then(|value| value.to_str().ok());
            let access_key = auth.verify(header)?;
            request.extensions_mut().insert(AccessKey(access_key));
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> AclPolicy {
        let dir = std::env::temp_dir().join(format!(
            "mq-grpc-acl-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::create_dir_all(&dir);
        let path = dir.join("acl.json");
        std::fs::write(
            &path,
            r#"{"accounts":[{"accessKey":"ak","secretKey":"secret","permissions":[{"topic":"*","perm":"ANY"}]}]}"#,
        )
        .unwrap();
        AclPolicy::load(path.to_str().unwrap()).expect("acl file should load")
    }

    fn header(secret: &str, content: &str) -> String {
        let signature = base64(&hmac_sha1(secret.as_bytes(), content.as_bytes()));
        format!(
            "MQv2-HMAC-SHA1 Credential=ak, SignedContent={}, Signature={}",
            base64(content.as_bytes()),
            signature
        )
    }

    #[test]
    fn accepts_a_correct_signature() {
        let auth = GrpcAuth::new(policy());
        let header = header("secret", "content");
        assert_eq!(auth.verify(Some(&header)).unwrap(), "ak");
    }

    #[test]
    fn rejects_bad_signatures_and_unknown_keys() {
        let auth = GrpcAuth::new(policy());
        let bad = header("wrong", "content");
        assert!(auth.verify(Some(&bad)).is_err());
        let unknown = header("secret", "content").replace("Credential=ak", "Credential=nobody");
        assert!(auth.verify(Some(&unknown)).is_err());
        assert!(auth.verify(None).is_err());
        assert!(auth.verify(Some("Basic abc")).is_err());
    }
}
