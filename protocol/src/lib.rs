use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chacha20poly1305::{
    aead::{Aead, KeyInit, OsRng},
    ChaCha20Poly1305, Nonce,
};
use chrono::{DateTime, Local, Utc};
use rand::RngCore;
use serde::{Deserialize, Serialize};
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

pub const DEFAULT_TCP_PORT: u16 = 5000;
pub const DEFAULT_DISCOVERY_PORT: u16 = 5001;
pub const DISCOVERY_REQUEST: &str = "MESSAGERIE_LAN_DISCOVER_V1";
pub const DISCOVERY_REPLY_PREFIX: &str = "MESSAGERIE_LAN_HERE_V1";
pub const FILE_CHUNK_SIZE: usize = 32 * 1024;
pub const FILE_ACCEPT_TIMEOUT_SECS: u64 = 15;
pub const IDLE_TIMEOUT_SECS: u64 = 60;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PresenceStatus {
    Online,
    Away,
}

impl Default for PresenceStatus {
    fn default() -> Self {
        Self::Online
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UserPresence {
    pub username: String,
    pub status: PresenceStatus,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MessageType {
    Join,
    AuthOk,
    AuthFail,
    Message,
    Whisper,
    FileMeta,
    FileAccept,
    FileReject,
    FileTimeout,
    FileChunk,
    Presence,
    Users,
    System,
    Ping,
    Leave,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    #[serde(rename = "type")]
    pub msg_type: MessageType,
    pub sender: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recipient: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_size: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chunk_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_chunks: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence: Option<PresenceStatus>,
    #[serde(default)]
    pub encrypted: bool,
    pub timestamp: String,
    pub content: String,
}

fn stretch_key_32(secret: &str, salt: &[u8]) -> [u8; 32] {
    let mut state: [u64; 4] = [0; 4];
    for round in 0..100_000u64 {
        for lane in 0..4usize {
            let mut hasher = DefaultHasher::new();
            round.hash(&mut hasher);
            (lane as u64).hash(&mut hasher);
            state[lane].hash(&mut hasher);
            secret.hash(&mut hasher);
            salt.hash(&mut hasher);
            state[lane] = hasher.finish();
        }
    }
    let mut key = [0u8; 32];
    for (i, word) in state.iter().enumerate() {
        key[i * 8..(i + 1) * 8].copy_from_slice(&word.to_le_bytes());
    }
    key
}

pub fn encrypt_content(plaintext: &str, password: &str) -> Result<String, String> {
    let mut salt = [0u8; 16];
    OsRng.fill_bytes(&mut salt);
    let key = stretch_key_32(password, &salt);
    let cipher = ChaCha20Poly1305::new((&key).into());

    let mut nonce_bytes = [0u8; 12];
    OsRng.fill_bytes(&mut nonce_bytes);
    let nonce = Nonce::from_slice(&nonce_bytes);

    let ciphertext = cipher
        .encrypt(nonce, plaintext.as_bytes())
        .map_err(|_| "Échec du chiffrement ChaCha20-Poly1305".to_string())?;

    let mut payload = Vec::with_capacity(12 + ciphertext.len());
    payload.extend_from_slice(&nonce_bytes);
    payload.extend_from_slice(&ciphertext);

    Ok(format!("{}:{}", B64.encode(salt), B64.encode(payload)))
}

pub fn decrypt_content(encoded: &str, password: &str) -> Result<String, String> {
    let (salt_b64, payload_b64) = encoded
        .trim()
        .split_once(':')
        .ok_or_else(|| "Format chiffré invalide".to_string())?;

    let salt = B64
        .decode(salt_b64)
        .map_err(|e| format!("Sel Base64 invalide : {e}"))?;
    let raw = B64
        .decode(payload_b64)
        .map_err(|e| format!("Payload Base64 invalide : {e}"))?;
    if raw.len() < 12 {
        return Err("Données chiffrées trop courtes".to_string());
    }

    let key = stretch_key_32(password, &salt);
    let cipher = ChaCha20Poly1305::new((&key).into());
    let nonce = Nonce::from_slice(&raw[..12]);
    let plaintext = cipher
        .decrypt(nonce, &raw[12..])
        .map_err(|_| "Clé incorrecte ou message altéré".to_string())?;

    String::from_utf8(plaintext).map_err(|e| format!("UTF-8 invalide : {e}"))
}

impl ChatMessage {
    pub fn new(
        msg_type: MessageType,
        sender: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        Self {
            msg_type,
            sender: sender.into(),
            recipient: None,
            file_name: None,
            file_size: None,
            file_id: None,
            chunk_index: None,
            total_chunks: None,
            presence: None,
            encrypted: false,
            timestamp: Utc::now().to_rfc3339(),
            content: content.into(),
        }
    }

    pub fn whisper(
        sender: impl Into<String>,
        recipient: impl Into<String>,
        content: impl Into<String>,
    ) -> Self {
        let mut m = Self::new(MessageType::Whisper, sender, content);
        m.recipient = Some(recipient.into());
        m
    }

    pub fn with_optional_encryption(mut self, password: Option<&str>) -> Result<Self, String> {
        if let Some(pw) = password {
            let trimmed = pw.trim();
            if !trimmed.is_empty() && !self.encrypted {
                self.content = encrypt_content(&self.content, trimmed)?;
                self.encrypted = true;
            }
        }
        Ok(self)
    }

    pub fn decrypt_if_needed(&mut self, password: Option<&str>) {
        if !self.encrypted {
            return;
        }
        match password {
            Some(pw) if !pw.trim().is_empty() => match decrypt_content(&self.content, pw.trim()) {
                Ok(clear) => {
                    self.content = clear;
                    self.encrypted = false;
                }
                Err(_) => {
                    self.content = "[Message chiffré — mot de passe incorrect]".to_string();
                }
            },
            _ => {
                self.content = "[Message chiffré — mot de passe requis]".to_string();
            }
        }
    }

    pub fn format_local_hm(&self) -> String {
        if let Ok(dt) = DateTime::parse_from_rfc3339(&self.timestamp) {
            dt.with_timezone(&Local).format("%H:%M").to_string()
        } else {
            "--:--".to_string()
        }
    }

    pub fn to_json_line(&self) -> Result<String, serde_json::Error> {
        let mut line = serde_json::to_string(self)?;
        line.push('\n');
        Ok(line)
    }

    pub fn from_json_line(line: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str::<ChatMessage>(line.trim())
    }
}