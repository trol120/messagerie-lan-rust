use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use eframe::egui;
use messagerie_protocol::{
    ChatMessage, MessageType, PresenceStatus, UserPresence, DEFAULT_DISCOVERY_PORT,
    DEFAULT_TCP_PORT, DISCOVERY_REPLY_PREFIX, DISCOVERY_REQUEST, FILE_ACCEPT_TIMEOUT_SECS,
    FILE_CHUNK_SIZE, IDLE_TIMEOUT_SECS,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HISTORY_FILE: &str = "chat_history.jsonl";
const DOWNLOADS_DIR: &str = "downloads";

#[derive(Serialize, Deserialize)]
struct PersistedEntry {
    time: String,
    label: String,
    text: String,
    kind: String,
}

struct OutgoingFileJob {
    recipient: String,
    file_name: String,
    created_at: Instant,
    accepted: bool,
}

struct IncomingFileOffer {
    file_id: String,
    sender: String,
    file_name: String,
    file_size: u64,
    total_chunks: u32,
    received_at: Instant,
    accepted: bool,
    chunks: HashMap<u32, Vec<u8>>,
}

enum UiEvent {
    Connected,
    ConnectionError(String),
    IncomingMessage(ChatMessage),
    UsersUpdated(Vec<UserPresence>),
    LanScanFinished(Option<(String, String)>),
    Disconnected { reason: String, unexpected: bool },
}

enum OutgoingCmd {
    SendMessage(String),
    SendWhisper {
        recipient: String,
        content: String,
    },
    SetPresence(PresenceStatus),
    ProposeFile {
        recipient: String,
        path: PathBuf,
    },
    RespondFileOffer {
        tagged_id: String,
        file_id: String,
        recipient: String,
        file_name: String,
        accept: bool,
    },
    NotifyFileTimeout {
        file_id: String,
        recipient: String,
        file_name: String,
    },
    Disconnect,
}

#[derive(Clone, PartialEq, Eq)]
enum EntryKind {
    System,
    Public,
    Whisper,
}

#[derive(Clone)]
struct DisplayEntry {
    time: String,
    label: String,
    text: String,
    kind: EntryKind,
}

struct ChatApp {
    host: String,
    port: String,
    username: String,
    password: String,
    auto_reconnect: bool,

    connected: bool,
    connecting: bool,
    scanning: bool,
    manual_disconnect: bool,
    reconnect_attempt: u32,
    next_reconnect_at: Option<Instant>,
    status_error: Option<String>,

    last_activity: Instant,
    my_presence: PresenceStatus,
    banner_notification: Option<String>,

    cmd_tx: Option<Sender<OutgoingCmd>>,
    event_rx: Option<Receiver<UiEvent>>,

    messages: Vec<DisplayEntry>,
    online_users: Vec<UserPresence>,
    selected_recipient: String,
    draft: String,

    outgoing_files: HashMap<String, OutgoingFileJob>,
    incoming_files: HashMap<String, IncomingFileOffer>,
}

impl Default for ChatApp {
    fn default() -> Self {
        let mut app = Self {
            host: "127.0.0.1".to_string(),
            port: DEFAULT_TCP_PORT.to_string(),
            username: "alice".to_string(),
            password: String::new(),
            auto_reconnect: true,
            connected: false,
            connecting: false,
            scanning: false,
            manual_disconnect: false,
            reconnect_attempt: 0,
            next_reconnect_at: None,
            status_error: None,
            last_activity: Instant::now(),
            my_presence: PresenceStatus::Online,
            banner_notification: None,
            cmd_tx: None,
            event_rx: None,
            messages: Vec::new(),
            online_users: Vec::new(),
            selected_recipient: String::new(),
            draft: String::new(),
            outgoing_files: HashMap::new(),
            incoming_files: HashMap::new(),
        };
        app.load_history();
        app
    }
}

fn append_history(entry: &DisplayEntry) {
    let persisted = PersistedEntry {
        time: entry.time.clone(),
        label: entry.label.clone(),
        text: entry.text.clone(),
        kind: match entry.kind {
            EntryKind::System => "system".to_string(),
            EntryKind::Public => "public".to_string(),
            EntryKind::Whisper => "whisper".to_string(),
        },
    };
    if let Ok(mut json_line) = serde_json::to_string(&persisted) {
        json_line.push('\n');
        if let Ok(mut file) = OpenOptions::new()
            .create(true)
            .append(true)
            .open(HISTORY_FILE)
        {
            let _ = file.write_all(json_line.as_bytes());
        }
    }
}

fn send_json_line(stream: &mut TcpStream, msg: &ChatMessage) -> Result<(), String> {
    let line = msg
        .to_json_line()
        .map_err(|e| format!("Erreur sérialisation JSON : {e}"))?;
    stream
        .write_all(line.as_bytes())
        .map_err(|e| format!("Erreur envoi TCP : {e}"))
}

fn discover_lan_server() -> Option<(String, String)> {
    let socket = UdpSocket::bind("0.0.0.0:0").ok()?;
    let _ = socket.set_broadcast(true);
    let _ = socket.set_read_timeout(Some(Duration::from_millis(700)));

    let target: SocketAddr = format!("255.255.255.255:{DEFAULT_DISCOVERY_PORT}")
        .parse()
        .ok()?;
    socket.send_to(DISCOVERY_REQUEST.as_bytes(), target).ok()?;

    let mut buf = [0u8; 256];
    if let Ok((len, src)) = socket.recv_from(&mut buf) {
        let reply = String::from_utf8_lossy(&buf[..len]);
        let trimmed = reply.trim();
        if let Some(rest) = trimmed.strip_prefix(&format!("{DISCOVERY_REPLY_PREFIX}:")) {
            let port = rest.trim();
            if !port.is_empty() {
                return Some((src.ip().to_string(), port.to_string()));
            }
        }
    }
    None
}

fn transmit_chunks_now(
    stream: &mut TcpStream,
    sender: &str,
    recipient: &str,
    file_id: &str,
    bytes: &[u8],
    password: Option<&str>,
) -> Result<(), String> {
    let total_chunks = ((bytes.len() + FILE_CHUNK_SIZE - 1) / FILE_CHUNK_SIZE).max(1) as u32;
    for idx in 0..total_chunks {
        let start = (idx as usize) * FILE_CHUNK_SIZE;
        let end = ((idx + 1) as usize * FILE_CHUNK_SIZE).min(bytes.len());
        let b64_part = B64.encode(&bytes[start..end]);

        let mut chunk_msg = ChatMessage::new(MessageType::FileChunk, sender, b64_part);
        chunk_msg.recipient = Some(recipient.to_string());
        chunk_msg.file_id = Some(file_id.to_string());
        chunk_msg.chunk_index = Some(idx);
        chunk_msg.total_chunks = Some(total_chunks);
        let wire = chunk_msg.with_optional_encryption(password)?;
        send_json_line(stream, &wire)?;
        thread::sleep(Duration::from_millis(4));
    }
    Ok(())
}

impl ChatApp {
    fn load_history(&mut self) {
        let Ok(file) = File::open(HISTORY_FILE) else {
            return;
        };
        let reader = BufReader::new(file);
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(p) = serde_json::from_str::<PersistedEntry>(&line) {
                let kind = match p.kind.as_str() {
                    "whisper" => EntryKind::Whisper,
                    "public" => EntryKind::Public,
                    _ => EntryKind::System,
                };
                self.messages.push(DisplayEntry {
                    time: p.time,
                    label: p.label,
                    text: p.text,
                    kind,
                });
            }
        }
    }

    fn clear_history(&mut self) {
        self.messages.clear();
        let _ = fs::remove_file(HISTORY_FILE);
    }

    fn push_entry(&mut self, entry: DisplayEntry) {
        append_history(&entry);
        self.messages.push(entry);
    }

    fn note_user_activity(&mut self) {
        self.last_activity = Instant::now();
        if self.connected && self.my_presence == PresenceStatus::Away {
            self.my_presence = PresenceStatus::Online;
            if let Some(tx) = &self.cmd_tx {
                let _ = tx.send(OutgoingCmd::SetPresence(PresenceStatus::Online));
            }
        }
    }

    fn update_idle_presence(&mut self) {
        if !self.connected {
            return;
        }
        if self.my_presence == PresenceStatus::Online
            && self.last_activity.elapsed() >= Duration::from_secs(IDLE_TIMEOUT_SECS)
        {
            self.my_presence = PresenceStatus::Away;
            if let Some(tx) = &self.cmd_tx {
                let _ = tx.send(OutgoingCmd::SetPresence(PresenceStatus::Away));
            }
        }
    }

    fn trigger_lan_scan(&mut self) {
        if self.scanning {
            return;
        }
        self.scanning = true;
        self.status_error = None;

        if self.event_rx.is_none() {
            let (tx, rx) = mpsc::channel::<UiEvent>();
            self.event_rx = Some(rx);
            thread::spawn(move || {
                let res = discover_lan_server();
                let _ = tx.send(UiEvent::LanScanFinished(res));
            });
            return;
        }

        let found = discover_lan_server();
        self.scanning = false;
        match found {
            Some((ip, port)) => {
                self.host = ip;
                self.port = port;
            }
            None => {
                self.status_error = Some(
                    "Aucun serveur détecté sur le LAN (vérifiez le pare-feu UDP 5001).".to_string(),
                );
            }
        }
    }

    fn start_connection(&mut self) {
        let host = self.host.trim().to_string();
        let port_str = self.port.trim().to_string();
        let username = self.username.trim().to_string();
        let password = if self.password.trim().is_empty() {
            None
        } else {
            Some(self.password.trim().to_string())
        };

        if host.is_empty() || port_str.is_empty() || username.is_empty() {
            self.status_error = Some("Renseignez l'IP, le port et un pseudo.".to_string());
            return;
        }

        if port_str.parse::<u16>().is_err() {
            self.status_error = Some("Port invalide (1 à 65535).".to_string());
            return;
        }

        let addr = format!("{host}:{port_str}");
        let (event_tx, event_rx) = mpsc::channel::<UiEvent>();
        let (cmd_tx, cmd_rx) = mpsc::channel::<OutgoingCmd>();

        self.connecting = true;
        self.manual_disconnect = false;
        self.next_reconnect_at = None;
        self.status_error = None;
        self.online_users.clear();
        self.outgoing_files.clear();
        self.incoming_files.clear();
        self.event_rx = Some(event_rx);
        self.cmd_tx = Some(cmd_tx);

        thread::spawn(move || {
            let mut stream = match TcpStream::connect(&addr) {
                Ok(s) => s,
                Err(e) => {
                    let _ = event_tx.send(UiEvent::ConnectionError(format!(
                        "Connexion impossible à {addr} : {e}"
                    )));
                    return;
                }
            };

            let read_stream = match stream.try_clone() {
                Ok(s) => s,
                Err(e) => {
                    let _ = event_tx.send(UiEvent::ConnectionError(format!(
                        "Erreur clonage socket : {e}"
                    )));
                    return;
                }
            };

            let join_msg = ChatMessage::new(
                MessageType::Join,
                username.clone(),
                password.clone().unwrap_or_default(),
            );
            if let Err(e) = send_json_line(&mut stream, &join_msg) {
                let _ = event_tx.send(UiEvent::ConnectionError(e));
                return;
            }

            let mut reader = BufReader::new(read_stream);
            let mut first_line = String::new();
            match reader.read_line(&mut first_line) {
                Ok(0) => {
                    let _ = event_tx.send(UiEvent::ConnectionError(
                        "Connexion refusée ou fermée par le serveur.".to_string(),
                    ));
                    return;
                }
                Ok(_) => {
                    if let Ok(mut reply) = ChatMessage::from_json_line(&first_line) {
                        reply.decrypt_if_needed(password.as_deref());
                        if reply.msg_type == MessageType::AuthFail {
                            let _ = event_tx.send(UiEvent::ConnectionError(reply.content));
                            return;
                        }
                    }
                }
                Err(e) => {
                    let _ = event_tx.send(UiEvent::ConnectionError(format!(
                        "Erreur handshake serveur : {e}"
                    )));
                    return;
                }
            }

            let _ = event_tx.send(UiEvent::Connected);

            let reader_tx = event_tx.clone();
            let pw_reader = password.clone();
            let reader_handle = thread::spawn(move || {
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line) {
                        Ok(0) => {
                            let _ = reader_tx.send(UiEvent::Disconnected {
                                reason: "Le serveur a fermé la connexion.".to_string(),
                                unexpected: true,
                            });
                            break;
                        }
                        Ok(_) => {
                            if line.trim().is_empty() {
                                continue;
                            }
                            if let Ok(mut msg) = ChatMessage::from_json_line(&line) {
                                msg.decrypt_if_needed(pw_reader.as_deref());
                                match msg.msg_type {
                                    MessageType::Users => {
                                        let users: Vec<UserPresence> =
                                            serde_json::from_str(&msg.content).unwrap_or_default();
                                        let _ = reader_tx.send(UiEvent::UsersUpdated(users));
                                    }
                                    MessageType::Ping => {}
                                    _ => {
                                        let _ = reader_tx.send(UiEvent::IncomingMessage(msg));
                                    }
                                }
                            }
                        }
                        Err(e) => {
                            let _ = reader_tx.send(UiEvent::Disconnected {
                                reason: format!("Connexion interrompue : {e}"),
                                unexpected: true,
                            });
                            break;
                        }
                    }
                }
            });

            let ping_stream_res = stream.try_clone();
            let ping_tx = event_tx.clone();
            let ping_handle = thread::spawn(move || {
                if let Ok(mut pstream) = ping_stream_res {
                    loop {
                        thread::sleep(Duration::from_secs(15));
                        let ping_msg = ChatMessage::new(MessageType::Ping, "client", "ping");
                        if send_json_line(&mut pstream, &ping_msg).is_err() {
                            let _ = ping_tx.send(UiEvent::Disconnected {
                                reason: "Perte du keepalive serveur.".to_string(),
                                unexpected: true,
                            });
                            break;
                        }
                    }
                }
            });

            let mut staged_files: HashMap<String, (String, String, Vec<u8>)> = HashMap::new();

            while let Ok(cmd) = cmd_rx.recv() {
                match cmd {
                    OutgoingCmd::SendMessage(text) => {
                        let raw = ChatMessage::new(MessageType::Message, username.clone(), text);
                        let wire = match raw.clone().with_optional_encryption(password.as_deref()) {
                            Ok(m) => m,
                            Err(e) => {
                                let _ = event_tx.send(UiEvent::Disconnected {
                                    reason: e,
                                    unexpected: false,
                                });
                                break;
                            }
                        };
                        if send_json_line(&mut stream, &wire).is_ok() {
                            let _ = event_tx.send(UiEvent::IncomingMessage(raw));
                        } else {
                            let _ = event_tx.send(UiEvent::Disconnected {
                                reason: "Échec d'envoi du message.".to_string(),
                                unexpected: true,
                            });
                            break;
                        }
                    }
                    OutgoingCmd::SendWhisper { recipient, content } => {
                        let raw = ChatMessage::whisper(username.clone(), recipient, content);
                        let wire = match raw.clone().with_optional_encryption(password.as_deref()) {
                            Ok(m) => m,
                            Err(e) => {
                                let _ = event_tx.send(UiEvent::Disconnected {
                                    reason: e,
                                    unexpected: false,
                                });
                                break;
                            }
                        };
                        if send_json_line(&mut stream, &wire).is_err() {
                            let _ = event_tx.send(UiEvent::Disconnected {
                                reason: "Échec d'envoi du message privé.".to_string(),
                                unexpected: true,
                            });
                            break;
                        }
                    }
                    OutgoingCmd::SetPresence(status) => {
                        let mut pmsg =
                            ChatMessage::new(MessageType::Presence, username.clone(), "");
                        pmsg.presence = Some(status);
                        let _ = send_json_line(&mut stream, &pmsg);
                    }
                    OutgoingCmd::ProposeFile { recipient, path } => {
                        let file_res = File::open(&path).and_then(|mut f| {
                            let mut buf = Vec::new();
                            f.read_to_end(&mut buf)?;
                            Ok(buf)
                        });
                        match file_res {
                            Ok(bytes) => {
                                let file_name = path
                                    .file_name()
                                    .and_then(|n| n.to_str())
                                    .unwrap_or("fichier.bin")
                                    .to_string();
                                let total_chunks =
                                    ((bytes.len() + FILE_CHUNK_SIZE - 1) / FILE_CHUNK_SIZE).max(1)
                                        as u32;
                                let nanos = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .map(|d| d.as_nanos())
                                    .unwrap_or(0);
                                let file_id = format!("{username}-{nanos}");

                                staged_files.insert(
                                    file_id.clone(),
                                    (recipient.clone(), file_name.clone(), bytes.clone()),
                                );

                                let mut meta = ChatMessage::new(
                                    MessageType::FileMeta,
                                    username.clone(),
                                    format!(
                                        "Demande d'envoi de '{file_name}' ({} octets)",
                                        bytes.len()
                                    ),
                                );
                                meta.recipient = Some(recipient.clone());
                                meta.file_name = Some(file_name);
                                meta.file_size = Some(bytes.len() as u64);
                                meta.file_id = Some(file_id);
                                meta.total_chunks = Some(total_chunks);
                                if let Ok(wire) = meta.with_optional_encryption(password.as_deref())
                                {
                                    let _ = send_json_line(&mut stream, &wire);
                                }
                            }
                            Err(e) => {
                                let sys = ChatMessage::new(
                                    MessageType::System,
                                    "client",
                                    format!("Lecture fichier impossible : {e}"),
                                );
                                let _ = event_tx.send(UiEvent::IncomingMessage(sys));
                            }
                        }
                    }
                    OutgoingCmd::RespondFileOffer {
                        tagged_id,
                        file_id,
                        recipient,
                        file_name,
                        accept,
                    } => {
                        let _ = tagged_id;
                        if accept {
                            let mut acc = ChatMessage::new(
                                MessageType::FileAccept,
                                username.clone(),
                                "accepté",
                            );
                            acc.recipient = Some(recipient.clone());
                            acc.file_id = Some(file_id.clone());
                            acc.file_name = Some(file_name.clone());
                            let _ = send_json_line(&mut stream, &acc);

                            if let Some((_rec, _fname, bytes)) = staged_files.remove(&file_id) {
                                let _ = transmit_chunks_now(
                                    &mut stream,
                                    &username,
                                    &recipient,
                                    &file_id,
                                    &bytes,
                                    password.as_deref(),
                                );
                            }
                        } else {
                            let mut rej = ChatMessage::new(
                                MessageType::FileReject,
                                username.clone(),
                                "refusé",
                            );
                            rej.recipient = Some(recipient);
                            rej.file_id = Some(file_id);
                            rej.file_name = Some(file_name);
                            let _ = send_json_line(&mut stream, &rej);
                        }
                    }
                    OutgoingCmd::NotifyFileTimeout {
                        file_id,
                        recipient,
                        file_name,
                    } => {
                        staged_files.remove(&file_id);
                        let mut to = ChatMessage::new(
                            MessageType::FileTimeout,
                            username.clone(),
                            "délai dépassé",
                        );
                        to.recipient = Some(recipient);
                        to.file_id = Some(file_id);
                        to.file_name = Some(file_name);
                        let _ = send_json_line(&mut stream, &to);
                    }
                    OutgoingCmd::Disconnect => {
                        let leave_msg = ChatMessage::new(
                            MessageType::Leave,
                            username.clone(),
                            "a quitté le salon",
                        );
                        let _ = send_json_line(&mut stream, &leave_msg);
                        let _ = event_tx.send(UiEvent::Disconnected {
                            reason: "Déconnecté.".to_string(),
                            unexpected: false,
                        });
                        break;
                    }
                }

                // Déclenche l'envoi réel si l'utilisateur a reçu un FileAccept localement enregistré
                let accepted_ids: Vec<String> = staged_files
                    .keys()
                    .filter(|k| k.starts_with("__SEND_NOW__:"))
                    .cloned()
                    .collect();
                for fid in accepted_ids {
                    if let Some((recipient, _fname, bytes)) = staged_files.remove(&fid) {
                        let real_id = fid.trim_start_matches("__SEND_NOW__:");
                        let _ = transmit_chunks_now(
                            &mut stream,
                            &username,
                            &recipient,
                            real_id,
                            &bytes,
                            password.as_deref(),
                        );
                    }
                }
            }

            let _ = stream.shutdown(std::net::Shutdown::Both);
            let _ = reader_handle.join();
            let _ = ping_handle.join();
        });
    }

    fn disconnect(&mut self) {
        self.manual_disconnect = true;
        self.reconnect_attempt = 0;
        self.next_reconnect_at = None;
        if let Some(tx) = &self.cmd_tx {
            let _ = tx.send(OutgoingCmd::Disconnect);
        }
        self.connected = false;
        self.connecting = false;
        self.online_users.clear();
        self.cmd_tx = None;
        self.event_rx = None;
    }

    fn send_current_draft(&mut self) {
        self.note_user_activity();
        let content = self.draft.trim().to_string();
        if content.is_empty() {
            return;
        }

        if let Some(rest) = content.strip_prefix("/w ") {
            let mut parts = rest.trim_start().splitn(2, char::is_whitespace);
            let recipient = parts.next().unwrap_or("").trim().to_string();
            let body = parts.next().unwrap_or("").trim().to_string();
            if recipient.is_empty() || body.is_empty() {
                self.push_entry(DisplayEntry {
                    time: "--:--".to_string(),
                    label: "Info".to_string(),
                    text: "Usage : /w <pseudo> <message>".to_string(),
                    kind: EntryKind::System,
                });
                self.draft.clear();
                return;
            }
            if recipient.eq_ignore_ascii_case(self.username.trim()) {
                self.push_entry(DisplayEntry {
                    time: "--:--".to_string(),
                    label: "Info".to_string(),
                    text: "Impossible de s'envoyer un message privé à soi-même.".to_string(),
                    kind: EntryKind::System,
                });
                self.draft.clear();
                return;
            }
            if let Some(tx) = &self.cmd_tx {
                let _ = tx.send(OutgoingCmd::SendWhisper {
                    recipient,
                    content: body,
                });
                self.draft.clear();
            }
            return;
        }

        if let Some(tx) = &self.cmd_tx {
            let _ = tx.send(OutgoingCmd::SendMessage(content));
            self.draft.clear();
        }
    }

    fn pick_and_propose_file(&mut self) {
        self.note_user_activity();
        let recipient = self.selected_recipient.trim().to_string();
        if recipient.is_empty() {
            self.push_entry(DisplayEntry {
                time: "--:--".to_string(),
                label: "Fichier".to_string(),
                text: "Sélectionnez un destinataire dans la liste à droite.".to_string(),
                kind: EntryKind::System,
            });
            return;
        }
        if recipient.eq_ignore_ascii_case(self.username.trim()) {
            self.push_entry(DisplayEntry {
                time: "--:--".to_string(),
                label: "Fichier".to_string(),
                text: "Impossible de s'envoyer un fichier à soi-même.".to_string(),
                kind: EntryKind::System,
            });
            return;
        }

        if let Some(path) = rfd::FileDialog::new().pick_file() {
            let fname = path
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or("fichier.bin")
                .to_string();
            let job_id = format!("pending-{}", Instant::now().elapsed().as_nanos());
            self.outgoing_files.insert(
                job_id,
                OutgoingFileJob {
                    recipient: recipient.clone(),
                    file_name: fname,
                    created_at: Instant::now(),
                    accepted: false,
                },
            );
            if let Some(tx) = &self.cmd_tx {
                let _ = tx.send(OutgoingCmd::ProposeFile { recipient, path });
            }
        }
    }

    fn check_file_timeouts(&mut self) {
        if !self.connected {
            return;
        }
        let timeout_dur = Duration::from_secs(FILE_ACCEPT_TIMEOUT_SECS);

        let expired_out: Vec<(String, String, String)> = self
            .outgoing_files
            .iter()
            .filter(|(_, job)| !job.accepted && job.created_at.elapsed() >= timeout_dur)
            .map(|(id, job)| (id.clone(), job.recipient.clone(), job.file_name.clone()))
            .collect();

        for (fid, rec, fname) in expired_out {
            self.outgoing_files.remove(&fid);
            self.push_entry(DisplayEntry {
                time: "--:--".to_string(),
                label: "Fichier".to_string(),
                text: format!("{rec} n'a pas répondu à temps pour '{fname}' (transfert annulé)."),
                kind: EntryKind::System,
            });
            if let Some(tx) = &self.cmd_tx {
                let _ = tx.send(OutgoingCmd::NotifyFileTimeout {
                    file_id: fid,
                    recipient: rec,
                    file_name: fname,
                });
            }
        }

        let expired_in: Vec<String> = self
            .incoming_files
            .iter()
            .filter(|(_, offer)| !offer.accepted && offer.received_at.elapsed() >= timeout_dur)
            .map(|(id, _)| id.clone())
            .collect();

        for fid in expired_in {
            if let Some(offer) = self.incoming_files.remove(&fid) {
                self.push_entry(DisplayEntry {
                    time: "--:--".to_string(),
                    label: "Fichier".to_string(),
                    text: format!(
                        "Demande de fichier '{}' de {} expirée.",
                        offer.file_name, offer.sender
                    ),
                    kind: EntryKind::System,
                });
            }
        }
    }

    fn handle_file_protocol_message(&mut self, msg: ChatMessage, ctx: &egui::Context) {
        let time = msg.format_local_hm();
        match msg.msg_type {
            MessageType::FileMeta => {
                if let (Some(fid), Some(fname), Some(total)) =
                    (msg.file_id, msg.file_name, msg.total_chunks)
                {
                    let fsize = msg.file_size.unwrap_or(0);
                    let tagged_id = format!("{}|{}|{}", msg.sender, fname, fid);
                    self.incoming_files.insert(
                        tagged_id,
                        IncomingFileOffer {
                            file_id: fid,
                            sender: msg.sender.clone(),
                            file_name: fname.clone(),
                            file_size: fsize,
                            total_chunks: total,
                            received_at: Instant::now(),
                            accepted: false,
                            chunks: HashMap::new(),
                        },
                    );
                    self.banner_notification = Some(format!(
                        "{} veut vous envoyer '{}' ({} o)",
                        msg.sender, fname, fsize
                    ));
                    ctx.send_viewport_cmd(egui::ViewportCommand::RequestUserAttention(
                        egui::UserAttentionType::Informational,
                    ));
                }
            }
            MessageType::FileAccept => {
                let fname = msg.file_name.unwrap_or_else(|| "fichier".to_string());
                for job in self.outgoing_files.values_mut() {
                    if job.recipient.eq_ignore_ascii_case(&msg.sender)
                        && job.file_name == fname
                        && !job.accepted
                    {
                        job.accepted = true;
                    }
                }
                self.push_entry(DisplayEntry {
                    time,
                    label: "Fichier".to_string(),
                    text: format!("{} a accepté '{fname}', envoi en cours...", msg.sender),
                    kind: EntryKind::System,
                });
                // L'envoi effectif se déclenche lorsque la réponse de l'utilisateur est traitée
            }
            MessageType::FileReject => {
                let fname = msg.file_name.unwrap_or_else(|| "fichier".to_string());
                self.outgoing_files.retain(|_, j| {
                    !(j.recipient.eq_ignore_ascii_case(&msg.sender) && j.file_name == fname)
                });
                self.push_entry(DisplayEntry {
                    time,
                    label: "Fichier".to_string(),
                    text: format!("{} a refusé la réception de '{fname}'.", msg.sender),
                    kind: EntryKind::System,
                });
            }
            MessageType::FileTimeout => {
                let fname = msg.file_name.unwrap_or_else(|| "fichier".to_string());
                self.incoming_files.retain(|_, o| {
                    !(o.sender.eq_ignore_ascii_case(&msg.sender) && o.file_name == fname)
                });
                self.push_entry(DisplayEntry {
                    time,
                    label: "Fichier".to_string(),
                    text: format!("Transfert de '{fname}' annulé (délai dépassé)."),
                    kind: EntryKind::System,
                });
            }
            MessageType::FileChunk => {
                if let (Some(fid), Some(idx)) = (msg.file_id, msg.chunk_index) {
                    if let Ok(raw_bytes) = B64.decode(msg.content.trim()) {
                        let mut completed: Option<(String, String, Vec<u8>)> = None;
                        for (k, offer) in self.incoming_files.iter_mut() {
                            if offer.file_id == fid && offer.accepted {
                                offer.chunks.insert(idx, raw_bytes);
                                if offer.chunks.len() as u32 >= offer.total_chunks {
                                    let mut assembled = Vec::new();
                                    for i in 0..offer.total_chunks {
                                        if let Some(part) = offer.chunks.get(&i) {
                                            assembled.extend_from_slice(part);
                                        }
                                    }
                                    completed =
                                        Some((k.clone(), offer.file_name.clone(), assembled));
                                }
                                break;
                            }
                        }
                        if let Some((map_key, fname, data)) = completed {
                            self.incoming_files.remove(&map_key);
                            let _ = fs::create_dir_all(DOWNLOADS_DIR);
                            let out_path = PathBuf::from(DOWNLOADS_DIR).join(&fname);
                            match fs::write(&out_path, data) {
                                Ok(_) => self.push_entry(DisplayEntry {
                                    time,
                                    label: "Fichier".to_string(),
                                    text: format!(
                                        "Fichier reçu et enregistré : '{}'.",
                                        out_path.display()
                                    ),
                                    kind: EntryKind::System,
                                }),
                                Err(e) => self.push_entry(DisplayEntry {
                                    time,
                                    label: "Fichier".to_string(),
                                    text: format!("Erreur écriture fichier : {e}"),
                                    kind: EntryKind::System,
                                }),
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    fn poll_network_and_timers(&mut self, ctx: &egui::Context) {
        self.update_idle_presence();
        self.check_file_timeouts();

        if let Some(target_instant) = self.next_reconnect_at {
            if !self.connected
                && !self.connecting
                && !self.manual_disconnect
                && self.auto_reconnect
                && Instant::now() >= target_instant
            {
                self.reconnect_attempt += 1;
                self.start_connection();
            }
        }

        let mut should_clear_rx = false;
        let mut polled_events = Vec::new();

        if let Some(rx) = &self.event_rx {
            while let Ok(ev) = rx.try_recv() {
                polled_events.push(ev);
            }
        }

        for ev in polled_events {
            match ev {
                UiEvent::LanScanFinished(found) => {
                    self.scanning = false;
                    match found {
                        Some((ip, port)) => {
                            self.host = ip;
                            self.port = port;
                        }
                        None => {
                            self.status_error =
                                Some("Aucun serveur détecté sur le LAN (UDP 5001).".to_string());
                        }
                    }
                    if !self.connected && !self.connecting {
                        should_clear_rx = true;
                    }
                }
                UiEvent::Connected => {
                    self.connecting = false;
                    self.connected = true;
                    self.reconnect_attempt = 0;
                    self.next_reconnect_at = None;
                    self.last_activity = Instant::now();
                    self.my_presence = PresenceStatus::Online;
                    self.status_error = None;
                    self.push_entry(DisplayEntry {
                        time: "--:--".to_string(),
                        label: "Système".to_string(),
                        text: format!("Connecté en tant que {}", self.username.trim()),
                        kind: EntryKind::System,
                    });
                }
                UiEvent::ConnectionError(err) => {
                    self.connecting = false;
                    self.connected = false;
                    self.status_error = Some(err);
                    should_clear_rx = true;
                    if self.auto_reconnect && !self.manual_disconnect && self.reconnect_attempt < 5
                    {
                        self.next_reconnect_at = Some(Instant::now() + Duration::from_secs(2));
                    }
                }
                UiEvent::UsersUpdated(users) => {
                    self.online_users = users;
                }
                UiEvent::IncomingMessage(msg) => {
                    if matches!(
                        msg.msg_type,
                        MessageType::FileMeta
                            | MessageType::FileAccept
                            | MessageType::FileReject
                            | MessageType::FileTimeout
                            | MessageType::FileChunk
                    ) {
                        self.handle_file_protocol_message(msg, ctx);
                        continue;
                    }

                    let is_from_me = msg.sender.eq_ignore_ascii_case(self.username.trim());
                    if !is_from_me
                        && matches!(msg.msg_type, MessageType::Message | MessageType::Whisper)
                    {
                        self.banner_notification = Some(format!(
                            "Nouveau message de {} : {}",
                            msg.sender, msg.content
                        ));
                        ctx.send_viewport_cmd(egui::ViewportCommand::RequestUserAttention(
                            egui::UserAttentionType::Informational,
                        ));
                    }

                    let time = msg.format_local_hm();
                    match msg.msg_type {
                        MessageType::Join => self.push_entry(DisplayEntry {
                            time,
                            label: "Arrivée".to_string(),
                            text: format!("{} a rejoint le salon", msg.sender),
                            kind: EntryKind::System,
                        }),
                        MessageType::Leave => self.push_entry(DisplayEntry {
                            time,
                            label: "Départ".to_string(),
                            text: format!("{} {}", msg.sender, msg.content),
                            kind: EntryKind::System,
                        }),
                        MessageType::System => self.push_entry(DisplayEntry {
                            time,
                            label: "Serveur".to_string(),
                            text: msg.content,
                            kind: EntryKind::System,
                        }),
                        MessageType::Whisper => {
                            let target = msg.recipient.unwrap_or_default();
                            self.push_entry(DisplayEntry {
                                time,
                                label: format!("MP {} -> {}", msg.sender, target),
                                text: msg.content,
                                kind: EntryKind::Whisper,
                            });
                        }
                        MessageType::Message => self.push_entry(DisplayEntry {
                            time,
                            label: msg.sender,
                            text: msg.content,
                            kind: EntryKind::Public,
                        }),
                        _ => {}
                    }
                }
                UiEvent::Disconnected { reason, unexpected } => {
                    self.connected = false;
                    self.connecting = false;
                    self.online_users.clear();
                    self.status_error = Some(reason);
                    should_clear_rx = true;
                    if unexpected
                        && self.auto_reconnect
                        && !self.manual_disconnect
                        && self.reconnect_attempt < 5
                    {
                        self.next_reconnect_at = Some(Instant::now() + Duration::from_secs(2));
                    }
                }
            }
        }

        if should_clear_rx {
            self.event_rx = None;
            self.cmd_tx = None;
        }

        if self.connected || self.connecting || self.scanning || self.next_reconnect_at.is_some() {
            ctx.request_repaint_after(Duration::from_millis(250));
        }
    }
}

impl eframe::App for ChatApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        if ctx.input(|i| i.pointer.any_click() || !i.events.is_empty()) {
            self.note_user_activity();
        }

        self.poll_network_and_timers(ctx);

        if self.connected {
            egui::SidePanel::right("users_panel")
                .resizable(false)
                .default_width(205.0)
                .show(ctx, |ui| {
                    ui.heading(format!("Membres ({})", self.online_users.len()));
                    ui.separator();
                    let mut clicked_user: Option<String> = None;
                    egui::ScrollArea::vertical()
                        .max_height(210.0)
                        .show(ui, |ui| {
                            for u in &self.online_users {
                                let badge = match u.status {
                                    PresenceStatus::Online => "En ligne",
                                    PresenceStatus::Away => "Absent",
                                };
                                let is_sel = self.selected_recipient == u.username;
                                let label_txt = format!("{} ({})", u.username, badge);
                                if ui.selectable_label(is_sel, label_txt).clicked() {
                                    clicked_user = Some(u.username.clone());
                                }
                            }
                        });
                    if let Some(uname) = clicked_user {
                        self.note_user_activity();
                        self.selected_recipient = if self.selected_recipient == uname {
                            String::new()
                        } else {
                            uname
                        };
                    }
                    ui.separator();
                    let my_badge = match self.my_presence {
                        PresenceStatus::Online => "En ligne",
                        PresenceStatus::Away => "Absent",
                    };
                    ui.label(format!("Mon statut : {my_badge}"));
                    if !self.selected_recipient.is_empty() {
                        ui.label(format!("Cible : {}", self.selected_recipient));
                    } else {
                        ui.label("Cible : aucune");
                    }
                    if ui.button("Envoyer un fichier").clicked() {
                        self.pick_and_propose_file();
                    }
                });
        }

        egui::CentralPanel::default().show(ctx, |ui| {
            ui.horizontal(|ui| {
                ui.heading("Messagerie LAN — Client Rust");
                ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                    if ui.button("Effacer historique").clicked() {
                        self.clear_history();
                    }
                });
            });

            if let Some(notif) = self.banner_notification.clone() {
                ui.add_space(4.0);
                egui::Frame::group(ui.style()).show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.colored_label(egui::Color32::YELLOW, format!("🔔 {notif}"));
                        ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                            if ui.small_button("Fermer").clicked() {
                                self.banner_notification = None;
                            }
                        });
                    });
                });
            }

            // Demandes de réception de fichiers en attente
            let pending_offers: Vec<(String, String, String, u64, u64)> = self
                .incoming_files
                .iter()
                .filter(|(_, o)| !o.accepted)
                .map(|(k, o)| {
                    let rem = Duration::from_secs(FILE_ACCEPT_TIMEOUT_SECS)
                        .saturating_sub(o.received_at.elapsed())
                        .as_secs();
                    (
                        k.clone(),
                        o.sender.clone(),
                        o.file_name.clone(),
                        o.file_size,
                        rem,
                    )
                })
                .collect();

            for (key, sender, fname, fsize, rem_secs) in &pending_offers {
                let real_file_id = key.split('|').nth(2).unwrap_or(key).to_string();
                ui.add_space(4.0);
                egui::Frame::group(ui.style()).show(ui, |ui| {
                    ui.horizontal(|ui| {
                        ui.label(format!(
                            "Fichier de {sender} : '{fname}' ({fsize} o) — {rem_secs}s"
                        ));
                        if ui.button("Accepter").clicked() {
                            if let Some(offer) = self.incoming_files.get_mut(key) {
                                offer.accepted = true;
                            }
                            if let Some(tx) = &self.cmd_tx {
                                let _ = tx.send(OutgoingCmd::RespondFileOffer {
                                    tagged_id: key.clone(),
                                    file_id: real_file_id.clone(),
                                    recipient: sender.clone(),
                                    file_name: fname.clone(),
                                    accept: true,
                                });
                            }
                        }
                        if ui.button("Refuser").clicked() {
                            self.incoming_files.remove(key);
                            if let Some(tx) = &self.cmd_tx {
                                let _ = tx.send(OutgoingCmd::RespondFileOffer {
                                    tagged_id: key.clone(),
                                    file_id: real_file_id,
                                    recipient: sender.clone(),
                                    file_name: fname.clone(),
                                    accept: false,
                                });
                            }
                        }
                    });
                });
            }

            ui.separator();

            if !self.connected {
                ui.add_space(8.0);
                ui.label("Connexion au serveur sur le réseau local :");
                ui.add_space(6.0);

                egui::Grid::new("connect_form")
                    .num_columns(2)
                    .spacing([10.0, 8.0])
                    .show(ui, |ui| {
                        ui.label("Adresse IP :");
                        ui.add_enabled(
                            !self.connecting,
                            egui::TextEdit::singleline(&mut self.host),
                        );
                        ui.end_row();

                        ui.label("Port :");
                        ui.add_enabled(
                            !self.connecting,
                            egui::TextEdit::singleline(&mut self.port),
                        );
                        ui.end_row();

                        ui.label("Pseudo :");
                        ui.add_enabled(
                            !self.connecting,
                            egui::TextEdit::singleline(&mut self.username),
                        );
                        ui.end_row();

                        ui.label("Clé / Mot de passe :");
                        ui.add_enabled(
                            !self.connecting,
                            egui::TextEdit::singleline(&mut self.password).password(true),
                        );
                        ui.end_row();
                    });

                ui.add_space(6.0);
                ui.checkbox(&mut self.auto_reconnect, "Reconnexion automatique");

                ui.add_space(10.0);
                ui.horizontal(|ui| {
                    let btn_label = if self.connecting {
                        "Connexion..."
                    } else {
                        "Se connecter"
                    };
                    if ui
                        .add_enabled(!self.connecting, egui::Button::new(btn_label))
                        .clicked()
                    {
                        self.reconnect_attempt = 0;
                        self.start_connection();
                    }

                    let scan_label = if self.scanning {
                        "Scan LAN..."
                    } else {
                        "Scanner le LAN"
                    };
                    if ui
                        .add_enabled(
                            !self.scanning && !self.connecting,
                            egui::Button::new(scan_label),
                        )
                        .clicked()
                    {
                        self.trigger_lan_scan();
                    }
                });

                if let Some(err) = &self.status_error {
                    ui.add_space(8.0);
                    ui.colored_label(egui::Color32::LIGHT_RED, err);
                }
            } else {
                ui.horizontal(|ui| {
                    ui.label(format!(
                        "Connecté à {}:{} en tant que {}",
                        self.host.trim(),
                        self.port.trim(),
                        self.username.trim()
                    ));
                    ui.with_layout(egui::Layout::right_to_left(egui::Align::Center), |ui| {
                        if ui.button("Déconnexion").clicked() {
                            self.disconnect();
                        }
                    });
                });

                ui.separator();

                let footer_height = 42.0;
                let scroll_height = (ui.available_height() - footer_height).max(80.0);

                egui::ScrollArea::vertical()
                    .max_height(scroll_height)
                    .stick_to_bottom(true)
                    .show(ui, |ui| {
                        for entry in &self.messages {
                            match entry.kind {
                                EntryKind::System => {
                                    ui.colored_label(
                                        egui::Color32::GRAY,
                                        format!(
                                            "[{}] * {} : {} *",
                                            entry.time, entry.label, entry.text
                                        ),
                                    );
                                }
                                EntryKind::Whisper => {
                                    ui.horizontal_wrapped(|ui| {
                                        ui.colored_label(
                                            egui::Color32::LIGHT_BLUE,
                                            format!("[{}] [{}]", entry.time, entry.label),
                                        );
                                        ui.label(&entry.text);
                                    });
                                }
                                EntryKind::Public => {
                                    ui.horizontal_wrapped(|ui| {
                                        ui.label(format!("[{}]", entry.time));
                                        ui.strong(format!("[{}]", entry.label));
                                        ui.label(&entry.text);
                                    });
                                }
                            }
                            ui.add_space(2.0);
                        }
                    });

                ui.separator();

                ui.horizontal(|ui| {
                    let response = ui.add(
                        egui::TextEdit::singleline(&mut self.draft)
                            .hint_text("Message ou /w pseudo message...")
                            .desired_width(ui.available_width() - 80.0),
                    );
                    if response.changed() {
                        self.note_user_activity();
                    }
                    let enter_pressed =
                        response.lost_focus() && ui.input(|i| i.key_pressed(egui::Key::Enter));

                    if ui.button("Envoyer").clicked() || enter_pressed {
                        self.send_current_draft();
                        response.request_focus();
                    }
                });
            }
        });
    }
}

fn main() -> eframe::Result<()> {
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default().with_inner_size([840.0, 520.0]),
        ..Default::default()
    };

    eframe::run_native(
        "Messagerie LAN",
        options,
        Box::new(|_cc| Ok(Box::new(ChatApp::default()))),
    )
}
