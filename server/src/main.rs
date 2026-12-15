use messagerie_protocol::{
    ChatMessage, MessageType, PresenceStatus, UserPresence, DEFAULT_DISCOVERY_PORT,
    DEFAULT_TCP_PORT, DISCOVERY_REPLY_PREFIX, DISCOVERY_REQUEST,
};
use std::collections::HashMap;
use std::env;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::{Arc, Mutex};
use std::thread;

struct ClientSession {
    username: Option<String>,
    presence: PresenceStatus,
    stream: TcpStream,
}

type ClientMap = Arc<Mutex<HashMap<u64, ClientSession>>>;

fn send_to_stream(stream: &mut TcpStream, msg: &ChatMessage) -> bool {
    let encoded = match msg.to_json_line() {
        Ok(line) => line.into_bytes(),
        Err(_) => return false,
    };
    stream.write_all(&encoded).is_ok()
}

fn broadcast_message(clients: &ClientMap, msg: &ChatMessage, exclude_id: Option<u64>) {
    let mut dead_ids = Vec::new();

    if let Ok(mut guard) = clients.lock() {
        for (&id, session) in guard.iter_mut() {
            if Some(id) == exclude_id || session.username.is_none() {
                continue;
            }
            if !send_to_stream(&mut session.stream, msg) {
                dead_ids.push(id);
            }
        }
        for id in dead_ids {
            guard.remove(&id);
        }
    }
}

fn broadcast_user_list(clients: &ClientMap) {
    let mut dead_ids = Vec::new();
    let users_msg = {
        let guard = match clients.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        let mut list: Vec<UserPresence> = guard
            .values()
            .filter_map(|s| {
                s.username.as_ref().map(|u| UserPresence {
                    username: u.clone(),
                    status: s.presence.clone(),
                })
            })
            .collect();
        list.sort_by(|a, b| a.username.cmp(&b.username));
        let json = serde_json::to_string(&list).unwrap_or_else(|_| "[]".to_string());
        ChatMessage::new(MessageType::Users, "server", json)
    };

    if let Ok(mut guard) = clients.lock() {
        for (&id, session) in guard.iter_mut() {
            if session.username.is_none() {
                continue;
            }
            if !send_to_stream(&mut session.stream, &users_msg) {
                dead_ids.push(id);
            }
        }
        for id in dead_ids {
            guard.remove(&id);
        }
    }
}

fn route_directed(clients: &ClientMap, from_id: u64, sender: &str, msg: &ChatMessage) {
    let recipient = match msg.recipient.as_deref().map(str::trim) {
        Some(r) if !r.is_empty() => r,
        _ => return,
    };

    if recipient.eq_ignore_ascii_case(sender) {
        let err_msg = ChatMessage::new(
            MessageType::System,
            "server",
            "Vous ne pouvez pas envoyer de message privé ou de fichier à vous-même.",
        );
        if let Ok(mut guard) = clients.lock() {
            if let Some(s) = guard.get_mut(&from_id) {
                let _ = send_to_stream(&mut s.stream, &err_msg);
            }
        }
        return;
    }

    let mut target_id: Option<u64> = None;
    if let Ok(guard) = clients.lock() {
        for (&id, session) in guard.iter() {
            if session
                .username
                .as_deref()
                .map(|u| u.eq_ignore_ascii_case(recipient))
                .unwrap_or(false)
            {
                target_id = Some(id);
                break;
            }
        }
    }

    match target_id {
        Some(tid) => {
            let mut sent = false;
            if let Ok(mut guard) = clients.lock() {
                if let Some(target_session) = guard.get_mut(&tid) {
                    sent = send_to_stream(&mut target_session.stream, msg);
                }
            }
            if sent {
                if msg.msg_type == MessageType::Whisper {
                    if let Ok(mut guard) = clients.lock() {
                        if let Some(sender_session) = guard.get_mut(&from_id) {
                            let _ = send_to_stream(&mut sender_session.stream, msg);
                        }
                    }
                }
            } else {
                let err_msg = ChatMessage::new(
                    MessageType::System,
                    "server",
                    format!("Impossible de joindre '{recipient}'."),
                );
                if let Ok(mut guard) = clients.lock() {
                    if let Some(sender_session) = guard.get_mut(&from_id) {
                        let _ = send_to_stream(&mut sender_session.stream, &err_msg);
                    }
                }
            }
        }
        None => {
            let err_msg = ChatMessage::new(
                MessageType::System,
                "server",
                format!("Utilisateur '{recipient}' introuvable ou hors ligne."),
            );
            if let Ok(mut guard) = clients.lock() {
                if let Some(sender_session) = guard.get_mut(&from_id) {
                    let _ = send_to_stream(&mut sender_session.stream, &err_msg);
                }
            }
        }
    }
}

fn start_discovery_responder(tcp_port: u16, udp_port: u16) {
    thread::spawn(move || {
        let bind_addr = format!("0.0.0.0:{udp_port}");
        let socket = match UdpSocket::bind(&bind_addr) {
            Ok(s) => s,
            Err(e) => {
                eprintln!("[!] Découverte UDP inactive sur {bind_addr} : {e}");
                return;
            }
        };
        println!("[UDP] Découverte LAN active sur {bind_addr}");

        let mut buf = [0u8; 256];
        loop {
            if let Ok((len, src)) = socket.recv_from(&mut buf) {
                let req = String::from_utf8_lossy(&buf[..len]);
                if req.trim() == DISCOVERY_REQUEST {
                    let reply = format!("{DISCOVERY_REPLY_PREFIX}:{tcp_port}");
                    let _ = socket.send_to(reply.as_bytes(), src);
                }
            }
        }
    });
}

fn handle_client(
    id: u64,
    stream: TcpStream,
    addr: SocketAddr,
    clients: ClientMap,
    room_password: Option<String>,
) {
    println!("[+] Connexion #{id} depuis {addr}");

    let write_stream = match stream.try_clone() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("[!] Impossible de cloner le flux #{id} : {e}");
            return;
        }
    };

    if let Ok(mut guard) = clients.lock() {
        guard.insert(
            id,
            ClientSession {
                username: None,
                presence: PresenceStatus::Online,
                stream: write_stream,
            },
        );
    }

    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    let mut active_username: Option<String> = None;

    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }

                match ChatMessage::from_json_line(trimmed) {
                    Ok(mut msg) => match msg.msg_type {
                        MessageType::Join => {
                            if let Some(ref expected_pw) = room_password {
                                if msg.content.trim() != expected_pw {
                                    let fail = ChatMessage::new(
                                        MessageType::AuthFail,
                                        "server",
                                        "Mot de passe du salon incorrect.",
                                    );
                                    if let Ok(mut guard) = clients.lock() {
                                        if let Some(s) = guard.get_mut(&id) {
                                            let _ = send_to_stream(&mut s.stream, &fail);
                                        }
                                    }
                                    break;
                                }
                            }

                            let candidate = msg.sender.trim().to_string();
                            if candidate.is_empty() {
                                break;
                            }

                            let taken = {
                                let guard = match clients.lock() {
                                    Ok(g) => g,
                                    Err(_) => break,
                                };
                                guard.iter().any(|(&k, s)| {
                                    k != id
                                        && s.username
                                            .as_deref()
                                            .map(|u| u.eq_ignore_ascii_case(&candidate))
                                            .unwrap_or(false)
                                })
                            };

                            if taken {
                                let fail = ChatMessage::new(
                                    MessageType::AuthFail,
                                    "server",
                                    format!("Le pseudo '{candidate}' est déjà utilisé."),
                                );
                                if let Ok(mut guard) = clients.lock() {
                                    if let Some(s) = guard.get_mut(&id) {
                                        let _ = send_to_stream(&mut s.stream, &fail);
                                    }
                                }
                                break;
                            }

                            active_username = Some(candidate.clone());
                            if let Ok(mut guard) = clients.lock() {
                                if let Some(s) = guard.get_mut(&id) {
                                    s.username = Some(candidate.clone());
                                    s.presence = PresenceStatus::Online;
                                    let ok = ChatMessage::new(
                                        MessageType::AuthOk,
                                        "server",
                                        "Authentifié",
                                    );
                                    let _ = send_to_stream(&mut s.stream, &ok);
                                }
                            }

                            println!("[join] {candidate} a rejoint le salon");
                            let join_broadcast =
                                ChatMessage::new(MessageType::Join, candidate, "a rejoint le salon");
                            broadcast_message(&clients, &join_broadcast, Some(id));
                            broadcast_user_list(&clients);
                        }
                        MessageType::Presence => {
                            if let Some(ref sender) = active_username {
                                let next_status = msg
                                    .presence
                                    .clone()
                                    .unwrap_or(PresenceStatus::Online);
                                let mut changed = false;
                                if let Ok(mut guard) = clients.lock() {
                                    if let Some(s) = guard.get_mut(&id) {
                                        if s.presence != next_status {
                                            s.presence = next_status.clone();
                                            changed = true;
                                        }
                                    }
                                }
                                if changed {
                                    println!("[présence] {sender} est passé en {next_status:?}");
                                    broadcast_user_list(&clients);
                                }
                            }
                        }
                        MessageType::Message => {
                            if let Some(ref sender) = active_username {
                                msg.sender = sender.clone();
                                broadcast_message(&clients, &msg, Some(id));
                            }
                        }
                        MessageType::Whisper
                        | MessageType::FileMeta
                        | MessageType::FileAccept
                        | MessageType::FileReject
                        | MessageType::FileTimeout
                        | MessageType::FileChunk => {
                            if let Some(ref sender) = active_username {
                                msg.sender = sender.clone();
                                route_directed(&clients, id, sender, &msg);
                            }
                        }
                        MessageType::Ping => {
                            let pong = ChatMessage::new(MessageType::Ping, "server", "pong");
                            if let Ok(mut guard) = clients.lock() {
                                if let Some(s) = guard.get_mut(&id) {
                                    let _ = send_to_stream(&mut s.stream, &pong);
                                }
                            }
                        }
                        MessageType::Leave => break,
                        MessageType::AuthOk
                        | MessageType::AuthFail
                        | MessageType::Users
                        | MessageType::System => {}
                    },
                    Err(err) => {
                        eprintln!("[!] JSON invalide reçu de #{id} : {err}");
                    }
                }
            }
            Err(err) => {
                eprintln!("[!] Erreur lecture sur #{id} : {err}");
                break;
            }
        }
    }

    if let Ok(mut guard) = clients.lock() {
        guard.remove(&id);
    }

    if let Some(name) = active_username {
        println!("[-] Déconnexion de {name}");
        let leave_msg = ChatMessage::new(MessageType::Leave, name, "a quitté le salon");
        broadcast_message(&clients, &leave_msg, None);
        broadcast_user_list(&clients);
    } else {
        println!("[-] Déconnexion de #{id} ({addr})");
    }
}

fn main() -> std::io::Result<()> {
    let args: Vec<String> = env::args().collect();
    let room_password = args
        .get(1)
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let bind_addr = format!("0.0.0.0:{DEFAULT_TCP_PORT}");
    let listener = TcpListener::bind(&bind_addr)?;
    println!("Serveur Rust TCP en écoute sur {bind_addr} (Ctrl+C pour arrêter)");
    if room_password.is_some() {
        println!("[Sécurité] Mot de passe de salon activé.");
    } else {
        println!("[Sécurité] Aucun mot de passe (accès libre LAN).");
    }

    start_discovery_responder(DEFAULT_TCP_PORT, DEFAULT_DISCOVERY_PORT);

    let clients: ClientMap = Arc::new(Mutex::new(HashMap::new()));
    let mut next_id: u64 = 1;

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let addr = match stream.peer_addr() {
                    Ok(a) => a,
                    Err(e) => {
                        eprintln!("[!] Impossible de lire l'adresse du client : {e}");
                        continue;
                    }
                };
                let id = next_id;
                next_id += 1;
                let clients_clone = Arc::clone(&clients);
                let pw_clone = room_password.clone();
                thread::spawn(move || {
                    handle_client(id, stream, addr, clients_clone, pw_clone);
                });
            }
            Err(err) => {
                eprintln!("[!] Erreur d'acceptation de connexion : {err}");
            }
        }
    }

    Ok(())
}