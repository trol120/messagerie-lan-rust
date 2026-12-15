use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::Command;
use std::thread;
use std::time::Duration;

#[derive(Deserialize)]
struct LatestRelease {
    tag_name: String,
    assets: Vec<ReleaseAsset>,
}

#[derive(Deserialize)]
struct ReleaseAsset {
    name: String,
    browser_download_url: String,
}

fn sha256_file(path: &PathBuf) -> Result<String, String> {
    let data = fs::read(path).map_err(|e| format!("Lecture impossible: {e}"))?;
    let mut hasher = Sha256::new();
    hasher.update(&data);
    Ok(format!("{:x}", hasher.finalize()))
}

fn wait_until_client_exits(target_exe: &PathBuf) {
    for _ in 0..40 {
        if fs::rename(target_exe, target_exe).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(250));
    }
}

fn main() {
    let args: Vec<String> = env::args().collect();
    // Usage: messagerie-updater.exe <chemin_client_exe> <repo_owner/repo_name> [sha256_attendu]
    if args.len() < 3 {
        eprintln!("Usage: messagerie-updater <client_exe_path> <owner/repo> [expected_sha256]");
        return;
    }

    let client_path = PathBuf::from(&args[1]);
    let repo = &args[2];
    let expected_hash = args.get(3).map(|s| s.to_lowercase());

   let api_url = format!("https://api.github.com/repos/{repo}/releases/latest");
    let client = reqwest::blocking::Client::builder()
        .user_agent("messagerie-updater")
        .build()
        .unwrap();

    // <-- Collez votre bloc ici :
    let resp = match client.get(&api_url).send() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("Erreur réseau sur {api_url}: {e}");
            return;
        }
    };

    let resp = match resp.error_for_status() {
        Ok(r) => r,
        Err(e) => {
            eprintln!("Réponse HTTP invalide sur {api_url}: {e}");
            return;
        }
    };

    let body_text = match resp.text() {
        Ok(t) => t,
        Err(e) => {
            eprintln!("Lecture du corps impossible: {e}");
            return;
        }
    };

    let release: LatestRelease = match serde_json::from_str(&body_text) {
        Ok(rel) => rel,
        Err(e) => {
            eprintln!("JSON inattendu ({e}): {body_text}");
            return;
        }
    };

    // <-- Suite du code juste après (recherche de `exe_name` dans `release.assets`)
    let exe_name = if cfg!(windows) {
        "messagerie-client.exe"
    } else {
        "messagerie-client"
    };

    let Some(asset) = release.assets.iter().find(|a| a.name == exe_name) else {
        eprintln!("Aucun asset '{exe_name}' dans la release {}", release.tag_name);
        return;
    };

    let temp_path = client_path.with_extension("download");
    let bytes = match client.get(&asset.browser_download_url).send().and_then(|r| r.bytes()) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("Téléchargement échoué: {e}");
            return;
        }
    };

    if fs::write(&temp_path, &bytes).is_err() {
        eprintln!("Écriture du fichier temporaire impossible");
        return;
    }

    if let Some(expected) = expected_hash {
        if let Ok(actual) = sha256_file(&temp_path) {
            if actual != expected {
                let _ = fs::remove_file(&temp_path);
                eprintln!("Hash SHA-256 invalide (attendu: {expected}, reçu: {actual})");
                return;
            }
        }
    }

    wait_until_client_exits(&client_path);

    if let Err(e) = fs::rename(&temp_path, &client_path) {
        eprintln!("Remplacement de l'exécutable impossible: {e}");
        return;
    }

    let _ = Command::new(&client_path).spawn();
}
