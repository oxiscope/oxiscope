//! Persistent CLI connection profiles (`${OXISCOPE_CONFIG_DIR:-~/.config/oxiscope}/profiles.json`).

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Profile {
    pub url: String,
    pub token: String,
    #[serde(default = "default_project_id")]
    pub default_project: i64,
    #[serde(default)]
    pub ca_cert: Option<String>,
}

fn default_project_id() -> i64 {
    1
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfileStore {
    #[serde(default = "schema_v1")]
    pub schema_version: u32,
    #[serde(default = "default_profile_name")]
    pub active: String,
    #[serde(default)]
    pub profiles: BTreeMap<String, Profile>,
}

fn schema_v1() -> u32 {
    1
}

fn default_profile_name() -> String {
    "default".to_owned()
}

impl Default for ProfileStore {
    fn default() -> Self {
        Self {
            schema_version: 1,
            active: "default".to_owned(),
            profiles: BTreeMap::new(),
        }
    }
}

pub fn config_dir() -> Result<PathBuf> {
    if let Ok(explicit) = std::env::var("OXISCOPE_CONFIG_DIR")
        && !explicit.trim().is_empty()
    {
        return Ok(PathBuf::from(explicit));
    }
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME")
        && !xdg.trim().is_empty()
    {
        return Ok(PathBuf::from(xdg).join("oxiscope"));
    }
    if let Ok(home) = std::env::var("HOME")
        && !home.trim().is_empty()
    {
        return Ok(PathBuf::from(home).join(".config").join("oxiscope"));
    }
    anyhow::bail!("cannot determine config directory; set OXISCOPE_CONFIG_DIR")
}

pub fn profiles_path() -> Result<PathBuf> {
    Ok(config_dir()?.join("profiles.json"))
}

pub fn load_profiles() -> Result<ProfileStore> {
    let path = profiles_path()?;
    if !path.is_file() {
        return Ok(ProfileStore::default());
    }
    let bytes = fs::read(&path).with_context(|| format!("read {}", path.display()))?;
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(ProfileStore::default());
    }
    let store: ProfileStore =
        serde_json::from_slice(&bytes).with_context(|| format!("parse {}", path.display()))?;
    Ok(store)
}

pub fn save_profiles(store: &ProfileStore) -> Result<PathBuf> {
    let path = profiles_path()?;
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    write_private_json(&path, store)?;
    Ok(path)
}

fn write_private_json(path: &Path, store: &ProfileStore) -> Result<()> {
    let parent = path.parent().context("missing parent dir")?;
    let tmp_path = parent.join(format!(".profiles.json.tmp.{}", std::process::id()));
    let payload = serde_json::to_vec_pretty(store)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&tmp_path)?;
        f.write_all(&payload)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let mut f = fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)?;
        f.write_all(&payload)?;
        f.sync_all()?;
    }
    fs::rename(&tmp_path, path)?;
    Ok(())
}

pub fn normalize_server_url(raw: &str) -> Result<String> {
    let parsed = url::Url::parse(raw.trim()).context("invalid server URL")?;
    ensure!(
        matches!(parsed.scheme(), "http" | "https") && parsed.host_str().is_some(),
        "server URL must use http or https"
    );
    Ok(parsed.as_str().trim_end_matches('/').to_owned())
}

pub fn validate_profile_name(name: &str) -> Result<()> {
    ensure!(
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        "profile name must be 1..64 alphanumeric, '-' or '_' characters"
    );
    Ok(())
}

pub fn redact_token(token: &str) -> String {
    let chars: Vec<char> = token.chars().collect();
    if chars.len() <= 8 {
        return "***".to_owned();
    }
    let head: String = chars[..4].iter().collect();
    let tail: String = chars[chars.len() - 4..].iter().collect();
    format!("{head}...{tail}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn profile_store_defaults_persistence_and_helpers() {
        let store = ProfileStore::default();
        assert_eq!(store.schema_version, 1);
        assert_eq!(store.active, "default");

        let from_empty: ProfileStore = serde_json::from_str("{}").unwrap();
        assert_eq!(from_empty.schema_version, 1);
        assert_eq!(from_empty.active, "default");

        let prof: Profile =
            serde_json::from_str(r#"{"url":"https://oxi.example.com","token":"secret"}"#).unwrap();
        assert_eq!(prof.default_project, 1);

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("profiles.json");
        let mut to_save = ProfileStore::default();
        to_save.profiles.insert("prod".into(), prof);
        write_private_json(&file, &to_save).unwrap();
        let raw = fs::read(&file).unwrap();
        let reloaded: ProfileStore = serde_json::from_slice(&raw).unwrap();
        assert_eq!(reloaded.profiles["prod"].url, "https://oxi.example.com");

        assert_eq!(
            normalize_server_url(" https://oxi.example.com/ ").unwrap(),
            "https://oxi.example.com"
        );
        assert!(normalize_server_url("ftp://oxi.example.com").is_err());
        assert!(normalize_server_url("not a url").is_err());

        assert!(validate_profile_name("prod-1_east").is_ok());
        assert!(validate_profile_name("").is_err());
        assert!(validate_profile_name(&"a".repeat(65)).is_err());
        assert!(validate_profile_name("bad/name").is_err());

        assert_eq!(redact_token("short123"), "***");
        assert_eq!(redact_token("abcdefghijklmnop"), "abcd...mnop");
    }
}
