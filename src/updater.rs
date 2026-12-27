use anyhow::{bail, Context, Result};
use serde::Deserialize;
use std::path::PathBuf;

pub const GITHUB_REPO: &str = "gl1tch011/chunq";
pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Debug, Clone)]
pub struct UpdateInfo {
    pub version: String,
    pub tag: String,
    pub download_url: String,
    pub is_api_asset: bool,
    pub release_url: String,
}

#[derive(Debug, Deserialize)]
struct GithubRelease {
    tag_name: String,
    html_url: String,
    #[serde(default)]
    assets: Vec<GithubAsset>,
}

#[derive(Debug, Deserialize)]
struct GithubAsset {
    name: String,
    url: String,
    browser_download_url: String,
}

fn target_asset_name() -> &'static str {
    #[cfg(target_os = "windows")]
    {
        "chunq-windows-x86_64.exe"
    }
    #[cfg(not(target_os = "windows"))]
    {
        "chunq-linux-x86_64"
    }
}

fn parse_semver(s: &str) -> Option<(u64, u64, u64)> {
    let clean = s.trim().trim_start_matches('v').trim_start_matches('V');
    let core = clean.split('-').next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next()?.parse().ok()?;
    let patch = parts.next().unwrap_or("0").parse().ok()?;
    Some((major, minor, patch))
}

/// Removes any leftover `.old` executable from a previous Windows self-update.
pub fn cleanup_old_binary() {
    if let Ok(exe) = std::env::current_exe() {
        let old = old_exe_path(&exe);
        if old.exists() {
            let _ = std::fs::remove_file(old);
        }
    }
}

fn old_exe_path(exe: &std::path::Path) -> PathBuf {
    let mut p = exe.as_os_str().to_os_string();
    p.push(".old");
    PathBuf::from(p)
}

fn new_exe_path(exe: &std::path::Path) -> PathBuf {
    let mut p = exe.as_os_str().to_os_string();
    p.push(".new");
    PathBuf::from(p)
}

fn resolve_token(explicit: Option<&str>) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .or_else(|| {
            std::env::var("CHUNQ_GITHUB_TOKEN")
                .ok()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        })
}

/// Checks GitHub Releases for a newer version of Chunq.
/// Returns `Ok(Some(UpdateInfo))` if an update is available, or `Ok(None)` if up to date.
pub async fn check_for_update(token: Option<&str>) -> Result<Option<UpdateInfo>> {
    let client = reqwest::Client::builder()
        .user_agent(format!("chunq/{CURRENT_VERSION}"))
        .timeout(std::time::Duration::from_secs(12))
        .build()
        .context("failed to initialize HTTP client for updater")?;

    let url = format!("https://api.github.com/repos/{GITHUB_REPO}/releases/latest");
    let tok = resolve_token(token);

    let mut req = client
        .get(&url)
        .header("Accept", "application/vnd.github+json");
    if let Some(t) = &tok {
        req = req.bearer_auth(t);
    }

    let resp = req
        .send()
        .await
        .context("could not reach GitHub to check for updates")?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND && tok.is_none() {
        bail!(
            "Repository is private — enter a read-only GitHub token (or make repo public) to auto-update."
        );
    }
    if !resp.status().is_success() {
        bail!("GitHub update check failed (HTTP {})", resp.status().as_u16());
    }

    let release: GithubRelease = resp
        .json()
        .await
        .context("failed to parse GitHub release metadata")?;

    let latest_ver = parse_semver(&release.tag_name)
        .with_context(|| format!("invalid release tag version: {}", release.tag_name))?;
    let current_ver = parse_semver(CURRENT_VERSION).unwrap_or((0, 0, 0));

    if latest_ver <= current_ver {
        return Ok(None);
    }

    let asset_name = target_asset_name();
    let (download_url, is_api_asset) = if let Some(asset) =
        release.assets.iter().find(|a| a.name == asset_name)
    {
        if tok.is_some() {
            (asset.url.clone(), true)
        } else {
            (asset.browser_download_url.clone(), false)
        }
    } else {
        (
            format!(
                "https://github.com/{GITHUB_REPO}/raw/{}/releases/{}/{}",
                release.tag_name, release.tag_name, asset_name
            ),
            false,
        )
    };

    Ok(Some(UpdateInfo {
        version: release
            .tag_name
            .trim_start_matches('v')
            .trim_start_matches('V')
            .to_string(),
        tag: release.tag_name,
        download_url,
        is_api_asset,
        release_url: release.html_url,
    }))
}

/// Downloads the update binary, atomically swaps it in place of the running executable,
/// and relaunches Chunq.
pub async fn download_and_install(info: &UpdateInfo, token: Option<&str>) -> Result<()> {
    let client = reqwest::Client::builder()
        .user_agent(format!("chunq/{CURRENT_VERSION}"))
        .timeout(std::time::Duration::from_secs(180))
        .build()?;

    let tok = resolve_token(token);
    let mut req = client.get(&info.download_url);
    if info.is_api_asset {
        req = req.header("Accept", "application/octet-stream");
    }
    if let Some(t) = &tok {
        req = req.bearer_auth(t);
    }

    let resp = req
        .send()
        .await
        .context("failed to download update binary")?;
    if !resp.status().is_success() {
        bail!(
            "update download failed (HTTP {})",
            resp.status().as_u16()
        );
    }

    let bytes = resp
        .bytes()
        .await
        .context("failed to read update payload")?;
    if bytes.len() < 100_000 {
        bail!("downloaded update file looks invalid (too small)");
    }

    let current_exe = std::env::current_exe().context("cannot locate current executable")?;
    let new_path = new_exe_path(&current_exe);
    let old_path = old_exe_path(&current_exe);

    tokio::fs::write(&new_path, &bytes)
        .await
        .with_context(|| format!("failed to write update to {:?}", new_path))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(&new_path, perms)?;
    }

    // Atomic self-replace: Windows allows renaming a running `.exe` to `.exe.old`.
    if old_path.exists() {
        let _ = std::fs::remove_file(&old_path);
    }
    std::fs::rename(&current_exe, &old_path)
        .context("failed to stage current executable for replacement")?;

    if let Err(err) = std::fs::rename(&new_path, &current_exe) {
        let _ = std::fs::rename(&old_path, &current_exe);
        return Err(err).context("failed to activate new executable");
    }

    // Relaunch the newly installed version cleanly.
    let _ = std::process::Command::new(&current_exe).spawn();
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn semver_comparison_works() {
        assert!(parse_semver("v0.4.0") > parse_semver("0.3.0"));
        assert!(parse_semver("v1.0.0") > parse_semver("v0.9.9"));
        assert_eq!(parse_semver("v0.3.0"), parse_semver("0.3.0"));
    }
}
