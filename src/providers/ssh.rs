//! Shared SSH client helpers.
//!
//! `run` and `run_multi` are public helpers for future monitoring providers
//! (OPNsense, UniFi, etc.). The Unraid provider uses its own internal session
//! for efficiency (batches all commands in one connection per tick).
#![allow(dead_code, unused_imports)]

use std::{io::Read, net::TcpStream, path::PathBuf, time::Duration};

use anyhow::{Context, Result};
use tracing::debug;

/// Maximum bytes read from any single SSH command output (10 MB).
/// Prevents a misbehaving server from exhausting bot memory.
pub(crate) const MAX_SSH_OUTPUT: u64 = 10 * 1024 * 1024;

#[derive(Clone, Debug)]
pub enum SshAuth {
    Password(String),
    PrivateKey {
        key_path: PathBuf,
        passphrase: Option<String>,
    },
}

#[derive(Clone, Debug)]
pub struct SshConfig {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub auth: SshAuth,
    pub timeout_secs: u64,
    /// Raw bytes of the expected SSH host key.
    /// If Some, the connection is aborted if the server presents a different key.
    /// Obtain with: ssh-keyscan -t ed25519 HOST | awk '{print $3}' | base64 -d | xxd
    /// Or store the base64 string in config and decode before constructing SshConfig.
    pub known_host_key: Option<Vec<u8>>,
}

/// Runs `cmd` on the remote host via a fresh SSH connection.
pub async fn run(cfg: &SshConfig, cmd: &str) -> Result<String> {
    let cfg = cfg.clone();
    let cmd = cmd.to_owned();
    tokio::task::spawn_blocking(move || {
        let sess = connect_blocking(&cfg)?;
        exec_on_session(&sess, &cmd)
    })
    .await
    .context("SSH blocking task panicked")?
}

/// Runs multiple commands on a single SSH session.
pub async fn run_multi(cfg: &SshConfig, cmds: &[&str]) -> Result<Vec<String>> {
    let cfg = cfg.clone();
    let cmds: Vec<String> = cmds.iter().map(|s| s.to_string()).collect();
    tokio::task::spawn_blocking(move || {
        let sess = connect_blocking(&cfg)?;
        cmds.iter().map(|cmd| exec_on_session(&sess, cmd)).collect()
    })
    .await
    .context("SSH blocking task panicked")?
}

// ── Blocking internals ────────────────────────────────────────────────────────

/// Opens a TCP+SSH session to the host described by `cfg`.
///
/// Verifies the server's host key if `cfg.known_host_key` is set.
/// Call this once per monitoring tick; reuse the returned session for all
/// commands to avoid per-command TCP overhead.
pub(crate) fn connect_blocking(cfg: &SshConfig) -> Result<ssh2::Session> {
    let addr = format!("{}:{}", cfg.host, cfg.port);
    let tcp = TcpStream::connect_timeout(
        &addr.parse().context("Invalid SSH address")?,
        Duration::from_secs(cfg.timeout_secs),
    )
    .context("TCP connection failed")?;

    tcp.set_read_timeout(Some(Duration::from_secs(cfg.timeout_secs)))?;
    tcp.set_write_timeout(Some(Duration::from_secs(cfg.timeout_secs)))?;

    let mut sess = ssh2::Session::new().context("Failed to create SSH session")?;
    sess.set_tcp_stream(tcp);
    // Force ed25519 so sess.host_key() always returns the key type we stored.
    sess.method_pref(ssh2::MethodType::HostKey, "ssh-ed25519")
        .context("Failed to set host key preference")?;
    sess.handshake().context("SSH handshake failed")?;

    // ── Host key verification (MITM prevention) ───────────────────────────────
    if let Some(ref expected) = cfg.known_host_key {
        let (actual_bytes, _key_type) = sess
            .host_key()
            .context("Server did not present an SSH host key")?;
        if actual_bytes != expected.as_slice() {
            anyhow::bail!(
                "SSH host key mismatch for {}: possible MITM attack. \
                 Update known_host_key in [unraid] config or remove it to disable verification.",
                cfg.host
            );
        }
        debug!(host = %cfg.host, "SSH host key verified");
    } else {
        tracing::warn!(
            host = %cfg.host,
            "SSH host key verification disabled. Set known_host_key in [unraid] for MITM protection"
        );
    }

    // ── Authentication ────────────────────────────────────────────────────────
    match &cfg.auth {
        SshAuth::Password(pass) => {
            sess.userauth_password(&cfg.username, pass)
                .context("SSH password authentication failed")?;
        }
        SshAuth::PrivateKey {
            key_path,
            passphrase,
        } => {
            sess.userauth_pubkey_file(
                &cfg.username,
                None,
                key_path.as_path(),
                passphrase.as_deref(),
            )
            .context("SSH key authentication failed")?;
        }
    }

    if !sess.authenticated() {
        anyhow::bail!("SSH authentication failed (credentials rejected)");
    }

    Ok(sess)
}

fn exec_on_session(sess: &ssh2::Session, cmd: &str) -> Result<String> {
    debug!(cmd, "SSH exec");
    let mut channel = sess
        .channel_session()
        .context("Failed to open SSH channel")?;
    channel.exec(cmd).context("Failed to exec SSH command")?;

    let mut output = String::new();
    (&mut channel)
        .take(MAX_SSH_OUTPUT)
        .read_to_string(&mut output)
        .context("Failed to read SSH output")?;
    channel.send_eof().ok();
    channel.wait_close().ok();

    Ok(output)
}
