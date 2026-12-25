//! Synvora archive bot.
//!
//! Synvora keeps files for a while, then deletes the server copy (members'
//! devices keep theirs). This bot keeps every file of your server's channels
//! on your own machine and sends one back when a member asks for it, so
//! people who join later still get the files sent before them.
//!
//! See README.md for setup.

mod api;
mod archiver;
mod config;
mod gateway;
mod store;

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use tokio::sync::mpsc;

/// How often restore requests are polled, in case an event was missed.
const POLL_EVERY: Duration = Duration::from_secs(60);

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        // Plain text in `docker logs` and journald, colours in a terminal.
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!("{error:#}");
            ExitCode::FAILURE
        }
    }
}

async fn run() -> Result<()> {
    let config = Arc::new(config::Config::from_env()?);
    if config.sends_token_in_clear() {
        tracing::warn!(
            instance = %config.origin,
            "SYNVORA_URL is http: the bot token and the files travel unencrypted. Use https."
        );
    }
    let store = Arc::new(store::Store::open(&config.dir)?);
    let api = api::Api::new(config.clone())?;
    let me = api
        .me()
        .await
        .with_context(|| format!("cannot sign in to {} with this token", config.origin))?;
    tracing::info!(
        bot = %me.username,
        id = %me.id,
        instance = %config.origin,
        dir = %config.dir.display(),
        files = store.len(),
        "Archive bot started"
    );

    let (event_tx, mut event_rx) = mpsc::unbounded_channel();
    let (command_tx, command_rx) = mpsc::unbounded_channel();
    let archiver = Arc::new(archiver::Archiver::new(
        config.clone(),
        api,
        store,
        command_tx,
    ));

    tokio::spawn(gateway::run(config.clone(), event_tx, command_rx));

    // Full scans: at start, every ARCHIVE_SCAN_MINUTES, and when woken.
    {
        let archiver = archiver.clone();
        let every = config.scan_every;
        tokio::spawn(async move {
            loop {
                if let Err(error) = archiver.scan().await {
                    tracing::warn!("Scan failed: {error:#}");
                }
                tokio::select! {
                    _ = tokio::time::sleep(every) => {}
                    _ = archiver.rescan.notified() => {
                        // Let a burst of changes settle into one scan.
                        tokio::time::sleep(Duration::from_secs(5)).await;
                    }
                }
            }
        });
    }

    // Restore requests missed while disconnected, and registrations to retry.
    {
        let archiver = archiver.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(POLL_EVERY);
            loop {
                tick.tick().await;
                archiver.poll_requests().await;
                archiver.register_pending().await;
            }
        });
    }

    let stop = shutdown();
    tokio::pin!(stop);
    loop {
        tokio::select! {
            event = event_rx.recv() => match event {
                Some(event) => archiver.handle(event).await,
                None => return Ok(()),
            },
            _ = &mut stop => {
                tracing::info!("Stopping");
                return Ok(());
            }
        }
    }
}

async fn shutdown() {
    #[cfg(unix)]
    {
        let mut term =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(signal) => signal,
                Err(_) => return std::future::pending().await,
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
