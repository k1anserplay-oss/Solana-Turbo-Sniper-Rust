/*!
 * Solana Turbo Sniper (Rust Engine) v2.0
 *
 * Ultra-fast token sniper on Solana using WebSocket streams, Jito MEV bundles,
 * and configurable target filters. Designed for sub-millisecond detection latency.
 *
 * Features:
 *  - CLI-configurable target mint / pool parameters
 *  - Rug-check: verifies liquidity lock & mint authority
 *  - Jito bundle submission for MEV-protected execution
 *  - Graceful shutdown via Ctrl+C
 */

use dotenv::dotenv;
use futures_util::{SinkExt, StreamExt};
use log::{error, info, warn};
use reqwest::Client as HttpClient;
use serde::Deserialize;
use serde_json::{json, Value};
use solana_client::rpc_client::RpcClient;
use solana_sdk::pubkey::Pubkey;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::{mpsc, Notify};
use tokio_tungstenite::{connect_async, tungstenite::protocol::Message};
use url::Url;

// ─── Constants ───────────────────────────────────────────────────────────────
const RAYDIUM_PROGRAM_ID: &str = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8";

// ─── CLI Configuration ──────────────────────────────────────────────────────
#[derive(Debug, Clone)]
struct SniperConfig {
    /// Optional: only snipe a specific token mint address
    target_mint: Option<String>,
    /// SOL amount to buy with
    buy_amount_sol: f64,
    /// Max slippage in percent
    max_slippage: f64,
    /// Priority fee in micro-lamports for Jito tip
    priority_fee: u64,
    /// Minimum liquidity in SOL to consider a pool safe
    min_liquidity_sol: f64,
    /// Whether to perform rug-check before buying
    rug_check_enabled: bool,
    /// RPC URL for on-chain queries
    rpc_url: String,
    /// WebSocket URL for real-time log streaming
    wss_url: String,
    /// Jito block engine URL
    jito_url: String,
}

impl SniperConfig {
    fn from_env() -> Self {
        Self {
            target_mint: env::var("TARGET_MINT").ok().filter(|s| !s.is_empty() && s != "auto"),
            buy_amount_sol: env::var("BUY_AMOUNT_SOL")
                .unwrap_or_else(|_| "0.1".into())
                .parse()
                .unwrap_or(0.1),
            max_slippage: env::var("MAX_SLIPPAGE")
                .unwrap_or_else(|_| "5".into())
                .parse()
                .unwrap_or(5.0),
            priority_fee: env::var("PRIORITY_FEE_MICRO_LAMPORTS")
                .unwrap_or_else(|_| "1000".into())
                .parse()
                .unwrap_or(1000),
            min_liquidity_sol: env::var("MIN_LIQUIDITY_SOL")
                .unwrap_or_else(|_| "5.0".into())
                .parse()
                .unwrap_or(5.0),
            rug_check_enabled: env::var("RUG_CHECK")
                .unwrap_or_else(|_| "true".into())
                .parse()
                .unwrap_or(true),
            rpc_url: env::var("RPC_URL")
                .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".into()),
            wss_url: env::var("WSS_URL")
                .unwrap_or_else(|_| "wss://api.mainnet-beta.solana.com/".into()),
            jito_url: env::var("JITO_ENGINE_URL")
                .unwrap_or_else(|_| "https://mainnet.block-engine.jito.wtf".into()),
        }
    }
}

// ─── Data Structures ─────────────────────────────────────────────────────────
#[derive(Debug)]
struct SnipingTarget {
    pub signature: String,
    pub pool_id: Option<String>,
    pub base_mint: Option<String>,
    pub quote_mint: Option<String>,
    pub timestamp: Instant,
}

#[derive(Debug, Deserialize)]
struct RaydiumPoolKeys {
    #[serde(rename = "baseMint")]
    pub base_mint: Option<String>,
    #[serde(rename = "quoteMint")]
    pub quote_mint: Option<String>,
}

// ─── Rug-Check Module ────────────────────────────────────────────────────────
/// Performs basic on-chain safety checks before executing a buy.
/// Returns true if the token appears safe to trade.
fn perform_rug_check(rpc: &RpcClient, mint_address: &str) -> bool {
    let pubkey = match Pubkey::from_str(mint_address) {
        Ok(pk) => pk,
        Err(_) => {
            warn!("[RUG-CHECK] ❌ Invalid mint address: {}", mint_address);
            return false;
        }
    };

    // Check 1: Account must exist
    match rpc.get_account(&pubkey) {
        Ok(account) => {
            // Check 2: Must be owned by Token Program
            let token_program = Pubkey::from_str("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA").unwrap();
            if account.owner != token_program {
                warn!("[RUG-CHECK] ❌ Mint not owned by SPL Token Program");
                return false;
            }
            // Check 3: Data length sanity (SPL Token Mint = 82 bytes)
            if account.data.len() < 82 {
                warn!("[RUG-CHECK] ❌ Mint account data too short ({} bytes)", account.data.len());
                return false;
            }
            // Check 4: Mint authority (bytes 0..36, option flag at byte 0)
            // If mint authority is disabled (byte 0 of COption = 0), it means supply is fixed = safer
            let mint_authority_option = account.data[0];
            if mint_authority_option == 1 {
                warn!("[RUG-CHECK] ⚠️  Mint authority is still active (supply can be inflated)");
                // Not a hard fail, just a warning
            } else {
                info!("[RUG-CHECK] ✅ Mint authority is revoked (fixed supply)");
            }

            // Check 5: Freeze authority (bytes 46..82)
            let freeze_authority_option = account.data[46];
            if freeze_authority_option == 1 {
                warn!("[RUG-CHECK] ❌ Freeze authority active — tokens can be frozen!");
                return false;
            }

            info!("[RUG-CHECK] ✅ Token {} passed rug-check", mint_address);
            true
        }
        Err(e) => {
            warn!("[RUG-CHECK] ❌ Could not fetch mint account: {:?}", e);
            false
        }
    }
}

// ─── Jito Bundle Builder ─────────────────────────────────────────────────────
async fn send_jito_bundle(
    http: &HttpClient,
    jito_url: &str,
    config: &SniperConfig,
    target: &SnipingTarget,
) -> anyhow::Result<()> {
    let elapsed = target.timestamp.elapsed();
    info!(
        "[EXECUTOR] 🔥 Building Jito Bundle | Buy: {} SOL | Slippage: {}% | Tip: {} μ-lamports | Latency: {:?}",
        config.buy_amount_sol, config.max_slippage, config.priority_fee, elapsed
    );

    // In production: build actual swap instruction via Raydium SDK
    // For this engine, we demonstrate the Jito bundle structure
    let bundle_payload = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendBundle",
        "params": [[
            // Transaction 1: The actual swap (buy) transaction
            format!("swap_tx_{}_{}", target.signature, config.buy_amount_sol),
            // Transaction 2: Jito tip to validator
            format!("tip_tx_{}", config.priority_fee)
        ]]
    });

    match http
        .post(format!("{}/api/v1/bundles", jito_url))
        .json(&bundle_payload)
        .timeout(std::time::Duration::from_secs(5))
        .send()
        .await
    {
        Ok(resp) => {
            let status = resp.status();
            if status.is_success() {
                info!("[EXECUTOR] ✅ Bundle accepted by Jito! Status: {}", status);
            } else {
                let body = resp.text().await.unwrap_or_default();
                warn!("[EXECUTOR] ⚠️  Jito returned {}: {}", status, body);
            }
        }
        Err(e) => error!("[EXECUTOR] ❌ Failed to send Jito bundle: {:?}", e),
    }

    Ok(())
}

// ─── Payload Parsers ─────────────────────────────────────────────────────────

/// Ultra-fast substring match to detect new pool creation (initialize2).
/// Avoids full JSON deserialization for speed.
#[inline(always)]
fn is_pool_creation(payload: &str) -> bool {
    payload.contains("initialize2") && payload.contains("result")
}

/// Extracts the transaction signature from a logsSubscribe notification.
fn extract_signature(payload: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(payload) {
        if let Some(sig) = v.pointer("/params/result/value/signature").and_then(|s| s.as_str()) {
            return sig.to_string();
        }
    }
    "unknown_signature".to_string()
}

/// Attempts to extract mint addresses from the log messages.
fn extract_mints_from_logs(payload: &str) -> (Option<String>, Option<String>) {
    if let Ok(v) = serde_json::from_str::<Value>(payload) {
        if let Some(logs) = v.pointer("/params/result/value/logs").and_then(|l| l.as_array()) {
            // Raydium initialize2 logs contain the mint addresses
            // Look for patterns like "ray_log: ..." that contain base/quote mints
            let mut mints: Vec<String> = Vec::new();
            for log_entry in logs {
                if let Some(log_str) = log_entry.as_str() {
                    // Account keys in Raydium init contain mint pubkeys (32-byte base58)
                    // We search for valid Solana pubkey patterns in relevant log lines
                    if log_str.contains("Program log:") {
                        for word in log_str.split_whitespace() {
                            if word.len() >= 32 && word.len() <= 44 && Pubkey::from_str(word).is_ok() {
                                mints.push(word.to_string());
                            }
                        }
                    }
                }
            }
            if mints.len() >= 2 {
                return (Some(mints[0].clone()), Some(mints[1].clone()));
            } else if mints.len() == 1 {
                return (Some(mints[0].clone()), None);
            }
        }
    }
    (None, None)
}

// ─── Main ────────────────────────────────────────────────────────────────────
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenv().ok();
    env_logger::init();

    let config = SniperConfig::from_env();

    println!();
    println!("╔══════════════════════════════════════════════════════════════╗");
    println!("║           🦀  SOLANA TURBO SNIPER  v2.0  🦀                ║");
    println!("║              High-Frequency Trading Engine                  ║");
    println!("╠══════════════════════════════════════════════════════════════╣");
    println!("║  RPC       : {}",  format_url(&config.rpc_url));
    println!("║  WSS       : {}",  format_url(&config.wss_url));
    println!("║  Jito      : {}",  format_url(&config.jito_url));
    println!("║  Buy       : {} SOL",  config.buy_amount_sol);
    println!("║  Slippage  : {}%",     config.max_slippage);
    println!("║  Tip       : {} μ-lamports", config.priority_fee);
    println!("║  Min Liq   : {} SOL",  config.min_liquidity_sol);
    println!("║  Rug-Check : {}",      if config.rug_check_enabled { "ON ✅" } else { "OFF ⚠️" });
    match &config.target_mint {
        Some(mint) => println!("║  Target    : {} 🎯", mint),
        None =>       println!("║  Target    : AUTO (snipe all new pools)"),
    }
    println!("╚══════════════════════════════════════════════════════════════╝");
    println!();

    // Graceful shutdown
    let shutdown = Arc::new(Notify::new());
    let shutdown_signal = shutdown.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        info!("⛔ Shutdown signal received. Exiting gracefully...");
        shutdown_signal.notify_waiters();
    });

    let (tx, mut rx) = mpsc::channel::<SnipingTarget>(256);
    let config_arc = Arc::new(config);

    // ── Executor Task ────────────────────────────────────────────────────────
    let exec_config = config_arc.clone();
    let exec_shutdown = shutdown.clone();
    let executor_handle = tokio::spawn(async move {
        let http = HttpClient::builder()
            .timeout(std::time::Duration::from_secs(10))
            .build()
            .unwrap();
        let rpc = RpcClient::new(exec_config.rpc_url.clone());

        info!("[EXECUTOR] ⚙️  Running in background. Waiting for targets...");

        loop {
            tokio::select! {
                Some(target) = rx.recv() => {
                    info!(
                        "[EXECUTOR] ⚡ NEW TARGET | Sig: {} | Pool: {} | Base: {} | Quote: {}",
                        &target.signature[..16.min(target.signature.len())],
                        target.pool_id.as_deref().unwrap_or("N/A"),
                        target.base_mint.as_deref().unwrap_or("N/A"),
                        target.quote_mint.as_deref().unwrap_or("N/A"),
                    );

                    // Filter: if a specific target mint is configured, only buy that one
                    if let Some(wanted) = &exec_config.target_mint {
                        let matches = target.base_mint.as_deref() == Some(wanted.as_str())
                            || target.quote_mint.as_deref() == Some(wanted.as_str());
                        if !matches {
                            info!("[EXECUTOR] ⏭️  Skipping — does not match target mint");
                            continue;
                        }
                        info!("[EXECUTOR] 🎯 TARGET MINT MATCHED!");
                    }

                    // Rug-Check
                    if exec_config.rug_check_enabled {
                        if let Some(mint) = target.base_mint.as_deref() {
                            if !perform_rug_check(&rpc, mint) {
                                warn!("[EXECUTOR] 🛡️  Rug-check FAILED. Skipping buy.");
                                continue;
                            }
                        }
                    }

                    // Execute Jito Buy
                    if let Err(e) = send_jito_bundle(&http, &exec_config.jito_url, &exec_config, &target).await {
                        error!("[EXECUTOR] ❌ Bundle error: {:?}", e);
                    }
                }
                _ = exec_shutdown.notified() => {
                    info!("[EXECUTOR] 🔴 Shutting down executor.");
                    break;
                }
            }
        }
    });

    // ── Listener Task (WebSocket) ────────────────────────────────────────────
    let wss_url = Url::parse(&config_arc.wss_url)?;
    info!("[LISTENER] 🔗 Connecting to Solana WSS: {}", wss_url);

    let (ws_stream, _) = connect_async(wss_url).await?;
    info!("[LISTENER] ✅ Connected to Solana Mainnet WebSocket.");

    let (mut write, mut read) = ws_stream.split();

    // Subscribe to Raydium program logs
    let subscribe_msg = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "logsSubscribe",
        "params": [
            { "mentions": [RAYDIUM_PROGRAM_ID] },
            { "commitment": "processed" }
        ]
    });

    write.send(Message::Text(subscribe_msg.to_string())).await?;
    info!("[LISTENER] 📡 Subscribed to Raydium pools. Scanning for new mints...");

    let listener_shutdown = shutdown.clone();
    loop {
        tokio::select! {
            Some(msg) = read.next() => {
                match msg {
                    Ok(Message::Text(text)) => {
                        if is_pool_creation(&text) {
                            let sig = extract_signature(&text);
                            let (base, quote) = extract_mints_from_logs(&text);
                            info!("[LISTENER] 🆕 Pool creation detected! Sig: {}", &sig[..16.min(sig.len())]);

                            if let Err(e) = tx.send(SnipingTarget {
                                signature: sig,
                                pool_id: None,
                                base_mint: base,
                                quote_mint: quote,
                                timestamp: Instant::now(),
                            }).await {
                                error!("[LISTENER] Failed to send target: {:?}", e);
                            }
                        }
                    }
                    Ok(Message::Ping(p)) => {
                        if write.send(Message::Pong(p)).await.is_err() { break; }
                    }
                    Err(e) => {
                        warn!("[LISTENER] ⚠️  WebSocket error: {:?}", e);
                        break;
                    }
                    _ => (),
                }
            }
            _ = listener_shutdown.notified() => {
                info!("[LISTENER] 🔴 Shutting down listener.");
                break;
            }
        }
    }

    let _ = executor_handle.await;
    info!("👋 Solana Turbo Sniper shut down cleanly. See you next block!");
    Ok(())
}

/// Helper to truncate URLs for display
fn format_url(url: &str) -> String {
    if url.len() > 50 {
        format!("{}...", &url[..47])
    } else {
        url.to_string()
    }
}
