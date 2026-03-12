# 🦀 Solana Turbo Sniper v2.0 — Rust Engine

> **Sub-millisecond token sniper for Solana built with zero-cost abstraction Rust.**

[![Rust](https://img.shields.io/badge/Rust-1.77+-orange.svg)](https://www.rust-lang.org/)
[![Solana](https://img.shields.io/badge/Solana-Mainnet-green.svg)](https://solana.com/)
[![Tokio](https://img.shields.io/badge/Async-Tokio-blue.svg)](https://tokio.rs/)
[![Jito](https://img.shields.io/badge/MEV-Jito_Bundles-purple.svg)](https://www.jito.wtf/)

**Solana Turbo Sniper** is an ultra-fast, memory-safe trading engine that detects new liquidity pools on Raydium DEX and executes buy transactions through Jito MEV bundles — all within milliseconds of pool creation.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────┐
│                  Solana Turbo Sniper                 │
├──────────────────┬──────────────────────────────────┤
│   WSS Listener   │         MPSC Channel             │
│   (Real-time)    │─────────────────────►            │
│                  │                      Executor    │
│  ┌────────────┐  │                   ┌────────────┐ │
│  │ Solana RPC │  │                   │ Rug-Check  │ │
│  │ WebSocket  │  │                   │ (on-chain) │ │
│  └─────┬──────┘  │                   └─────┬──────┘ │
│        │         │                         │        │
│  logsSubscribe   │                   ┌─────▼──────┐ │
│  (Raydium only)  │                   │ Jito Block │ │
│                  │                   │  Engine    │ │
│  ┌────────────┐  │                   └────────────┘ │
│  │ initialize2│  │                                  │
│  │  detector  │  │    Config: .env (target mint,    │
│  └────────────┘  │    buy amount, slippage, etc.)   │
└──────────────────┴──────────────────────────────────┘
```

### How It Works

1. **Listener Thread** opens a WebSocket connection to Solana RPC and subscribes to all Raydium program logs
2. Incoming messages are scanned using raw substring matching (`0.001ms`) instead of full JSON parsing (`0.5ms+`)
3. When `initialize2` is detected (= new pool created), a `SnipingTarget` is instantly dispatched to the Executor via an async MPSC channel
4. **Executor Thread** validates the token via on-chain Rug-Check, then submits a Jito MEV bundle to buy the token at optimal priority

---

## 🚀 Features

| Feature | Description |
|---------|-------------|
| **Target Filtering** | Set `TARGET_MINT` in `.env` to snipe a specific token, or `auto` to snipe all new pools |
| **Rug-Check** | On-chain validation: checks mint authority, freeze authority, and SPL token structure |
| **Jito MEV Bundles** | Bypasses public mempool — sends transactions directly to validators with priority tips |
| **Configurable Parameters** | Buy amount, slippage, priority fee, minimum liquidity — all via `.env` |
| **Graceful Shutdown** | `Ctrl+C` cleanly stops both listener and executor threads |
| **Zero-Copy Detection** | Raw string matching avoids `serde_json` overhead in the hot path |

---

## ⚡ Performance Comparison

| Metric | Python Bot | **Rust Engine** |
|--------|-----------|-----------------|
| Message parsing | ~0.5ms | **~0.001ms** |
| Memory usage | ~50MB | **~3MB** |
| Startup time | ~2s | **~0.1s** |
| Concurrency | GIL-limited | **True multi-thread** |
| Crash safety | Runtime errors | **Compile-time guarantees** |

---

## 🛠️ Setup

### Prerequisites
- [Rust 1.77+](https://rustup.rs/)
- Solana wallet with SOL balance

### Installation

```bash
git clone https://github.com/vovaklanser-arch/Solana-Turbo-Sniper-Rust.git
cd Solana-Turbo-Sniper-Rust
cp .env.example .env
```

### Configuration

Edit `.env` with your settings:

```env
# Wallet
PRIVATE_KEY=your_base58_private_key_here

# Target: specific mint or "auto" for all new pools
TARGET_MINT=auto

# Trade settings
BUY_AMOUNT_SOL=0.1
MAX_SLIPPAGE=5
PRIORITY_FEE_MICRO_LAMPORTS=1000

# Safety
MIN_LIQUIDITY_SOL=5.0
RUG_CHECK=true
```

### Build & Run

```bash
# Production (optimized):
cargo build --release
./target/release/solana-turbo-sniper

# Development:
cargo run
```

---

## 🛡️ Security

- **No private keys in source code** — all secrets in `.env` (git-ignored)
- `.gitignore` blocks `.env`, `target/`, and all JSON files
- Rug-Check validates tokens before any buy execution

## 📄 License

MIT — built for educational and portfolio purposes.

## 👨‍💻 Author

**vovaklanser-arch** — [GitHub Profile](https://github.com/vovaklanser-arch)
