# 🌾 Harvest-Arbitrage-Engine (src10)

**Asynchronous HFT-Lite Engine | Binance Portfolio Margin ↔ Hyperliquid L1**

This repository contains the architecture and core logic for an experimental cross-exchange arbitrage system. It was designed to exploit micro-inefficiencies between a centralized exchange (Binance) and an on-chain decentralized perpetual exchange (Hyperliquid). 

*(Internal Codename "Harvest": Inspired by the concept of systematically collecting dispersed micro-value across the ecosystem.)*

## 📂 Repository Structure
```text
Harvest-Arbitrage-Engine-src10/
|-- v14.23.2.8_Harvest_Patched.py  # Production Core (Zero-Dependency Monolith)
|-- .env.example                   # Configuration Template
|-- logs/                          # (Generated at runtime)
|   |-- arb_analysis_v14...csv     # Spread & slippage analysis logs
|   +-- liq_analysis_v14...csv     # Liquidation event logs
+-- README.md                      # Architecture & Post-Mortem Docs

🚀 Technical Architecture
Zero-Dependency Loading: The production version (v14.23.2.8_Harvest_Patched.py) is intentionally structured as a monolithic file to minimize I/O overhead and memory pointer jumps, prioritizing absolute execution speed.

Asynchronous Data Tunnels: Utilizes multiple parallel WebSocket connections to handle high-frequency order book updates (L2) and liquidation events concurrently.

Atomic Execution: Features a dynamic threshold logic (ExecutionEngine.fire_atomic) that recalculates Volume-Weighted Average Price (VWAP) milliseconds before execution to ensure liquidity depth.

🛡️ Risk Engineering & "Market Scars"
This system was built with severe market reality in mind. Key safety features include:

The "Dust" Reverter: Aborts and reverses HL orders if the filled quantity is below a critical threshold (DUST_THRESHOLD = 15.0) to avoid being trapped with unhedged micro-positions.

Global Circuit Breaker: Continuously monitors multi-exchange equity and triggers a hard halt at a 0.025 (2.5%) drawdown limit.

Ghost Book Protection: Identifies "Stale Data" (delay > 2.0s) and aborts execution to prevent firing into outdated spread assumptions.

📊 Post-Mortem Analysis
This project served as a rigorous research environment. Through extensive logging, we identified critical real-world constraints:

Thin Liquidity Trap: Paper spreads often look profitable, but real execution using VWAP calculation reveals negative expected value due to insufficient order book depth.

Infrastructure Fragility: WebSocket latency spikes on CEXs during high-volatility events (Liquidations) often negate the arbitrage edge.

Conclusion: "Discipline over bias." Sub-strategies showing negative expectancy after factoring in real-world slippage (BN_SLIPPAGE = 0.0020, HL_SLIPPAGE = 0.0035) were intentionally terminated. The engine remains a testament to robust architectural design and risk-first engineering.

Note: API keys and private wallet credentials have been removed via .env isolation. This codebase is for demonstration and architectural review purposes only.