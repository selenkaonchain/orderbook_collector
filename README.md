# orderbook_collector

---

# Polymarket 15m Orderbook Logger

A robust Python bot that **subscribes to Polymarket CLOB WebSocket feeds** for 15-minute crypto up/down markets and **logs real-time orderbook events** to disk, automatically rotating subscriptions every 15 minutes.

This tool is designed for **data collection, research, and backtesting** of Polymarket short-term crypto prediction markets.

---

## Features

* 📈 Tracks **BTC, ETH, SOL, XRP** 15-minute up/down markets
* 🔄 Automatically detects and switches to new 15-minute windows
* 🔌 Uses **Polymarket Gamma API** to discover live market token IDs
* 🌐 Subscribes to **CLOB WebSocket** orderbook events
* 📝 Writes events to **currency-specific JSONL files**
* ♻️ Auto-reconnects on WebSocket disconnects
* 🧵 Thread-safe subscription updates
* 🕒 UTC-based timestamps

---

## Supported Markets

The bot tracks the following currencies:

```python
CURRENCIES = ['btc', 'eth', 'sol', 'xrp']
```

Each currency corresponds to Polymarket slugs of the form:

```
<currency>-updown-15m-<unix_timestamp>
```

Example:

```
btc-updown-15m-1700000000
```

---

## Output

Each currency has its own **append-only JSON Lines file**:

```text
btc_orderbook.jsonl
eth_orderbook.jsonl
sol_orderbook.jsonl
xrp_orderbook.jsonl
```

### Example Log Entry

```json
{
  "timestamp": "2026-01-16T12:30:05.123456+00:00",
  "event_type": "book",
  "event": {
    "asset_id": "123456789",
    "bids": [...],
    "asks": [...]
  }
}
```

* One JSON object per line
* Safe for streaming, parsing, and large datasets
* Ideal for ingestion into data pipelines or databases

---

## How It Works

1. **Determine Current 15-Minute Window**

   * Floors current UTC time to the nearest 15 minutes

2. **Fetch Market Token IDs**

   * Queries Polymarket Gamma API using market slugs
   * Extracts `clobTokenIds` for live markets

3. **Subscribe via WebSocket**

   * Subscribes to all relevant asset IDs
   * Automatically refreshes subscriptions every 30 seconds

4. **Log Orderbook Events**

   * Writes events to disk by currency
   * Handles reconnects and malformed messages gracefully

---

## Requirements

* Python **3.9+**
* Internet access

### Python Dependencies

```bash
pip install requests websocket-client
```

---

## Running the Bot

```bash
python main.py
```

You should see logs like:

```text
[2026-01-16T12:30:00+00:00] Starting robust Polymarket 15m orderbook bot...
[2026-01-16T12:30:01+00:00] WebSocket connected successfully!
[2026-01-16T12:30:01+00:00] Switching to 15m window 1700000000 → slugs: [...]
```

---

## Configuration

Key parameters at the top of the script:

```python
CHECK_INTERVAL = 30          # Seconds between subscription refresh checks
WS_URL = 'wss://ws-subscriptions-clob.polymarket.com/ws/market'
GAMMA_API_BASE = 'https://gamma-api.polymarket.com/events'
```

You can adjust:

* Tracked currencies
* Refresh interval
* Output file names
* Logging verbosity

---

## Reliability Notes

* Automatically retries API requests (up to 5 attempts)
* Handles WebSocket disconnects and invalid subscriptions
* Uses heartbeat pings to keep connections alive
* Thread-safe updates to active asset subscriptions

---

## Use Cases

* 📊 Market microstructure analysis
* 🤖 Strategy research & backtesting
* 📉 Liquidity and spread studies
* 🧠 ML dataset generation
* ⏱️ Short-term price reaction analysis

---

## Disclaimer

This project is **not affiliated with Polymarket**.
Use at your own risk. APIs and WebSocket endpoints may change without notice.

---



Just tell me 👍
