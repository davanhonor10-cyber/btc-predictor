# BTC 15-Minute Prediction Bot

A complete system for predicting Bitcoin's 15-minute direction (Up vs Down) by analyzing:
- **Binance order book depth & aggressive trade flow**
- **Polymarket 15-minute binary market prices**
- **Whale tracking & sentiment adjustments**
- **News sentiment (optional)**

## Project Structure
```
btc-predictor/
├── .gitignore              # Excludes .env, venv/, *.db, logs
├── requirements.txt        # Python dependencies
├── config.yaml             # Configuration (bankroll, thresholds, weights)
├── stage1_verify.py        # Stage 1: API verification script
├── main.py                 # Main orchestrator loop
├── collectors/           # Data ingestion modules
│   ├── __init__.py
│   ├── binance_collector.py   # Binance WS: orderbook + aggTrades -> Redis
│   └── polymarket_collector.py # Polymarket Gamma API -> Redis
├── features/             # Feature calculation & baseline model
│   ├── __init__.py
│   └── feature_engine.py     # Imbalance, flow, volatility, probability
├── alerts/               # Telegram alerting & result tracking
│   ├── __init__.py
│   └── telegram_alerter.py   # Format & send Markdown alerts
└── backtest/             # SQLite logging & performance stats
    ├── __init__.py
    └── logger_db.py          # DB schema, log predictions/results, daily summaries
```

## Quick Start (VPS)

1. **Clone the repo on your VPS:**
   ```bash
   git clone https://github.com/YOUR_USERNAME/btc-predictor.git
   cd btc-predictor
   ```

2. **Set up Python environment:**
   ```bash
   python3 -m venv venv
   source venv/bin/activate
   pip install -r requirements.txt
   ```

3. **Create `.env` file (NEVER commit this):**
   ```bash
   cat << 'EOF' > .env
   TELEGRAM_BOT_TOKEN=your_token_from_BotFather
   TELEGRAM_CHAT_ID=your_chat_id
   EOF
   ```
   *Keep `.env` out of Git! It's in `.gitignore`.*

4. **Run Stage 1 verification:**
   ```bash
   python3 stage1_verify.py
   ```
   - Should print live Binance mid price and Polymarket 15m market details (slug, odds, seconds left).
   - If Binance returns HTTP 451, you're geo-blocked — use a VPN or fallback exchange.

5. **Run the bot:**
   ```bash
   python3 main.py
   ```
   - The bot will continuously:
     - Collect live data from Binance & Polymarket
     - Compute a weighted probability model
     - Check for edge vs Polymarket prices
     - Send Telegram alerts only when edge > 5 percentage points (configurable)
     - Log every prediction to SQLite for backtesting
     - Send daily summary at 7:00 AM Trinidad time (UTC-4)

6. **Paper-trade only (v1):** 
   - Alerts sent to Telegram, but no real money movement.
   - Track results, measure win rate & Brier score calibration.
   - Run several hundred windows before considering real execution.

7. **Deploy as systemd service (for 24/7 operation):**
   ```bash
   # Create service file: /etc/systemd/system/btc-predictor.service
   [Unit]
   Description=BTC 15m Predictor Bot
   After=network.target redis-server.service

   [Service]
   Type=simple
   WorkingDirectory=/home/youruser/btc-predictor
   EnvironmentFile=/home/youruser/btc-predictor/.env
   ExecStart=/home/youruser/btc-predictor/venv/bin/python main.py
   Restart=always
   RestartSec=5

   [Install]
   WantedBy=multi-user.target

   # Commands:
   sudo systemctl daemon-reload
   sudo systemctl enable btc-predictor
   sudo systemctl start btc-predictor
   sudo systemctl status btc-predictor   # view logs
   journalctl -u btc-predictor -f      # follow live logs
   ```

8. **Update code later:**
   ```bash
   cd btc-predictor
   git pull   # pull latest changes
   # (bot auto-restarts via systemd)
   ```

## Data Sources Verified
- **Binance:** `wss://fstream.binance.com/ws/btcusdt@depth20@100ms/btcusdt@aggTrade` (order book + trades)
- **Polymarket:** `gamma-api.polymarket.com/events` (active 15m BTC Up/Down markets, price to beat, resolution timing)
- **Resolution:** Chainlink BTC/USD TWAP 60s stream — "Up" if final TWAP >= price to beat at window start

## Staging & Roadmap
| Stage | Focus | Status |
|------|-------|--------|
| 1 | API verification (Binance + Polymarket) | ✅ Complete (stage1_verify.py) |
| 2 | SQLite storage & modular collectors | ✅ Built (collectors/, backtest/logger_db.py) |
| 3 | Feature engineering + baseline probability model | ✅ Built (features/feature_engine.py) |
| 4 | Telegram alerts, edge check, filters | ✅ Built (alerts/telegram_alerter.py) |
| 5 | Paper-trade run + statistical report | ⏳ Run `python3 main.py` and log results |
| 6 | Whale & news layers, re-test | ⏳ Optional add-on |
| 7 | VPS systemd service deployment | ⏳ Follow steps above |

## Honesty & Edge Check
- **15-min BTC prediction** is very close to a coin flip. Polymarket prices already reflect public info.
- **Edge must clear the spread/fees**: Alert only when `model_prob - Polymarket_implied > 5 pp` (configurable).
- **Paper-trade first**: Log every prediction, measure calibration (Brier score), win rate, net P/L after fees.
- **If no edge**: The data will show it. We will stop or pivot based on results, not produce confident-sounding signals.

## Need Help?
- Run `python3 stage1_verify.py` first. Paste output if you see errors.
- Create `.env` with your Telegram bot token and chat ID.
- Do **not** share API keys or wallet addresses in the chat — keep them in `.env` on your VPS.

---

*Built by Davan (Trinidad & Tobago, UTC-4) with Claude Opus 4.5. Paper-trading only until edge is statistically verified.*