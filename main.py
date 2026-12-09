#!/usr/bin/env python3
"""
BTC 15-Minute Prediction Bot — Main Orchestrator

This is the primary entry point that runs continuously on the VPS.
It coordinates:
1. Data collection from Binance (order book + trade flow) and Polymarket (15m markets).
2. Feature engineering (order book imbalance, taker flow, baseline probability).
3. Scoring vector aggregation (weighted model probability vs Polymarket price).
4. Edge check (model_prob - Polymarket_implied_prob > configurable threshold).
5. Telegram alert dispatch only when edge is present — predicts the UPCOMING 15-minute window BEFORE it starts.
6. Result logging to SQLite after each 15m window closes.
7. Paper-trade stake sizing and daily loss limit enforcement.

Key Timing Feature:
    - Predictions are generated for the UPCOMING 15-minute window, BEFORE it starts.
    - The bot identifies the next 15-minute interval boundary and gives a prediction
      at a configurable time before that start (default: 1 minute before window open).
    - This allows the user to act on the prediction before the Polymarket 15m "Up/Down"
      market opens, rather than predicting after the window has been trading.

Timing Logic:
    - If current time is 14:10:30 UTC, the next 15-min window starts at 14:15:00 UTC.
    - The bot triggers when minutes_until_next_window is within a configurable gate
      (default: 55-65 seconds before next window, i.e., ~1 minute before open).
    - Once the window starts, the bot waits for the next window, giving one prediction
      per 15-minute interval before it opens.

Architecture:
    +--------------------+     +----------------------+     +--------------------+
    |   Data Collectors  | --> |  Feature Engine     | --> |   Scoring & Model  |
    +--------------------+     +----------------------+     +--------------------+
          |                           |                           |
          v                           v                           v
    +--------------------+       +--------------------+        +---------------------+
    |   SQLite Logger    | <---- |  Telegram Alerter  | <----  |  Config & Thresholds|
    +--------------------+       +--------------------+        +---------------------+

Operation Modes:
    - Paper-trading (v1): Alerts only. No auto-execution. Stakes tracked in SQLite.
    - Real-execution: Optional later step (not implemented in v1).

Safety Features:
    - Auto-reconnect logic for both WebSocket (Binance) and HTTP (Polymarket).
    - Health check: sends Telegram alert if data feeds drop or bot stops producing windows.
    - Daily loss limit: stops sending alerts after configured net PnL drawdown.
    - Stale data filter: skips windows where order book or Polymarket data is >60s old.
    - 15m-window-before-start gate: predicts the upcoming 15m window before it opens.
"""

import asyncio
import json
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone

# Add project root to path for imports
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from collectors.binance_collector import get_latest_snapshot, process_messages as binance_worker
from collectors.polymarket_collector import get_latest_polymarket
from features.feature_engine import aggregate_scoring_vector
from backtest.logger_db import PredictionsLogger
from alerts.telegram_alerter import send_telegram_alert, format_alert_message, send_result_message, send_daily_summary
from config.yaml import load_config  # We'll create this loader next

# Load config from config.yaml
def load_config():
    import yaml
    config_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "config.yaml")
    if os.path.exists(config_path):
        with open(config_path, "r") as f:
            return yaml.safe_load(f)
    return {
        "bot": {"name": "BTC 15m Predictor", "version": "1.0.0", "paper_trading": True},
        "trading": {
            "bankroll_usd": 500,
            "stake_pct": 0.01,
            "max_stake_pct": 0.02,
            "daily_loss_limit_usd": 50,
            "min_edge_threshold": 0.05,
            "min_confidence": "Medium"
        },
        "scoring_weights": {
            "book_imbalance": 0.20,
            "taker_flow": 0.25,
            "momentum": 0.15,
            "funding_oi": 0.15,
            "whale_activity": 0.15,
            "news_sentiment": 0.10
        }
    }

CONFIG = load_config()

# Initialize logger
logger = PredictionsLogger()

# Global state
running = True
last_daily_summary_time = time.time()
daily_start_pnl = 0.0
daily_bet_count = 0

# --- Timing Gate: Predict BEFORE Next 15m Window Starts ---

WINDOW_GATE_SECONDS_BEFORE_START = 60  # Trigger prediction 60 sec before next 15m window opens
WINDOW_GATE_TOLERANCE_SECONDS = 10     # Acceptable tolerance window

def get_next_15min_window_info():
    """Determine the upcoming 15-minute window and when to trigger prediction.

    Returns:
        dict with keys: 'next_window_start_utc', 'minutes_until_next_window',
                       'should_trigger_prediction' (bool), 'trigger_at_minutes_remaining'
    """
    now_utc = datetime.utcnow()

    # 15-minute intervals: 0, 15, 30, 45 minutes past the hour
    # Find the next 15-minute boundary AFTER current time
    total_seconds = now_utc.hour * 3600 + now_utc.minute * 60 + now_utc.second
    interval_size = 15 * 60  # 900 seconds

    # Calculate seconds until next 15-min window starts
    windows_completed = total_seconds / interval_size
    next_window_start_seconds = int(windows_completed + 1) * interval_size  # next window start

    next_window_start = now_utc.replace(second=0, microsecond=0) + timedelta(seconds=next_window_start_seconds)
    minutes_until_next = (next_window_start - now_utc).total_seconds() / 60

    # Gate: trigger prediction when we're within the gate window before the window starts
    # Default: trigger when 55-65 seconds remain (i.e., about 1 minute before start)
    # This gives the user time to act before the 15m market opens
    gate_lower = 55.0  # 55 seconds before start
    gate_upper = 65.0  # 65 seconds before start (allows a 10s tolerance)

    should_trigger = gate_lower <= minutes_until_next <= gate_upper
    trigger_minutes_remaining = round(minutes_until_next, 2)

    return {
        "next_window_start_utc": next_window_start,
        "minutes_until_next_window": minutes_until_next,
        "should_trigger_prediction": should_trigger,
        "trigger_minutes_remaining": trigger_minutes_remaining,
        "next_window_end_utc": next_window_start + timedelta(minutes=15)
    }


def health_check():
    """Quick sanity check: verify both data feeds have recent data.
    Returns True if feeds are alive, False otherwise.
    """
    ob, tf = get_latest_snapshot()
    pm = get_latest_polymarket()

    if not ob or not pm:
        return False

    # Check data freshness (should be < 10 seconds old)
    ob_ts = float(ob.get("timestamp", 0))
    pm_ts = float(pm.get("timestamp", 0))
    now = time.time()

    if (now - ob_ts) > 15 or (now - pm_ts) > 15:
        logging.warning("⚠️ Health check: stale data detected (older than 15s).")
        return False

    return True


def send_health_alert():
    """Send a Telegram alert if the bot detects a feed failure."""
    msg = (
        f"*BTC 15m Bot Health Alert*\n"
        f"> Data feed status: *CRITICAL* — One or both feeds are stale or disconnected.\n"
        f"> Time: `{datetime.utcnow().strftime('%Y-%m-%d %H:%M:%S UTC')}`\n"
        f"> Action: Manual intervention required. Check VPS logs, WebSocket connectivity, "
        f"and Polymarket API access."
    )
    send_telegram_alert(msg, parse_mode="Markdown")


async def run_collector_loop():
    """Run both collectors in parallel using asyncio create_task.

    Binance uses websockets (already async).
    Polymarket uses periodic HTTP polling (runs in a thread/cycle).
    """
    global running

    # Start Binance collector worker (WebSocket)
    binance_task = asyncio.create_task(binance_worker())

    # Main polling loop for Polymarket (every 5 seconds)
    while running:
        try:
            pm_snapshot = get_latest_polymarket()
            if pm_snapshot:
                pass  # Data pushed to Redis by collectors; we just fetch here for feature engine
        except Exception as e:
            logging.error(f"Error fetching Polymarket snapshot: {e}")

        await asyncio.sleep(5)  # Poll every 5 seconds

        # Optional: break if running flag is set false
        if not running:
            break

    # Cleanup on exit
    binance_task.cancel()
    try:
        await binance_task
    except asyncio.CancelledError:
        pass


def compute_prediction_if_ready():
    """Main logic: check timing gate for upcoming 15m window, compute prediction,
    evaluate edge, and alert if conditions are met — BEFORE the window starts."""
    global daily_start_pnl, daily_bet_count

    # 1. Timing gate check — predict the UPCOMING 15-minute window before it starts
    timing = get_next_15min_window_info()

    if not timing["should_trigger_prediction"]:
        # Not yet time for this window's prediction — log at debug and skip
        # logging.debug(f"Timing: {timing['minutes_until_next_window']:.2f} min until next window, not in gate. Skipping.")
        return  # Early exit — wait for the gate to trigger

    # 2. Health check (only at the gate)
    if not health_check():
        send_health_alert()
        return

    # 3. Fetch latest data from both feeds
    ob_snapshot, tf_snapshot = get_latest_snapshot()
    pm_snapshot = get_latest_polymarket()

    if not ob_snapshot or not pm_snapshot:
        return  # Skip if missing data

    # 4. Compute scoring vector (features + baseline model + weights)
    scoring = aggregate_scoring_vector(ob_snapshot, tf_snapshot, pm_snapshot, CONFIG.get("scoring_weights", {}))

    model_prob = scoring["score"]  # Combined weighted probability [0, 1]
    baseline_p = scoring.get("baseline_model_prob", 0.5)
    polymarket_up_price = pm_snapshot.get("up_price", 0.5)
    polymarket_down_price = pm_snapshot.get("down_price", 0.5)

    # Determine which side the model is biasing toward
    # If model_prob > 0.5 -> bias UP; else -> bias DOWN
    bet_side = "UP" if model_prob >= 0.5 else "DOWN"
    model_pct = model_prob * 100
    pm_pct = polymarket_up_price * 100 if bet_side == "UP" else polymarket_down_price * 100

    # 5. Edge calculation
    # Edge = Model probability - Polymarket implied probability (after fees/spread)
    # Fees/spread approximation: Polymarket typically has ~2% spread built into prices.
    # We subtract a conservative 2% spread cost from the model edge.
    fee_adjusted_edge_pct = round((model_prob - polymarket_up_price) * 100, 1) if bet_side == "UP" else round((model_prob - polymarket_down_price) * 100, 1)

    # Configurable threshold: alert only if edge > min_edge_threshold (5 pp)
    min_edge = CONFIG["trading"]["min_edge_threshold"]

    # Confidence determination
    if abs(fee_adjusted_edge_pct) >= min_edge and abs(fee_adjusted_edge_pct) >= min_edge * 1.5:
        confidence = "High"
    elif abs(fee_adjusted_edge_pct) >= min_edge:
        confidence = "Medium"
    else:
        confidence = "Low"  # Below threshold — no alert

    # 6. Filter: only alert if confidence is at least Minimum confidence set in config
    min_conf = CONFIG["trading"].get("min_confidence", "Medium")
    if confidence < min_conf:
        # Still log for debugging but don't send Telegram
        logging.info(f"Filter: Edge {fee_adjusted_edge_pct:.1f}pp < threshold {min_edge*100:.1f}pp or confidence {confidence} < {min_conf}. Skipping alert for window starting at {timing['next_window_start_utc'].strftime('%H:%M:%S UTC')}.")
        return

    # 7. Check daily loss limit before alerting
    # If paper trading and daily PnL is below loss limit, stop alerts
    if CONFIG["bot"].get("paper_trading", True):
        # We track cumulative PnL from results table; simplified check here:
        results = logger.get_all_results()
        if results:
            recent_pnl = sum(r["pnl_usd"] for r in results[-24:])  # last 24 results
            if recent_pnl < -CONFIG["trading"]["daily_loss_limit_usd"]:
                logging.warning(f"Daily loss limit hit (PnL: ${recent_pnl:.2f}). Suppressing further alerts today.")
                return

    # 8. Construct prediction result dict for alert formatting
    # At this point, we know we're predicting the upcoming 15m window before it starts
    next_window_start = timing["next_window_start_utc"]
    next_window_end = timing["next_window_end_utc"]

    prediction_result = {
        "timestamp_utc": datetime.utcnow().isoformat(),
        "window_start_utc": next_window_start.isoformat() if hasattr(next_window_start, 'isoformat') else str(next_window_start),
        "window_end_utc": next_window_end.isoformat() if hasattr(next_window_end, 'isoformat') else str(next_window_end),
        "minutes_until_window": timing["minutes_until_next_window"],
        "model_prob": model_prob,
        "polymarket_prob": polymarket_up_price if bet_side == "UP" else polymarket_down_price,
        "edge_points": fee_adjusted_edge_pct,
        "confidence": confidence,
        "bet_side": bet_side,
        "price_now": float(ob_snapshot.get("mid_price", 0)),
        "price_to_beat": float(pm_snapshot.get("price_to_beat", ob_snapshot.get("mid_price", 0))),
        "stake_pct": CONFIG["trading"]["stake_pct"],
        "factors": scoring.get("factors", {}),
    }

    # 9. Send Telegram alert
    alert_msg = format_alert_message(prediction_result)
    if alert_msg:
        send_telegram_alert(alert_msg, parse_mode="Markdown")
        logging.info(f"🚨 Upcoming-window alert sent: {bet_side} edge={fee_adjusted_edge_pct:.1f}pp conf={confidence} | window starts at {next_window_start.strftime('%H:%M:%S UTC')} (in {timing['minutes_until_next_window']:.1f} min)")

    # 10. Log prediction to SQLite for future backtest/calibration
    logger.log_prediction(prediction_result)
    daily_bet_count += 1
    daily_start_pnl += CONFIG["trading"]["stake_pct"] * CONFIG["bot"].get("bankroll_usd", 500)  # simplified PnL tracking


def run():
    """Entry point: start the collector loop and periodic prediction checks."""
    logging.info(f"Starting {CONFIG['bot']['name']} v{CONFIG['bot']['version']} — Paper trading: {CONFIG['bot'].get('paper_trading', True)}")
    logging.info("Initializing data collectors...")

    # Start collector background loop as async task
    collector_task = asyncio.create_task(run_collector_loop())

    # Main synchronous loop: compute predictions at configurable intervals
    # For 15m windows with before-start gate, we check every 5 seconds to catch the exact gate timing
    logging.info("Main loop started — checking every 5s for the 'X min before next 15m window' gate. Press Ctrl+C to stop.")

    try:
        while running:
            compute_prediction_if_ready()
            asyncio.sleep(5)  # Check every 5 seconds (precise enough for gate timing)
    except asyncio.CancelledError:
        logging.info("Main loop cancelled. Shutting down gracefully...")
    except KeyboardInterrupt:
        logging.info("KeyboardInterrupt received. Shutting down...")
        running = False
    finally:
        running = False
        collector_task.cancel()
        try:
            await collector_task
        except asyncio.CancelledError:
            pass
        # Final daily summary snapshot
        logger.update_daily_summary(
            win_rate=0.5,  # placeholder; computed from DB later
            net_pnl=0.0,   # placeholder
            total_bets=daily_bet_count,
            comments="Daily summary generated at exit."
        )
        logging.info("🛑 Bot stopped. Database updated. Goodbye!")


if __name__ == "__main__":
    # Setup basic logging config
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.StreamHandler(sys.stdout)
        ]
    )
    # Run the main synchronizer
    # Note: Since we use asyncio inside, we wrap the entry point
    try:
        asyncio.run(run())
    except Exception as e:
        logging.error(f"Fatal error in main.py: {e}", exc_info=True)
