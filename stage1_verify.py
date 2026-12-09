import json
import logging
import time
from datetime import datetime, timezone
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

BINANCE_FUTURES_URL = "https://fstream.binance.com/fapi/v1/ticker/bookTicker?symbol=BTCUSDT"
POLYMARKET_GAMMA_URL = "https://gamma-api.polymarket.com/events"


def inspect_binance_feed():
    logging.info("--- Testing Binance Futures API ---")
    try:
        r = requests.get(BINANCE_FUTURES_URL, timeout=5)
        if r.status_code == 200:
            data = r.json()
            bid = float(data['bidPrice'])
            ask = float(data['askPrice'])
            spread = ask - bid
            mid = (bid + ask) / 2.0
            logging.info(f"[SUCCESS] Binance BTCUSDT Futures -> Mid: ${mid:,.2f} | Bid: ${bid:,.2f} | Ask: ${ask:,.2f} | Spread: ${spread:.2f}")
            return mid
        elif r.status_code == 451:
            logging.error("[ERROR] Binance HTTP 451: VPS region is geo-blocked by Binance.")
            return None
        else:
            logging.error(f"[ERROR] Binance status code {r.status_code}: {r.text}")
            return None
    except Exception as e:
        logging.error(f"[ERROR] Binance connection failed: {e}")
        return None


def inspect_polymarket_15m():
    logging.info("--- Testing Polymarket 15-Minute Market Feed ---")
    try:
        params = {"limit": 30, "active": "true", "closed": "false"}
        r = requests.get(POLYMARKET_GAMMA_URL, params=params, timeout=10)

        if r.status_code != 200:
            logging.error(f"[ERROR] Polymarket Gamma API status code: {r.status_code}")
            return None

        events = r.json()
        target_market = None
        target_event = None

        for event in events:
            title = event.get("title", "").lower()
            if "bitcoin" in title or "btc" in title:
                markets = event.get("markets", [])
                for m in markets:
                    slug = m.get("slug", "")
                    question = m.get("question", "")
                    if "15" in question or "up or down" in question or "btc-updown-15m" in slug:
                        target_market = m
                        target_event = event
                        break
            if target_market:
                break

        if not target_market:
            logging.warning("[WARN] Searching fallback query for active 15m BTC markets...")
            r_fallback = requests.get(f"{POLYMARKET_GAMMA_URL}?q=BTC", timeout=10)
            if r_fallback.status_code == 200:
                for event in r_fallback.json():
                    for m in event.get("markets", []):
                        if "btc-updown-15m" in m.get("slug", "") or "15" in m.get("question", ""):
                            target_market = m
                            target_event = event
                            break

        if target_market:
            raw_prices = target_market.get("outcomePrices", "[\"0.50\", \"0.50\"]")
            prices = json.loads(raw_prices) if isinstance(raw_prices, str) else raw_prices
            up_price = float(prices[0]) if len(prices) > 0 else 0.50
            down_price = float(prices[1]) if len(prices) > 1 else 0.50

            end_date_str = target_market.get("endDate", "")
            time_remaining_sec = 0
            if end_date_str:
                end_dt = datetime.fromisoformat(end_date_str.replace("Z", "+00:00"))
                time_remaining_sec = max(0, int((end_dt - datetime.now(timezone.utc)).total_seconds()))

            price_to_beat = target_event.get("eventMetadata", {}).get("priceToBeat", "Fetching from Chainlink...") if target_event else "N/A"

            print("\n==================================================")
            print("  LIVE POLYMARKET 15-MINUTE BTC MARKET FOUND")
            print("==================================================")
            print(f" Question       : {target_market.get('question')}")
            print(f" Slug           : {target_market.get('slug')}")
            print(f" Condition ID   : {target_market.get('conditionId')}")
            print(f" Price to Beat  : {price_to_beat}")
            print(f" Polymarket UP  : {up_price * 100:.1f}¢ ({up_price:.2f})")
            print(f" Polymarket DOWN: {down_price * 100:.1f}¢ ({down_price:.2f})")
            print(f" Seconds Left   : {time_remaining_sec}s ({time_remaining_sec // 60}m {time_remaining_sec % 60}s)")
            print("==================================================\n")
            return target_market
        else:
            logging.error("[ERROR] Could not find an active 15m BTC Up/Down market on Polymarket.")
            return None

    except Exception as e:
        logging.error(f"[ERROR] Polymarket market inspection failed: {e}")
        return None


if __name__ == "__main__":
    print(f"\n[STAGE 1] Verification Started at {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S UTC')}\n")
    btc_price = inspect_binance_feed()
    poly_market = inspect_polymarket_15m()

    if btc_price and poly_market:
        print("[STAGE 1 PASSED] Both Binance Futures and Polymarket 15m feeds are live and valid.")
    else:
        print("[STAGE 1 FAILED/WARNING] Review log outputs above.")
