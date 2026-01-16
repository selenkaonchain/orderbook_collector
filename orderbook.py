import json
import time
import datetime
import threading
import requests
import websocket

CURRENCIES = ['btc', 'eth', 'sol', 'xrp']
GAMMA_API_BASE = 'https://gamma-api.polymarket.com/events'
WS_URL = 'wss://ws-subscriptions-clob.polymarket.com/ws/market'
CHECK_INTERVAL = 30
OUTPUT_FILES = {cur: f'{cur}_orderbook.jsonl' for cur in CURRENCIES}

asset_to_currency = {}
current_timestamp = None
lock = threading.Lock()

def log(msg):
    print(f"[{datetime.datetime.now(datetime.timezone.utc).isoformat()}] {msg}")

def get_current_15m_timestamp():
    now = datetime.datetime.now(datetime.timezone.utc)
    minutes = now.minute - (now.minute % 15)
    floored = now.replace(minute=minutes, second=0, microsecond=0)
    return int(floored.timestamp())

def generate_slugs(timestamp):
    return [f"{cur}-updown-15m-{timestamp}" for cur in CURRENCIES]

def fetch_clob_token_ids(slug):
    url = f"{GAMMA_API_BASE}?slug={slug}"
    #log(f"Fetching token IDs for {slug}")
    for attempt in range(5):
        try:
            response = requests.get(url, timeout=15)
            response.raise_for_status()
            data = response.json()
            if not data:
                log(f"No event data for {slug}")
                return []
            event = data[0]
            markets = event.get('markets', [])
            token_ids = []
            for market in markets:
                clob_str = market.get('clobTokenIds', '')
                if clob_str:
                    ids = json.loads(clob_str)
                    token_ids.extend(ids)
            #log(f"Parsed {len(token_ids)} token IDs for {slug}: {token_ids}")
            return token_ids
        except Exception as e:
            log(f"Retry {attempt+1}/5 for {slug}: {e}")
            time.sleep(3)
    return []

def update_assets_for_timestamp(ts):
    with lock:
        global asset_to_currency, current_timestamp
        new_asset_to_currency = {}
        new_asset_ids = []

        slugs = generate_slugs(ts)
        log(f"Switching to 15m window {ts} → slugs: {slugs}")

        for slug in slugs:
            currency = slug.split('-')[0]
            token_ids = fetch_clob_token_ids(slug)
            if not token_ids:
                log(f"No IDs for {slug} – market may not be live yet")
            for tid in token_ids:
                new_asset_to_currency[tid] = currency
                new_asset_ids.append(tid)

        if new_asset_ids:
            asset_to_currency = new_asset_to_currency
            current_timestamp = ts
            #log(f"Ready to subscribe to {len(new_asset_ids)} asset IDs")
            return new_asset_ids
        else:
            log("No valid asset IDs – skipping subscription")
            return None

def on_message(ws, message):
    if not message or message.isspace():
        return
    #log(f"Raw message: {message[:600]}{'...' if len(message) > 600 else ''}")
    if "INVALID" in message.upper():
        log("Subscription rejected – server may have issues; reconnecting...")
        ws.close()
        return
    try:
        data = json.loads(message)
        events = data if isinstance(data, list) else [data]
        for event in events:
            asset_id = event.get('asset_id')
            if asset_id and asset_id in asset_to_currency:
                currency = asset_to_currency[asset_id]
                log_entry = {
                    'timestamp': datetime.datetime.now(datetime.timezone.utc).isoformat(),
                    'event_type': event.get('event_type', 'unknown'),
                    'event': event
                }
                with open(OUTPUT_FILES[currency], 'a') as f:
                    f.write(json.dumps(log_entry) + '\n')
                #log(f"Logged {event.get('event_type', 'unknown')} for {currency}")
    except json.JSONDecodeError:
        log(f"Non-JSON message received – ignoring. {message}")
    except Exception as e:
        log(f"Error processing message: {e}")

def on_error(ws, error):
    log(f"WebSocket error: {error}")

def on_close(ws, close_status_code, close_msg):
    log(f"WebSocket closed ({close_status_code}): {close_msg} – will auto-reconnect via run_forever")

def on_open(ws):
    log("WebSocket connected successfully!")
    refresh_subscriptions(ws)
    threading.Thread(target=ping_thread, args=(ws,), daemon=True).start()

def ping_thread(ws):
    while ws.sock and ws.sock.connected:
        try:
            ws.send("ping")
            #log("Sent ping")
        except:
            break
        time.sleep(20)

def refresh_subscriptions(ws):
    ts = get_current_15m_timestamp()
    if ts != current_timestamp:
        #log(f"New 15m window detected: {ts}")
        asset_ids = update_assets_for_timestamp(ts)
        if asset_ids:
            sub_msg = {
                "assets_ids": asset_ids,
                "type": "market",
                "operation": "subscribe"
            }
            msg_json = json.dumps(sub_msg)
            #log(f"Sending subscription: {msg_json}")
            ws.send(msg_json)

def subscription_checker(ws):
    while True:
        time.sleep(CHECK_INTERVAL)
        if ws.sock and ws.sock.connected:
            refresh_subscriptions(ws)
        else:
            log("WS not connected – skipping check")

def start_websocket():
    ws = websocket.WebSocketApp(WS_URL,
                                on_open=on_open,
                                on_message=on_message,
                                on_error=on_error,
                                on_close=on_close)

    checker_thread = threading.Thread(target=subscription_checker, args=(ws,))
    checker_thread.daemon = True
    checker_thread.start()

    # for file in OUTPUT_FILES.values():
    #     open(file, 'w').close()

    log("Starting robust Polymarket 15m orderbook bot...")
    ws.run_forever(ping_interval=20, ping_timeout=10, reconnect=True)  # Auto-reconnect enabled

if __name__ == "__main__":
    start_websocket()
