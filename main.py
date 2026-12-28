
import os
import time
import threading
from datetime import datetime, timezone

import requests
import pandas as pd
from fastapi import FastAPI

app = FastAPI(title="CryptoAI Futures Signals")

BASE_URL = "https://api1.tabdeal.org"
SYMBOLS = os.getenv("SYMBOLS", "BTCUSDT,ETHUSDT").split(",")
INTERVAL = "5m"

signals = []
last_update = None
errors = []

def analyze(symbol):
    url = f"{BASE_URL}/r/fapi/v1/klines"

    response = requests.get(
        url,
        params={
            "symbol": symbol,
            "interval": INTERVAL,
            "limit": 100
        },
        timeout=15
    )
    response.raise_for_status()
    data = response.json()

    if not isinstance(data, list) or len(data) < 60:
        raise ValueError("داده کندل کافی نیست")

    df = pd.DataFrame(data)
    df = df.iloc[:, :6]
    df.columns = [
        "time", "open", "high",
        "low", "close", "volume"
    ]

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col])

    df["ema20"] = df["close"].ewm(span=20).mean()
    df["ema50"] = df["close"].ewm(span=50).mean()

    delta = df["close"].diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1/14, adjust=False
    ).mean()
    avg_loss = loss.ewm(
        alpha=1/14, adjust=False
    ).mean()

    rs = avg_gain / avg_loss.replace(0, 1e-10)
    df["rsi"] = 100 - (100 / (1 + rs))

    previous_close = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous_close).abs(),
        (df["low"] - previous_close).abs()
    ], axis=1).max(axis=1)

    atr = tr.rolling(14).mean().iloc[-2]

    # آخرین کندل بسته‌شده
    candle = df.iloc[-2]

    price = float(candle["close"])
    rsi = float(candle["rsi"])
    ema20 = float(candle["ema20"])
    ema50 = float(candle["ema50"])
    atr = float(atr)

    direction = "WAIT"

    if ema20 > ema50 and 50 < rsi < 68:
        direction = "LONG"

    elif ema20 < ema50 and 32 < rsi < 50:
        direction = "SHORT"

    result = {
        "symbol": symbol,
        "direction": direction,
        "entry": round(price, 8),
        "stop_loss": None,
        "take_profit_1": None,
        "take_profit_2": None,
        "rsi": round(rsi, 2),
        "ema20": round(ema20, 8),
        "ema50": round(ema50, 8),
        "risk": "MEDIUM",
        "status": "PAPER_SIGNAL",
        "time": datetime.now(timezone.utc).isoformat()
    }

    if direction == "LONG":
        result["stop_loss"] = round(price - 1.5 * atr, 8)
        result["take_profit_1"] = round(price + 1.5 * atr, 8)
        result["take_profit_2"] = round(price + 2.5 * atr, 8)

    elif direction == "SHORT":
        result["stop_loss"] = round(price + 1.5 * atr, 8)
        result["take_profit_1"] = round(price - 1.5 * atr, 8)
        result["take_profit_2"] = round(price - 2.5 * atr, 8)

    return result


def scan_market():
    global signals, last_update, errors

    new_signals = []
    new_errors = []

    for symbol in SYMBOLS:
        try:
            new_signals.append(analyze(symbol.strip().upper()))
        except Exception as exc:
            new_errors.append({
                "symbol": symbol,
                "error": str(exc)
            })

    signals = new_signals
    errors = new_errors
    last_update = datetime.now(timezone.utc).isoformat()


def scanner_loop():
    while True:
        scan_market()
        time.sleep(300)


@app.on_event("startup")
def start_scanner():
    thread = threading.Thread(
        target=scanner_loop,
        daemon=True
    )
    thread.start()


@app.get("/")
def home():
    return {
        "project": "CryptoAI",
        "exchange": "Tabdeal",
        "status": "running",
        "interval": "5m"
    }


@app.get("/api/signals")
def get_signals():
    return {
        "signals": signals,
        "last_update": last_update,
        "errors": errors
    }


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "last_update": last_update
    }
