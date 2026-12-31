import os
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import requests
import psycopg
import pandas as pd
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI(title="CryptoAI Tabdeal Futures")

BASE_URL = "https://api.bidsasks.com/api/v2/futures/public"
INTERVAL = "5m"
SCAN_INTERVAL = 300
MIN_SCORE = 75
MAX_WORKERS = 8

signals = []
errors = []
last_update = None
markets = []
lock = threading.Lock()
DATABASE_URL = os.getenv("DATABASE_URL")


def get_db_connection():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL تنظیم نشده است")

    return psycopg.connect(DATABASE_URL)


def init_db():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS trading_signals (
                    id BIGSERIAL PRIMARY KEY,
                    symbol TEXT NOT NULL,
                    direction TEXT NOT NULL,
                    score DOUBLE PRECISION,
                    entry DOUBLE PRECISION,
                    stop_loss DOUBLE PRECISION,
                    take_profit_1 DOUBLE PRECISION,
                    take_profit_2 DOUBLE PRECISION,
                    rsi DOUBLE PRECISION,
                    status TEXT,
                    signal_time TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW()
                )
            """)

def api_get(path, params=None):
    response = requests.get(
        BASE_URL + path,
        params=params,
        timeout=20
    )
    response.raise_for_status()
    return response.json()


def get_symbols():
    global markets

    if markets:
        return markets

    data = api_get("/markets")

    if isinstance(data, dict):
        data = data.get("markets", data.get("data", []))

    if not isinstance(data, list):
        raise RuntimeError("ساختار فهرست بازارها نامعتبر است")

    symbols = []

    for item in data:
        if not isinstance(item, dict):
            continue

        market_id = item.get("id")
        quote = str(item.get("quote_currency", "")).lower()
        status = str(item.get("status", "")).lower()

        if (
            market_id
            and quote == "usdt"
            and status == "active"
            and str(market_id).endswith("-perp")
        ):
            symbols.append(market_id)

    if not symbols:
        raise RuntimeError("هیچ بازار فعال USDT Perpetual پیدا نشد")

    markets = sorted(set(symbols))
    return markets


def rsi_calc(close):
    delta = close.diff()

    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)

    avg_gain = gain.ewm(
        alpha=1 / 14,
        adjust=False,
        min_periods=14
    ).mean()

    avg_loss = loss.ewm(
        alpha=1 / 14,
        adjust=False,
        min_periods=14
    ).mean()

    rs = avg_gain / avg_loss.replace(0, 1e-10)

    return 100 - (100 / (1 + rs))


def analyze(symbol):
    data = api_get(
        f"/markets/{symbol}/klines",
        {
            "interval": INTERVAL,
            "limit": 120
        }
    )

    if not isinstance(data, list) or len(data) < 70:
        raise ValueError("داده کندل کافی نیست")

    df = pd.DataFrame(data)

    required = [
        "open_time",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "volume"
    ]

    if not all(col in df.columns for col in required):
        raise ValueError("ساختار کندل نامعتبر است")

    df = df[required].copy()

    df.columns = [
        "time",
        "open",
        "high",
        "low",
        "close",
        "volume"
    ]

    for col in ["open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(
            df[col],
            errors="coerce"
        )

    df["time"] = pd.to_numeric(
        df["time"],
        errors="coerce"
    )

    df = df.dropna()

    # مرتب‌سازی کندل‌ها از قدیمی به جدید
    df = df.sort_values("time").reset_index(drop=True)

    if len(df) < 70:
        raise ValueError("تعداد کندل معتبر کافی نیست")

    df["ema20"] = df["close"].ewm(
        span=20,
        adjust=False
    ).mean()

    df["ema50"] = df["close"].ewm(
        span=50,
        adjust=False
    ).mean()

    df["rsi"] = rsi_calc(df["close"])

    fast = df["close"].ewm(
        span=12,
        adjust=False
    ).mean()

    slow = df["close"].ewm(
        span=26,
        adjust=False
    ).mean()

    macd = fast - slow

    df["macd_hist"] = (
        macd - macd.ewm(span=9, adjust=False).mean()
    )

    previous = df["close"].shift(1)

    tr = pd.concat(
        [
            df["high"] - df["low"],
            (df["high"] - previous).abs(),
            (df["low"] - previous).abs()
        ],
        axis=1
    ).max(axis=1)

    df["atr"] = tr.rolling(14).mean()
    df["volume_avg"] = df["volume"].rolling(20).mean()

    # آخرین کندل بسته‌شده
    candle = df.iloc[-2]

    price = float(candle["close"])
    atr = float(candle["atr"])
    rsi = float(candle["rsi"])
    ema20 = float(candle["ema20"])
    ema50 = float(candle["ema50"])
    macd_hist = float(candle["macd_hist"])
    volume_avg = float(candle["volume_avg"])
    volume = float(candle["volume"])

    if not all(
        pd.notna(x)
        for x in [
            price,
            atr,
            rsi,
            ema20,
            ema50,
            macd_hist,
            volume_avg
        ]
    ):
        raise ValueError("اندیکاتور نامعتبر است")

    if price <= 0 or atr <= 0:
        raise ValueError("قیمت یا ATR نامعتبر است")

    long_score = 0
    short_score = 0

    if ema20 > ema50:
        long_score += 30
    elif ema20 < ema50:
        short_score += 30

    if price > ema20:
        long_score += 20
    elif price < ema20:
        short_score += 20

    if 50 <= rsi <= 68:
        long_score += 20
    elif 32 <= rsi <= 50:
        short_score += 20

    if macd_hist > 0:
        long_score += 20
    elif macd_hist < 0:
        short_score += 20

    if volume_avg > 0 and volume >= volume_avg:
        if long_score > short_score:
            long_score += 10
        elif short_score > long_score:
            short_score += 10

    direction = "WAIT"
    score = max(long_score, short_score)

    if long_score >= MIN_SCORE and long_score > short_score:
        direction = "LONG"
        score = long_score

    elif short_score >= MIN_SCORE and short_score > long_score:
        direction = "SHORT"
        score = short_score

    result = {
        "symbol": symbol,
        "direction": direction,
        "score": round(float(score), 1),
        "entry": round(price, 8),
        "stop_loss": None,
        "take_profit_1": None,
        "take_profit_2": None,
        "rsi": round(rsi, 2),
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
    global signals, errors, last_update

    new_signals = []
    new_errors = []

    symbols = get_symbols()

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:

        jobs = {
            pool.submit(analyze, symbol): symbol
            for symbol in symbols
        }

        for future in as_completed(jobs):
            symbol = jobs[future]

            try:
                result = future.result()

                if result["direction"] in ("LONG", "SHORT"):
                    new_signals.append(result)

            except Exception as exc:
                new_errors.append({
                    "symbol": symbol,
                    "error": str(exc)[:200]
                })

    new_signals.sort(
        key=lambda item: item["score"],
        reverse=True
    )

    with lock:
        signals = new_signals
        errors = new_errors
        last_update = datetime.now(timezone.utc).isoformat()


def scanner_loop():
    global errors

    while True:
        try:
            scan_market()

        except Exception as exc:
            with lock:
                errors = [{
                    "symbol": "SCANNER",
                    "error": str(exc)[:200]
                }]

        time.sleep(SCAN_INTERVAL)


@app.on_event("startup")
def start_scanner():
    try:
        init_db()
        print("Database connected successfully")
    except Exception as exc:
        print(f"Database error: {exc}")

    threading.Thread(
        target=scanner_loop,
        daemon=True
    ).start()


@app.get("/", response_class=HTMLResponse)
def dashboard():
    return """<!DOCTYPE html>
<html lang="fa" dir="rtl">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>CryptoAI</title>
<style>
body{background:#101827;color:#fff;font-family:Tahoma,Arial;padding:20px}
h1{color:#7dd3fc}
.panel{background:#1b2940;padding:15px;border-radius:12px;margin:15px 0;overflow:auto}
table{width:100%;min-width:650px;border-collapse:collapse}
td,th{padding:12px;text-align:center;border-bottom:1px solid #35445e}
.LONG{color:#4ade80}.SHORT{color:#fb7185}
</style>
</head>
<body>
<h1>CryptoAI | سیگنال فیوچرز</h1>
<p>اسکن خودکار بازار | تایم‌فریم ۵ دقیقه</p>
<div class="panel" id="status">در حال دریافت اطلاعات...</div>
<div class="panel">
<table>
<thead>
<tr>
<th>نماد</th><th>جهت</th><th>امتیاز</th>
<th>ورود</th><th>حد ضرر</th><th>هدف اول</th>
<th>هدف دوم</th><th>RSI</th>
</tr>
</thead>
<tbody id="rows"></tbody>
</table>
</div>
<script>
async function refresh(){
try{
const response=await fetch('/api/signals');
const data=await response.json();

document.getElementById('status').textContent=
'آخرین اسکن: '+(data.last_update||'در انتظار')+
' | سیگنال‌ها: '+data.signals.length+
' | خطاها: '+data.errors.length;

document.getElementById('rows').innerHTML=
data.signals.length?
data.signals.map(s=>
'<tr><td>'+s.symbol+'</td><td class="'+s.direction+
'">'+s.direction+'</td><td>'+s.score+
'</td><td>'+s.entry+'</td><td>'+s.stop_loss+
'</td><td>'+s.take_profit_1+'</td><td>'+
s.take_profit_2+'</td><td>'+s.rsi+'</td></tr>'
).join(''):
'<tr><td colspan="8">فعلاً سیگنالی وجود ندارد</td></tr>';

}catch(e){
document.getElementById('status').textContent=
'خطا در دریافت اطلاعات';
}
}
refresh();
setInterval(refresh,15000);
</script>
</body>
</html>"""


@app.get("/api/signals")
def get_signals():
    with lock:
        return {
            "signals": list(signals),
            "errors": list(errors),
            "last_update": last_update
        }


@app.get("/api/markets")
def get_markets():
    try:
        symbols = get_symbols()

        return {
            "count": len(symbols),
            "symbols": symbols
        }

    except Exception as exc:
        return {"error": str(exc)}


@app.get("/api/health")
def health():
    with lock:
        return {
            "status": "ok",
            "signals": len(signals),
            "errors": len(errors),
            "last_update": last_update
        }
