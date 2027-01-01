import os
import time
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone

import requests
import psycopg
import pandas as pd
from fastapi import FastAPI
from fastapi.responses import HTMLResponse

app = FastAPI(title="CryptoAI Tabdeal Futures")

BASE_URL = "https://api.bidsasks.com/api/v2/futures/public"
DATABASE_URL = os.getenv("DATABASE_URL")

INTERVAL = "5m"
SCAN_INTERVAL = 300
MIN_SCORE = 95
MAX_WORKERS = 8
EXPERIMENT_TARGET = 100

signals = []
errors = []
last_update = None
markets = []
markets_updated = 0

lock = threading.Lock()
scan_lock = threading.Lock()
stop_event = threading.Event()


# ---------------- DATABASE ----------------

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
                    candle_time TIMESTAMPTZ,
                    created_at TIMESTAMPTZ DEFAULT NOW(),
                    outcome TEXT DEFAULT 'LEGACY',
                    outcome_time TIMESTAMPTZ,
                    outcome_price DOUBLE PRECISION,
                    outcome_detail TEXT,
                    experiment_batch_id TEXT
                )
            """)
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS candle_time TIMESTAMPTZ")
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS outcome TEXT DEFAULT 'LEGACY'")
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS outcome_time TIMESTAMPTZ")
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS outcome_price DOUBLE PRECISION")
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS outcome_detail TEXT")
            cur.execute("ALTER TABLE trading_signals ADD COLUMN IF NOT EXISTS experiment_batch_id TEXT")
            cur.execute("UPDATE trading_signals SET outcome = 'LEGACY' WHERE outcome IS NULL")

            cur.execute("""
                DELETE FROM trading_signals a
                USING trading_signals b
                WHERE a.id < b.id
                  AND a.symbol = b.symbol
                  AND a.direction = b.direction
                  AND a.candle_time = b.candle_time
                  AND a.candle_time IS NOT NULL
            """)
            cur.execute("""
                CREATE UNIQUE INDEX IF NOT EXISTS idx_signal_unique_candle
                ON trading_signals(symbol, direction, candle_time)
                WHERE candle_time IS NOT NULL
            """)
            cur.execute("""
                CREATE TABLE IF NOT EXISTS signal_experiments (
                    singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton = TRUE),
                    batch_id TEXT NOT NULL,
                    target_count INTEGER NOT NULL DEFAULT 100,
                    status TEXT NOT NULL DEFAULT 'COLLECTING',
                    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    completed_at TIMESTAMPTZ
                )
            """)
            cur.execute("""
                INSERT INTO signal_experiments
                    (singleton, batch_id, target_count, status)
                VALUES (TRUE, %s, %s, 'COLLECTING')
                ON CONFLICT (singleton) DO NOTHING
            """, (str(uuid.uuid4()), EXPERIMENT_TARGET))

    print("Database initialized successfully")


def save_signals(items):
    if not items:
        return

    with get_db_connection() as conn:
        with conn.cursor() as cur:
            # قفل ردیف آزمایش تا در اسکن‌های هم‌زمان بیش از ۱۰۰ سیگنال ثبت نشود.
            cur.execute("""
                SELECT batch_id, target_count, status
                FROM signal_experiments
                WHERE singleton = TRUE
                FOR UPDATE
            """)
            experiment = cur.fetchone()

            if experiment:
                batch_id, target_count, experiment_status = experiment
            else:
                batch_id, target_count, experiment_status = None, 0, "COMPLETED"

            cur.execute("""
                SELECT COUNT(*)
                FROM trading_signals
                WHERE experiment_batch_id = %s
            """, (batch_id,))
            current_count = int(cur.fetchone()[0] or 0) if batch_id else 0

            for item in items:
                qualifies = (
                    batch_id is not None
                    and experiment_status == "COLLECTING"
                    and current_count < target_count
                    and float(item.get("score") or 0) >= MIN_SCORE
                )
                assigned_batch = batch_id if qualifies else None

                cur.execute("""
                    INSERT INTO trading_signals (
                        symbol, direction, score, entry, stop_loss,
                        take_profit_1, take_profit_2, rsi, status,
                        signal_time, candle_time, outcome, experiment_batch_id
                    )
                    VALUES (
                        %(symbol)s, %(direction)s, %(score)s, %(entry)s,
                        %(stop_loss)s, %(take_profit_1)s, %(take_profit_2)s,
                        %(rsi)s, %(status)s, %(signal_time)s, %(candle_time)s,
                        'OPEN', %(experiment_batch_id)s
                    )
                    ON CONFLICT (symbol, direction, candle_time)
                    WHERE candle_time IS NOT NULL
                    DO NOTHING
                    RETURNING id
                """, {**item, "experiment_batch_id": assigned_batch})

                inserted = cur.fetchone()
                if inserted and assigned_batch:
                    current_count += 1

            if batch_id and current_count >= target_count:
                cur.execute("""
                    UPDATE signal_experiments
                    SET status = CASE
                        WHEN EXISTS (
                            SELECT 1 FROM trading_signals
                            WHERE experiment_batch_id = %s AND outcome = 'OPEN'
                        ) THEN 'WAITING_RESULTS'
                        ELSE 'COMPLETED'
                    END,
                    completed_at = CASE
                        WHEN NOT EXISTS (
                            SELECT 1 FROM trading_signals
                            WHERE experiment_batch_id = %s AND outcome = 'OPEN'
                        ) THEN COALESCE(completed_at, NOW())
                        ELSE completed_at
                    END
                    WHERE singleton = TRUE
                """, (batch_id, batch_id))


# ---------------- EXCHANGE API ----------------

def api_get(path, params=None):
    response = requests.get(BASE_URL + path, params=params, timeout=20)
    response.raise_for_status()
    return response.json()


TABDEAL_MARKETS_URL = "https://api1.tabdeal.org/r/fapi/v1/exchangeInfo"


def get_symbols():
    global markets, markets_updated

    if markets and time.time() - markets_updated < 1800:
        return markets

    response = requests.get(
        TABDEAL_MARKETS_URL,
        timeout=20
    )
    response.raise_for_status()

    tabdeal_data = response.json()

    tabdeal_symbols = {
        str(item.get("baseAsset", "")).upper()
        for item in tabdeal_data.get("symbols", [])
        if item.get("status") == "TRADING"
        and item.get("quoteAsset") == "USDT"
    }

    data = api_get("/markets")

    if isinstance(data, dict):
        data = data.get("markets", data.get("data", []))

    symbols = []

    for item in data:
        if not isinstance(item, dict):
            continue

        market_id = str(item.get("id", "")).lower()
        quote = str(item.get("quote_currency", "")).lower()
        status = str(item.get("status", "")).lower()

        if (
            market_id.endswith("usdt-perp")
            and quote == "usdt"
            and status == "active"
        ):
            base = market_id[:-len("usdt-perp")].upper()

            if base in tabdeal_symbols:
                symbols.append(market_id)

    if not symbols:
        raise RuntimeError("بازار مشترک فعال تبدیل پیدا نشد")

    markets = sorted(set(symbols))
    markets_updated = time.time()

    return markets

    
    if not isinstance(data, list):
        raise RuntimeError("ساختار فهرست بازارها نامعتبر است")

    symbols = []
    for item in data:
        if not isinstance(item, dict):
            continue
        market_id = item.get("id")
        quote = str(item.get("quote_currency", "")).lower()
        status = str(item.get("status", "")).lower()
        if market_id and quote == "usdt" and status == "active" and str(market_id).endswith("-perp"):
            symbols.append(market_id)

    if not symbols:
        raise RuntimeError("بازار فعال USDT Perpetual پیدا نشد")

    markets = sorted(set(symbols))
    markets_updated = time.time()
    return markets


# ---------------- CANDLE DATA ----------------

def get_candles(data):
    if isinstance(data, dict):
        data = data.get("data", data.get("klines", data.get("candles", [])))
    if not isinstance(data, list):
        raise ValueError("ساختار پاسخ کندل نامعتبر است")
    return data


def normalize_candles(data):
    data = get_candles(data)
    if len(data) < 3:
        raise ValueError("تعداد کندل کافی نیست")

    df = pd.DataFrame(data)
    required = ["open_time", "open_price", "high_price", "low_price", "close_price", "volume"]
    if not all(col in df.columns for col in required):
        raise ValueError("ستون‌های کندل نامعتبر هستند")

    df = df[required].copy()
    df.columns = ["time", "open", "high", "low", "close", "volume"]
    for col in ["time", "open", "high", "low", "close", "volume"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")
    return df.dropna().sort_values("time").reset_index(drop=True)


def timestamp_to_seconds(value):
    value = float(value)
    if value > 100000000000:
        value /= 1000
    return value


# ---------------- TECHNICAL ANALYSIS ----------------

def rsi_calc(close):
    delta = close.diff()
    gain = delta.clip(lower=0)
    loss = -delta.clip(upper=0)
    avg_gain = gain.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    avg_loss = loss.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    rs = avg_gain / avg_loss.replace(0, 1e-10)
    return 100 - (100 / (1 + rs))


def analyze(symbol):
    data = api_get(f"/markets/{symbol}/klines", {"interval": INTERVAL, "limit": 120})
    df = normalize_candles(data)
    if len(df) < 70:
        raise ValueError("داده کندل کافی نیست")

    df["ema20"] = df["close"].ewm(span=20, adjust=False).mean()
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["rsi"] = rsi_calc(df["close"])

    fast = df["close"].ewm(span=12, adjust=False).mean()
    slow = df["close"].ewm(span=26, adjust=False).mean()
    macd = fast - slow
    df["macd_hist"] = macd - macd.ewm(span=9, adjust=False).mean()

    previous = df["close"].shift(1)
    tr = pd.concat([
        df["high"] - df["low"],
        (df["high"] - previous).abs(),
        (df["low"] - previous).abs()
    ], axis=1).max(axis=1)
    df["atr"] = tr.rolling(14).mean()
    df["volume_avg"] = df["volume"].rolling(20).mean()

    candle = df.iloc[-2]  # آخرین کندل بسته‌شده
    price = float(candle["close"])
    atr = float(candle["atr"])
    rsi = float(candle["rsi"])
    ema20 = float(candle["ema20"])
    ema50 = float(candle["ema50"])
    macd_hist = float(candle["macd_hist"])
    volume_avg = float(candle["volume_avg"])
    volume = float(candle["volume"])

    values = [price, atr, rsi, ema20, ema50, macd_hist, volume_avg]
    if not all(pd.notna(x) for x in values):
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
        direction, score = "LONG", long_score
    elif short_score >= MIN_SCORE and short_score > long_score:
        direction, score = "SHORT", short_score

    candle_timestamp = timestamp_to_seconds(candle["time"])
    candle_time = datetime.fromtimestamp(candle_timestamp, tz=timezone.utc)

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
        "signal_time": datetime.now(timezone.utc),
        "candle_time": candle_time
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


# ---------------- OUTCOME TRACKER ----------------

def update_experiment_status():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT batch_id, target_count, status
                FROM signal_experiments
                WHERE singleton = TRUE
                FOR UPDATE
            """)
            experiment = cur.fetchone()
            if not experiment:
                return
            batch_id, target_count, _ = experiment
            cur.execute("""
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (WHERE outcome = 'OPEN')
                FROM trading_signals
                WHERE experiment_batch_id = %s
            """, (batch_id,))
            count, open_count = cur.fetchone()
            if int(count or 0) >= int(target_count):
                if int(open_count or 0) == 0:
                    cur.execute("""
                        UPDATE signal_experiments
                        SET status = 'COMPLETED',
                            completed_at = COALESCE(completed_at, NOW())
                        WHERE singleton = TRUE
                    """)
                else:
                    cur.execute("""
                        UPDATE signal_experiments
                        SET status = 'WAITING_RESULTS'
                        WHERE singleton = TRUE
                    """)


def evaluate_open_signals():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT id, symbol, direction, stop_loss, take_profit_1,
                       take_profit_2, candle_time
                FROM trading_signals
                WHERE outcome = 'OPEN'
                ORDER BY symbol, candle_time
            """)
            pending = cur.fetchall()

    if not pending:
        update_experiment_status()
        return

    by_symbol = {}
    for row in pending:
        by_symbol.setdefault(row[1], []).append(row)

    for symbol, rows in by_symbol.items():
        try:
            raw = api_get(f"/markets/{symbol}/klines", {"interval": INTERVAL, "limit": 120})
            df = normalize_candles(raw)
            if len(df) < 3:
                continue
            closed_candles = df.iloc[:-1]
            oldest_timestamp = timestamp_to_seconds(closed_candles.iloc[0]["time"])
            updates = []

            for row in rows:
                signal_id, _, direction, sl, tp1, tp2, candle_time = row
                if candle_time is None or sl is None or tp1 is None or tp2 is None:
                    continue

                signal_timestamp = candle_time.timestamp()
                result = None
                detail = None
                result_price = None
                result_time = None

                for _, candle in closed_candles.iterrows():
                    candle_timestamp = timestamp_to_seconds(candle["time"])
                    if candle_timestamp <= signal_timestamp:
                        continue

                    high = float(candle["high"])
                    low = float(candle["low"])

                    if direction == "LONG":
                        stop_hit = low <= float(sl)
                        tp1_hit = high >= float(tp1)
                        tp2_hit = high >= float(tp2)
                    elif direction == "SHORT":
                        stop_hit = high >= float(sl)
                        tp1_hit = low <= float(tp1)
                        tp2_hit = low <= float(tp2)
                    else:
                        break

                    # اگر در یک کندل حدضرر و هدف هر دو لمس شوند، نتیجه محافظه‌کارانه باخت است.
                    if stop_hit:
                        result, detail, result_price = "LOSS", "حد ضرر لمس شد", float(sl)
                    elif tp2_hit:
                        result, detail, result_price = "WIN_TP2", "هدف دوم لمس شد", float(tp2)
                    elif tp1_hit:
                        result, detail, result_price = "WIN_TP1", "هدف اول لمس شد", float(tp1)

                    if result:
                        result_time = datetime.fromtimestamp(candle_timestamp, tz=timezone.utc)
                        break

                if result:
                    updates.append({
                        "id": signal_id, "outcome": result,
                        "outcome_time": result_time,
                        "outcome_price": result_price, "detail": detail
                    })
                elif signal_timestamp < oldest_timestamp:
                    # پس از خروج کندل سیگنال از پنجره ۱۲۰ کندلی، نتیجه را بی‌نتیجه/منقضی ثبت می‌کنیم.
                    updates.append({
                        "id": signal_id, "outcome": "EXPIRED",
                        "outcome_time": datetime.now(timezone.utc),
                        "outcome_price": None,
                        "detail": "در پنجره بررسی ۱۲۰ کندلی به حدضرر یا هدف نرسید"
                    })

            if updates:
                with get_db_connection() as conn:
                    with conn.cursor() as cur:
                        for item in updates:
                            cur.execute("""
                                UPDATE trading_signals
                                SET outcome = %(outcome)s,
                                    outcome_time = %(outcome_time)s,
                                    outcome_price = %(outcome_price)s,
                                    outcome_detail = %(detail)s
                                WHERE id = %(id)s AND outcome = 'OPEN'
                            """, item)
        except Exception as exc:
            print(f"Outcome tracker error for {symbol}: {exc}")

    update_experiment_status()


# ---------------- MARKET SCANNER ----------------

def scan_market():
    global signals, errors, last_update
    if not scan_lock.acquire(blocking=False):
        return {"message": "اسکن دیگری در حال اجراست"}

    try:
        new_signals = []
        new_errors = []
        symbols = get_symbols()

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
            jobs = {pool.submit(analyze, symbol): symbol for symbol in symbols}
            for future in as_completed(jobs):
                symbol = jobs[future]
                try:
                    result = future.result()
                    if result["direction"] in ("LONG", "SHORT"):
                        new_signals.append(result)
                except Exception as exc:
                    new_errors.append({"symbol": symbol, "error": str(exc)[:200]})

        new_signals.sort(key=lambda item: item["score"], reverse=True)
        save_signals(new_signals)

        with lock:
            signals = new_signals
            errors = new_errors[:100]
            last_update = datetime.now(timezone.utc).isoformat()

        return {"signals": len(new_signals), "errors": len(new_errors)}
    finally:
        scan_lock.release()


def scanner_loop():
    global errors
    while not stop_event.is_set():
        try:
            scan_market()
        except Exception as exc:
            with lock:
                errors = [{"symbol": "SCANNER", "error": str(exc)[:200]}]
        try:
            evaluate_open_signals()
        except Exception as exc:
            print(f"Evaluation error: {exc}")
        stop_event.wait(SCAN_INTERVAL)


# ---------------- STARTUP ----------------

@app.on_event("startup")
def start_scanner():
    try:
        init_db()
        print("Database connected successfully")
    except Exception as exc:
        print(f"Database error: {exc}")
    stop_event.clear()
    threading.Thread(target=scanner_loop, daemon=True).start()


@app.on_event("shutdown")
def stop_scanner():
    stop_event.set()


# ---------------- DASHBOARD ----------------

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
button{padding:10px 18px;border:0;border-radius:8px;cursor:pointer}
.stat{font-size:18px;line-height:2.2}
.progress{background:#334155;border-radius:10px;height:14px;overflow:hidden}
.progress span{display:block;background:#38bdf8;height:100%;width:0}
</style>
</head>
<body>
<h1>CryptoAI | سیگنال فیوچرز</h1>
<p>اسکن خودکار بازار | تایم‌فریم ۵ دقیقه</p>
<button onclick="manualScan()">اسکن دستی</button>

<div class="panel" id="status">در حال دریافت اطلاعات...</div>

<div class="panel">
<h3>آزمایش مستقل ۱۰۰ سیگنال جدید (امتیاز ۹۵ به بالا)</h3>
<div id="experiment" class="stat">در حال دریافت...</div>
<div class="progress"><span id="experimentProgress"></span></div>
</div>

<div class="panel">
<h3>آمار کلی تاریخچه (شامل داده‌های قدیمی)</h3>
<div id="performance" class="stat">در حال محاسبه...</div>
</div>

<div class="panel">
<h3>سیگنال‌های فعلی</h3>
<table><thead><tr>
<th>نماد</th><th>جهت</th><th>امتیاز</th><th>ورود</th>
<th>حد ضرر</th><th>هدف اول</th><th>هدف دوم</th><th>RSI</th>
</tr></thead><tbody id="rows"></tbody></table>
</div>

<div class="panel"><h3>تاریخچه سیگنال‌ها</h3><div id="history">در حال دریافت...</div></div>

<script>
async function refresh(){
try{
const response=await fetch('/api/signals');
const data=await response.json();
document.getElementById('status').textContent=
'آخرین اسکن: '+(data.last_update||'در انتظار')+
' | سیگنال‌ها: '+data.signals.length+' | خطاها: '+data.errors.length;
document.getElementById('rows').innerHTML=data.signals.length?
data.signals.map(s=>'<tr><td>'+s.symbol+'</td><td class="'+s.direction+'">'+s.direction+
'</td><td>'+s.score+'</td><td>'+s.entry+'</td><td>'+s.stop_loss+
'</td><td>'+s.take_profit_1+'</td><td>'+s.take_profit_2+'</td><td>'+s.rsi+
'</td></tr>').join(''):'<tr><td colspan="8">فعلاً سیگنالی وجود ندارد</td></tr>';
}catch(e){document.getElementById('status').textContent='خطا در دریافت اطلاعات';}
}

async function loadPerformance(){
try{
const p=await (await fetch('/api/performance')).json();
document.getElementById('performance').innerHTML=
'درصد موفقیت تاریخی: <b>'+p.accuracy+'%</b><br>'+
'موفق: '+p.wins+' | ناموفق: '+p.losses+' | باز: '+p.open+'<br>'+
'هدف اول: '+p.tp1+' | هدف دوم: '+p.tp2+'<br>'+
'تعیین‌تکلیف‌شده: '+p.resolved;
}catch(e){document.getElementById('performance').textContent='خطا در دریافت آمار';}
}

async function loadExperiment(){
try{
const x=await (await fetch('/api/experiment')).json();
document.getElementById('experiment').innerHTML=
'وضعیت: <b>'+x.status_fa+'</b><br>'+
'ثبت‌شده: '+x.registered+' از '+x.target+'<br>'+
'باز: '+x.open+' | موفق: '+x.wins+' | ناموفق: '+x.losses+' | منقضی: '+x.expired+'<br>'+
'دقت فعلی (فقط برد و باخت تعیین‌شده): <b>'+x.accuracy+'%</b><br>'+
'تعداد نتایج قطعی: '+x.decided+'<br>'+
'شروع آزمایش: '+(x.started_at||'—');
document.getElementById('experimentProgress').style.width=x.progress+'%';
}catch(e){document.getElementById('experiment').textContent='خطا در دریافت آزمایش';}
}

async function loadHistory(){
try{
const data=await (await fetch('/api/history?limit=20')).json();
document.getElementById('history').innerHTML=data.history.map(s=>
'<p>'+s.symbol+' | '+s.direction+' | امتیاز: '+s.score+
' | ورود: '+s.entry+' | نتیجه: '+s.outcome+' | '+(s.created_at||'')+'</p>'
).join('')||'هنوز تاریخچه‌ای ثبت نشده است';
}catch(e){document.getElementById('history').textContent='خطا در دریافت تاریخچه';}
}

async function manualScan(){
document.getElementById('status').textContent='اسکن در حال اجراست...';
try{await fetch('/api/scan',{method:'POST'});await refresh();}
catch(e){document.getElementById('status').textContent='خطا در اسکن';}
}

refresh();loadHistory();loadPerformance();loadExperiment();
setInterval(refresh,15000);
setInterval(loadHistory,60000);
setInterval(loadPerformance,30000);
setInterval(loadExperiment,30000);
</script>
</body></html>"""


# ---------------- API ENDPOINTS ----------------

@app.get("/api/signals")
def get_signals():
    with lock:
        return {"signals": list(signals), "errors": list(errors), "last_update": last_update}


@app.get("/api/history")
def get_history(limit: int = 50):
    limit = max(1, min(limit, 200))
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT symbol, direction, score, entry, stop_loss,
                       take_profit_1, take_profit_2, rsi, status,
                       signal_time, created_at, outcome, outcome_time,
                       outcome_price, outcome_detail
                FROM trading_signals
                ORDER BY created_at DESC
                LIMIT %s
            """, (limit,))
            rows = cur.fetchall()

    history = []
    for row in rows:
        history.append({
            "symbol": row[0], "direction": row[1], "score": row[2],
            "entry": row[3], "stop_loss": row[4],
            "take_profit_1": row[5], "take_profit_2": row[6],
            "rsi": row[7], "status": row[8],
            "signal_time": row[9].isoformat() if row[9] else None,
            "created_at": row[10].isoformat() if row[10] else None,
            "outcome": row[11],
            "outcome_time": row[12].isoformat() if row[12] else None,
            "outcome_price": row[13], "outcome_detail": row[14]
        })
    return {"history": history}


@app.get("/api/performance")
def get_performance():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    COUNT(*) FILTER (WHERE outcome = 'OPEN'),
                    COUNT(*) FILTER (WHERE outcome = 'LOSS'),
                    COUNT(*) FILTER (WHERE outcome = 'WIN_TP1'),
                    COUNT(*) FILTER (WHERE outcome = 'WIN_TP2')
                FROM trading_signals
            """)
            result = cur.fetchone()

    open_count, losses, tp1, tp2 = [int(x or 0) for x in result]
    wins = tp1 + tp2
    resolved = wins + losses
    accuracy = round(wins / resolved * 100, 2) if resolved else 0.0
    return {
        "resolved": resolved, "wins": wins, "losses": losses,
        "open": open_count, "tp1": tp1, "tp2": tp2,
        "accuracy": accuracy,
        "note": "این آمار کلی شامل رکوردهای قدیمی است؛ آزمایش مستقل در /api/experiment نمایش داده می‌شود."
    }


@app.get("/api/experiment")
def get_experiment():
    with get_db_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT batch_id, target_count, status, started_at, completed_at
                FROM signal_experiments
                WHERE singleton = TRUE
            """)
            experiment = cur.fetchone()
            if not experiment:
                return {"status": "NOT_STARTED", "status_fa": "شروع نشده"}

            batch_id, target, status, started_at, completed_at = experiment
            cur.execute("""
                SELECT
                    COUNT(*),
                    COUNT(*) FILTER (WHERE outcome = 'OPEN'),
                    COUNT(*) FILTER (WHERE outcome = 'LOSS'),
                    COUNT(*) FILTER (WHERE outcome = 'WIN_TP1'),
                    COUNT(*) FILTER (WHERE outcome = 'WIN_TP2'),
                    COUNT(*) FILTER (WHERE outcome = 'EXPIRED')
                FROM trading_signals
                WHERE experiment_batch_id = %s
            """, (batch_id,))
            registered, open_count, losses, tp1, tp2, expired = cur.fetchone()

    registered = int(registered or 0)
    open_count = int(open_count or 0)
    losses = int(losses or 0)
    tp1 = int(tp1 or 0)
    tp2 = int(tp2 or 0)
    expired = int(expired or 0)
    wins = tp1 + tp2
    decided = wins + losses
    accuracy = round(wins / decided * 100, 2) if decided else 0.0
    progress = round(min(registered / int(target) * 100, 100), 1) if target else 0

    status_fa = {
        "COLLECTING": "در حال جمع‌آوری سیگنال",
        "WAITING_RESULTS": "۱۰۰ سیگنال ثبت شد؛ در انتظار نتیجه",
        "COMPLETED": "آزمایش کامل شد"
    }.get(status, status)

    return {
        "batch_id": batch_id, "target": int(target), "registered": registered,
        "open": open_count, "wins": wins, "losses": losses,
        "tp1": tp1, "tp2": tp2, "expired": expired,
        "decided": decided, "accuracy": accuracy, "progress": progress,
        "status": status, "status_fa": status_fa,
        "started_at": started_at.isoformat() if started_at else None,
        "completed_at": completed_at.isoformat() if completed_at else None,
        "note": "این گروه فقط سیگنال‌های جدیدی را شامل می‌شود که پس از ایجاد آزمایش در پایگاه داده ثبت شده‌اند."
    }


@app.get("/api/markets")
def get_markets_endpoint():
    try:
        symbols = get_symbols()
        return {"count": len(symbols), "symbols": symbols}
    except Exception as exc:
        return {"error": str(exc)}

@app.get("/api/health")
def health():
    database = "DISCONNECTED"
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
        database = "CONNECTED"
    except Exception:
        pass

    with lock:
        return {
            "status": "ok",
            "database": database,
            "signals": len(signals),
            "errors": len(errors),
            "last_update": last_update
        }
        


@app.post("/api/scan")
def manual_scan():
    if scan_lock.locked():
        return {"message": "اسکن دیگری در حال اجراست"}
    threading.Thread(target=scan_market, daemon=True).start()
    return {"message": "اسکن شروع شد"}
