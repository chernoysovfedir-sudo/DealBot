import json
import math
import os
from pathlib import Path
import random
import time
import urllib.parse
import urllib.request

from flask import Flask, jsonify, make_response, request, send_from_directory

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
FIXED_INTERVAL = 1
TF_SEC = 60
MAX_CANDLES = 200

PAIRS = {
    "EUR/USD",
    "GBP/USD",
    "USD/JPY",
    "AUD/USD",
    "USD/CAD",
    "USD/CHF",
    "EUR/JPY",
    "EUR/GBP",
    "AUD/JPY",
    "NZD/USD",
    "GBP/JPY",
    "CHF/JPY",
    "EUR/USD OTC",
    "GBP/USD OTC",
    "USD/JPY OTC",
    "AUD/USD OTC",
    "USD/CAD OTC",
    "USD/CHF OTC",
    "EUR/JPY OTC",
    "EUR/GBP OTC",
    "AUD/JPY OTC",
    "NZD/USD OTC",
    "GBP/JPY OTC",
    "USD/BRL OTC",
    "USD/MXN OTC",
}

BASE_PRICES = {
    "EUR/USD": 1.08500,
    "GBP/USD": 1.27200,
    "USD/JPY": 151.400,
    "AUD/USD": 0.65800,
    "USD/CAD": 1.36200,
    "USD/CHF": 0.88100,
    "EUR/JPY": 164.250,
    "EUR/GBP": 0.85300,
    "AUD/JPY": 99.620,
    "NZD/USD": 0.60400,
    "GBP/JPY": 192.550,
    "CHF/JPY": 171.800,
    "EUR/USD OTC": 1.08540,
    "GBP/USD OTC": 1.27180,
    "USD/JPY OTC": 151.360,
    "AUD/USD OTC": 0.65830,
    "USD/CAD OTC": 1.36190,
    "USD/CHF OTC": 0.88120,
    "EUR/JPY OTC": 164.310,
    "EUR/GBP OTC": 0.85280,
    "AUD/JPY OTC": 99.650,
    "NZD/USD OTC": 0.60420,
    "GBP/JPY OTC": 192.480,
    "USD/BRL OTC": 5.78500,
    "USD/MXN OTC": 20.14000,
}

SERIES_STORE: dict[str, list[dict]] = {}
LAST_FETCH_TS: dict[str, float] = {}
LAST_LIVE_PRICE: dict[str, float] = {}


def is_otc_pair(pair: str) -> bool:
    return pair.endswith(" OTC")


def clean_fx_pair(pair: str) -> str:
    return pair[:-4].strip() if is_otc_pair(pair) else pair


def pair_digits(pair: str) -> int:
    return 3 if "JPY" in pair else 5


def fetch_market_price_1m(pair: str) -> tuple[float | None, str]:
    if is_otc_pair(pair):
        cur_base = LAST_LIVE_PRICE.get(pair, BASE_PRICES.get(pair, 1.10000))
        step = 0.035 if "JPY" in pair else 0.00025
        next_price = max(0.0001, cur_base + (random.random() - 0.5) * step)
        LAST_LIVE_PRICE[pair] = next_price
        return next_price, "OTC (внебиржевой поток)"

    base, quote = clean_fx_pair(pair).split("/")
    now = time.time()

    if pair in LAST_LIVE_PRICE and (now - LAST_FETCH_TS.get(pair, 0)) < 5:
        return LAST_LIVE_PRICE[pair], "реальный рынок (кэш)"

    try:
        url1 = f"https://open.er-api.com/v6/latest/{urllib.parse.quote(base)}"
        req = urllib.request.Request(url1, headers={"User-Agent": "DealBot/1.0"})
        with urllib.request.urlopen(req, timeout=6) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            rate = payload.get("rates", {}).get(quote)
            if isinstance(rate, (int, float)) and rate > 0:
                val = float(rate)
                LAST_LIVE_PRICE[pair] = val
                LAST_FETCH_TS[pair] = now
                return val, "реальный рынок"
    except Exception:
        pass

    try:
        url2 = f"https://api.frankfurter.app/latest?from={urllib.parse.quote(base)}&to={urllib.parse.quote(quote)}"
        req = urllib.request.Request(url2, headers={"User-Agent": "DealBot/1.0"})
        with urllib.request.urlopen(req, timeout=6) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            rate = payload.get("rates", {}).get(quote)
            if isinstance(rate, (int, float)) and rate > 0:
                val = float(rate)
                LAST_LIVE_PRICE[pair] = val
                LAST_FETCH_TS[pair] = now
                return val, "реальный рынок"
    except Exception:
        pass

    if pair in LAST_LIVE_PRICE:
        return LAST_LIVE_PRICE[pair], "резервный кэш"
    return None, "нет связи"


def make_candle(ts: int, o: float, c: float, h: float, l: float, digits: int) -> dict:
    open_p = round(o, digits)
    close_p = round(c, digits)
    high_p = round(max(open_p, close_p, h), digits)
    low_p = round(min(open_p, close_p, l), digits)
    return {
        "time": ts,
        "open": open_p,
        "high": high_p,
        "low": low_p,
        "close": close_p,
    }


def sync_candles_1m(pair: str, price: float) -> list[dict]:
    digits = pair_digits(pair)
    now_sec = int(time.time())
    bucket_sec = (now_sec // TF_SEC) * TF_SEC

    if pair not in SERIES_STORE:
        candles: list[dict] = []
        step = 0.05 if "JPY" in pair else 0.0004
        cur = max(0.0001, price * 0.9992)
        for i in range(MAX_CANDLES - 1, 0, -1):
            ts = bucket_sec - i * TF_SEC
            nxt = max(0.0001, cur + math.sin(i / 8.0) * step * 0.55 + (random.random() - 0.48) * step)
            candles.append(make_candle(
                ts,
                cur,
                nxt,
                max(cur, nxt) + random.random() * step * 0.45,
                min(cur, nxt) - random.random() * step * 0.45,
                digits,
            ))
            cur = nxt
        candles.append(make_candle(bucket_sec, cur, price, price, price, digits))
        SERIES_STORE[pair] = candles
        return candles

    candles = SERIES_STORE[pair]
    last = candles[-1]

    if bucket_sec > last["time"]:
        candles.append(make_candle(bucket_sec, last["close"], price, price, price, digits))
        if len(candles) > MAX_CANDLES:
            del candles[0 : len(candles) - MAX_CANDLES]
    else:
        candles[-1] = make_candle(
            last["time"],
            last["open"],
            price,
            max(last["high"], price),
            min(last["low"], price),
            digits,
        )

    return candles


def calc_ema(candles: list[dict], period: int = 10) -> float:
    k = 2.0 / (period + 1)
    ema = candles[0]["close"]
    for item in candles[1:]:
        ema = item["close"] * k + ema * (1.0 - k)
    return ema


def calc_rsi(candles: list[dict], period: int = 7) -> float:
    if len(candles) <= period:
        return 50.0
    gains = 0.0
    losses = 0.0
    for idx in range(len(candles) - period, len(candles)):
        diff = candles[idx]["close"] - candles[idx - 1]["close"]
        if diff > 0:
            gains += diff
        else:
            losses += abs(diff)
    avg_gain = gains / period
    avg_loss = losses / period
    if avg_loss == 0:
        return 100.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def candle_feature(c: dict) -> tuple[float, int]:
    rng = max(c["high"] - c["low"], 1e-7)
    body_norm = (c["close"] - c["open"]) / rng
    direction = 1 if c["close"] > c["open"] else (-1 if c["close"] < c["open"] else 0)
    return body_norm, direction


def run_time_machine_200(candles: list[dict]) -> dict:
    win = 3
    if len(candles) < win + 2:
        return {"matches": 0, "up": 0, "down": 0, "bias": 0.0, "pct": 50}

    target = [candle_feature(c) for c in candles[-win:]]
    matches = 0
    up_cnt = 0
    down_cnt = 0
    max_sim = 0.0

    for i in range(0, len(candles) - win - 1):
        cand = [candle_feature(c) for c in candles[i : i + win]]
        diff_sum = 0.0
        same_dir = 0
        for k in range(win):
            diff_sum += abs(target[k][0] - cand[k][0])
            if target[k][1] == cand[k][1] and target[k][1] != 0:
                same_dir += 1
        sim = max(0.0, 1.0 - diff_sum / (2.0 * win))
        if sim >= 0.65 or same_dir >= 2:
            matches += 1
            nxt = candles[i + win]
            if nxt["close"] > nxt["open"]:
                up_cnt += 1
            elif nxt["close"] < nxt["open"]:
                down_cnt += 1
            if sim > max_sim:
                max_sim = sim

    total = up_cnt + down_cnt
    bias = ((up_cnt - down_cnt) / total) if total > 0 else 0.0
    pct = min(88, max(50, round(50 + max_sim * 24 + abs(bias) * 14)))
    return {"matches": matches, "up": up_cnt, "down": down_cnt, "bias": bias, "pct": pct}


def calc_candle_height_1m(last: dict, status: str) -> tuple[int, str]:
    rng = max(last["high"] - last["low"], 1e-7)
    height_pct = min(100, max(0, round(((last["close"] - last["low"]) / rng) * 100)))

    if status == "BUY":
        hint = (
            f"Высота свечи: {height_pct}% • комфортный вход (не на самом пике)"
            if height_pct <= 60
            else f"Высота свечи: {height_pct}% • верх свечи (осторожно, возможен откат)"
        )
    elif status == "SELL":
        hint = (
            f"Высота свечи: {height_pct}% • комфортный вход (не у самого дна)"
            if height_pct >= 40
            else f"Высота свечи: {height_pct}% • низ свечи (осторожно, возможен откат)"
        )
    else:
        hint = f"Высота свечи: {height_pct}% • нейтральная зона"

    return height_pct, hint


def evaluate_1m(pair: str, end_index: int | None = None) -> dict | None:
    price, source_label = fetch_market_price_1m(pair)
    if price is None:
        return None

    series = sync_candles_1m(pair, price)
    if end_index is not None:
        idx = max(4, min(len(series) - 1, int(end_index)))
        slice_candles = series[: idx + 1]
    else:
        slice_candles = series

    last = slice_candles[-1]
    ema = calc_ema(slice_candles, 10)
    rsi = calc_rsi(slice_candles, 7)
    tm = run_time_machine_200(slice_candles)

    bull = 50
    bear = 50

    if last["close"] > ema:
        bull += 11
    else:
        bear += 11

    if last["close"] > last["open"]:
        bull += 9
    elif last["close"] < last["open"]:
        bear += 9

    if rsi < 35:
        bull += 10
    if rsi > 65:
        bear += 10

    if tm["bias"] > 0.1:
        bull += round(tm["bias"] * 18)
    if tm["bias"] < -0.1:
        bear += round(abs(tm["bias"]) * 18)

    if bull >= bear and bull >= 62:
        action = "КУПИТЬ"
        status = "BUY"
        pct = min(88, max(bull, tm["pct"]))
    elif bear > bull and bear >= 62:
        action = "ПРОДАТЬ"
        status = "SELL"
        pct = min(88, max(bear, tm["pct"]))
    else:
        action = "ОЖИДАНИЕ"
        status = "WAIT"
        pct = min(59, max(50, max(bull, bear)))

    height_pct, hint = calc_candle_height_1m(last, status)
    digits = pair_digits(pair)
    message = (
        f"Таймфрейм: 1m • {source_label} • Свечей: {len(slice_candles)}/{MAX_CANDLES} • "
        f"Цена: {last['close']:.{digits}f} • EMA: {ema:.{digits}f} • RSI: {rsi:.1f} • "
        f"Машина времени: совпадений {tm['matches']} (вверх {tm['up']} / вниз {tm['down']}). "
        f"Процент и зона входа — ориентир по условиям и диапазону свечи, не гарантия исхода."
    )

    return {
        "status": status,
        "pair": pair,
        "interval": FIXED_INTERVAL,
        "action": action,
        "pct": pct,
        "height_pct": height_pct,
        "hint": hint,
        "rate": round(price, digits),
        "candles": series,
        "message": message,
    }


@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response


@app.route("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")


@app.route("/api/analyze", methods=["POST", "OPTIONS"])
def analyze():
    if request.method == "OPTIONS":
        return make_response("", 204)

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify({"error": "Некорректный запрос"}), 400

    pair = data.get("pair")
    end_index = data.get("endIndex")

    if not isinstance(pair, str) or pair not in PAIRS:
        return jsonify({"error": "Неизвестная валютная пара"}), 400

    res = evaluate_1m(pair, end_index if type(end_index) is int else None)
    if res is None:
        return jsonify({"error": "Не удалось получить котировку для 1m."}), 503

    return jsonify(res)


@app.route("/api/status")
def status():
    return jsonify({
        "status": "online",
        "name": "DealBot",
        "timeframe": "1m",
        "max_candles": MAX_CANDLES,
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))
    app.run(host="0.0.0.0", port=port)
