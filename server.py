import asyncio
import os
import random
import time
from pathlib import Path

import numpy as np
from flask import Flask, jsonify, request, send_from_directory
from sklearn.model_selection import TimeSeriesSplit
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

try:
    from pocketoptionapi_async import AsyncPocketOptionClient
except ImportError:
    AsyncPocketOptionClient = None

# ==========================================
# ВСТАВЬ СЮДА СВОЙ ТОКЕН (SSID) МЕЖДУ КАВЫЧЕК
# ==========================================
MANUAL_SSID = "42["auth",{"token":"fDw_93vfWZ","balance":50000,"isFastHistory":true}]"

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
MAX_CANDLES = 200
CACHE_TTL_SECONDS = 25

BASE_PRICES = {
    "EUR/USD": 1.085,
    "GBP/USD": 1.272,
    "USD/JPY": 151.400,
    "AUD/USD": 0.658,
    "USD/CAD": 1.362,
    "USD/CHF": 0.881,
    "EUR/JPY": 164.250,
    "EUR/GBP": 0.853,
    "AUD/JPY": 99.620,
    "NZD/USD": 0.604,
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
    "USD/BRL OTC": 5.785,
    "USD/MXN OTC": 20.140,
}

PAIRS = set(BASE_PRICES)
_CANDLE_CACHE = {}


def get_po_ssid() -> str:
    if MANUAL_SSID and MANUAL_SSID.strip():
        return MANUAL_SSID.strip()
    return os.environ.get("PO_SSID", "").strip()


def pair_to_po_asset(pair: str) -> str:
    clean = pair.replace("/", "").strip()
    if clean.endswith(" OTC"):
        base = clean[:-4].strip()
        return f"{base}_otc"
    return clean


def _extract_ts_and_prices(item: dict):
    raw_ts = (
        item.get("time")
        or item.get("timestamp")
        or item.get("t")
        or item.get("datetime")
    )
    if isinstance(raw_ts, (int, float)):
        ts = int(raw_ts)
    elif isinstance(raw_ts, str) and raw_ts.isdigit():
        ts = int(raw_ts)
    else:
        ts = None

    o = item.get("open") if "open" in item else item.get("o")
    h = item.get("high") if "high" in item else item.get("h")
    l = item.get("low") if "low" in item else item.get("l")
    c = item.get("close") if "close" in item else item.get("c")

    if o is None or h is None or l is None or c is None:
        return None

    return {
        "time": ts if ts is not None else 0,
        "datetime": time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime(ts))
        if ts
        else str(raw_ts or ""),
        "open": float(o),
        "high": float(h),
        "low": float(l),
        "close": float(c),
    }


async def _fetch_po_candles_async(asset: str, ssid: str, limit: int):
    if AsyncPocketOptionClient is None:
        raise RuntimeError("Не установлен пакет pocketoptionapi-async")

    client = AsyncPocketOptionClient(ssid, is_demo=True)
    await client.connect()
    try:
        raw = None
        if hasattr(client, "get_candles"):
            try:
                raw = await client.get_candles(asset, 60, limit)
            except TypeError:
                raw = await client.get_candles(asset, timeframe=60, count=limit)
        elif hasattr(client, "get_history"):
            raw = await client.get_history(asset, 60, limit)
        else:
            raise RuntimeError("Методы получения свечей не найдены в клиенте")

        if isinstance(raw, dict) and "candles" in raw:
            raw = raw["candles"]

        if not isinstance(raw, list) or not raw:
            raise RuntimeError("Платформа вернула пустой список свечей")

        normalized = []
        for idx, entry in enumerate(raw):
            if not isinstance(entry, dict):
                continue
            candle = _extract_ts_and_prices(entry)
            if candle is not None:
                if candle["time"] == 0:
                    candle["time"] = idx * 60
                normalized.append(candle)

        normalized.sort(key=lambda x: x["time"])
        return normalized[-limit:]
    finally:
        if hasattr(client, "disconnect"):
            await client.disconnect()
        elif hasattr(client, "close"):
            await client.close()


def fetch_po_real_candles(pair: str, limit: int = MAX_CANDLES):
    ssid = get_po_ssid()
    if not ssid:
        return None, "Не вставлен MANUAL_SSID вверху app.py"

    now = time.time()
    cached = _CANDLE_CACHE.get(pair)
    if cached and (now - cached["ts"]) < CACHE_TTL_SECONDS:
        return cached["candles"], None

    asset = pair_to_po_asset(pair)

    try:
        candles = asyncio.run(_fetch_po_candles_async(asset, ssid, limit))
    except Exception as exc:
        return None, f"Ошибка сессии/потока Pocket Option: {exc}"

    if len(candles) < 5:
        return None, "Недостаточно свечей от Pocket Option"

    _CANDLE_CACHE[pair] = {
        "ts": now,
        "candles": candles,
    }
    return candles, None


def generate_synthetic_candles(pair: str):
    rng = random.Random(pair)
    price = BASE_PRICES[pair]
    step = price * 0.0003
    candles = []
    now_ts = int(time.time())
    start_ts = now_ts - (MAX_CANDLES - 1) * 60

    for i in range(MAX_CANDLES):
        opening = price
        closing = max(0.0001, opening + rng.uniform(-step, step))
        high = max(opening, closing) + rng.random() * step
        low = max(0.00001, min(opening, closing) - rng.random() * step)

        candles.append({
            "time": start_ts + i * 60,
            "datetime": time.strftime(
                "%Y-%m-%d %H:%M:%S",
                time.gmtime(start_ts + i * 60),
            ),
            "open": opening,
            "high": high,
            "low": low,
            "close": closing,
        })
        price = closing

    return candles


def get_candles(pair: str):
    real_candles, error = fetch_po_real_candles(pair, MAX_CANDLES)
    if real_candles is not None:
        return real_candles, False, None
    return generate_synthetic_candles(pair), True, error


def calc_ema(values, period=10):
    k = 2 / (period + 1)
    ema = float(values[0])
    for value in values[1:]:
        ema = float(value) * k + ema * (1 - k)
    return ema


def calc_rsi(values, period=14):
    if len(values) <= period:
        return None

    changes = np.diff(values)[-period:]
    gains = np.maximum(changes, 0).mean()
    losses = np.maximum(-changes, 0).mean()

    if gains == 0 and losses == 0:
        return 50.0
    if losses == 0:
        return 100.0
    return float(100 - 100 / (1 + gains / losses))


def technical_screening(candles):
    close = np.array([c["close"] for c in candles], dtype=float)
    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close)
    rsi_text = f"{rsi:.2f}" if rsi is not None else "Нет данных"
    trend = "Выше EMA20" if close[-1] > ema20 else "Ниже EMA20"

    return {
        "name": "Technical Screening",
        "result": f"EMA 10: {ema10:.5f} | EMA 20: {ema20:.5f} | RSI: {rsi_text} | {trend}",
    }


def pattern_recognition(candles):
    counts = {
        "Дожи": 0,
        "Малое тело": 0,
        "Длинное тело": 0,
        "Обычная свеча": 0,
    }

    for candle in candles:
        span = max(candle["high"] - candle["low"], 1e-9)
        body = abs(candle["close"] - candle["open"]) / span

        if body <= 0.1:
            counts["Дожи"] += 1
        elif body <= 0.3:
            counts["Малое тело"] += 1
        elif body >= 0.7:
            counts["Длинное тело"] += 1
        else:
            counts["Обычная свеча"] += 1

    return {
        "name": "Pattern Recognition",
        "result": " | ".join(f"{k}: {v}" for k, v in counts.items()),
    }


def mathematical_modeling(candles):
    close = np.array([c["close"] for c in candles], dtype=float)
    if len(close) < 2:
        return {
            "name": "Mathematical Modeling",
            "result": "Недостаточно данных",
        }

    changes = np.diff(np.log(close)) * 100
    return {
        "name": "Mathematical Modeling",
        "result": (
            f"Среднее лог-изменение: {np.mean(changes):.5f}% | "
            f"Волатильность: {np.std(changes):.5f}%"
        ),
    }


def neural_network(candles):
    X = []
    y = []

    for candle in candles:
        span = max(candle["high"] - candle["low"], 1e-9)
        upper = candle["high"] - max(candle["open"], candle["close"])
        lower = min(candle["open"], candle["close"]) - candle["low"]
        body = abs(candle["close"] - candle["open"])

        X.append([
            upper / span,
            lower / span,
            span / max(candle["open"], 1e-9),
        ])
        y.append(int(body / span <= 0.3))

    X = np.asarray(X, dtype=float)
    y = np.asarray(y, dtype=int)

    if len(y) < 60 or len(np.unique(y)) < 2:
        return {
            "name": "Neural Network",
            "result": "Недостаточно данных для обучения MLP",
        }, None

    model = make_pipeline(
        StandardScaler(),
        MLPClassifier(
            hidden_layer_sizes=(16, 8),
            solver="lbfgs",
            max_iter=500,
            random_state=42,
        ),
    )

    return {
        "name": "Neural Network",
        "result": "MLP (16, 8) • Классификация формы исторических свечей",
    }, (model, X, y)


def cross_validation(training_data):
    if training_data is None:
        return {
            "name": "Cross-Validation",
            "result": "Недостаточно данных для проверки",
        }, None

    model, X, y = training_data
    splitter = TimeSeriesSplit(n_splits=3)
    correct = 0
    total = 0
    acc = None

    for train_idx, test_idx in splitter.split(X):
        if len(np.unique(y[train_idx])) < 2:
            continue

        model.fit(X[train_idx], y[train_idx])
        predicted = model.predict(X[test_idx])
        correct += int(np.sum(predicted == y[test_idx]))
        total += len(test_idx)

    if total == 0:
        result = "Проверка невозможна"
    else:
        acc = correct / total * 100.0
        result = f"Точность на тесте: {acc:.1f}% | Проверено свечей: {total}"

    return {
        "name": "Cross-Validation",
        "result": result,
    }, acc


def market_analysis(candles, simulated: bool, fallback_reason):
    close = np.array([c["close"] for c in candles], dtype=float)
    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close)

    if len(candles) >= 20 and rsi is not None:
        if ema10 > ema20 and rsi < 70:
            bias = "Восходящий импульс"
        elif ema10 < ema20 and rsi > 30:
            bias = "Нисходящий импульс"
        else:
            bias = "Консолидация / пограничный RSI"
    else:
        bias = "Недостаточно баров"

    source = "Симуляция" if simulated else "Pocket Option 1m"
    reason_note = f" ({fallback_reason})" if simulated and fallback_reason else ""

    return {
        "name": "Market Analysis",
        "result": f"{source}{reason_note} • Свечей: {len(candles)} • {bias}",
    }


def compute_trade_bias(selected, cv_accuracy=None):
    close = np.array([c["close"] for c in selected], dtype=float)
    if len(close) < 20:
        return {
            "action": "ВОЗДЕРЖАТЬСЯ",
            "buy_pct": 50.0,
            "sell_pct": 50.0,
            "checks": [],
            "summary": "Недостаточно свечей (нужно минимум 20)",
        }

    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close, 14) or 50.0
    changes = np.diff(np.log(close)) * 100
    mean_chg = float(np.mean(changes)) if len(changes) else 0.0
    vol = float(np.std(changes)) if len(changes) else 0.0

    recent = selected[-5:]
    bull_candles = sum(1 for c in recent if c["close"] >= c["open"])
    bear_candles = len(recent) - bull_candles

    buy_score = 0.0
    sell_score = 0.0
    checks = []

    buy_tech = ema10 > ema20 and close[-1] > ema20 and rsi < 70
    sell_tech = ema10 < ema20 and close[-1] < ema20 and rsi > 30
    if buy_tech:
        buy_score += 25.0
    if sell_tech:
        sell_score += 25.0
    checks.append({
        "module": "Technical Screening",
        "note": "Тренд и RSI за КУПИТЬ"
        if buy_tech
        else ("Тренд и RSI за ПРОДАТЬ" if sell_tech else "Смешанные показания EMA/RSI"),
    })

    buy_pat = bull_candles >= 3 and bear_candles <= 2
    sell_pat = bear_candles >= 3 and bull_candles <= 2
    if buy_pat:
        buy_score += 15.0
    if sell_pat:
        sell_score += 15.0
    checks.append({
        "module": "Pattern Recognition",
        "note": f"5 свечей: зелёных {bull_candles}, красных {bear_candles}",
    })

    buy_math = mean_chg > 0 and vol < 0.15
    sell_math = mean_chg < 0 and vol < 0.15
    if buy_math:
        buy_score += 15.0
    if sell_math:
        sell_score += 15.0
    checks.append({
        "module": "Mathematical Modeling",
        "note": f"Дрейф {mean_chg:+.5f}% | Волатильность {vol:.5f}%",
    })

    impulsive = 0
    for c in selected[-30:]:
        span = max(c["high"] - c["low"], 1e-9)
        if abs(c["close"] - c["open"]) / span > 0.3:
            impulsive += 1
    nn_ok = impulsive >= 12
    if nn_ok:
        if buy_score > sell_score:
            buy_score += 15.0
        elif sell_score > buy_score:
            sell_score += 15.0
    checks.append({
        "module": "Neural Network",
        "note": f"Импульсных свечей (из 30): {impulsive}",
    })

    cv_ok = cv_accuracy is not None and cv_accuracy >= 50.0
    reliability = 1.0 if cv_ok else 0.75
    checks.append({
        "module": "Cross-Validation",
        "note": f"Тест {cv_accuracy:.1f}%" if cv_accuracy is not None else "Нет оценки теста",
    })

    spread_ratio = abs(ema10 - ema20) / max(close[-1], 1e-9)
    mkt_ok = spread_ratio > 0.00005
    if mkt_ok:
        if buy_score > sell_score:
            buy_score += 15.0
        elif sell_score > buy_score:
            sell_score += 15.0
    checks.append({
        "module": "Market Analysis",
        "note": "Есть движение между EMA10 и EMA20" if mkt_ok else "Узкий флэт / шум",
    })

    diff = (buy_score - sell_score) * reliability
    buy_pct = round(max(10.0, min(90.0, 50.0 + diff * 0.45)), 1)
    sell_pct = round(100.0 - buy_pct, 1)

    if buy_pct >= 55.0:
        action = "КУПИТЬ"
    elif sell_pct >= 55.0:
        action = "ПРОДАТЬ"
    else:
        action = "ВОЗДЕРЖАТЬСЯ"

    return {
        "action": action,
        "buy_pct": buy_pct,
        "sell_pct": sell_pct,
        "checks": checks,
        "summary": "Оценка по 6 модулям (не гарантия результата)",
    }


def evaluate(pair: str, end_index=None):
    candles, simulated, fallback_reason = get_candles(pair)

    if isinstance(end_index, int) and not isinstance(end_index, bool):
        index = max(4, min(len(candles) - 1, end_index))
    else:
        index = len(candles) - 1

    selected = candles[: index + 1]
    neural, training_data = neural_network(selected)
    cv_module, cv_acc = cross_validation(training_data)

    modules = [
        technical_screening(selected),
        pattern_recognition(selected),
        mathematical_modeling(selected),
        neural,
        cv_module,
        market_analysis(selected, simulated, fallback_reason),
    ]

    estimate = compute_trade_bias(selected, cv_accuracy=cv_acc)
    last = selected[-1]
    span = max(last["high"] - last["low"], 1e-9)
    height = round((last["close"] - last["low"]) / span * 100)

    return {
        "pair": pair,
        "interval": 1,
        "status": "COMPLETE",
        "action": estimate["action"],
        "simulated": simulated,
        "fallback_reason": fallback_reason,
        "height_pct": height,
        "last_datetime": last.get("datetime"),
        "hint": f"Закрытие в диапазоне свечи: {height}%",
        "candles": candles,
        "selected_index": index,
        "modules": modules,
        "estimate": estimate,
        "message": (
            "Резервная симуляция 1m (проверь MANUAL_SSID в app.py)."
            if simulated
            else "Анализ реальных свечей 1m из Pocket Option."
        ),
    }


@app.after_request
def cors(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response


@app.get("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")


@app.get("/api/candles")
def candles_api():
    pair = request.args.get("pair")
    if pair not in PAIRS:
        return jsonify(error="Неизвестная пара"), 400

    candles, simulated, fallback_reason = get_candles(pair)
    return jsonify(
        pair=pair,
        candles=candles,
        simulated=simulated,
        fallback_reason=fallback_reason,
    )


@app.route("/api/analyze", methods=["GET", "POST", "OPTIONS"])
def analyze():
    if request.method == "OPTIONS":
        return "", 204

    if request.method == "GET":
        pair = request.args.get("pair")
        raw_end_index = request.args.get("endIndex", type=int)
        if not isinstance(pair, str) or pair not in PAIRS:
            return jsonify(error="Неизвестная пара"), 400
        return jsonify(evaluate(pair, raw_end_index))

    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        return jsonify(error="Некорректный запрос"), 400

    pair = data.get("pair")
    if not isinstance(pair, str) or pair not in PAIRS:
        return jsonify(error="Неизвестная пара"), 400

    raw_end_index = data.get("endIndex")
    if raw_end_index is not None and not (
        isinstance(raw_end_index, int) and not isinstance(raw_end_index, bool)
    ):
        return jsonify(error="Некорректный endIndex"), 400

    return jsonify(evaluate(pair, raw_end_index))


@app.get("/api/status")
def status():
    has_ssid = bool(get_po_ssid())
    return jsonify({
        "status": "online",
        "name": "DealBot",
        "version": "2.5",
        "modules": 6,
        "timeframe": "1m",
        "max_candles": MAX_CANDLES,
        "po_ssid_configured": has_ssid,
        "po_client_installed": AsyncPocketOptionClient is not None,
    })


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 8000)),
    )
