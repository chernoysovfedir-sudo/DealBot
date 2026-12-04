import os
import time
import random
from pathlib import Path

import numpy as np
import requests
from flask import Flask, jsonify, request, send_from_directory
from sklearn.model_selection import TimeSeriesSplit
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
MAX_CANDLES = 200
CACHE_TTL_SECONDS = 30
TWELVE_DATA_URL = "https://api.twelvedata.com/time_series"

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
                time.gmtime(start_ts + i * 60)
            ),
            "open": opening,
            "high": high,
            "low": low,
            "close": closing,
        })
        price = closing

    return candles


def fetch_real_candles(pair: str, limit: int = MAX_CANDLES):
    if pair.endswith(" OTC"):
        return None, "OTC-пары недоступны во внешнем потоке котировок"

    api_key = os.environ.get("TWELVEDATA_API_KEY", "").strip()
    if not api_key:
        return None, "Не задан TWELVEDATA_API_KEY"

    now = time.time()
    cached = _CANDLE_CACHE.get(pair)
    if cached and (now - cached["ts"]) < CACHE_TTL_SECONDS:
        return cached["candles"], None

    params = {
        "symbol": pair,
        "interval": "1min",
        "outputsize": limit,
        "apikey": api_key,
    }

    try:
        resp = requests.get(TWELVE_DATA_URL, params=params, timeout=10)
        resp.raise_for_status()
        payload = resp.json()
    except requests.RequestException as exc:
        return None, f"Ошибка сети при запросе котировок: {exc}"

    if payload.get("status") == "error" or "values" not in payload:
        return None, payload.get("message", "Ошибка ответа провайдера данных")

    raw_values = list(reversed(payload["values"]))
    candles = []

    for idx, item in enumerate(raw_values[-limit:]):
        try:
            candles.append({
                "time": idx * 60,
                "datetime": item.get("datetime", ""),
                "open": float(item["open"]),
                "high": float(item["high"]),
                "low": float(item["low"]),
                "close": float(item["close"]),
            })
        except (KeyError, TypeError, ValueError):
            continue

    if len(candles) < 5:
        return None, "Недостаточно корректных свечей от провайдера"

    _CANDLE_CACHE[pair] = {
        "ts": now,
        "candles": candles,
    }
    return candles, None


def get_candles(pair: str):
    real_candles, error = fetch_real_candles(pair, MAX_CANDLES)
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


# 1. TECHNICAL SCREENING

def technical_screening(candles):
    close = np.array([c["close"] for c in candles], dtype=float)
    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close)

    rsi_text = f"{rsi:.2f}" if rsi is not None else "Нет данных"
    trend = "Выше EMA20" if close[-1] > ema20 else "Ниже EMA20"

    return {
        "name": "Technical Screening",
        "result": (
            f"EMA 10: {ema10:.5f} | EMA 20: {ema20:.5f} | "
            f"RSI: {rsi_text} | {trend}"
        ),
    }


# 2. PATTERN RECOGNITION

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


# 3. MATHEMATICAL MODELING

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


# 4. NEURAL NETWORK (классификация формы закрытых свечей)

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


# 5. CROSS-VALIDATION (строго по времени)

def cross_validation(training_data):
    if training_data is None:
        return {
            "name": "Cross-Validation",
            "result": "Недостаточно данных для проверки",
        }

    model, X, y = training_data
    splitter = TimeSeriesSplit(n_splits=3)

    correct = 0
    total = 0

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
        accuracy = correct / total * 100
        result = (
            f"Точность на тесте: {accuracy:.1f}% | "
            f"Проверено свечей: {total}"
        )

    return {
        "name": "Cross-Validation",
        "result": result,
    }


# 6. MARKET ANALYSIS (оценка контекста без гарантийного сигнала)

def market_analysis(candles, simulated: bool, fallback_reason):
    close = np.array([c["close"] for c in candles], dtype=float)
    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close)

    if len(candles) >= 20 and rsi is not None:
        if ema10 > ema20 and rsi < 70:
            bias = "Восходящий импульс (наблюдение)"
        elif ema10 < ema20 and rsi > 30:
            bias = "Нисходящий импульс (наблюдение)"
        else:
            bias = "Консолидация / пограничный RSI"
    else:
        bias = "Недостаточно баров для оценки контекста"

    source = "Симуляция" if simulated else "Реальный поток 1m"
    reason_note = f" ({fallback_reason})" if simulated and fallback_reason else ""

    return {
        "name": "Market Analysis",
        "result": (
            f"{source}{reason_note} • Свечей в окне: {len(candles)} • "
            f"Состояние: {bias}"
        ),
    }


def evaluate(pair: str, end_index=None):
    candles, simulated, fallback_reason = get_candles(pair)

    if isinstance(end_index, int) and not isinstance(end_index, bool):
        index = max(4, min(len(candles) - 1, end_index))
    else:
        index = len(candles) - 1

    selected = candles[: index + 1]
    neural, training_data = neural_network(selected)

    modules = [
        technical_screening(selected),
        pattern_recognition(selected),
        mathematical_modeling(selected),
        neural,
        cross_validation(training_data),
        market_analysis(selected, simulated, fallback_reason),
    ]

    last = selected[-1]
    span = max(last["high"] - last["low"], 1e-9)
    height = round((last["close"] - last["low"]) / span * 100)

    return {
        "pair": pair,
        "interval": 1,
        "status": "COMPLETE",
        "action": "АНАЛИТИЧЕСКИЙ ОТЧЁТ",
        "simulated": simulated,
        "fallback_reason": fallback_reason,
        "height_pct": height,
        "last_datetime": last.get("datetime"),
        "hint": f"Закрытие в диапазоне свечи: {height}%",
        "candles": candles,
        "selected_index": index,
        "modules": modules,
        "message": (
            "Отчёт сформирован по синтетическим данным."
            if simulated
            else "Отчёт сформирован по реальным 1m свечам."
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


@app.route("/api/analyze", methods=["POST", "OPTIONS"])
def analyze():
    if request.method == "OPTIONS":
        return "", 204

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
    has_key = bool(os.environ.get("TWELVEDATA_API_KEY", "").strip())
    return jsonify({
        "status": "online",
        "name": "DealBot",
        "version": "2.1",
        "modules": 6,
        "timeframe": "1m",
        "max_candles": MAX_CANDLES,
        "real_data_configured": has_key,
    })


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 8000)),
    )
