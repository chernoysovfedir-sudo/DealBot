
import os
import math
import random
import numpy as np

from pathlib import Path
from flask import Flask, jsonify, request, send_from_directory
from sklearn.neural_network import MLPClassifier
from sklearn.preprocessing import StandardScaler
from sklearn.pipeline import make_pipeline
from sklearn.model_selection import TimeSeriesSplit

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent
MAX_CANDLES = 200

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
    "USD/MXN OTC": 20.140
}

PAIRS = set(BASE_PRICES)


# Учебная история из 200 свечей

def get_candles(pair):
    rng = random.Random(pair)
    price = BASE_PRICES[pair]
    step = price * 0.0003
    candles = []

    for i in range(MAX_CANDLES):
        opening = price

        closing = max(
            0.0001,
            opening + rng.uniform(-step, step)
        )

        high = max(opening, closing) + rng.random() * step
        low = max(
            0.00001,
            min(opening, closing) - rng.random() * step
        )

        candles.append({
            "time": i * 60,
            "open": opening,
            "high": high,
            "low": low,
            "close": closing
        })

        price = closing

    return candles


def calc_ema(values, period=10):
    k = 2 / (period + 1)
    ema = values[0]

    for value in values[1:]:
        ema = value * k + ema * (1 - k)

    return float(ema)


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
    close = np.array([c["close"] for c in candles])

    ema10 = calc_ema(close, 10)
    ema20 = calc_ema(close, 20)
    rsi = calc_rsi(close)

    rsi_text = f"{rsi:.2f}" if rsi is not None else "Нет данных"

    return {
        "name": "Technical Screening",
        "result": (
            f"EMA 10: {ema10:.5f} | "
            f"EMA 20: {ema20:.5f} | "
            f"RSI: {rsi_text}"
        )
    }


# 2. PATTERN RECOGNITION

def pattern_recognition(candles):
    counts = {
        "Дожи": 0,
        "Малое тело": 0,
        "Длинное тело": 0,
        "Обычная свеча": 0
    }

    for candle in candles:
        span = max(
            candle["high"] - candle["low"],
            1e-9
        )

        body = abs(
            candle["close"] - candle["open"]
        ) / span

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
        "result": " | ".join(
            f"{name}: {value}"
            for name, value in counts.items()
        )
    }


# 3. MATHEMATICAL MODELING

def mathematical_modeling(candles):
    close = np.array([
        c["close"] for c in candles
    ])

    changes = np.diff(np.log(close)) * 100

    return {
        "name": "Mathematical Modeling",
        "result": (
            f"Среднее изменение: "
            f"{np.mean(changes):.5f}% | "
            f"Волатильность: "
            f"{np.std(changes):.5f}%"
        )
    }


# 4. NEURAL NETWORK
# Классификация формы уже завершённых свечей

def neural_network(candles):
    X = []
    y = []

    for candle in candles:
        span = max(
            candle["high"] - candle["low"],
            1e-9
        )

        upper = candle["high"] - max(
            candle["open"],
            candle["close"]
        )

        body = abs(
            candle["close"] - candle["open"]
        )

        X.append([
            upper / span,
            span / candle["open"]
        ])

        y.append(int(body / span <= 0.3))

    X = np.asarray(X)
    y = np.asarray(y)

    if len(y) < 60 or len(np.unique(y)) < 2:
        return {
            "name": "Neural Network",
            "result": "Недостаточно данных"
        }, None

    model = make_pipeline(
        StandardScaler(),
        MLPClassifier(
            hidden_layer_sizes=(16, 8),
            solver="lbfgs",
            max_iter=500,
            random_state=42
        )
    )

    return {
        "name": "Neural Network",
        "result": (
            "MLP • 2 скрытых слоя • "
            "Классификация исторических свечей"
        )
    }, (model, X, y)


# 5. CROSS VALIDATION

def cross_validation(training_data):
    if training_data is None:
        return {
            "name": "Cross-Validation",
            "result": "Недостаточно данных"
        }

    model, X, y = training_data

    splitter = TimeSeriesSplit(n_splits=3)

    correct = 0
    total = 0

    for train, test in splitter.split(X):
        if len(np.unique(y[train])) < 2:
            continue

        model.fit(X[train], y[train])

        predicted = model.predict(X[test])

        correct += int(
            np.sum(predicted == y[test])
        )

        total += len(test)

    if total == 0:
        result = "Проверка невозможна"
    else:
        accuracy = correct / total * 100

        result = (
            f"Точность классификации формы: "
            f"{accuracy:.1f}% | "
            f"Проверено свечей: {total}"
        )

    return {
        "name": "Cross-Validation",
        "result": result
    }


# 6. MARKET ANALYSIS

def market_analysis(candles):
    return {
        "name": "Market Analysis",
        "result": (
            f"Обработано свечей: {len(candles)}. "
            "Учебная симуляция. "
            "Точность прогноза рынка не измерялась."
        )
    }


def evaluate(pair, end_index=None):
    candles = get_candles(pair)

    if type(end_index) is int:
        index = max(
            4,
            min(len(candles) - 1, end_index)
        )
    else:
        index = len(candles) - 1

    selected = candles[:index + 1]

    neural, training_data = neural_network(
        selected
    )

    modules = [
        technical_screening(selected),
        pattern_recognition(selected),
        mathematical_modeling(selected),
        neural,
        cross_validation(training_data),
        market_analysis(selected)
    ]

    last = selected[-1]

    span = max(
        last["high"] - last["low"],
        1e-9
    )

    height = round(
        (last["close"] - last["low"]) / span * 100
    )

    return {
        "pair": pair,
        "interval": 1,
        "status": "COMPLETE",
        "action": "УЧЕБНЫЙ АНАЛИЗ",
        "pct": None,
        "simulated": True,
        "height_pct": height,
        "hint": f"Положение закрытия свечи: {height}%",
        "candles": candles,
        "modules": modules,
        "message": (
            "Анализ синтетических данных завершён."
        )
    }


# API

@app.after_request
def cors(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response


@app.get("/")
def index():
    return send_from_directory(
        BASE_DIR,
        "index.html"
    )


@app.get("/api/candles")
def candles_api():
    pair = request.args.get("pair")

    if pair not in PAIRS:
        return jsonify(error="Неизвестная пара"), 400

    return jsonify(
        candles=get_candles(pair),
        simulated=True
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

    return jsonify(
        evaluate(pair, data.get("endIndex"))
    )


@app.get("/api/status")
def status():
    return jsonify({
        "status": "online",
        "name": "DealBot",
        "version": "2.0",
        "modules": 6,
        "timeframe": "1m",
        "max_candles": 200,
        "simulated": True
    })


if __name__ == "__main__":
    app.run(
        host="0.0.0.0",
        port=int(os.environ.get("PORT", 8000))
    )
