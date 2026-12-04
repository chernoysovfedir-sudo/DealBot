
import os
from pathlib import Path
from flask import Flask, jsonify, request, send_from_directory

app = Flask(__name__)

BASE_DIR = Path(__file__).resolve().parent

PAIRS = {
    "EUR/USD",
    "GBP/USD",
    "USD/JPY",
    "AUD/USD",
    "USD/CAD",
    "USD/CHF",
    "EUR/JPY",
    "EUR/GBP",
    "AUD/JPY"
}


@app.route("/")
def index():
    return send_from_directory(
        BASE_DIR,
        "index.html"
    )


@app.route("/api/analyze", methods=["POST"])
def analyze():

    data = request.get_json(silent=True)

    if not isinstance(data, dict):
        return jsonify({
            "error": "Некорректный запрос"
        }), 400

    pair = data.get("pair")
    interval = data.get("interval")

    if not isinstance(pair, str) or pair not in PAIRS:
        return jsonify({
            "error": "Неизвестная валютная пара"
        }), 400

    if type(interval) is not int or interval not in (1, 5, 15, 30):
        return jsonify({
            "error": "Неизвестный интервал"
        }), 400

    return jsonify({
        "status": "demo",
        "pair": pair,
        "interval": interval,
        "message": (
            "Запрос успешно обработан. "
            "Источник котировок пока не подключён."
        )
    })


@app.route("/api/status")
def status():
    return jsonify({
        "status": "online",
        "name": "DealBot",
        "mode": "demo"
    })


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8000))

    app.run(
        host="0.0.0.0",
        port=port
    )

