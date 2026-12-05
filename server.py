import os
import json
import time
import sqlite3
import asyncio
from datetime import datetime, timezone
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from flask import Flask, request, jsonify, send_from_directory
from google import genai
from google.genai import types

try:
    from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync
except Exception:
    PocketOptionAsync = None

app = Flask(__name__, static_folder=".", static_url_path="")

DB_PATH = "dealbot_memory.db"
MODEL_NAME = "gemini-2.5-flash"
GEMINI_API_KEY = "AQ.Ab8RN6Jq1966XmcQf_6Ukgsc38gN4LW5buBSEUjBlwYXLNV2VA".strip()
PO_SSID = "42["auth",{"token":"fDw_93vfWZ","balance":50000,"isFastHistory":true}]".strip()

_clean_key = "" if GEMINI_API_KEY in ("", "ВСТАВИТЬ_КЛЮЧ_СЮДА") else GEMINI_API_KEY
client = genai.Client(api_key=_clean_key) if _clean_key else None

AGENTS = [
    {"id": "trend", "name": "1. Тренд-аналитик", "role": "Определяешь глобальный и локальный тренд по 200 свечам (1м) и направление движения."},
    {"id": "price_action", "name": "2. Свечной аналитик", "role": "Анализируешь последние свечи: тела, тени, поглощения, пин-бары, доджи."},
    {"id": "levels", "name": "3. Аналитик уровней", "role": "Ищешь ближайшие уровни поддержки и сопротивления и проверяешь касания уровней."},
    {"id": "momentum", "name": "4. Импульсный аналитик", "role": "Оцениваешь силу импульса, перекупленность/перепроданность и затухание движения."},
    {"id": "volatility", "name": "5. Аналитик волатильности", "role": "Оцениваешь размах свечей, волатильность и рыночный шум."},
    {"id": "otc_specialist", "name": "6. OTC-аналитик", "role": "Учитываешь особенности OTC и валютных пар на 1-минутных свечах, отсеиваешь шпили."},
    {"id": "entry_timing", "name": "7. Аналитик входа", "role": "Оцениваешь качество точки входа на текущей 1-минутной свече."},
    {"id": "memory_critic", "name": "8. Исторический критик", "role": "Сверяешь ситуацию с прошлыми сделками (WIN/LOSS) и предупреждаешь о слабых местах."},
    {"id": "risk_manager", "name": "9. Риск-менеджер", "role": "При высоком шуме, флэте или неопределённости голосуешь WAIT."},
    {"id": "contrarian", "name": "10. Контр-аналитик", "role": "Проверяешь сценарий разворота и возможную ловушку для толпы."},
]

VOTE_SCHEMA = types.Schema(
    type=types.Type.OBJECT,
    properties={
        "vote": types.Schema(type=types.Type.STRING, enum=["BUY", "SELL", "WAIT"]),
        "confidence": types.Schema(type=types.Type.INTEGER),
        "reason": types.Schema(type=types.Type.STRING),
    },
    required=["vote", "confidence", "reason"],
)

ARBITER_SCHEMA = types.Schema(
    type=types.Type.OBJECT,
    properties={
        "final_signal": types.Schema(type=types.Type.STRING, enum=["BUY", "SELL", "WAIT"]),
        "confidence": types.Schema(type=types.Type.INTEGER),
        "summary": types.Schema(type=types.Type.STRING),
    },
    required=["final_signal", "confidence", "summary"],
)

executor = ThreadPoolExecutor(max_workers=10)


def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pair TEXT NOT NULL,
                timeframe TEXT NOT NULL,
                mode TEXT NOT NULL,
                final_signal TEXT NOT NULL,
                confidence INTEGER NOT NULL,
                entry_price REAL,
                outcome TEXT DEFAULT 'PENDING',
                created_at TEXT NOT NULL
            )
        """)
        conn.commit()


def save_signal(pair: str, timeframe: str, mode: str, arbiter: dict, entry_price: float | None) -> int:
    with sqlite3.connect(DB_PATH) as conn:
        cur = conn.execute(
            """
            INSERT INTO signals (pair, timeframe, mode, final_signal, confidence, entry_price, outcome, created_at)
            VALUES (?, ?, ?, ?, ?, ?, 'PENDING', ?)
            """,
            (
                pair,
                timeframe,
                mode,
                arbiter.get("final_signal", "WAIT"),
                int(arbiter.get("confidence", 50)),
                entry_price,
                datetime.now(timezone.utc).isoformat(),
            ),
        )
        conn.commit()
        return cur.lastrowid


def get_recent_signals(limit: int = 30) -> list[dict]:
    with sqlite3.connect(DB_PATH) as conn:
        conn.row_factory = sqlite3.Row
        rows = conn.execute(
            "SELECT * FROM signals ORDER BY id DESC LIMIT ?",
            (limit,),
        ).fetchall()
        return [dict(r) for r in rows]


def normalize_po_asset(pair: str) -> str:
    clean = pair.strip()
    is_otc = clean.upper().endswith("OTC")
    base = clean.replace("OTC", "").replace("otc", "").replace("/", "").strip()
    return f"{base}_otc" if is_otc else base


def fallback_candles(pair: str, count: int = 200) -> list[dict]:
    seed_str = f"{pair}:1m:{int(time.time() // 60)}"
    h = 2166136261
    for ch in seed_str:
        h = ((h ^ ord(ch)) * 16777619) & 0xFFFFFFFF

    def rnd():
        nonlocal h
        h = (h * 1664525 + 1013904223) & 0xFFFFFFFF
        return h / 4294967296

    price = 1.1000 if "USD" in pair else 100.0
    candles = []
    for _ in range(count):
        open_p = price
        close_p = open_p + (rnd() - 0.49) * 0.0012
        high_p = max(open_p, close_p) + rnd() * 0.0005
        low_p = min(open_p, close_p) - rnd() * 0.0005
        price = close_p
        candles.append({
            "open": round(open_p, 5),
            "high": round(high_p, 5),
            "low": round(low_p, 5),
            "close": round(close_p, 5),
        })
    return candles


async def fetch_po_candles_async(pair: str, count: int = 200) -> tuple[list[dict], str]:
    if not PO_SSID or PocketOptionAsync is None:
        return fallback_candles(pair, count), "DEMO_FALLBACK (нет PO_SSID)"

    asset = normalize_po_asset(pair)
    try:
        api = PocketOptionAsync(PO_SSID)
        await asyncio.sleep(2)
        raw = await api.get_candles(asset, 60, count)
        candles = []
        for c in raw[-count:]:
            candles.append({
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"]),
            })
        if len(candles) >= 30:
            return candles, "POCKET_OPTION_LIVE"
        return fallback_candles(pair, count), "DEMO_FALLBACK (мало свечей)"
    except Exception as exc:
        return fallback_candles(pair, count), f"DEMO_FALLBACK ({exc})"


def get_candles_200_1m(pair: str) -> tuple[list[dict], str]:
    return asyncio.run(fetch_po_candles_async(pair, 200))


def ask_agent(agent: dict, pair: str, timeframe: str, candles_tail: list[dict], recent_history: list[dict]) -> dict:
    if client is None:
        return {
            "id": agent["id"],
            "name": agent["name"],
            "vote": "WAIT",
            "confidence": 0,
            "reason": "Не задан GEMINI_API_KEY в server.py.",
        }

    try:
        prompt = (
            f"Валютная пара: {pair}\n"
            f"Таймфрейм: {timeframe}\n"
            f"Прошлые сделки из памяти: {json.dumps(recent_history[-12:], ensure_ascii=False)}\n"
            f"Последние 30 свечей (из 200 на 1м): {json.dumps(candles_tail, ensure_ascii=False)}\n\n"
            "Дай голос строго в своей роли: vote (BUY/SELL/WAIT), confidence (0-100), reason (до 15 слов на русском)."
        )
        resp = client.models.generate_content(
            model=MODEL_NAME,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction=agent["role"],
                response_mime_type="application/json",
                response_schema=VOTE_SCHEMA,
                temperature=0.3,
            ),
        )
        data = json.loads(resp.text or "{}")
        return {
            "id": agent["id"],
            "name": agent["name"],
            "vote": data.get("vote", "WAIT"),
            "confidence": max(0, min(100, int(data.get("confidence", 50)))),
            "reason": data.get("reason", ""),
        }
    except Exception as exc:
        return {
            "id": agent["id"],
            "name": agent["name"],
            "vote": "WAIT",
            "confidence": 0,
            "reason": f"Сбой ИИ: {exc}",
        }


def ask_arbiter(pair: str, timeframe: str, votes: list[dict]) -> dict:
    if client is None:
        return {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": "Добавь GEMINI_API_KEY в server.py.",
        }

    try:
        prompt = (
            f"Пара: {pair}, Таймфрейм: {timeframe}\n"
            f"Голоса 10 аналитиков:\n{json.dumps(votes, ensure_ascii=False, indent=2)}\n\n"
            "Ты Главный Арбитр. Взвесь голоса 10 аналитиков и выдай вердикт: "
            "final_signal (BUY/SELL/WAIT), confidence (0-100), summary (до 25 слов на русском)."
        )
        resp = client.models.generate_content(
            model=MODEL_NAME,
            contents=prompt,
            config=types.GenerateContentConfig(
                system_instruction="Ты Главный Арбитр. Объединяешь 10 узких ИИ-аналитиков в один взвешенный сигнал.",
                response_mime_type="application/json",
                response_schema=ARBITER_SCHEMA,
                temperature=0.2,
            ),
        )
        return json.loads(resp.text or "{}")
    except Exception as exc:
        return {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": f"Сбой арбитра: {exc}",
        }


async def run_pipeline(pair: str, timeframe: str, candles: list[dict], recent_history: list[dict]):
    loop = asyncio.get_running_loop()
    tail = candles[-30:] if candles else []
    futures = [
        loop.run_in_executor(executor, ask_agent, ag, pair, timeframe, tail, recent_history)
        for ag in AGENTS
    ]

    votes = []
    for ag, fut in zip(AGENTS, futures):
        try:
            item = await asyncio.wait_for(asyncio.shield(fut), timeout=25)
            votes.append(item)
        except (asyncio.TimeoutError, FuturesTimeoutError):
            votes.append({
                "id": ag["id"],
                "name": ag["name"],
                "vote": "WAIT",
                "confidence": 0,
                "reason": "Таймаут ответа ИИ",
            })
        except Exception as exc:
            votes.append({
                "id": ag["id"],
                "name": ag["name"],
                "vote": "WAIT",
                "confidence": 0,
                "reason": f"Ошибка: {exc}",
            })

    arbiter = await loop.run_in_executor(executor, ask_arbiter, pair, timeframe, votes)
    return votes, arbiter


init_db()


@app.errorhandler(Exception)
def handle_any_exception(exc):
    return jsonify({
        "error": str(exc),
        "type": type(exc).__name__,
    }), 500


@app.get("/")
def index():
    return send_from_directory(".", "index.html")


@app.get("/api/candles")
def api_candles():
    pair = request.args.get("pair", "EUR/USD")
    candles, source = get_candles_200_1m(pair)
    return jsonify({
        "pair": pair,
        "timeframe": "1m",
        "source": source,
        "count": len(candles),
        "candles": candles,
    })


@app.post("/api/analyze")
def api_analyze():
    data = request.get_json(silent=True) or {}
    pair = data.get("pair", "EUR/USD")
    mode = data.get("mode", "live")
    candles = data.get("candles")
    source = data.get("source", "CLIENT")

    if not candles:
        candles, source = get_candles_200_1m(pair)

    recent_history = get_recent_signals(limit=30)
    votes, arbiter = asyncio.run(run_pipeline(pair, "1m", candles, recent_history))
    entry_price = candles[-1]["close"] if candles else None
    signal_id = save_signal(pair, "1m", mode, arbiter, entry_price)

    return jsonify({
        "signal_id": signal_id,
        "pair": pair,
        "timeframe": "1m",
        "source": source,
        "arbiter": arbiter,
        "votes": votes,
        "history": get_recent_signals(limit=30),
    })


@app.post("/api/outcome")
def api_outcome():
    data = request.get_json(silent=True) or {}
    signal_id = data.get("signal_id")
    outcome = data.get("outcome")
    if outcome not in ("WIN", "LOSS") or not signal_id:
        return jsonify({"error": "Нужны signal_id и outcome (WIN или LOSS)"}), 400

    with sqlite3.connect(DB_PATH) as conn:
        conn.execute("UPDATE signals SET outcome = ? WHERE id = ?", (outcome, int(signal_id)))
        conn.commit()

    return jsonify({"ok": True, "history": get_recent_signals(limit=30)})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)))
