import os
import json
import math
import time
import random
import sqlite3
import asyncio
import urllib.request
import urllib.parse
import concurrent.futures
from datetime import datetime, timezone
from flask import Flask, request, jsonify, send_from_directory

try:
    from google import genai
    from google.genai import types as genai_types
except Exception:
    genai = None
    genai_types = None

try:
    from BinaryOptionsToolsV2.pocketoption import PocketOptionAsync
except Exception:
    PocketOptionAsync = None

app = Flask(__name__, static_folder=".", static_url_path="")

DB_PATH = "dealbot_memory.db"
FIXED_TIMEFRAME = "1m"
CANDLES_LIMIT = 100
PO_TIMEOUT_SEC = float(os.environ.get("PO_TIMEOUT_SEC", "7.0"))
PO_CACHE_TTL_SEC = float(os.environ.get("PO_CACHE_TTL_SEC", "15.0"))

GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "").strip()
PO_SSID = os.environ.get("PO_SSID", "").strip()
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash").strip()
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.environ.get("TELEGRAM_CHAT_ID", "").strip()

if not GEMINI_API_KEY.isascii():
    GEMINI_API_KEY = ""

if not PO_SSID.isascii():
    PO_SSID = ""

gemini_client = genai.Client(api_key=GEMINI_API_KEY) if (genai and GEMINI_API_KEY) else None

_CANDLES_CACHE: dict[str, dict] = {}
_LAST_TOKEN_STATE = "unknown"

ROLE_SPECS = [
    {"id": "trend", "name": "1. Тренд-аналитик"},
    {"id": "price_action", "name": "2. Свечной аналитик"},
    {"id": "levels", "name": "3. Аналитик уровней"},
    {"id": "momentum", "name": "4. Импульсный аналитик"},
    {"id": "volatility", "name": "5. Аналитик волатильности"},
    {"id": "otc_specialist", "name": "6. OTC-аналитик"},
    {"id": "entry_timing", "name": "7. Аналитик входа"},
    {"id": "memory_critic", "name": "8. Исторический критик"},
    {"id": "risk_manager", "name": "9. Риск-менеджер"},
    {"id": "contrarian", "name": "10. Контр-аналитик"},
]


def notify_telegram(text: str):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
        payload = urllib.parse.urlencode({
            "chat_id": TELEGRAM_CHAT_ID,
            "text": text,
        }).encode("utf-8")
        req = urllib.request.Request(url, data=payload, method="POST")
        with urllib.request.urlopen(req, timeout=5):
            pass
    except Exception:
        pass


def init_db():
    with sqlite3.connect(DB_PATH) as conn:
        conn.execute(
            """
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
            """
        )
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
                int(arbiter.get("confidence", 0)),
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
    clean = (pair or "EUR/USD").strip()
    is_otc = clean.upper().endswith("OTC")
    base = clean.replace("OTC", "").replace("otc", "").replace("/", "").strip()
    return f"{base}_otc" if is_otc else base


async def fetch_po_candles_async(pair: str, count: int = CANDLES_LIMIT) -> tuple[list[dict], str]:
    if not PO_SSID:
        raise RuntimeError("В окружении не задан PO_SSID.")
    if PocketOptionAsync is None:
        raise RuntimeError("Не установлен пакет BinaryOptionsToolsV2.")

    asset = normalize_po_asset(pair)
    api = PocketOptionAsync(PO_SSID)
    await asyncio.sleep(0.5)
    raw = await api.get_candles(asset, 60, count)
    candles = []
    for c in raw[-count:]:
        candles.append({
            "open": float(c["open"]),
            "high": float(c["high"]),
            "low": float(c["low"]),
            "close": float(c["close"]),
        })
    if len(candles) < count:
        raise RuntimeError(f"Получено {len(candles)} свечей вместо {count} для {asset}.")
    return candles, "POCKET_OPTION_LIVE"


def _run_po_once(pair: str, count: int) -> tuple[list[dict], str]:
    return asyncio.run(fetch_po_candles_async(pair, count))


def fetch_candles_with_status(pair: str, force_fresh: bool = False) -> dict:
    global _LAST_TOKEN_STATE
    now = time.monotonic()
    cache_key = normalize_po_asset(pair)
    cached = _CANDLES_CACHE.get(cache_key)

    if not PO_SSID:
        prev = _LAST_TOKEN_STATE
        _LAST_TOKEN_STATE = "missing"
        msg = "Подключите токен PO_SSID для работы по настоящему графику и обновите настройки на сервере."
        if prev != "missing":
            notify_telegram(f"⚠️ {msg}")
        return {
            "ok": False,
            "stale": True,
            "candles": cached["candles"] if cached else [],
            "source": "NO_TOKEN",
            "token_status": "missing",
            "status_message": "Токен не подключён",
            "alert": msg,
            "error": "PO_SSID не задан",
        }

    if (
        not force_fresh
        and cached
        and cached.get("candles")
        and (now - cached.get("fetched_at", 0.0)) <= PO_CACHE_TTL_SEC
    ):
        _LAST_TOKEN_STATE = "active"
        return {
            "ok": True,
            "stale": False,
            "candles": cached["candles"],
            "source": cached.get("source", "POCKET_OPTION_LIVE"),
            "token_status": "active",
            "status_message": "Токен работает — график актуален",
            "alert": "",
            "error": "",
        }

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(_run_po_once, pair, CANDLES_LIMIT)
            candles, source = future.result(timeout=PO_TIMEOUT_SEC)

        _CANDLES_CACHE[cache_key] = {
            "candles": candles,
            "source": source,
            "fetched_at": now,
        }
        _LAST_TOKEN_STATE = "active"
        return {
            "ok": True,
            "stale": False,
            "candles": candles,
            "source": source,
            "token_status": "active",
            "status_message": "Токен работает — свечи получены",
            "alert": "",
            "error": "",
        }
    except Exception as exc:
        prev = _LAST_TOKEN_STATE
        _LAST_TOKEN_STATE = "disconnected"
        err_str = str(exc) or type(exc).__name__
        alert_msg = (
            f"Токен отключён или протух ({err_str}). "
            "Подключите новый PO_SSID и закройте параллельную вкладку в браузере."
        )
        if prev != "disconnected":
            notify_telegram(f"⚠️ {alert_msg}")

        return {
            "ok": False,
            "stale": True,
            "candles": cached["candles"] if cached else [],
            "source": "cache_stale" if cached else "TOKEN_DISCONNECTED",
            "token_status": "disconnected",
            "status_message": "Токен отключён или недействителен",
            "alert": alert_msg,
            "error": err_str,
        }


def get_candles_1m(pair: str) -> tuple[list[dict], str]:
    res = fetch_candles_with_status(pair, force_fresh=False)
    if not res["ok"]:
        raise RuntimeError(res["alert"] or res["error"] or "Не удалось получить свечи 1m.")
    return res["candles"], res["source"]


def _compact_candles(candles: list[dict]) -> list[list[float]]:
    return [
        [
            float(c["open"]),
            float(c["high"]),
            float(c["low"]),
            float(c["close"]),
        ]
        for c in candles
    ]


def project_forward_1m(candles: list[dict], steps_ahead: int = 3, paths: int = 300) -> dict:
    recent = candles[-30:] if len(candles) >= 30 else candles
    closes = [float(c["close"]) for c in recent if float(c["close"]) > 0]
    if len(closes) < 5:
        return {"enabled": False, "steps_ahead": steps_ahead, "paths": 0}

    returns = []
    for i in range(1, len(closes)):
        prev = closes[i - 1]
        if prev > 0:
            returns.append((closes[i] - prev) / prev)

    if not returns:
        return {"enabled": False, "steps_ahead": steps_ahead, "paths": 0}

    short_ret = returns[-10:] if len(returns) >= 10 else returns
    mean_ret = 0.65 * (sum(short_ret) / len(short_ret)) + 0.35 * (sum(returns) / len(returns))

    avg_all = sum(returns) / len(returns)
    variance = sum((r - avg_all) ** 2 for r in returns) / len(returns)
    vol = max(math.sqrt(variance), 1e-6)

    rng = random.Random(42 + int(closes[-1] * 1e6))
    up_count = 0
    down_count = 0
    flat_count = 0
    end_prices = []
    flat_threshold = max(vol * 0.25, 1e-6)

    for _ in range(paths):
        price = closes[-1]
        for _ in range(steps_ahead):
            shock = rng.gauss(mean_ret, vol)
            price = max(1e-9, price * (1.0 + shock))
        end_prices.append(price)
        diff_rel = (price - closes[-1]) / closes[-1]
        if diff_rel > flat_threshold:
            up_count += 1
        elif diff_rel < -flat_threshold:
            down_count += 1
        else:
            flat_count += 1

    end_prices.sort()
    p10 = end_prices[int(0.10 * (paths - 1))]
    p50 = end_prices[int(0.50 * (paths - 1))]
    p90 = end_prices[int(0.90 * (paths - 1))]

    up_pct = round(up_count * 100.0 / paths, 1)
    down_pct = round(down_count * 100.0 / paths, 1)
    flat_pct = round(100.0 - up_pct - down_pct, 1)

    return {
        "enabled": True,
        "steps_ahead": steps_ahead,
        "paths": paths,
        "last_close": closes[-1],
        "up_pct": up_pct,
        "down_pct": down_pct,
        "flat_pct": flat_pct,
        "median_price": round(p50, 6),
        "band_10_90": [round(p10, 6), round(p90, 6)],
        "vol_pct": round(vol * 100.0, 4),
    }


def _extract_json(text: str) -> dict:
    raw = (text or "").strip()
    if raw.startswith("```"):
        lines = raw.splitlines()
        lines = [ln for ln in lines if not ln.strip().startswith("```")]
        raw = "\n".join(lines).strip()
    start = raw.find("{")
    end = raw.rfind("}")
    if start != -1 and end != -1 and end > start:
        raw = raw[start:end + 1]
    return json.loads(raw)


def _clamp_conf(val, default: int = 0) -> int:
    try:
        num = int(float(val))
    except Exception:
        num = default
    return max(0, min(100, num))


def _norm_signal(val, default: str = "WAIT") -> str:
    s = str(val or default).strip().upper()
    return s if s in ("BUY", "SELL", "WAIT") else default


def _wait_votes(reason: str) -> list[dict]:
    return [
        {
            "id": spec["id"],
            "name": f"{spec['name']} [Gemini]",
            "provider": "gemini",
            "vote": "WAIT",
            "confidence": 0,
            "reason": reason,
        }
        for spec in ROLE_SPECS
    ]


def analyze_with_gemini_1m(
    pair: str,
    timeframe: str,
    source: str,
    candles: list[dict],
    recent_history: list[dict],
    projection: dict,
) -> tuple[list[dict], dict]:
    history_candles = candles[-CANDLES_LIMIT:] if candles else []

    if gemini_client is None or genai_types is None:
        msg = "В окружении не задан валидный ASCII GEMINI_API_KEY или не установлен google-genai."
        return _wait_votes(msg), {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": f"[Gemini] {msg}",
        }

    if len(history_candles) < CANDLES_LIMIT:
        msg = f"Требуется {CANDLES_LIMIT} свечей 1m, получено {len(history_candles)}."
        return _wait_votes(msg), {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": f"[Gemini] {msg}",
        }

    compact_series = _compact_candles(history_candles)
    compact_last = compact_series[-1]
    compact_history = [
        {
            "pair": item.get("pair"),
            "signal": item.get("final_signal"),
            "outcome": item.get("outcome"),
        }
        for item in recent_history[-5:]
    ]

    system_prompt = (
        f"Ты — единый аналитический движок Gemini для оценки рынка по 1-минутным свечам (1m). "
        f"Опирайся ТОЛЬКО на переданные {CANDLES_LIMIT} свечей в формате [open,high,low,close], расчёт проекции следующих свечей, источник данных и историю сделок. "
        "Проекция вперёд — это вероятностный расчёт по текущему импульсу и волатильности, а не гарантия будущего. "
        "Запрещено выдумывать цены, уровни или факты, которых нет во входных данных. "
        f"Внутри одного ответа ты сам выполняешь все 10 ролей по {CANDLES_LIMIT} свечам 1m: "
        "1) Тренд, 2) Свечной анализ, 3) Уровни поддержки/сопротивления, "
        "4) Импульс, 5) Волатильность и шум, 6) Специфика OTC/пары и шпили, 7) Точка входа на текущей 1m-свече, "
        "8) Сверка с прошлыми сделками WIN/LOSS и проекцией вперёд, 9) Риск-контроль (WAIT при высоком шуме/флэте/широком разбросе), 10) Контр-сценарий/ловушка толпы. "
        "После оценки всех 10 ролей выдай ОДИН итоговый ответ, куда с большей вероятностью пойдёт рынок: "
        "BUY (вероятнее рост), SELL (вероятнее падение) или WAIT (лучше пропустить вход). "
        "Отвечай строго валидным JSON без лишнего текста."
    )

    user_prompt = (
        f"Пара: {pair}\n"
        f"ТФ: {timeframe}\n"
        f"Источник: {source}\n"
        f"Проекция на {projection.get('steps_ahead', 3)} свечи вперёд: {json.dumps(projection, ensure_ascii=False, separators=(',', ':'))}\n"
        f"Свечей: {len(compact_series)} ([open,high,low,close] от старых к новым)\n"
        f"Последняя свеча: {json.dumps(compact_last, separators=(',', ':'))}\n"
        f"Свечи: {json.dumps(compact_series, separators=(',', ':'))}\n"
        f"История сделок: {json.dumps(compact_history, ensure_ascii=False, separators=(',', ':'))}\n\n"
        "Верни JSON строго такого формата:\n"
        "{\n"
        '  "final_signal": "BUY" | "SELL" | "WAIT",\n'
        '  "confidence": 0,\n'
        '  "summary": "один краткий вывод до 25 слов на русском, куда вероятнее пойдёт рынок и почему",\n'
        '  "roles": [\n'
        '    {"id": "trend", "vote": "BUY" | "SELL" | "WAIT", "confidence": 0, "reason": "до 12 слов на русском"}\n'
        "  ]\n"
        "}"
    )

    response_schema = genai_types.Schema(
        type=genai_types.Type.OBJECT,
        properties={
            "final_signal": genai_types.Type.STRING,
            "confidence": genai_types.Type.INTEGER,
            "summary": genai_types.Type.STRING,
            "roles": genai_types.Type.ARRAY,
        },
        required=["final_signal", "confidence", "summary"],
    )

    try:
        resp = gemini_client.models.generate_content(
            model=GEMINI_MODEL,
            contents=user_prompt,
            config=genai_types.GenerateContentConfig(
                system_instruction=system_prompt,
                response_mime_type="application/json",
                response_schema=response_schema,
                temperature=0.2,
            ),
        )
        data = _extract_json(resp.text or "{}")

        final_signal = _norm_signal(data.get("final_signal"), "WAIT")
        conf = _clamp_conf(data.get("confidence"), 0)
        summary = str(data.get("summary", "")).strip() or f"По {len(history_candles)} свечам 1m вероятнее сценарий {final_signal}."

        raw_roles = data.get("roles") if isinstance(data.get("roles"), list) else []
        by_id = {
            str(item.get("id", "")).strip(): item
            for item in raw_roles
            if isinstance(item, dict)
        }

        votes = []
        for spec in ROLE_SPECS:
            item = by_id.get(spec["id"], {})
            v = _norm_signal(item.get("vote"), final_signal)
            votes.append({
                "id": spec["id"],
                "name": f"{spec['name']} [Gemini]",
                "provider": "gemini",
                "vote": v,
                "confidence": _clamp_conf(item.get("confidence"), conf),
                "reason": str(item.get("reason", "")).strip() or summary,
            })

        arbiter = {
            "final_signal": final_signal,
            "confidence": conf,
            "summary": f"[Gemini · {GEMINI_MODEL}] {summary}",
        }
        return votes, arbiter

    except Exception as exc:
        err_text = f"Сбой Gemini ({GEMINI_MODEL}): {exc}"
        return _wait_votes(err_text), {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": err_text,
        }


try:
    init_db()
except Exception:
    pass


@app.errorhandler(Exception)
def handle_any_exception(exc):
    return jsonify({
        "error": str(exc),
        "type": type(exc).__name__,
    }), 500


@app.get("/")
def index():
    return send_from_directory(".", "index.html")


@app.get("/api/token-status")
def api_token_status():
    pair = request.args.get("pair", "EUR/USD")
    status_data = fetch_candles_with_status(pair, force_fresh=False)
    return jsonify({
        "pair": pair,
        "token_status": status_data["token_status"],
        "status_message": status_data["status_message"],
        "alert": status_data["alert"],
        "stale": status_data["stale"],
        "source": status_data["source"],
    })


@app.get("/api/candles")
def api_candles():
    pair = request.args.get("pair", "EUR/USD")
    status_data = fetch_candles_with_status(pair, force_fresh=False)
    if not status_data["ok"] and not status_data["candles"]:
        return jsonify({
            "error": status_data["alert"],
            "token_status": status_data["token_status"],
            "status_message": status_data["status_message"],
            "alert": status_data["alert"],
        }), 503

    candles = status_data["candles"]
    return jsonify({
        "pair": pair,
        "timeframe": FIXED_TIMEFRAME,
        "source": status_data["source"],
        "count": len(candles),
        "candles": candles,
        "token_status": status_data["token_status"],
        "status_message": status_data["status_message"],
        "alert": status_data["alert"],
        "stale": status_data["stale"],
    })


@app.post("/api/analyze")
def api_analyze():
    data = request.get_json(silent=True) or {}
    pair = str(data.get("pair", "EUR/USD"))
    mode = str(data.get("mode", "live"))
    incoming_candles = data.get("candles")

    status_data = fetch_candles_with_status(pair, force_fresh=False)

    if isinstance(incoming_candles, list) and len(incoming_candles) >= CANDLES_LIMIT:
        candles = incoming_candles[-CANDLES_LIMIT:]
        source = str(data.get("source", status_data["source"]))
    else:
        candles = status_data["candles"]
        source = status_data["source"]

    history_candles = candles[-CANDLES_LIMIT:] if candles else []

    # Если свежих свечей нет и токен отвалился, не тратим лишний вызов Gemini на пустых/битых данных
    if not status_data["ok"] and len(history_candles) < CANDLES_LIMIT:
        reason = status_data["alert"] or "Токен отключён или недействителен."
        arbiter = {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": reason,
        }
        return jsonify({
            "signal_id": None,
            "pair": pair,
            "timeframe": FIXED_TIMEFRAME,
            "source": source,
            "token_status": status_data["token_status"],
            "status_message": status_data["status_message"],
            "alert": status_data["alert"],
            "stale": True,
            "projection": {"enabled": False, "steps_ahead": 3, "paths": 0},
            "arbiter": arbiter,
            "votes": _wait_votes(reason),
            "history": get_recent_signals(limit=30),
        })

    projection = project_forward_1m(history_candles, steps_ahead=3, paths=300)
    recent_history = get_recent_signals(limit=30)
    votes, arbiter = analyze_with_gemini_1m(
        pair, FIXED_TIMEFRAME, source, history_candles, recent_history, projection
    )

    if status_data["stale"]:
        arbiter["summary"] = f"[ВНИМАНИЕ: токен отключён, данные кэша] {arbiter['summary']}"

    entry_price = float(history_candles[-1]["close"]) if history_candles else None
    signal_id = save_signal(pair, FIXED_TIMEFRAME, mode, arbiter, entry_price)

    return jsonify({
        "signal_id": signal_id,
        "pair": pair,
        "timeframe": FIXED_TIMEFRAME,
        "source": source,
        "token_status": status_data["token_status"],
        "status_message": status_data["status_message"],
        "alert": status_data["alert"],
        "stale": status_data["stale"],
        "projection": projection,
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
