import os
import json
import time
import sqlite3
import asyncio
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
CANDLES_LIMIT = 200

# =====================================================================
# КУДА ВСТАВЛЯТЬ КЛЮЧ GEMINI И ТОКЕН PO_SSID:
# 1) GEMINI_API_KEY — вставь ключ из Google AI Studio в кавычки (или в Env на Render)
# 2) PO_SSID — вставь токен сессии Pocket Option в кавычки (или в Env на Render)
# =====================================================================
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "AQ.Ab8RN6LwgtkxA-NnWHFSyiX3sRzoNEQ9i2IreSPABG0GPySRig").strip()
PO_SSID = os.environ.get("PO_SSID", "42["auth",{"token":"fDw_93vfWZ","balance":50000,"isFastHistory":true}]").strip()
GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash").strip()

PLACEHOLDERS = {"", "ВСТАВИТЬ_GEMINI_КЛЮЧ", "ВСТАВИТЬ_PO_SSID_КЛЮЧ"}


def _clean_secret(value: str) -> str:
    v = (value or "").strip()
    return "" if v in PLACEHOLDERS else v


_clean_gemini_key = _clean_secret(GEMINI_API_KEY)
_clean_po_ssid = _clean_secret(PO_SSID)

gemini_client = genai.Client(api_key=_clean_gemini_key) if (genai and _clean_gemini_key) else None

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
    clean = (pair or "EUR/USD").strip()
    is_otc = clean.upper().endswith("OTC")
    base = clean.replace("OTC", "").replace("otc", "").replace("/", "").strip()
    return f"{base}_otc" if is_otc else base


def fallback_candles(pair: str, count: int = CANDLES_LIMIT) -> list[dict]:
    seed_str = f"{pair}:{FIXED_TIMEFRAME}:{int(time.time() // 60)}"
    h = 2166136261
    for ch in seed_str:
        h = ((h ^ ord(ch)) * 16777619) & 0xFFFFFFFF

    def rnd():
        nonlocal h
        h = (h * 1664525 + 1013904223) & 0xFFFFFFFF
        return h / 4294967296

    price = 1.1000 if "USD" in pair.upper() else 100.0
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


async def fetch_po_candles_async(pair: str, count: int = CANDLES_LIMIT) -> tuple[list[dict], str]:
    if not _clean_po_ssid or PocketOptionAsync is None:
        return fallback_candles(pair, count), "DEMO_FALLBACK (нет PO_SSID)"

    asset = normalize_po_asset(pair)
    try:
        api = PocketOptionAsync(_clean_po_ssid)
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
    return asyncio.run(fetch_po_candles_async(pair, CANDLES_LIMIT))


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


def _clamp_conf(val, default: int = 50) -> int:
    try:
        num = int(float(val))
    except Exception:
        num = default
    return max(0, min(100, num))


def _norm_signal(val, default: str = "WAIT") -> str:
    s = str(val or default).strip().upper()
    return s if s in ("BUY", "SELL", "WAIT") else default


def _wait_fallback_votes(reason: str) -> list[dict]:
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


def analyze_with_gemini_1m(pair: str, timeframe: str, source: str, candles: list[dict], recent_history: list[dict]) -> tuple[list[dict], dict]:
    history_200 = candles[-CANDLES_LIMIT:] if candles else []

    if gemini_client is None or genai_types is None:
        msg = "Не задан GEMINI_API_KEY или не установлен пакет google-genai."
        return _wait_fallback_votes(msg), {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": f"[Gemini] {msg}",
        }

    if len(history_200) < 20:
        msg = "Недостаточно свечей 1m для анализа."
        return _wait_fallback_votes(msg), {
            "final_signal": "WAIT",
            "confidence": 0,
            "summary": f"[Gemini] {msg}",
        }

    system_prompt = (
        "Ты — единый аналитический движок Gemini для оценки рынка по 1-минутным свечам (1m). "
        "Опирайся ТОЛЬКО на переданные свечи (open, high, low, close), источник данных и историю сделок. "
        "Запрещено выдумывать цены, уровни или факты, которых нет во входных данных. "
        "Внутри одного ответа ты сам выполняешь все 10 ролей: "
        "1) Тренд по 200 свечам 1m, 2) Свечной анализ, 3) Уровни поддержки/сопротивления, "
        "4) Импульс, 5) Волатильность и шум, 6) Специфика OTC/пары и шпили, 7) Точка входа на текущей 1m-свече, "
        "8) Сверка с прошлыми сделками WIN/LOSS, 9) Риск-контроль (WAIT при высоком шуме/флэте), 10) Контр-сценарий/ловушка толпы. "
        "После оценки всех 10 ролей выдай ОДИН итоговый ответ, куда с большей вероятностью пойдёт рынок: "
        "BUY (вероятнее рост), SELL (вероятнее падение) или WAIT (лучше пропустить вход). "
        "Отвечай строго валидным JSON без лишнего текста."
    )

    user_prompt = (
        f"Пара: {pair}\n"
        f"Таймфрейм: {timeframe} (строго 1-минутные свечи)\n"
        f"Источник свечей: {source}\n"
        f"Количество свечей в выборке: {len(history_200)} (целевой лимит {CANDLES_LIMIT} свечей по 1m)\n"
        f"Последняя свеча 1m: {json.dumps(history_200[-1], ensure_ascii=False)}\n"
        f"История свечей 1m (от старых к новым): {json.dumps(history_200, ensure_ascii=False)}\n"
        f"Прошлые сделки из памяти: {json.dumps(recent_history[-12:], ensure_ascii=False)}\n\n"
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
        conf = _clamp_conf(data.get("confidence"), 50)
        summary = str(data.get("summary", "")).strip() or f"По {len(history_200)} свечам 1m вероятнее сценарий {final_signal}."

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
        return _wait_fallback_votes(err_text), {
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


@app.get("/api/candles")
def api_candles():
    pair = request.args.get("pair", "EUR/USD")
    candles, source = get_candles_200_1m(pair)
    return jsonify({
        "pair": pair,
        "timeframe": FIXED_TIMEFRAME,
        "source": source,
        "count": len(candles),
        "candles": candles,
    })


@app.post("/api/analyze")
def api_analyze():
    data = request.get_json(silent=True) or {}
    pair = str(data.get("pair", "EUR/USD"))
    mode = str(data.get("mode", "live"))
    candles = data.get("candles")
    source = str(data.get("source", "CLIENT"))

    if not isinstance(candles, list) or not candles:
        candles, source = get_candles_200_1m(pair)

    history_200 = candles[-CANDLES_LIMIT:] if candles else []
    recent_history = get_recent_signals(limit=30)
    votes, arbiter = analyze_with_gemini_1m(pair, FIXED_TIMEFRAME, source, history_200, recent_history)
    entry_price = history_200[-1]["close"] if history_200 else None
    signal_id = save_signal(pair, FIXED_TIMEFRAME, mode, arbiter, entry_price)

    return jsonify({
        "signal_id": signal_id,
        "pair": pair,
        "timeframe": FIXED_TIMEFRAME,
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
