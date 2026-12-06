import asyncio
import hashlib
import hmac
import inspect
import json
import logging
import math
import os
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import parse_qsl

import uvicorn
import websockets
from starlette.applications import Starlette
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update, WebAppInfo
from telegram.error import Conflict
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("telegram.ext._updater").setLevel(logging.CRITICAL)

TOKEN = os.getenv("BOT_TOKEN", "").strip()
PO_DEMO_TOKEN = os.getenv("PO_DEMO_TOKEN", "").strip()
PO_UID = os.getenv("PO_UID", "").strip()
PO_COOKIE = os.getenv("PO_COOKIE", "").strip()
PO_WS_URL = os.getenv(
    "PO_WS_URL",
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
).strip()
API_SECRET_KEY = os.getenv("API_SECRET_KEY", "").strip()

DEFAULT_ALL_58_SYMBOLS = [
    "EURUSD_otc", "AUDCAD_otc", "AUDCHF_otc", "AUDJPY_otc", "AUDUSD_otc",
    "BHDCNY_otc", "CADCHF_otc", "CADJPY_otc", "CHFJPY_otc", "CHFNOK_otc",
    "EURCHF_otc", "EURHUF_otc", "EURJPY_otc", "EURTRY_otc", "KESUSD_otc",
    "LBPUSD_otc", "MADUSD_otc", "NGNUSD_otc", "OMRCNY_otc", "QARCNY_otc",
    "SARCNY_otc", "TNDUSD_otc", "UAHUSD_otc", "USDARS_otc", "USDBDT_otc",
    "USDBRL_otc", "USDCAD_otc", "USDCHF_otc", "USDCNH_otc", "USDCOP_otc",
    "USDDZD_otc", "USDEGP_otc", "USDIDR_otc", "USDINR_otc", "USDJPY_otc",
    "USDMXN_otc", "USDMYR_otc", "USDPKR_otc", "USDSGD_otc", "USDTHB_otc",
    "USDVND_otc", "YERUSD_otc", "ZARUSD_otc",
    "EURUSD", "AUDCAD", "AUDCHF", "AUDJPY", "AUDUSD",
    "CADCHF", "CADJPY", "CHFJPY", "EURAUD", "EURCAD",
    "EURCHF", "EURJPY", "USDCAD", "USDCHF", "USDJPY",
]

PO_SUBSCRIBE_SYMBOLS = [
    s.strip()
    for s in os.getenv("PO_SUBSCRIBE_SYMBOLS", ",".join(DEFAULT_ALL_58_SYMBOLS)).split(",")
    if s.strip()
]

WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/",
).strip()
PORT = int(os.getenv("PORT", "10000"))

REQUIRED_CLOSED_CANDLES = 20
STALE_QUOTE_SECONDS = 30.0
HORIZON_SECONDS = 300.0
HORIZON_TOLERANCE_SECONDS = 15.0

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("DATA_DIR", str(BASE_DIR))).resolve()
DATA_DIR.mkdir(parents=True, exist_ok=True)
BANNER = BASE_DIR / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"
EXPERIMENTS_FILE = Path(os.getenv("EXPERIMENTS_FILE", str(DATA_DIR / "experiments_store.json"))).resolve()


def _to_float(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except (ValueError, TypeError):
        return None


def _normalize_ts(ts_val: float | None) -> float | None:
    if ts_val is None:
        return None
    if ts_val > 1e12:
        ts_val /= 1000.0
    if ts_val <= 0 or abs(ts_val - time.time()) > 86400 * 7:
        return None
    return ts_val


def _normalize_symbol(raw_symbol) -> str:
    s = str(raw_symbol or "").strip()
    if not s:
        return ""
    if s.endswith("_otc") or s.endswith("_OTC"):
        base = s[:-4].replace("/", "").replace("_", "").replace("-", "").upper()
        return f"{base}_otc"
    return s.replace("/", "").replace("_", "").replace("-", "").upper()


KNOWN_SYMBOLS_SET = {_normalize_symbol(s) for s in PO_SUBSCRIBE_SYMBOLS}


def _verify_telegram_init_data(init_data: str, bot_token: str) -> dict | None:
    if not init_data or not bot_token:
        return None
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
    except Exception:
        return None
    received_hash = pairs.pop("hash", "").strip()
    if not received_hash:
        return None

    auth_date_raw = pairs.get("auth_date", "")
    try:
        auth_date = int(auth_date_raw)
    except (ValueError, TypeError):
        return None
    if abs(time.time() - auth_date) > 86400:
        return None

    data_check_string = "\n".join(f"{k}={v}" for k, v in sorted(pairs.items()))
    secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
    computed_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
    if not hmac.compare_digest(computed_hash, received_hash):
        return None

    user_raw = pairs.get("user", "")
    try:
        user_obj = json.loads(user_raw) if user_raw else {}
    except Exception:
        user_obj = {}
    uid = str(user_obj.get("id") or "").strip()
    if not uid:
        return None
    return {"user_id": f"tg:{uid}"}


def _resolve_auth(request: Request) -> tuple[bool, str | None]:
    init_data = request.headers.get("X-Telegram-Init-Data", "").strip()
    if init_data and TOKEN:
        tg_ctx = _verify_telegram_init_data(init_data, TOKEN)
        if tg_ctx:
            return True, tg_ctx["user_id"]
        return False, None

    if API_SECRET_KEY:
        header_key = request.headers.get("X-DealBot-Key", "").strip()
        ts_header = request.headers.get("X-DealBot-Ts", "").strip()
        sig_header = request.headers.get("X-DealBot-Sig", "").strip()

        if not hmac.compare_digest(header_key, API_SECRET_KEY):
            return False, None

        if ts_header or sig_header:
            try:
                req_ts = float(ts_header)
            except (ValueError, TypeError):
                return False, None
            if abs(time.time() - req_ts) > 120:
                return False, None
            expected_sig = hmac.new(
                API_SECRET_KEY.encode("utf-8"),
                f"{ts_header}:{request.method}:{request.url.path}".encode("utf-8"),
                hashlib.sha256,
            ).hexdigest()
            if not hmac.compare_digest(sig_header, expected_sig):
                return False, None

    client_key = request.headers.get("X-Client-Id", "").strip()
    safe_client = "".join(ch for ch in client_key if ch.isalnum() or ch in ("-", "_"))[:48]
    return True, f"anon:{safe_client or 'default'}"


class RealCandles1mStore:
    def __init__(self):
        self.closed_candles: dict[str, deque[dict]] = defaultdict(
            lambda: deque(maxlen=REQUIRED_CLOSED_CANDLES)
        )
        self.active_candle: dict[str, dict] = {}
        self.last_quote: dict[str, dict] = {}
        self.quote_history: dict[str, deque[tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=3600)
        )
        self.minute_gap_events: dict[str, deque[tuple[int, int]]] = defaultdict(
            lambda: deque(maxlen=60)
        )
        self.candles_received: int = 0
        self.quotes_received: int = 0
        self.reconnect_count: int = 0
        self.connected: bool = False
        self.authenticated: bool = False
        self.last_error: str | None = None

    def reset_stream_state(self, error_msg: str | None = None):
        self.connected = False
        self.authenticated = False
        if error_msg is not None:
            self.last_error = error_msg

    def is_stream_ready(self, symbol: str, now_ts: float | None = None) -> bool:
        if not (self.connected and self.authenticated):
            return False
        norm = _normalize_symbol(symbol)
        quote = self.last_quote.get(norm)
        if not quote:
            return False
        ref_now = now_ts if now_ts is not None else time.time()
        return (ref_now - float(quote.get("ts", 0.0))) <= STALE_QUOTE_SECONDS

    def record_real_quote(self, symbol: str, price: float, ts: float | None):
        if not self.authenticated:
            return
        norm = _normalize_symbol(symbol)
        if not norm or norm not in KNOWN_SYMBOLS_SET or price <= 0:
            return
        norm_ts = _normalize_ts(ts)
        if norm_ts is None:
            return

        self.quotes_received += 1
        self.last_quote[norm] = {
            "symbol": norm,
            "price": price,
            "ts": norm_ts,
        }
        self.quote_history[norm].append((norm_ts, price))

    def record_real_candle_1m(
        self,
        symbol: str,
        open_p: float,
        high_p: float,
        low_p: float,
        close_p: float,
        ts: float,
        is_closed: bool = True,
    ):
        if not self.authenticated:
            return
        norm = _normalize_symbol(symbol)
        if not norm or norm not in KNOWN_SYMBOLS_SET:
            return
        if min(open_p, high_p, low_p, close_p) <= 0:
            return
        if high_p < max(open_p, close_p) or low_p > min(open_p, close_p):
            return

        norm_ts = _normalize_ts(ts)
        if norm_ts is None:
            return

        minute_ts = int(norm_ts // 60) * 60
        self.candles_received += 1
        self.last_quote[norm] = {
            "symbol": norm,
            "price": close_p,
            "ts": norm_ts,
        }
        self.quote_history[norm].append((norm_ts, close_p))

        candle_obj = {
            "open": round(open_p, 6),
            "high": round(high_p, 6),
            "low": round(low_p, 6),
            "close": round(close_p, 6),
            "time": minute_ts,
        }

        if not is_closed:
            self.active_candle[norm] = candle_obj
            return

        prev_closed = self.closed_candles[norm][-1] if self.closed_candles[norm] else None
        if prev_closed is not None:
            if minute_ts <= prev_closed["time"]:
                return
            gap_min = max(0, int((minute_ts - prev_closed["time"]) // 60) - 1)
            if gap_min > 0:
                self.minute_gap_events[norm].append((minute_ts, gap_min))

        self.closed_candles[norm].append(candle_obj)

    def get_closed_candles20(self, symbol: str) -> list[dict]:
        norm = _normalize_symbol(symbol)
        return list(self.closed_candles[norm])[-REQUIRED_CLOSED_CANDLES:]

    def missing_minutes_in_window(self, symbol: str, candles20: list[dict]) -> int:
        norm = _normalize_symbol(symbol)
        if len(candles20) < 2:
            return 0
        start_min = int(candles20[0]["time"])
        end_min = int(candles20[-1]["time"])
        expected_steps = (end_min - start_min) // 60
        actual_steps = len(candles20) - 1
        candle_gaps = max(0, expected_steps - actual_steps)

        logged_gaps = sum(
            gap for ev_min, gap in self.minute_gap_events[norm] if start_min <= ev_min <= end_min
        )
        return max(candle_gaps, logged_gaps)

    def find_quote_near_ts(
        self,
        symbol: str,
        target_ts: float,
        max_diff_sec: float = HORIZON_TOLERANCE_SECONDS,
    ) -> tuple[float, float] | None:
        norm = _normalize_symbol(symbol)
        hist = self.quote_history.get(norm)
        if not hist:
            return None

        best_ts = None
        best_price = None
        best_diff = float("inf")

        for q_ts, q_price in hist:
            diff = abs(q_ts - target_ts)
            if diff <= max_diff_sec and diff < best_diff:
                best_diff = diff
                best_ts = q_ts
                best_price = q_price

        if best_ts is None or best_price is None:
            return None
        return best_ts, best_price


class ExperimentsStore:
    def __init__(self, path: Path, max_per_user: int = 200):
        self.path = path
        self.max_per_user = max_per_user
        self.by_user: dict[str, list[dict]] = defaultdict(list)
        self._load()

    def _load(self):
        if not self.path.is_file():
            return
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
            if isinstance(raw, dict):
                for uid, items in raw.items():
                    if isinstance(items, list):
                        self.by_user[str(uid)] = items[: self.max_per_user]
        except Exception:
            self.by_user = defaultdict(list)

    def _save(self):
        tmp_path = self.path.with_suffix(".tmp")
        try:
            serializable = {uid: items[: self.max_per_user] for uid, items in self.by_user.items()}
            tmp_path.write_text(
                json.dumps(serializable, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            os.replace(tmp_path, self.path)
        except Exception as exc:
            logging.warning("Не удалось сохранить историю экспериментов: %s", exc)
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except Exception:
                pass

    def list_items(self, owner_id: str) -> list[dict]:
        return list(self.by_user.get(owner_id, []))

    def create_from_live_quote(
        self,
        owner_id: str,
        payload: dict,
        store: RealCandles1mStore,
    ) -> tuple[bool, str, list[dict]]:
        if not isinstance(payload, dict):
            return False, "Invalid JSON payload", self.list_items(owner_id)

        exp_id = str(payload.get("id") or "").strip()
        if not exp_id or len(exp_id) > 80 or not all(ch.isalnum() or ch in ("-", "_") for ch in exp_id):
            return False, "Invalid experiment id", self.list_items(owner_id)

        symbol = _normalize_symbol(payload.get("symbol"))
        if not symbol or symbol not in KNOWN_SYMBOLS_SET:
            return False, "Invalid symbol", self.list_items(owner_id)

        now_ts = time.time()
        if not store.is_stream_ready(symbol, now_ts):
            return False, "No authenticated live quote for symbol", self.list_items(owner_id)

        closed20 = store.get_closed_candles20(symbol)
        missing_min = store.missing_minutes_in_window(symbol, closed20)
        if len(closed20) < REQUIRED_CLOSED_CANDLES or missing_min > 0:
            return False, "Need 20 real closed 1m candles without gaps", self.list_items(owner_id)

        live_q = store.last_quote.get(symbol)
        entry_price = _to_float(live_q.get("price")) if live_q else None
        if entry_price is None or entry_price <= 0:
            return False, "Invalid live entry price", self.list_items(owner_id)

        direction = str(payload.get("direction") or "").upper()
        if direction not in ("UP", "DOWN"):
            return False, "Invalid direction", self.list_items(owner_id)

        pair_name = str(payload.get("pairName") or symbol).strip()[:32]
        share_num = _to_float(payload.get("upShare14"))
        if share_num is None:
            share_num = _to_float(payload.get("prob"))
        if share_num is None or not (0.0 <= share_num <= 100.0):
            share_num = 0.0

        regime = str(payload.get("regime") or "")[:40]
        server_ts_ms = int(now_ts * 1000)

        items = list(self.by_user.get(owner_id, []))
        if any(x.get("id") == exp_id for x in items):
            return True, "Already exists", self.list_items(owner_id)

        record = {
            "id": exp_id,
            "ownerId": owner_id,
            "ts": server_ts_ms,
            "targetTs": int((now_ts + HORIZON_SECONDS) * 1000),
            "pairName": pair_name,
            "symbol": symbol,
            "direction": direction,
            "upShare14": int(round(share_num)),
            "mode": "LIVE",
            "entryPrice": round(entry_price, 6),
            "regime": regime,
            "outcome": "pending",
        }
        items.insert(0, record)
        self.by_user[owner_id] = items[: self.max_per_user]
        self._save()
        return True, "Created", self.list_items(owner_id)

    def auto_evaluate_exact_300s(self, owner_id: str, store: RealCandles1mStore) -> list[dict]:
        items = list(self.by_user.get(owner_id, []))
        now_ts = time.time()
        changed = False

        for item in items:
            if item.get("outcome") in ("win", "loss"):
                continue

            created_ts = float(item.get("ts", 0)) / 1000.0
            if created_ts <= 0:
                continue

            target_ts = created_ts + HORIZON_SECONDS
            if now_ts < (target_ts - HORIZON_TOLERANCE_SECONDS):
                continue

            norm = _normalize_symbol(item.get("symbol"))
            matched = store.find_quote_near_ts(
                norm,
                target_ts=target_ts,
                max_diff_sec=HORIZON_TOLERANCE_SECONDS,
            )
            if matched is None:
                continue

            exit_ts, exit_price = matched
            entry_price = _to_float(item.get("entryPrice"))
            if entry_price is not None and entry_price > 0 and exit_price != entry_price:
                went_up = exit_price > entry_price
                predicted_up = item.get("direction") == "UP"
                item["outcome"] = "win" if (went_up == predicted_up) else "loss"
                item["evaluatedAt"] = int(exit_ts * 1000)
                item["exitPrice"] = round(exit_price, 6)
                item["delta"] = round(exit_price - entry_price, 6)
                item["horizonErrorSec"] = round(exit_ts - target_ts, 2)
                changed = True

        if changed:
            self.by_user[owner_id] = items[: self.max_per_user]
            self._save()
        return self.list_items(owner_id)


market_store = RealCandles1mStore()
experiments_store = ExperimentsStore(EXPERIMENTS_FILE)


def _ingest_real_market_payload(payload, default_symbol: str | None = None):
    if isinstance(payload, list):
        if len(payload) >= 5 and isinstance(payload[0], str):
            sym = _normalize_symbol(payload[0])
            ts = _normalize_ts(_to_float(payload[1]))
            o_p = _to_float(payload[2])
            h_p = _to_float(payload[3])
            l_p = _to_float(payload[4])
            c_p = _to_float(payload[5]) if len(payload) >= 6 else None
            if sym and ts is not None and o_p is not None and h_p is not None and l_p is not None and c_p is not None:
                market_store.record_real_candle_1m(sym, o_p, h_p, l_p, c_p, ts, is_closed=True)
                return

        if len(payload) >= 5 and default_symbol:
            ts = _normalize_ts(_to_float(payload[0]))
            o_p = _to_float(payload[1])
            h_p = _to_float(payload[2])
            l_p = _to_float(payload[3])
            c_p = _to_float(payload[4])
            if ts is not None and o_p is not None and h_p is not None and l_p is not None and c_p is not None:
                market_store.record_real_candle_1m(default_symbol, o_p, h_p, l_p, c_p, ts, is_closed=True)
                return

        if len(payload) >= 3 and isinstance(payload[0], str):
            sym = _normalize_symbol(payload[0])
            ts = _normalize_ts(_to_float(payload[1]))
            price = _to_float(payload[2])
            if sym and ts is not None and price is not None and price > 0:
                market_store.record_real_quote(sym, price, ts)
                return

        for item in payload:
            _ingest_real_market_payload(item, default_symbol=default_symbol)
        return

    if not isinstance(payload, dict):
        return

    sym = _normalize_symbol(
        payload.get("symbol")
        or payload.get("asset")
        or payload.get("pair")
        or payload.get("ticker")
        or default_symbol
    )

    for key in ("candles", "candles1m", "history", "bars", "klines", "data", "ticks", "quotes"):
        if isinstance(payload.get(key), (list, dict)):
            _ingest_real_market_payload(payload[key], default_symbol=sym or default_symbol)

    o_p = _to_float(payload.get("open") if payload.get("open") is not None else payload.get("o"))
    h_p = _to_float(payload.get("high") if payload.get("high") is not None else payload.get("h"))
    l_p = _to_float(payload.get("low") if payload.get("low") is not None else payload.get("l"))
    c_p = _to_float(payload.get("close") if payload.get("close") is not None else payload.get("c"))
    ts = _normalize_ts(
        _to_float(
            payload.get("time")
            if payload.get("time") is not None
            else payload.get("ts")
            if payload.get("ts") is not None
            else payload.get("timestamp")
            if payload.get("timestamp") is not None
            else payload.get("t")
        )
    )

    if sym and ts is not None and o_p is not None and h_p is not None and l_p is not None and c_p is not None:
        is_closed = bool(payload.get("closed", payload.get("is_closed", payload.get("final", True))))
        market_store.record_real_candle_1m(sym, o_p, h_p, l_p, c_p, ts, is_closed=is_closed)
        return

    price = _to_float(
        payload.get("price")
        if payload.get("price") is not None
        else payload.get("rate")
        if payload.get("rate") is not None
        else payload.get("value")
        if payload.get("value") is not None
        else payload.get("ask")
        if payload.get("ask") is not None
        else payload.get("bid")
    )
    if sym and ts is not None and price is not None and price > 0:
        market_store.record_real_quote(sym, price, ts)


def _parse_ws_message(raw_msg):
    if isinstance(raw_msg, (bytes, bytearray)):
        text = bytes(raw_msg).decode("utf-8", errors="ignore").strip()
        if not text:
            return None
        try:
            return json.loads(text)
        except Exception:
            return None

    text = str(raw_msg).strip()
    if not text:
        return None

    idx = 0
    while idx < len(text) and text[idx].isdigit():
        idx += 1
    json_part = text[idx:] if idx > 0 else text

    if not json_part:
        return None

    try:
        return json.loads(json_part)
    except (json.JSONDecodeError, TypeError):
        return None


def _is_explicit_auth_confirmation(parsed_data) -> bool:
    if isinstance(parsed_data, dict):
        if parsed_data.get("authorized") is True or parsed_data.get("auth") is True:
            return True
        if str(parsed_data.get("event", "")).lower() in ("auth_ok", "authenticated", "session_ok", "authorized"):
            return True
    if isinstance(parsed_data, list) and len(parsed_data) >= 1:
        ev = str(parsed_data[0]).lower()
        if ev in ("auth_ok", "authenticated", "auth_success", "session_ok", "authorized"):
            return True
    return False


def _build_ws_connect_kwargs() -> dict:
    kwargs = {
        "ping_interval": None,
        "ping_timeout": 25,
        "close_timeout": 5,
    }
    headers = {
        "Origin": "https://pocketoption.com",
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
    }
    if PO_COOKIE:
        headers["Cookie"] = PO_COOKIE

    sig = inspect.signature(websockets.connect)
    if "additional_headers" in sig.parameters:
        kwargs["additional_headers"] = headers
    elif "extra_headers" in sig.parameters:
        kwargs["extra_headers"] = headers
    return kwargs


async def _send_auth_and_candle_subscriptions(ws, is_socketio: bool):
    session_payload = {
        "session": PO_DEMO_TOKEN,
        "token": PO_DEMO_TOKEN,
        "isDemo": 1,
    }
    if PO_UID:
        session_payload["uid"] = PO_UID

    if is_socketio:
        await ws.send("42" + json.dumps(["auth", session_payload]))
        await ws.send("42" + json.dumps(["session", session_payload]))
        if PO_SUBSCRIBE_SYMBOLS:
            await ws.send("42" + json.dumps(["subscribe", {"symbols": PO_SUBSCRIBE_SYMBOLS, "tf": 60}]))
            await ws.send("42" + json.dumps(["candles", {"symbols": PO_SUBSCRIBE_SYMBOLS, "tf": 60, "count": REQUIRED_CLOSED_CANDLES}]))
    else:
        await ws.send(json.dumps({"event": "auth", **session_payload}))
        if PO_SUBSCRIBE_SYMBOLS:
            await ws.send(json.dumps({"action": "subscribe", "symbols": PO_SUBSCRIBE_SYMBOLS, "tf": 60}))


async def candle_stream_worker(stop_event: asyncio.Event):
    if not PO_DEMO_TOKEN:
        market_store.reset_stream_state("Не задан PO_DEMO_TOKEN")
        logging.warning("PO_DEMO_TOKEN не задан — поток реальных свечей не запущен")
        return

    if not PO_WS_URL:
        market_store.reset_stream_state("Не задан PO_WS_URL")
        logging.warning("PO_WS_URL не задан — поток реальных свечей не запущен")
        return

    connect_kwargs = _build_ws_connect_kwargs()
    backoff_sec = 5.0

    while not stop_event.is_set():
        try:
            async with websockets.connect(PO_WS_URL, **connect_kwargs) as ws:
                is_socketio = "socket.io" in PO_WS_URL or "EIO=4" in PO_WS_URL
                market_store.connected = True
                market_store.authenticated = False
                market_store.last_error = None
                backoff_sec = 5.0
                logged_frames = 0
                logging.info("WS подключён к %s, отправка авторизации...", PO_WS_URL)

                if not is_socketio:
                    await _send_auth_and_candle_subscriptions(ws, is_socketio=False)

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break

                    if isinstance(raw_msg, (bytes, bytearray)):
                        if logged_frames < 8:
                            logged_frames += 1
                            preview = bytes(raw_msg)[:200].decode("utf-8", errors="replace")
                            logging.info("WS бинарный фрейм (%d байт): %s", len(raw_msg), preview)
                        data = _parse_ws_message(raw_msg)
                        if data is not None:
                            if not market_store.authenticated and _is_explicit_auth_confirmation(data):
                                market_store.authenticated = True
                                logging.info("WS авторизация подтверждена в бинарном фрейме")
                            if market_store.authenticated:
                                _ingest_real_market_payload(data)
                        continue

                    msg_str = str(raw_msg)
                    stripped = msg_str.strip()

                    if stripped == "2":
                        await ws.send("3")
                        continue

                    if stripped == "41":
                        logging.warning("WS получил Socket.IO disconnect (41), повторный вход в пространство...")
                        market_store.authenticated = False
                        if is_socketio:
                            await ws.send("40")
                        continue

                    if stripped.startswith("0{"):
                        if is_socketio:
                            await ws.send("40")
                        continue

                    if stripped.startswith("40"):
                        if is_socketio:
                            await _send_auth_and_candle_subscriptions(ws, is_socketio=True)
                        continue

                    if not market_store.authenticated and logged_frames < 8:
                        logged_frames += 1
                        logging.info("WS входящее: %s", stripped[:240])

                    data = _parse_ws_message(stripped)
                    if _is_explicit_auth_confirmation(data):
                        if not market_store.authenticated:
                            logging.info("WS авторизация подтверждена сервером")
                        market_store.authenticated = True

                    if market_store.authenticated and data is not None:
                        _ingest_real_market_payload(data)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            market_store.reconnect_count += 1
            market_store.reset_stream_state(str(exc))
            logging.warning("Поток реальных свечей отключился (%s), повтор через %.0f сек...", exc, backoff_sec)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=backoff_sec)
            except asyncio.TimeoutError:
                backoff_sec = min(30.0, backoff_sec * 1.3)

    market_store.reset_stream_state()


def compute_true_range_series(candles: list[dict]) -> list[float]:
    if len(candles) < 2:
        return []
    tr_values: list[float] = []
    for i in range(1, len(candles)):
        cur = candles[i]
        prev_close = float(candles[i - 1]["close"])
        high = float(cur["high"])
        low = float(cur["low"])
        tr = max(
            high - low,
            abs(high - prev_close),
            abs(low - prev_close),
        )
        tr_values.append(tr)
    return tr_values


def compute_exact_metrics_from_closed_20(candles20: list[dict], quote: dict, missing_minutes: int = 0):
    closes = [float(c["close"]) for c in candles20]
    diffs = [closes[i] - closes[i - 1] for i in range(1, len(closes))]

    up_candles = sum(1 for c in candles20 if float(c["close"]) > float(c["open"]))
    down_candles = sum(1 for c in candles20 if float(c["close"]) < float(c["open"]))

    mean_step = sum(diffs) / max(len(diffs), 1)
    std_step = math.sqrt(sum((d - mean_step) ** 2 for d in diffs) / max(len(diffs), 1))

    recent14 = diffs[-14:]
    gains = sum(max(d, 0.0) for d in recent14)
    losses = sum(max(-d, 0.0) for d in recent14)
    if gains + losses == 0:
        rsi14 = 50.0
    else:
        rs = gains / max(losses, 1e-12)
        rsi14 = round(100.0 - (100.0 / (1.0 + rs)), 1)

    tr_series = compute_true_range_series(candles20)
    tr_window = tr_series[-14:] if len(tr_series) >= 14 else tr_series
    atr_tr = sum(tr_window) / max(len(tr_window), 1)
    last_close = closes[-1]
    rel_vol_pct = round((atr_tr / max(last_close, 1e-12)) * 100.0, 4)

    net_move = round(closes[-1] - closes[0], 6)
    net_move_pct = round(((closes[-1] - closes[0]) / max(closes[0], 1e-12)) * 100.0, 4)

    pos_steps_14 = sum(1 for d in recent14 if d > 0)
    up_share_14 = round((pos_steps_14 / max(len(recent14), 1)) * 100.0)
    down_share_14 = 100 - up_share_14
    direction = "UP" if net_move > 0 else ("DOWN" if net_move < 0 else ("UP" if pos_steps_14 >= 7 else "DOWN"))

    quote_age_sec = round(max(0.0, time.time() - float(quote["ts"])), 1)
    metrics = {
        "closedCandlesCount": len(candles20),
        "upCandles20": up_candles,
        "downCandles20": down_candles,
        "posSteps14": pos_steps_14,
        "upShare14": up_share_14,
        "downShare14": down_share_14,
        "netMove": net_move,
        "netMovePct": net_move_pct,
        "meanStep": round(mean_step, 6),
        "stepStd": round(std_step, 6),
        "atrTrueRange": round(atr_tr, 6),
        "relVolPct": rel_vol_pct,
        "rsi14": rsi14,
        "quoteAgeSec": quote_age_sec,
        "missingMinutes": missing_minutes,
    }
    return direction, up_share_14, down_share_14, metrics


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    message = update.effective_message
    if message is None:
        return

    if update.effective_chat and update.effective_chat.type != "private":
        await message.reply_text("Открой личный чат с ботом.")
        return

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                text="🚀 Открыть DealBot",
                web_app=WebAppInfo(url=WEBAPP_URL),
            )
        ]
    ])

    text = (
        "🤖 <b>Добро пожаловать в DealBot!</b>\n\n"
        "📈 Только реальные закрытые свечи 1m и True Range.\n"
        "⏱ Фиксация исхода на горизонте 300с.\n\n"
        "Нажми кнопку ниже, чтобы открыть приложение."
    )

    if BANNER.is_file():
        with BANNER.open("rb") as photo:
            await message.reply_photo(
                photo=photo,
                caption=text,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
    else:
        await message.reply_text(
            text=text,
            parse_mode="HTML",
            reply_markup=keyboard,
        )


async def _tg_error_handler(update: object, context: ContextTypes.DEFAULT_TYPE):
    if isinstance(context.error, Conflict):
        logging.warning("Telegram getUpdates Conflict: используется другой активный экземпляр бота")
        return
    logging.warning("Ошибка Telegram бота: %s", context.error)


async def root_endpoint(request: Request):
    return JSONResponse({
        "ok": True,
        "service": "DealBot",
        "webapp_url": WEBAPP_URL,
        "health": "/health",
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
        "candles_received": market_store.candles_received,
    })


async def health_endpoint(request: Request):
    return JSONResponse({
        "ok": True,
        "has_demo_token": bool(PO_DEMO_TOKEN),
        "has_ws_url": bool(PO_WS_URL),
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
        "candles_received": market_store.candles_received,
        "quotes_received": market_store.quotes_received,
        "reconnect_count": market_store.reconnect_count,
        "last_error": market_store.last_error,
        "subscribed_count": len(PO_SUBSCRIBE_SYMBOLS),
        "tracked_count": len(market_store.closed_candles),
        "timeframe": "1m",
        "required_closed_candles": REQUIRED_CLOSED_CANDLES,
    })


async def debug_status_endpoint(request: Request):
    ok, _ = _resolve_auth(request)
    if not ok:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    symbol = request.query_params.get("symbol", "EURUSD_otc").strip()
    norm = _normalize_symbol(symbol)
    closed = market_store.get_closed_candles20(norm)
    return JSONResponse({
        "symbol": norm,
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
        "candles_received": market_store.candles_received,
        "quotes_received": market_store.quotes_received,
        "reconnect_count": market_store.reconnect_count,
        "last_error": market_store.last_error,
        "last_quote": market_store.last_quote.get(norm),
        "active_candle": market_store.active_candle.get(norm),
        "closed_candles_count": len(closed),
        "missing_minutes": market_store.missing_minutes_in_window(norm, closed),
    })


async def quote_endpoint(request: Request):
    ok, _ = _resolve_auth(request)
    if not ok:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    symbol = request.query_params.get("symbol", "EURUSD_otc").strip()
    norm = _normalize_symbol(symbol)
    now_ts = time.time()
    quote = market_store.last_quote.get(norm)
    closed_candles = market_store.get_closed_candles20(norm)
    is_ready = market_store.is_stream_ready(norm, now_ts)
    missing_min = market_store.missing_minutes_in_window(norm, closed_candles)

    if not is_ready or quote is None:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "quote": None,
                "candles1m": closed_candles,
                "closed_candles_count": len(closed_candles),
                "required_closed_candles": REQUIRED_CLOSED_CANDLES,
                "missingMinutes": missing_min,
                "ws_connected": market_store.connected,
                "ws_authenticated": market_store.authenticated,
                "last_error": market_store.last_error,
                "error": "Нет подтверждённого потока реальных свечей 1m по паре.",
            },
            status_code=503,
        )

    return JSONResponse({
        "live": True,
        "symbol": symbol,
        "tf": "1m",
        "quote": quote,
        "candles1m": closed_candles,
        "closed_candles_count": len(closed_candles),
        "required_closed_candles": REQUIRED_CLOSED_CANDLES,
        "missingMinutes": missing_min,
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
    })


async def predict_endpoint(request: Request):
    ok, _ = _resolve_auth(request)
    if not ok:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    symbol = request.query_params.get("symbol", "EURUSD_otc").strip()
    norm = _normalize_symbol(symbol)
    now_ts = time.time()
    quote = market_store.last_quote.get(norm)
    closed_candles = market_store.get_closed_candles20(norm)
    missing_min = market_store.missing_minutes_in_window(norm, closed_candles)

    if not market_store.is_stream_ready(norm, now_ts) or quote is None:
        return JSONResponse({"error": "Нет подтверждённого потока реальных данных"}, status_code=503)

    if len(closed_candles) < REQUIRED_CLOSED_CANDLES or missing_min > 0:
        return JSONResponse(
            {
                "error": f"Нужно {REQUIRED_CLOSED_CANDLES} реальных закрытых 1m свечей без пропусков (сейчас {len(closed_candles)}, пропусков {missing_min})",
                "closed_candles_count": len(closed_candles),
                "missingMinutes": missing_min,
            },
            status_code=409,
        )

    direction, up_share_14, down_share_14, metrics = compute_exact_metrics_from_closed_20(
        closed_candles, quote, missing_minutes=missing_min
    )
    return JSONResponse({
        "ok": True,
        "symbol": norm,
        "tf": "1m",
        "direction": direction,
        "upShare14": up_share_14,
        "downShare14": down_share_14,
        "regime": f"ATR_{metrics['relVolPct']}_RSI_{metrics['rsi14']}",
        "metrics": metrics,
    })


async def experiments_endpoint(request: Request):
    ok, owner_id = _resolve_auth(request)
    if not ok or not owner_id:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    if request.method == "POST":
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)

        created, msg, items = experiments_store.create_from_live_quote(owner_id, payload, market_store)
        items = experiments_store.auto_evaluate_exact_300s(owner_id, market_store)
        if not created:
            return JSONResponse({"ok": False, "error": msg, "items": items}, status_code=400)
        return JSONResponse({"ok": True, "message": msg, "items": items})

    items = experiments_store.auto_evaluate_exact_300s(owner_id, market_store)
    return JSONResponse({"ok": True, "items": items})


@asynccontextmanager
async def app_lifespan(app: Starlette):
    stop_event = asyncio.Event()
    ws_task = asyncio.create_task(candle_stream_worker(stop_event))
    tg_app = None
    if TOKEN:
        tg_app = Application.builder().token(TOKEN).build()
        tg_app.add_handler(CommandHandler("start", start))
        tg_app.add_error_handler(_tg_error_handler)
        await tg_app.initialize()
        await tg_app.start()
        if tg_app.updater:
            await tg_app.updater.start_polling(drop_pending_updates=True)

    try:
        yield
    finally:
        stop_event.set()
        ws_task.cancel()
        try:
            await ws_task
        except asyncio.CancelledError:
            pass
        if tg_app is not None:
            if tg_app.updater:
                try:
                    await tg_app.updater.stop()
                except Exception:
                    pass
            try:
                await tg_app.stop()
                await tg_app.shutdown()
            except Exception:
                pass


web_app = Starlette(
    routes=[
        Route("/", root_endpoint, methods=["GET"]),
        Route("/health", health_endpoint, methods=["GET"]),
        Route("/api/debug/status", debug_status_endpoint, methods=["GET"]),
        Route("/api/quote", quote_endpoint, methods=["GET"]),
        Route("/api/predict", predict_endpoint, methods=["GET"]),
        Route("/api/experiments", experiments_endpoint, methods=["GET", "POST"]),
    ],
    lifespan=app_lifespan,
)

web_app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


if __name__ == "__main__":
    uvicorn.run(web_app, host="0.0.0.0", port=PORT, log_level="info")
