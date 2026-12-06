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
from starlette.responses import JSONResponse, Response
from starlette.routing import Route
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update, WebAppInfo
from telegram.ext import Application, CommandHandler, ContextTypes

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)
logging.getLogger("httpx").setLevel(logging.WARNING)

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
RENDER_URL = os.getenv(
    "RENDER_EXTERNAL_URL",
    "https://dealbot-rt2h.onrender.com",
).rstrip("/")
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


def _normalize_ts(ts_val: float | None) -> float:
    now_ts = ts_val if ts_val is not None else time.time()
    if now_ts > 1e12:
        now_ts /= 1000.0
    if now_ts <= 0 or abs(now_ts - time.time()) > 3600:
        return time.time()
    return now_ts


def _normalize_symbol(raw_symbol) -> str:
    s = str(raw_symbol or "").strip()
    if not s:
        return ""
    if s.endswith("_otc") or s.endswith("_OTC"):
        base = s[:-4].replace("/", "").replace("_", "").replace("-", "").upper()
        return f"{base}_otc"
    return s.replace("/", "").replace("_", "").replace("-", "").upper()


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


class LiveMarket1mStore:
    """Хранит реальные котировки, историю тиков и только закрытые 1-минутные свечи."""

    def __init__(self):
        self.closed_candles: dict[str, deque[dict]] = defaultdict(
            lambda: deque(maxlen=REQUIRED_CLOSED_CANDLES)
        )
        self.current_candle: dict[str, dict] = {}
        self.last_quote: dict[str, dict] = {}
        self.quote_history: dict[str, deque[tuple[float, float]]] = defaultdict(
            lambda: deque(maxlen=3600)
        )
        self.minute_gap_events: dict[str, deque[tuple[int, int]]] = defaultdict(
            lambda: deque(maxlen=60)
        )
        self.ticks_received: int = 0
        self.reconnect_count: int = 0
        self.connected: bool = False
        self.authenticated: bool = False
        self.last_error: str | None = None

    def is_quote_live(self, symbol: str, now_ts: float | None = None) -> bool:
        if not (self.connected and self.authenticated):
            return False
        norm = _normalize_symbol(symbol)
        quote = self.last_quote.get(norm)
        if not quote:
            return False
        ref_now = now_ts if now_ts is not None else time.time()
        return (ref_now - float(quote.get("ts", 0.0))) <= STALE_QUOTE_SECONDS

    def push_tick(self, symbol: str, price: float, ts: float | None = None):
        norm = _normalize_symbol(symbol)
        if not norm or price <= 0:
            return

        now_ts = _normalize_ts(ts)
        minute_ts = int(now_ts // 60) * 60
        self.ticks_received += 1

        self.last_quote[norm] = {
            "symbol": norm,
            "price": price,
            "ts": now_ts,
        }
        self.quote_history[norm].append((now_ts, price))

        cur = self.current_candle.get(norm)
        if cur is None:
            self.current_candle[norm] = {
                "minute": minute_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
            }
            return

        if minute_ts > cur["minute"]:
            gap_minutes = max(0, int((minute_ts - cur["minute"]) // 60) - 1)
            if gap_minutes > 0:
                self.minute_gap_events[norm].append((minute_ts, gap_minutes))

            self.closed_candles[norm].append({
                "open": round(cur["open"], 6),
                "high": round(cur["high"], 6),
                "low": round(cur["low"], 6),
                "close": round(cur["close"], 6),
                "time": cur["minute"],
            })
            self.current_candle[norm] = {
                "minute": minute_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
            }
        elif minute_ts == cur["minute"]:
            cur["high"] = max(cur["high"], price)
            cur["low"] = min(cur["low"], price)
            cur["close"] = price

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
    """Атомарное хранилище экспериментов: entryPrice и ts задаёт только сервер."""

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
            logging.warning("Не удалось атомарно сохранить историю экспериментов: %s", exc)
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
        store: LiveMarket1mStore,
    ) -> tuple[bool, str, list[dict]]:
        if not isinstance(payload, dict):
            return False, "Invalid JSON payload", self.list_items(owner_id)

        exp_id = str(payload.get("id") or "").strip()
        if not exp_id or len(exp_id) > 80 or not all(ch.isalnum() or ch in ("-", "_") for ch in exp_id):
            return False, "Invalid experiment id", self.list_items(owner_id)

        symbol = _normalize_symbol(payload.get("symbol"))
        if not symbol or len(symbol) > 24:
            return False, "Invalid symbol", self.list_items(owner_id)

        now_ts = time.time()
        if not store.is_quote_live(symbol, now_ts):
            return False, "No live quote for symbol", self.list_items(owner_id)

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
        existing_idx = next((i for i, x in enumerate(items) if x.get("id") == exp_id), None)

        if existing_idx is not None:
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

    def auto_evaluate_exact_300s(self, owner_id: str, store: LiveMarket1mStore) -> list[dict]:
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


market_store = LiveMarket1mStore()
experiments_store = ExperimentsStore(EXPERIMENTS_FILE)


def _extract_ticks(payload) -> list[tuple[str, float, float | None]]:
    ticks: list[tuple[str, float, float | None]] = []

    if isinstance(payload, list):
        if len(payload) >= 2 and isinstance(payload[0], str):
            sym = _normalize_symbol(payload[0])
            if sym:
                if len(payload) >= 3:
                    p = _to_float(payload[2])
                    t = _to_float(payload[1])
                    if p is not None and p > 0:
                        ticks.append((sym, p, t))
                        return ticks
                p = _to_float(payload[1])
                if p is not None and p > 0:
                    ticks.append((sym, p, None))
                    return ticks

        for item in payload:
            ticks.extend(_extract_ticks(item))
        return ticks

    if not isinstance(payload, dict):
        return ticks

    for key in ("data", "ticks", "quotes", "candles", "prices"):
        if isinstance(payload.get(key), (list, dict)):
            ticks.extend(_extract_ticks(payload[key]))

    symbol = (
        payload.get("symbol")
        or payload.get("asset")
        or payload.get("pair")
        or payload.get("ticker")
        or payload.get("name")
    )
    raw_price = (
        payload.get("price")
        if payload.get("price") is not None
        else payload.get("close")
        if payload.get("close") is not None
        else payload.get("rate")
        if payload.get("rate") is not None
        else payload.get("value")
        if payload.get("value") is not None
        else payload.get("ask")
        if payload.get("ask") is not None
        else payload.get("bid")
    )
    raw_ts = (
        payload.get("ts")
        if payload.get("ts") is not None
        else payload.get("time")
        if payload.get("time") is not None
        else payload.get("timestamp")
    )

    price = _to_float(raw_price)
    ts = _to_float(raw_ts)

    if symbol and price is not None and price > 0:
        ticks.append((str(symbol), price, ts))

    return ticks


def _parse_ws_message(raw_msg: str):
    text = raw_msg.strip()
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


def _is_auth_ack(msg_str: str, parsed_data) -> bool:
    if isinstance(parsed_data, dict):
        if parsed_data.get("authorized") is True or parsed_data.get("auth") is True:
            return True
        if str(parsed_data.get("event", "")).lower() in ("auth_ok", "authenticated", "session_ok"):
            return True
    if isinstance(parsed_data, list) and len(parsed_data) >= 1:
        ev = str(parsed_data[0]).lower()
        if ev in ("auth_ok", "authenticated", "auth_success", "session_ok", "authorized"):
            return True
    return False


def _build_ws_connect_kwargs() -> dict:
    kwargs = {
        "ping_interval": 20,
        "ping_timeout": 20,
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


async def quote_stream_worker(stop_event: asyncio.Event):
    if not PO_DEMO_TOKEN:
        market_store.connected = False
        market_store.authenticated = False
        market_store.last_error = "Не задан PO_DEMO_TOKEN"
        logging.warning("PO_DEMO_TOKEN не задан — поток котировок не запущен")
        return

    if not PO_WS_URL:
        market_store.connected = False
        market_store.authenticated = False
        market_store.last_error = "Не задан PO_WS_URL"
        logging.warning("PO_WS_URL не задан — поток котировок не запущен")
        return

    connect_kwargs = _build_ws_connect_kwargs()

    while not stop_event.is_set():
        try:
            async with websockets.connect(PO_WS_URL, **connect_kwargs) as ws:
                is_socketio = "socket.io" in PO_WS_URL or "EIO=4" in PO_WS_URL
                session_payload = {
                    "session": PO_DEMO_TOKEN,
                    "token": PO_DEMO_TOKEN,
                    "isDemo": 1,
                }
                if PO_UID:
                    session_payload["uid"] = PO_UID

                market_store.connected = True
                market_store.authenticated = False
                market_store.last_error = None
                logged_frames = 0
                logging.info("WS подключён к %s, отправка сессии...", PO_WS_URL)

                if is_socketio:
                    await ws.send("40")
                    await ws.send("42" + json.dumps(["session", session_payload]))
                    if PO_SUBSCRIBE_SYMBOLS:
                        await ws.send("42" + json.dumps(["subscribe", {"symbols": PO_SUBSCRIBE_SYMBOLS}]))
                else:
                    await ws.send(json.dumps(session_payload))
                    if PO_SUBSCRIBE_SYMBOLS:
                        await ws.send(json.dumps({"action": "subscribe", "symbols": PO_SUBSCRIBE_SYMBOLS}))

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break

                    msg_str = raw_msg.decode("utf-8", errors="ignore") if isinstance(raw_msg, bytes) else str(raw_msg)
                    stripped = msg_str.strip()

                    if stripped == "2":
                        await ws.send("3")
                        continue

                    if stripped.startswith("40"):
                        await ws.send("42" + json.dumps(["session", session_payload]))
                        continue

                    if not market_store.authenticated and logged_frames < 5:
                        logged_frames += 1
                        logging.info("WS входящее: %s", stripped[:240])

                    data = _parse_ws_message(stripped)
                    if _is_auth_ack(stripped, data):
                        if not market_store.authenticated:
                            logging.info("WS авторизация демо-сессии подтверждена")
                        market_store.authenticated = True

                    extracted = _extract_ticks(data)
                    if extracted:
                        market_store.authenticated = True
                        for symbol, price, ts in extracted:
                            market_store.push_tick(symbol=symbol, price=price, ts=ts)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            market_store.connected = False
            market_store.authenticated = False
            market_store.last_error = str(exc)
            market_store.reconnect_count += 1
            logging.warning("Поток котировок отключился (%s), повтор через 5 сек...", exc)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass

    market_store.connected = False
    market_store.authenticated = False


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
        "📈 Только закрытые свечи 1m и True Range.\n"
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


async def root_endpoint(request: Request):
    return JSONResponse({
        "ok": True,
        "service": "DealBot",
        "webapp_url": WEBAPP_URL,
        "health": "/health",
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
        "ticks_received": market_store.ticks_received,
    })


async def health_endpoint(request: Request):
    return JSONResponse({
        "ok": True,
        "has_demo_token": bool(PO_DEMO_TOKEN),
        "has_ws_url": bool(PO_WS_URL),
        "ws_connected": market_store.connected,
        "ws_authenticated": market_store.authenticated,
        "ticks_received": market_store.ticks_received,
        "reconnect_count": market_store.reconnect_count,
        "last_error": market_store.last_error,
        "subscribed_count": len(PO_SUBSCRIBE_SYMBOLS),
        "tracked_count": len(market_store.last_quote),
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
        "ticks_received": market_store.ticks_received,
        "reconnect_count": market_store.reconnect_count,
        "last_error": market_store.last_error,
        "last_quote": market_store.last_quote.get(norm),
        "current_candle": market_store.current_candle.get(norm),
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
    is_live = market_store.is_quote_live(norm, now_ts)
    missing_min = market_store.missing_minutes_in_window(norm, closed_candles)

    if not is_live or quote is None:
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
                "error": "Нет авторизованного живого потока котировок. Проверьте PO_DEMO_TOKEN и PO_WS_URL на сервере.",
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
    tf = request.query_params.get("tf", "1m").strip()

    if tf != "1m":
        return JSONResponse(
            {"error": "Поддерживается только таймфрейм 1m"},
            status_code=400,
        )

    now_ts = time.time()
    is_live = market_store.is_quote_live(norm, now_ts)
    closed_candles20 = market_store.get_closed_candles20(norm)
    missing_min = market_store.missing_minutes_in_window(norm, closed_candles20)
    quote = market_store.last_quote.get(norm)

    if not is_live or quote is None:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "closed_candles_count": len(closed_candles20),
                "required_closed_candles": REQUIRED_CLOSED_CANDLES,
                "missingMinutes": missing_min,
                "ws_connected": market_store.connected,
                "ws_authenticated": market_store.authenticated,
                "last_error": market_store.last_error,
                "error": "Нет авторизованного живого потока котировок. Проверьте PO_DEMO_TOKEN и PO_WS_URL на сервере.",
            },
            status_code=503,
        )

    if len(closed_candles20) < REQUIRED_CLOSED_CANDLES:
        return JSONResponse(
            {
                "live": True,
                "ready": False,
                "symbol": symbol,
                "tf": "1m",
                "quote": quote,
                "candles1m": closed_candles20,
                "closed_candles_count": len(closed_candles20),
                "required_closed_candles": REQUIRED_CLOSED_CANDLES,
                "missingMinutes": missing_min,
                "error": f"Накоплено {len(closed_candles20)} из {REQUIRED_CLOSED_CANDLES} закрытых 1m свечей.",
            },
            status_code=409,
        )

    if missing_min > 0:
        return JSONResponse(
            {
                "live": True,
                "ready": False,
                "symbol": symbol,
                "tf": "1m",
                "quote": quote,
                "candles1m": closed_candles20,
                "closed_candles_count": len(closed_candles20),
                "required_closed_candles": REQUIRED_CLOSED_CANDLES,
                "missingMinutes": missing_min,
                "error": f"Обнаружены пропуски минут в окне 20 свечей ({missing_min}). Дождитесь непрерывного ряда.",
            },
            status_code=409,
        )

    direction, up_share_14, down_share_14, metrics = compute_exact_metrics_from_closed_20(
        closed_candles20, quote, missing_min
    )
    return JSONResponse({
        "live": True,
        "ready": True,
        "symbol": symbol,
        "tf": "1m",
        "quote": quote,
        "candles1m": closed_candles20,
        "closed_candles_count": len(closed_candles20),
        "required_closed_candles": REQUIRED_CLOSED_CANDLES,
        "missingMinutes": missing_min,
        "direction": direction,
        "upShare14": up_share_14,
        "downShare14": down_share_14,
        "metrics": metrics,
    })


async def experiments_endpoint(request: Request):
    ok, owner_id = _resolve_auth(request)
    if not ok or not owner_id:
        return JSONResponse({"error": "Unauthorized"}, status_code=401)

    if request.method == "GET":
        items = experiments_store.auto_evaluate_exact_300s(owner_id, market_store)
        return JSONResponse({"ok": True, "items": items})

    if request.method == "POST":
        try:
            payload = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)

        created, msg, items = experiments_store.create_from_live_quote(
            owner_id=owner_id,
            payload=payload,
            store=market_store,
        )
        items = experiments_store.auto_evaluate_exact_300s(owner_id, market_store)
        if not created:
            status = 503 if "live quote" in msg else 400
            return JSONResponse({"ok": False, "error": msg, "items": items}, status_code=status)
        return JSONResponse({"ok": True, "status": msg, "items": items})

    return JSONResponse({"error": "Method not allowed"}, status_code=405)


def build_telegram_app() -> Application | None:
    if not TOKEN:
        logging.warning("BOT_TOKEN не задан — Telegram-бот не запущен")
        return None

    tg_app = Application.builder().token(TOKEN).build()
    tg_app.add_handler(CommandHandler("start", start))
    return tg_app


def build_asgi_app(tg_app: Application | None) -> Starlette:
    @asynccontextmanager
    async def lifespan(app: Starlette):
        stop_event = asyncio.Event()
        ws_task = asyncio.create_task(quote_stream_worker(stop_event))

        if tg_app is not None:
            await tg_app.initialize()
            await tg_app.start()
            if RENDER_URL:
                webhook_url = f"{RENDER_URL}/telegram"
                try:
                    await tg_app.bot.set_webhook(url=webhook_url, drop_pending_updates=False)
                    logging.info("Webhook установлен: %s", webhook_url)
                except Exception as exc:
                    logging.warning("Не удалось установить webhook (%s): %s", webhook_url, exc)

        try:
            yield
        finally:
            stop_event.set()
            ws_task.cancel()
            try:
                await asyncio.gather(ws_task, return_exceptions=True)
            except Exception:
                pass

            if tg_app is not None:
                try:
                    await tg_app.stop()
                    await tg_app.shutdown()
                except Exception as exc:
                    logging.warning("Ошибка остановки Telegram-приложения: %s", exc)

    async def telegram_webhook(request: Request) -> Response:
        if tg_app is None:
            return JSONResponse({"error": "Bot token not configured"}, status_code=503)
        try:
            data = await request.json()
        except Exception:
            return JSONResponse({"error": "Invalid JSON"}, status_code=400)

        update = Update.de_json(data, tg_app.bot)
        await tg_app.process_update(update)
        return Response(status_code=200)

    routes = [
        Route("/", root_endpoint, methods=["GET", "HEAD"]),
        Route("/health", health_endpoint, methods=["GET"]),
        Route("/api/debug/status", debug_status_endpoint, methods=["GET"]),
        Route("/api/quote", quote_endpoint, methods=["GET"]),
        Route("/api/predict", predict_endpoint, methods=["GET"]),
        Route("/api/experiments", experiments_endpoint, methods=["GET", "POST"]),
        Route("/telegram", telegram_webhook, methods=["POST"]),
    ]

    starlette_app = Starlette(routes=routes, lifespan=lifespan)
    starlette_app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )
    return starlette_app


tg_application = build_telegram_app()
app = build_asgi_app(tg_application)


if __name__ == "__main__":
    uvicorn.run("server:app", host="0.0.0.0", port=PORT, reload=False)
