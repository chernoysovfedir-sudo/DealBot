import asyncio
import inspect
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

import uvicorn
import websockets
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.middleware.cors import CORSMiddleware
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

# Читаем и DEMO_FEED_URL, и WS_URL — сработает любая из двух переменных в Render
WS_URL = (
    os.getenv("DEMO_FEED_URL")
    or os.getenv("WS_URL")
    or "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket"
).strip()

DEMO_TOKEN = os.getenv("DEMO_TOKEN", "").strip()
RAW_UID = os.getenv("DEMO_UID", "135017604").strip()
DEMO_UID = int(RAW_UID) if RAW_UID.isdigit() else 135017604
PORT = int(os.getenv("PORT", "10001"))
BASE_DIR = Path(__file__).resolve().parent

ALLOWED_SYMBOLS = {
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
}

candles_store: dict[str, deque] = {sym: deque(maxlen=120) for sym in ALLOWED_SYMBOLS}
active_minute: dict[str, dict] = {}
last_tick_time: dict[str, float] = {}
subscribed_symbols: set[str] = set()
pending_subs: asyncio.Queue[str] = asyncio.Queue()
ws_connected = False
ws_auth_sent = False
last_raw_sample = ""


def normalize_symbol(raw_sym: str) -> str:
    s = (raw_sym or "").strip()
    if s in ALLOWED_SYMBOLS:
        return s
    upper_otc = s.upper().replace("_OTC", "_otc")
    if upper_otc in ALLOWED_SYMBOLS:
        return upper_otc
    clean = s.upper().replace("/", "").replace("_OTC", "_otc")
    return clean if clean in ALLOWED_SYMBOLS else ""


def _append_closed_candle(sym: str, minute_key: int, o: float, h: float, l: float, c: float):
    dq = candles_store[sym]
    if dq and dq[-1]["time"] == minute_key * 60:
        existing = dq[-1]
        existing["high"] = max(existing["high"], h)
        existing["low"] = min(existing["low"], l)
        existing["close"] = c
    else:
        dq.append({
            "open": o,
            "high": h,
            "low": l,
            "close": c,
            "time": minute_key * 60,
        })


def record_tick(raw_symbol: str, price: float, ts: float):
    sym = normalize_symbol(raw_symbol)
    if not sym or price <= 0:
        return

    last_tick_time[sym] = time.time()
    minute_key = int(ts // 60)
    cur = active_minute.get(sym)

    if cur is None or cur["minute"] != minute_key:
        if cur is not None:
            _append_closed_candle(
                sym,
                cur["minute"],
                cur["open"],
                cur["high"],
                cur["low"],
                cur["close"],
            )
        active_minute[sym] = {
            "minute": minute_key,
            "open": price,
            "high": price,
            "low": price,
            "close": price,
        }
    else:
        cur["high"] = max(cur["high"], price)
        cur["low"] = min(cur["low"], price)
        cur["close"] = price


def _parse_price(val):
    if isinstance(val, dict):
        for k in ("price", "p", "close", "c", "rate", "quote", "ask", "bid"):
            if k in val and val[k] is not None:
                return float(val[k])
        return None
    if val is None or isinstance(val, bool):
        return None
    return float(val)


def handle_incoming_message(raw_msg: str):
    global last_raw_sample
    if raw_msg == "2":
        return "3"

    if raw_msg.startswith("42"):
        last_raw_sample = raw_msg[:180]
        body = raw_msg[2:]
        try:
            parsed = json.loads(body)
        except Exception:
            return None

        if not isinstance(parsed, list) or len(parsed) < 2:
            return None

        payload = parsed[1]
        now_ts = time.time()
        items = payload if isinstance(payload, list) else [payload]

        for item in items:
            if isinstance(item, dict):
                sym = item.get("asset") or item.get("symbol") or item.get("pair") or ""
                ts_val = item.get("time") or item.get("timestamp") or item.get("t") or now_ts
                price_val = item
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                sym = str(item[0])
                ts_val = item[1]
                price_val = item[2] if len(item) >= 3 else None
            else:
                continue

            try:
                ts_num = float(ts_val)
                if ts_num > 1e12:
                    ts_num /= 1000.0
            except (TypeError, ValueError):
                ts_num = now_ts

            try:
                p_num = _parse_price(price_val)
                if p_num is not None:
                    record_tick(str(sym), p_num, ts_num)
            except (TypeError, ValueError):
                continue

    return None


async def request_symbol_subscription(symbol: str):
    sym = normalize_symbol(symbol)
    if sym and sym not in subscribed_symbols:
        await pending_subs.put(sym)


async def socket_worker():
    global ws_connected, ws_auth_sent, subscribed_symbols

    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
        ),
        "Origin": "https://pocketoption.com",
    }
    sig = inspect.signature(websockets.connect)

    while True:
        try:
            subscribed_symbols = set()
            ws_auth_sent = False

            if not DEMO_TOKEN:
                logging.error("DEMO_TOKEN пустой! Задай DEMO_TOKEN в Environment на Render.")
                await asyncio.sleep(15)
                continue

            auth_payload = {
                "session": DEMO_TOKEN,
                "isDemo": 1,
                "uid": DEMO_UID,
                "platform": 2,
                "isFastHistory": False,
                "isOptimized": True,
            }
            auth_frame = f'42["auth",{json.dumps(auth_payload, separators=(",", ":"))}]'

            connect_kwargs = {
                "ping_interval": 20,
                "ping_timeout": 20,
                "open_timeout": 15,
            }
            if "additional_headers" in sig.parameters:
                connect_kwargs["additional_headers"] = headers
            elif "extra_headers" in sig.parameters:
                connect_kwargs["extra_headers"] = headers

            async with websockets.connect(WS_URL, **connect_kwargs) as ws:
                ws_connected = True
                logging.info("Подключено к живому сокету: %s", WS_URL)

                await ws.send("40")
                await asyncio.sleep(0.3)
                await ws.send(auth_frame)
                ws_auth_sent = True
                await asyncio.sleep(0.5)

                for sym in ("EURUSD_otc", "EURUSD"):
                    sub_frame = f'42["changeSymbol",{json.dumps({"asset": sym, "period": 60})}]'
                    await ws.send(sub_frame)
                    subscribed_symbols.add(sym)
                    await asyncio.sleep(0.15)

                async def sub_sender():
                    while True:
                        sym = await pending_subs.get()
                        if sym not in subscribed_symbols:
                            frame = f'42["changeSymbol",{json.dumps({"asset": sym, "period": 60})}]'
                            await ws.send(frame)
                            subscribed_symbols.add(sym)
                            logging.info("Подписка на символ: %s", sym)
                        await asyncio.sleep(0.15)

                sender_task = asyncio.create_task(sub_sender())
                try:
                    async for msg in ws:
                        if isinstance(msg, bytes):
                            msg = msg.decode("utf-8", errors="ignore")
                        reply = handle_incoming_message(msg)
                        if reply:
                            await ws.send(reply)
                finally:
                    sender_task.cancel()
                    try:
                        await sender_task
                    except asyncio.CancelledError:
                        pass

        except asyncio.CancelledError:
            ws_connected = False
            break
        except Exception as exc:
            ws_connected = False
            logging.warning("Ошибка сокета (%s), повтор через 10 сек", exc)
            await asyncio.sleep(10)


async def index_endpoint(request: Request):
    html_path = BASE_DIR / "index.html"
    if html_path.exists():
        return FileResponse(html_path, media_type="text/html; charset=utf-8")
    return JSONResponse({"ok": True, "service": "DealBot Live Feed"})


async def health_endpoint(request: Request):
    now = time.time()
    live_counts = {
        sym: len(dq) + (1 if sym in active_minute else 0)
        for sym, dq in candles_store.items()
        if len(dq) > 0 or sym in active_minute
    }
    fresh_ticks = {
        sym: round(now - ts, 1)
        for sym, ts in last_tick_time.items()
        if now - ts < 120
    }
    return JSONResponse({
        "ok": True,
        "ws_url_host": WS_URL.split("/")[2] if "://" in WS_URL else WS_URL,
        "token_loaded": bool(DEMO_TOKEN),
        "uid": DEMO_UID,
        "ws_connected": ws_connected,
        "ws_auth_sent": ws_auth_sent,
        "subscribed_count": len(subscribed_symbols),
        "live_candle_counts": live_counts,
        "last_tick_age_sec": fresh_ticks,
        "last_raw_sample": last_raw_sample,
    })


async def candles_endpoint(request: Request):
    raw_symbol = request.query_params.get("symbol") or "EURUSD_otc"
    symbol = normalize_symbol(raw_symbol) or "EURUSD_otc"

    try:
        limit = min(max(int(request.query_params.get("limit", "50")), 1), 100)
    except ValueError:
        limit = 50

    await request_symbol_subscription(symbol)

    live_list = list(candles_store.get(symbol, ()))
    cur = active_minute.get(symbol)
    if cur is not None:
        live_list.append({
            "open": cur["open"],
            "high": cur["high"],
            "low": cur["low"],
            "close": cur["close"],
            "time": cur["minute"] * 60,
        })

    selected = live_list[-limit:]
    age = round(time.time() - last_tick_time[symbol], 1) if symbol in last_tick_time else None

    return JSONResponse({
        "symbol": symbol,
        "timeframe": "1m",
        "source": "live_stream",
        "ws_connected": ws_connected,
        "last_tick_age_sec": age,
        "candles": selected,
    })


@asynccontextmanager
async def lifespan(app):
    task = asyncio.create_task(socket_worker())
    try:
        yield
    finally:
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass


app = Starlette(
    middleware=[
        Middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_methods=["GET", "OPTIONS"],
            allow_headers=["*"],
        )
    ],
    routes=[
        Route("/", index_endpoint, methods=["GET"]),
        Route("/health", health_endpoint, methods=["GET"]),
        Route("/api/candles", candles_endpoint, methods=["GET"]),
        Route("/candles", candles_endpoint, methods=["GET"]),
    ],
    lifespan=lifespan,
)


if __name__ == "__main__":
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=PORT,
        log_level="info",
    )
