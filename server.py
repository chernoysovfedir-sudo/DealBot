import asyncio
import inspect
import json
import logging
import os
import time
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from urllib import parse, request as urlrequest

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

WS_URL = (
    os.getenv("DEMO_FEED_URL")
    or os.getenv("WS_URL")
    or "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket"
).strip()

DEMO_TOKEN = os.getenv("DEMO_TOKEN", "").strip()
RAW_UID = os.getenv("DEMO_UID", "135017604").strip()
DEMO_UID = int(RAW_UID) if RAW_UID.isdigit() else 135017604
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
APP_URL = (os.getenv("RENDER_EXTERNAL_URL") or os.getenv("APP_URL") or "https://dealbot-rt2h.onrender.com").strip().rstrip("/")
PORT = int(os.getenv("PORT", "10000"))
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
last_raw_frames: deque[str] = deque(maxlen=10)


def normalize_symbol(raw_sym: str) -> str:
    s = (raw_sym or "").strip()
    if s in ALLOWED_SYMBOLS:
        return s
    upper_otc = s.upper().replace("_OTC", "_otc")
    if upper_otc in ALLOWED_SYMBOLS:
        return upper_otc
    clean = s.upper().replace("/", "").replace("_OTC", "_otc")
    return clean if clean in ALLOWED_SYMBOLS else ""


def _upsert_candle(sym: str, minute_key: int, o: float, h: float, l: float, c: float):
    dq = candles_store[sym]
    if dq and dq[-1]["time"] == minute_key * 60:
        existing = dq[-1]
        existing["open"] = min(existing["open"], o) if False else existing["open"]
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
            _upsert_candle(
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


def _to_float(val):
    if isinstance(val, bool) or val is None:
        return None
    try:
        num = float(val)
        return num if num == num and abs(num) != float("inf") else None
    except (TypeError, ValueError):
        return None


def _extract_price_from_dict(d: dict):
    for key in ("price", "p", "close", "c", "rate", "quote", "ask", "bid", "value", "val"):
        if key in d:
            p = _to_float(d[key])
            if p is not None and p > 0:
                return p
    return None


def _ingest_bars_list(raw_symbol: str, bars: list):
    sym = normalize_symbol(raw_symbol)
    if not sym:
        return
    for bar in bars:
        if isinstance(bar, dict):
            ts_raw = bar.get("time") or bar.get("timestamp") or bar.get("t")
            c_val = _to_float(bar.get("close") if bar.get("close") is not None else bar.get("c"))
            o_val = _to_float(bar.get("open") if bar.get("open") is not None else bar.get("o"))
            h_val = _to_float(bar.get("high") if bar.get("high") is not None else bar.get("h"))
            l_val = _to_float(bar.get("low") if bar.get("low") is not None else bar.get("l"))
            ts_num = _to_float(ts_raw)
            if ts_num is not None and c_val is not None and c_val > 0:
                if ts_num > 1e12:
                    ts_num /= 1000.0
                o_final = o_val if o_val is not None else c_val
                h_final = h_val if h_val is not None else max(o_final, c_val)
                l_final = l_val if l_val is not None else min(o_final, c_val)
                _upsert_candle(sym, int(ts_num // 60), o_final, h_final, l_final, c_val)
        elif isinstance(bar, (list, tuple)) and len(bar) >= 2:
            # Возможный формат [timestamp, open, close, high, low] или [timestamp, price]
            ts_num = _to_float(bar[0])
            if ts_num is None:
                continue
            if ts_num > 1e12:
                ts_num /= 1000.0
            nums = [_to_float(x) for x in bar[1:]]
            valid = [x for x in nums if x is not None and x > 0]
            if not valid:
                continue
            if len(valid) >= 4:
                o_v, c_v, h_v, l_v = valid[0], valid[1], valid[2], valid[3]
                _upsert_candle(sym, int(ts_num // 60), o_v, max(h_v, o_v, c_v), min(l_v, o_v, c_v), c_v)
            else:
                record_tick(sym, valid[-1], ts_num)


def _walk_payload_for_ticks(node, default_sym: str = "", now_ts: float = 0.0):
    if isinstance(node, dict):
        sym = str(
            node.get("asset")
            or node.get("symbol")
            or node.get("pair")
            or node.get("s")
            or default_sym
            or ""
        )
        for list_key in ("candles", "history", "bars", "data", "quotes", "ticks"):
            if isinstance(node.get(list_key), list):
                if list_key in ("candles", "history", "bars"):
                    _ingest_bars_list(sym, node[list_key])
                else:
                    for sub in node[list_key]:
                        _walk_payload_for_ticks(sub, sym, now_ts)

        price = _extract_price_from_dict(node)
        if price is not None and normalize_symbol(sym):
            ts_raw = node.get("time") or node.get("timestamp") or node.get("t")
            ts_num = _to_float(ts_raw)
            if ts_num is None:
                ts_num = now_ts
            elif ts_num > 1e12:
                ts_num /= 1000.0
            record_tick(sym, price, ts_num)

        for k, v in node.items():
            if k not in ("candles", "history", "bars", "data", "quotes", "ticks"):
                if isinstance(v, (dict, list)):
                    _walk_payload_for_ticks(v, sym, now_ts)

    elif isinstance(node, (list, tuple)):
        if len(node) >= 2 and isinstance(node[0], str) and normalize_symbol(node[0]):
            sym = node[0]
            ts_num = _to_float(node[1])
            if ts_num is None:
                ts_num = now_ts
            elif ts_num > 1e12:
                ts_num /= 1000.0
            if len(node) >= 3:
                p_val = _to_float(node[2])
                if p_val is not None and p_val > 0:
                    record_tick(sym, p_val, ts_num)
                    return
            _walk_payload_for_ticks(node[1:], sym, now_ts)
            return

        for item in node:
            if isinstance(item, (dict, list, tuple)):
                _walk_payload_for_ticks(item, default_sym, now_ts)


def handle_incoming_message(raw_msg: str):
    if raw_msg == "2":
        return "3"

    if raw_msg.startswith("42"):
        last_raw_frames.append(raw_msg[:220])
        body = raw_msg[2:]
        try:
            parsed = json.loads(body)
        except Exception:
            return None

        if not isinstance(parsed, list) or len(parsed) < 2:
            return None

        event_name = str(parsed[0] or "")
        payload = parsed[1]
        now_ts = time.time()
        _walk_payload_for_ticks(payload, default_sym=event_name, now_ts=now_ts)

    return None


async def request_symbol_subscription(symbol: str):
    sym = normalize_symbol(symbol)
    if sym and sym not in subscribed_symbols:
        await pending_subs.put(sym)


async def _send_symbol_subscribe(ws, sym: str):
    frames = [
        f'42["changeSymbol",{json.dumps({"asset": sym, "period": 60})}]',
        f'42["subscribe",{json.dumps({"asset": sym})}]',
    ]
    for fr in frames:
        await ws.send(fr)
        await asyncio.sleep(0.1)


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
                "isFastHistory": True,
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
                logging.info("Подключено к сокету: %s", WS_URL)

                await ws.send("40")
                await asyncio.sleep(0.3)
                await ws.send(auth_frame)
                ws_auth_sent = True
                await asyncio.sleep(0.5)

                for sym in ("EURUSD_otc", "EURUSD", "AUDCAD_otc", "USDJPY_otc"):
                    await _send_symbol_subscribe(ws, sym)
                    subscribed_symbols.add(sym)
                    await asyncio.sleep(0.15)

                async def sub_sender():
                    while True:
                        sym = await pending_subs.get()
                        if sym not in subscribed_symbols:
                            await _send_symbol_subscribe(ws, sym)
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
            logging.warning("Ошибка сокета (%s), повтор через 5 сек", exc)
            await asyncio.sleep(5)


def _tg_api_call(method: str, payload: dict):
    if not BOT_TOKEN:
        return None
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    data = json.dumps(payload).encode("utf-8")
    req = urlrequest.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlrequest.urlopen(req, timeout=8) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except Exception as exc:
        logging.warning("Ошибка Telegram API (%s): %s", method, exc)
        return None


async def _register_webhook():
    if not BOT_TOKEN or not APP_URL.startswith("https://"):
        return
    webhook_url = f"{APP_URL}/webhook"
    await asyncio.to_thread(_tg_api_call, "setWebhook", {"url": webhook_url})
    logging.info("Telegram webhook зарегистрирован: %s", webhook_url)


async def telegram_webhook(request: Request):
    if not BOT_TOKEN:
        return JSONResponse({"ok": False, "error": "BOT_TOKEN not set"}, status_code=200)
    try:
        update = await request.json()
    except Exception:
        return JSONResponse({"ok": True})

    msg = update.get("message") or update.get("edited_message")
    if isinstance(msg, dict):
        chat_id = (msg.get("chat") or {}).get("id")
        text = (msg.get("text") or "").strip()
        if chat_id and text.startswith("/start"):
            reply_payload = {
                "chat_id": chat_id,
                "text": "DealBot запущен. Открой мини-приложение для анализа 1m свечей и учёта сделок.",
                "reply_markup": {
                    "inline_keyboard": [[
                        {"text": "Открыть DealBot", "web_app": {"url": f"{APP_URL}/"}}
                    ]]
                },
            }
            await asyncio.to_thread(_tg_api_call, "sendMessage", reply_payload)

    return JSONResponse({"ok": True})


async def index_endpoint(request: Request):
    html_path = BASE_DIR / "index.html"
    if html_path.exists():
        return FileResponse(html_path, media_type="text/html; charset=utf-8")
    return JSONResponse({"ok": True, "service": "DealBot"})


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
        if now - ts < 180
    }
    return JSONResponse({
        "ok": True,
        "ws_url": WS_URL,
        "token_loaded": bool(DEMO_TOKEN),
        "bot_token_loaded": bool(BOT_TOKEN),
        "uid": DEMO_UID,
        "ws_connected": ws_connected,
        "ws_auth_sent": ws_auth_sent,
        "subscribed_symbols": sorted(subscribed_symbols),
        "candle_counts": live_counts,
        "last_tick_age_sec": fresh_ticks,
        "last_raw_frames": list(last_raw_frames),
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
        "ws_connected": ws_connected,
        "last_tick_age_sec": age,
        "candles": selected,
    })


@asynccontextmanager
async def lifespan(app):
    ws_task = asyncio.create_task(socket_worker())
    wh_task = asyncio.create_task(_register_webhook())
    try:
        yield
    finally:
        for t in (ws_task, wh_task):
            t.cancel()
            try:
                await t
            except asyncio.CancelledError:
                pass


app = Starlette(
    middleware=[
        Middleware(
            CORSMiddleware,
            allow_origins=["*"],
            allow_methods=["GET", "POST", "OPTIONS"],
            allow_headers=["*"],
        )
    ],
    routes=[
        Route("/", index_endpoint, methods=["GET"]),
        Route("/webhook", telegram_webhook, methods=["POST"]),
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
