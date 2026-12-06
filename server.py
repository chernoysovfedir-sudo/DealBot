import os
import asyncio
import inspect
import json
import logging
from collections import defaultdict, deque
from contextlib import asynccontextmanager

import uvicorn
import websockets
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

WS_URL = os.getenv(
    "WS_URL",
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
).strip()
DEMO_TOKEN = os.getenv("DEMO_TOKEN", "daejfgfa4itsppkm708o28tpk4").strip()
DEMO_UID = int(os.getenv("DEMO_UID", "135017604"))
PORT = int(os.getenv("PORT", "10001"))

candles_store: dict[str, deque] = defaultdict(lambda: deque(maxlen=100))
active_minute: dict[str, dict] = {}
ws_connected = False

DEFAULT_SYMBOLS = [
    "EURUSD_otc", "AUDCAD_otc", "AUDCHF_otc", "AUDJPY_otc", "AUDUSD_otc",
    "EURJPY_otc", "EURCHF_otc", "EURUSD", "AUDCAD", "AUDCHF",
    "AUDJPY", "AUDUSD", "EURJPY", "EURCHF", "USDCAD", "USDCHF", "USDJPY",
]


def _record_tick(symbol: str, price: float, ts: float):
    if not symbol or price <= 0:
        return
    minute_key = int(ts // 60)
    cur = active_minute.get(symbol)

    if cur is None or cur["minute"] != minute_key:
        if cur is not None:
            candles_store[symbol].append({
                "open": cur["open"],
                "high": cur["high"],
                "low": cur["low"],
                "close": cur["close"],
                "time": cur["minute"] * 60,
            })
        active_minute[symbol] = {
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


def _handle_incoming_message(raw_msg: str):
    if raw_msg == "2":
        return "3"

    if raw_msg.startswith("42"):
        body = raw_msg[2:]
        try:
            parsed = json.loads(body)
        except Exception:
            return None

        if not isinstance(parsed, list) or len(parsed) < 2:
            return None

        payload = parsed[1]
        now_ts = asyncio.get_running_loop().time()

        items = payload if isinstance(payload, list) else [payload]
        for item in items:
            if not isinstance(item, (list, tuple)) or len(item) < 2:
                continue
            sym = str(item[0]).strip()
            ts_val = item[1]
            price_val = item[2] if len(item) >= 3 else None

            try:
                ts_num = float(ts_val)
                if ts_num > 1e12:
                    ts_num /= 1000.0
            except (TypeError, ValueError):
                ts_num = now_ts

            try:
                if price_val is not None:
                    p_num = float(price_val)
                    _record_tick(sym, p_num, ts_num)
            except (TypeError, ValueError):
                continue

    return None


async def socket_worker():
    global ws_connected
    auth_payload = {
        "session": DEMO_TOKEN,
        "isDemo": 1,
        "uid": DEMO_UID,
        "platform": 2,
        "isFastHistory": True,
        "isOptimized": True,
    }
    auth_frame = f'42["auth",{json.dumps(auth_payload, separators=(",", ":"))}]'

    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Origin": "https://pocketoption.com",
    }

    sig = inspect.signature(websockets.connect)

    while True:
        try:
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
                logging.info("Подключено к демо-сокету: %s", WS_URL)

                await ws.send("40")
                await asyncio.sleep(0.3)
                await ws.send(auth_frame)
                await asyncio.sleep(0.5)

                for sym in DEFAULT_SYMBOLS[:5]:
                    sub_frame = f'42["changeSymbol",{json.dumps({"asset": sym, "period": 60})}]'
                    await ws.send(sub_frame)
                    await asyncio.sleep(0.15)

                async for msg in ws:
                    if isinstance(msg, bytes):
                        msg = msg.decode("utf-8", errors="ignore")
                    logging.info("WS recv: %s", msg[:200])
                    reply = _handle_incoming_message(msg)
                    if reply:
                        await ws.send(reply)

        except asyncio.CancelledError:
            ws_connected = False
            break
        except Exception as exc:
            ws_connected = False
            logging.warning("Ошибка сокета (%s), повтор через 10 сек", exc)
            await asyncio.sleep(10)


async def bridge_health(request: Request):
    return JSONResponse({
        "ok": True,
        "ws_connected": ws_connected,
        "symbols_tracked": len(candles_store),
    })


async def bridge_candles(request: Request):
    symbol = (request.query_params.get("symbol") or "EURUSD_otc").strip()
    try:
        limit = min(max(int(request.query_params.get("limit", "50")), 1), 100)
    except ValueError:
        limit = 50

    hist = list(candles_store.get(symbol, ()))
    cur = active_minute.get(symbol)
    if cur is not None:
        hist.append({
            "open": cur["open"],
            "high": cur["high"],
            "low": cur["low"],
            "close": cur["close"],
            "time": cur["minute"] * 60,
        })

    selected = hist[-limit:]
    return JSONResponse({
        "symbol": symbol,
        "timeframe": "1m",
        "ws_connected": ws_connected,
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


bridge_app = Starlette(
    routes=[
        Route("/health", bridge_health),
        Route("/candles", bridge_candles, methods=["GET"]),
    ],
    lifespan=lifespan,
)


if __name__ == "__main__":
    uvicorn.run(
        bridge_app,
        host="0.0.0.0",
        port=PORT,
        log_level="info",
    )
