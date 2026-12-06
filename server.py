import asyncio
import json
import logging
import math
import os
import random
import secrets
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from pathlib import Path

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
PO_WS_URL = os.getenv(
    "PO_WS_URL",
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
).strip()

WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/",
).strip()
RENDER_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
PORT = int(os.getenv("PORT", "10000"))

REQUIRED_CANDLES = 20
STALE_QUOTE_SECONDS = 60.0

BANNER = (
    Path(__file__).resolve().parent
    / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"
)


def _to_float(val) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) else None
    except (ValueError, TypeError):
        return None


def _normalize_symbol(raw_symbol) -> str:
    s = str(raw_symbol or "").strip()
    if not s:
        return ""
    if s.endswith("_otc") or s.endswith("_OTC"):
        base = s[:-4].replace("/", "").replace("_", "").replace("-", "").upper()
        return f"{base}_otc"
    return s.replace("/", "").replace("_", "").replace("-", "").upper()


class LiveMarket1mStore:
    """Хранит живые котировки и последние 20 1-минутных свечей (19 закрытых + текущая)."""

    def __init__(self):
        self.closed_candles: dict[str, deque[dict]] = defaultdict(lambda: deque(maxlen=19))
        self.current_candle: dict[str, dict] = {}
        self.last_quote: dict[str, dict] = {}
        self.connected: bool = False
        self.last_error: str | None = None

    def is_quote_live(self, symbol: str, now_ts: float | None = None) -> bool:
        if not self.connected:
            return False
        norm = _normalize_symbol(symbol)
        quote = self.last_quote.get(norm)
        if not quote:
            return False
        ref_now = now_ts if now_ts is not None else time.time()
        return (ref_now - float(quote.get("ts", 0.0))) <= STALE_QUOTE_SECONDS

    def push_tick(self, symbol: str, price: float, ts: float | None = None):
        norm = _normalize_symbol(symbol)
        if not norm:
            return

        now_ts = ts if ts is not None else time.time()
        if now_ts > 1e12:
            now_ts /= 1000.0
        minute_ts = int(now_ts // 60) * 60

        self.last_quote[norm] = {
            "symbol": norm,
            "price": price,
            "ts": now_ts,
        }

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

    def get_candles20(self, symbol: str) -> list[dict]:
        norm = _normalize_symbol(symbol)
        items = list(self.closed_candles[norm])
        cur = self.current_candle.get(norm)
        if cur is not None:
            items.append({
                "open": round(cur["open"], 6),
                "high": round(cur["high"], 6),
                "low": round(cur["low"], 6),
                "close": round(cur["close"], 6),
                "time": cur["minute"],
            })
        return items[-REQUIRED_CANDLES:]


market_store = LiveMarket1mStore()


def _extract_ticks(payload) -> list[tuple[str, float, float | None]]:
    ticks: list[tuple[str, float, float | None]] = []

    if isinstance(payload, list):
        for item in payload:
            ticks.extend(_extract_ticks(item))
        return ticks

    if not isinstance(payload, dict):
        return ticks

    for key in ("data", "ticks", "quotes", "candles"):
        if isinstance(payload.get(key), (list, dict)):
            ticks.extend(_extract_ticks(payload[key]))

    symbol = (
        payload.get("symbol")
        or payload.get("asset")
        or payload.get("pair")
        or payload.get("ticker")
    )
    raw_price = (
        payload.get("price")
        if payload.get("price") is not None
        else payload.get("close")
        if payload.get("close") is not None
        else payload.get("rate")
        if payload.get("rate") is not None
        else payload.get("value")
    )
    raw_ts = payload.get("ts") if payload.get("ts") is not None else payload.get("time")

    price = _to_float(raw_price)
    ts = _to_float(raw_ts)

    if symbol and price is not None and price > 0:
        ticks.append((str(symbol), price, ts))

    return ticks


def _parse_ws_message(raw_msg: str):
    """Разбирает обычный JSON и пакеты Engine.IO / Socket.IO (например 42[...])."""
    text = raw_msg.strip()
    if not text:
        return None

    # Убираем цифровой префикс Engine.IO / Socket.IO (например '42["quote", {...}]')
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


async def quote_stream_worker(stop_event: asyncio.Event):
    if not PO_DEMO_TOKEN:
        market_store.connected = False
        market_store.last_error = "Не задан PO_DEMO_TOKEN в переменных окружения"
        logging.warning(market_store.last_error)
        return

    if not PO_WS_URL:
        market_store.connected = False
        market_store.last_error = "Не задан PO_WS_URL потока котировок"
        logging.warning(market_store.last_error)
        return

    while not stop_event.is_set():
        try:
            async with websockets.connect(
                PO_WS_URL,
                ping_interval=20,
                ping_timeout=20,
                close_timeout=5,
            ) as ws:
                auth_payload = {
                    "token": PO_DEMO_TOKEN,
                    "isDemo": 1,
                }
                if PO_UID:
                    auth_payload["uid"] = PO_UID

                if "socket.io" in PO_WS_URL or "EIO=4" in PO_WS_URL:
                    await ws.send("40")
                    await ws.send("42" + json.dumps(["auth", auth_payload]))
                else:
                    await ws.send(json.dumps(auth_payload))

                market_store.connected = True
                market_store.last_error = None
                logging.info("Подключено к потоку котировок")

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break

                    msg_str = raw_msg.decode("utf-8", errors="ignore") if isinstance(raw_msg, bytes) else str(raw_msg)
                    if msg_str.strip() == "2":
                        await ws.send("3")
                        continue

                    data = _parse_ws_message(msg_str)
                    if data is None:
                        continue

                    for symbol, price, ts in _extract_ticks(data):
                        market_store.push_tick(symbol=symbol, price=price, ts=ts)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            market_store.connected = False
            market_store.last_error = str(exc)
            logging.warning("Поток котировок отключился (%s), повтор через 5 сек...", exc)
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=5)
            except asyncio.TimeoutError:
                pass

    market_store.connected = False


def _ema(values: list[float], period: int) -> float:
    if not values:
        return 0.0
    alpha = 2.0 / (period + 1.0)
    ema_val = values[0]
    for v in values[1:]:
        ema_val = alpha * v + (1.0 - alpha) * ema_val
    return ema_val


def simulate_next_5_candles(candles20: list[dict], simulations: int = 600):
    closes = [c["close"] for c in candles20]
    diffs = [closes[i] - closes[i - 1] for i in range(1, len(closes))]

    fast_ema = _ema(closes[-8:], 4)
    slow_ema = _ema(closes, 14)
    trend_slope = (fast_ema - slow_ema) / max(len(closes), 1)

    gains = sum(max(d, 0.0) for d in diffs[-14:])
    losses = sum(max(-d, 0.0) for d in diffs[-14:])
    total_move = gains + losses
    oscillator = ((gains - losses) / total_move) if total_move > 0 else 0.0

    ranges = [max(c["high"] - c["low"], abs(c["close"] - c["open"]), 1e-6) for c in candles20]
    atr = sum(ranges[-10:]) / max(len(ranges[-10:]), 1)

    std_diff = math.sqrt(sum((d - (sum(diffs) / max(len(diffs), 1))) ** 2 for d in diffs) / max(len(diffs), 1))
    sigma = max(std_diff * 0.75 + atr * 0.25, 0.00015)

    base_drift = trend_slope * 0.55 - oscillator * sigma * 0.22

    last_close = closes[-1]
    up_hits = 0
    step_sums = [0.0] * 5

    for _ in range(simulations):
        p = last_close
        drift = base_drift
        for step in range(5):
            drift *= 0.82
            shock = random.gauss(0.0, sigma)
            p = max(1e-6, p + drift + shock)
            step_sums[step] += p
        if p > last_close:
            up_hits += 1

    up_prob = max(5, min(95, round((up_hits / simulations) * 100)))
    down_prob = 100 - up_prob

    future5 = []
    prev = last_close
    for step in range(5):
        close = step_sums[step] / simulations
        open_p = prev
        wick = max(abs(close - open_p) * 0.35, sigma * 0.35)
        high = max(open_p, close) + wick
        low = max(1e-6, min(open_p, close) - wick)
        future5.append({
            "open": round(open_p, 6),
            "high": round(high, 6),
            "low": round(low, 6),
            "close": round(close, 6),
        })
        prev = close

    return future5, up_prob, down_prob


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
        "🤖 <b>Добро пожаловать в DealBot AI!</b>\n\n"
        "🧠 Интеллектуальная учебная платформа.\n\n"
        "📊 Статистика\n"
        "📈 Изучение графиков\n"
        "⚡ Современный интерфейс\n\n"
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


async def health_endpoint(request: Request):
    return JSONResponse({
        "ok": True,
        "has_demo_token": bool(PO_DEMO_TOKEN),
        "has_ws_url": bool(PO_WS_URL),
        "ws_url": PO_WS_URL,
        "ws_connected": market_store.connected,
        "last_error": market_store.last_error,
        "tracked_symbols": list(market_store.last_quote.keys())[:15],
        "timeframe": "1m",
        "required_candles": REQUIRED_CANDLES,
    })


async def quote_endpoint(request: Request):
    symbol = request.query_params.get("symbol", "EURUSD_otc").strip()
    norm = _normalize_symbol(symbol)
    now_ts = time.time()
    quote = market_store.last_quote.get(norm)
    candles1m = market_store.get_candles20(norm)
    is_live = market_store.is_quote_live(norm, now_ts)

    if not is_live or quote is None:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "quote": None,
                "candles1m": candles1m,
                "ws_connected": market_store.connected,
                "error": market_store.last_error or "Нет свежих живых котировок по выбранной паре",
            },
            status_code=503,
        )

    return JSONResponse({
        "live": True,
        "symbol": symbol,
        "tf": "1m",
        "quote": quote,
        "candles1m": candles1m,
        "ws_connected": market_store.connected,
    })


async def predict_endpoint(request: Request):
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
    candles20 = market_store.get_candles20(norm)

    if not is_live:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "candles_count": len(candles20),
                "error": market_store.last_error or "Поток живых котировок отключён или данные устарели",
            },
            status_code=503,
        )

    if len(candles20) < REQUIRED_CANDLES:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "candles_count": len(candles20),
                "required_candles": REQUIRED_CANDLES,
                "last_quote": market_store.last_quote.get(norm),
                "error": f"Накоплено {len(candles20)} из {REQUIRED_CANDLES} свечей 1m",
            },
            status_code=503,
        )

    future5, up_prob, down_prob = simulate_next_5_candles(candles20)
    return JSONResponse({
        "symbol": symbol,
        "tf": "1m",
        "candles20": candles20,
        "future5": future5,
        "upProb": up_prob,
        "downProb": down_prob,
        "lastQuote": market_store.last_quote.get(norm),
        "live": True,
    })


def build_asgi_app(ptb_app: Application, webhook_secret: str):
    async def telegram_webhook(request: Request):
        secret_header = request.headers.get("X-Telegram-Bot-Api-Secret-Token")
        if webhook_secret and secret_header != webhook_secret:
            return Response(status_code=403)

        try:
            data = await request.json()
        except Exception:
            return Response(status_code=400)

        update = Update.de_json(data, ptb_app.bot)
        if update is not None:
            await ptb_app.update_queue.put(update)
        return Response(status_code=200)

    @asynccontextmanager
    async def lifespan(app):
        stop_event = asyncio.Event()
        stream_task = asyncio.create_task(quote_stream_worker(stop_event))
        async with ptb_app:
            await ptb_app.start()
            if RENDER_URL:
                await ptb_app.bot.set_webhook(
                    url=f"{RENDER_URL}/telegram",
                    secret_token=webhook_secret,
                )
            try:
                yield
            finally:
                stop_event.set()
                stream_task.cancel()
                await asyncio.gather(stream_task, return_exceptions=True)
                await ptb_app.stop()

    starlette_app = Starlette(
        routes=[
            Route("/telegram", telegram_webhook, methods=["POST"]),
            Route("/health", health_endpoint, methods=["GET"]),
            Route("/api/quote", quote_endpoint, methods=["GET"]),
            Route("/api/predict", predict_endpoint, methods=["GET"]),
        ],
        lifespan=lifespan,
    )

    starlette_app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["*"],
    )

    return starlette_app


def main():
    if not TOKEN:
        raise RuntimeError("Не задан BOT_TOKEN")

    if not RENDER_URL:
        raise RuntimeError("Не найден RENDER_EXTERNAL_URL")

    webhook_secret = secrets.token_urlsafe(32)
    ptb_app = Application.builder().token(TOKEN).updater(None).build()
    ptb_app.add_handler(CommandHandler("start", start))

    asgi_app = build_asgi_app(ptb_app, webhook_secret)
    print("Запуск DealBot AI...", flush=True)
    uvicorn.run(asgi_app, host="0.0.0.0", port=PORT, log_level="info")


if __name__ == "__main__":
    main()
