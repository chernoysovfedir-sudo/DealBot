import asyncio
import json
import logging
import math
import os
import random
import secrets
import time
from collections import defaultdict, deque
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

TOKEN = os.getenv("BOT_TOKEN")
PO_DEMO_TOKEN = os.getenv("PO_DEMO_TOKEN", "").strip()
PO_UID = os.getenv("PO_UID", "").strip()

# Подставь рабочий WebSocket-эндпоинт котировок демо-счёта через env при необходимости
PO_WS_URL = os.getenv("PO_WS_URL", "").strip()

WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/",
)
RENDER_URL = os.getenv("RENDER_EXTERNAL_URL", "").rstrip("/")
PORT = int(os.getenv("PORT", "10000"))

BANNER = (
    Path(__file__).resolve().parent
    / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"
)


class LiveMarket1mStore:
    """Хранит живые котировки и последние 20 закрытых 1-минутных свечей по каждой паре."""

    def __init__(self):
        self.closed_candles: dict[str, deque[dict]] = defaultdict(lambda: deque(maxlen=20))
        self.current_candle: dict[str, dict] = {}
        self.last_quote: dict[str, dict] = {}
        self.connected: bool = False
        self.last_error: str | None = None

    def push_tick(self, symbol: str, price: float, ts: float | None = None):
        now_ts = ts if ts is not None else time.time()
        minute_ts = int(now_ts // 60) * 60

        self.last_quote[symbol] = {
            "symbol": symbol,
            "price": price,
            "ts": now_ts,
        }

        cur = self.current_candle.get(symbol)
        if cur is None:
            self.current_candle[symbol] = {
                "minute": minute_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
            }
            return

        if minute_ts > cur["minute"]:
            # Закрываем прошлую 1m-свечу и кладём в буфер из 20 свечей
            self.closed_candles[symbol].append({
                "open": round(cur["open"], 6),
                "high": round(cur["high"], 6),
                "low": round(cur["low"], 6),
                "close": round(cur["close"], 6),
                "time": cur["minute"],
            })
            self.current_candle[symbol] = {
                "minute": minute_ts,
                "open": price,
                "high": price,
                "low": price,
                "close": price,
            }
        else:
            cur["high"] = max(cur["high"], price)
            cur["low"] = min(cur["low"], price)
            cur["close"] = price

    def get_candles20(self, symbol: str) -> list[dict]:
        items = list(self.closed_candles[symbol])
        cur = self.current_candle.get(symbol)
        if cur is not None:
            items.append({
                "open": round(cur["open"], 6),
                "high": round(cur["high"], 6),
                "low": round(cur["low"], 6),
                "close": round(cur["close"], 6),
                "time": cur["minute"],
            })
        return items[-20:]


market_store = LiveMarket1mStore()


async def quote_stream_worker(stop_event: asyncio.Event):
    """
    Фоновый поток подключения к демо-счёту по PO_DEMO_TOKEN.
    Разбирает входящие тики и складывает их в LiveMarket1mStore для 1m-свечей.
    """
    if not PO_DEMO_TOKEN:
        market_store.last_error = "Не задан PO_DEMO_TOKEN в переменных окружения Render"
        logging.warning(market_store.last_error)
        return

    if not PO_WS_URL:
        market_store.last_error = "Не задан PO_WS_URL потока котировок"
        logging.warning(market_store.last_error)
        return

    while not stop_event.is_set():
        try:
            async with websockets.connect(PO_WS_URL, ping_interval=20, ping_timeout=20) as ws:
                # Отправка авторизационного токена демо-счёта
                auth_payload = {
                    "token": PO_DEMO_TOKEN,
                    "isDemo": 1,
                }
                if PO_UID:
                    auth_payload["uid"] = PO_UID

                await ws.send(json.dumps(auth_payload))
                market_store.connected = True
                market_store.last_error = None
                logging.info("Подключено к живому потоку котировок демо-счёта")

                async for raw_msg in ws:
                    if stop_event.is_set():
                        break
                    try:
                        data = json.loads(raw_msg)
                    except Exception:
                        continue

                    # Ожидаемый формат тика: {"symbol": "EURUSD_otc", "price": 1.08421, "ts": 1733400000}
                    # При необходимости адаптируй ключи под точный формат сообщений твоего сокета
                    symbol = data.get("symbol") or data.get("asset")
                    price = data.get("price") or data.get("close") or data.get("rate")
                    ts = data.get("ts") or data.get("time")

                    if symbol and price is not None:
                        market_store.push_tick(
                            symbol=str(symbol),
                            price=float(price),
                            ts=float(ts) if ts is not None else None,
                        )
        except asyncio.CancelledError:
            break
        except Exception as exc:
            market_store.connected = False
            market_store.last_error = str(exc)
            logging.warning("Поток котировок отключился (%s), повтор через 5 сек...", exc)
            await asyncio.sleep(5)


def simulate_next_5_candles(candles20: list[dict], simulations: int = 400):
    returns = [
        candles20[i]["close"] - candles20[i - 1]["close"]
        for i in range(1, len(candles20))
    ]
    mean = sum(returns) / max(len(returns), 1)
    var = sum((r - mean) ** 2 for r in returns) / max(len(returns), 1)
    std = math.sqrt(var) if var > 0 else 0.0002

    last_close = candles20[-1]["close"]
    up_hits = 0
    step_sums = [0.0] * 5

    for _ in range(simulations):
        p = last_close
        for step in range(5):
            z = (random.random() + random.random() + random.random() - 1.5) * 1.6
            p += mean * 0.65 + z * std
            step_sums[step] += p
        if p > last_close:
            up_hits += 1

    up_prob = round((up_hits / simulations) * 100)
    down_prob = 100 - up_prob

    future5 = []
    prev = last_close
    for step in range(5):
        close = step_sums[step] / simulations
        open_p = prev
        high = max(open_p, close) + std * 0.45
        low = min(open_p, close) - std * 0.45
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

    if update.effective_chat.type != "private":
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
        "ws_connected": market_store.connected,
        "last_error": market_store.last_error,
        "timeframe": "1m",
    })


async def predict_endpoint(request: Request):
    symbol = request.query_params.get("symbol", "EURUSD_otc").strip()
    tf = request.query_params.get("tf", "1m").strip()

    if tf != "1m":
        return JSONResponse(
            {"error": "Поддерживается только таймфрейм 1m"},
            status_code=400,
        )

    candles20 = market_store.get_candles20(symbol)
    if len(candles20) < 2:
        return JSONResponse(
            {
                "live": False,
                "symbol": symbol,
                "tf": "1m",
                "candles_count": len(candles20),
                "last_quote": market_store.last_quote.get(symbol),
                "error": market_store.last_error or "Ожидаю живые тики 1m по выбранной паре",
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
        "lastQuote": market_store.last_quote.get(symbol),
        "live": True,
    })


def build_asgi_app(ptb_app: Application, webhook_secret: str):
    async def telegram_webhook(request: Request):
        secret_header = request.headers.get("X-Telegram-Bot-Api-Secret-Token")
        if webhook_secret and secret_header != webhook_secret:
            return Response(status_code=403)

        data = await request.json()
        update = Update.de_json(data, ptb_app.bot)
        await ptb_app.update_queue.put(update)
        return Response(status_code=200)

    starlette_app = Starlette(
        routes=[
            Route("/telegram", telegram_webhook, methods=["POST"]),
            Route("/health", health_endpoint, methods=["GET"]),
            Route("/api/predict", predict_endpoint, methods=["GET"]),
        ]
    )

    starlette_app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "POST", "OPTIONS"],
        allow_headers=["*"],
    )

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
            yield
            stop_event.set()
            stream_task.cancel()
            await ptb_app.stop()

    starlette_app.router.lifespan_context = lifespan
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
