import os
import json
import logging
from pathlib import Path
from contextlib import asynccontextmanager

import httpx
import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.routing import Route

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    WebAppInfo,
)
from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes,
)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO,
)

TOKEN = os.getenv("BOT_TOKEN", "").strip()
WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/",
).strip()
PORT = int(os.getenv("PORT", "10000"))

# Подключение к реальному графику / демо-счёту (FX + OTC)
DEMO_FEED_URL = os.getenv("DEMO_FEED_URL", "").strip()
DEMO_TOKEN = os.getenv("DEMO_TOKEN", "").strip()
CANDLES_FEED_URL = os.getenv("CANDLES_FEED_URL", "").strip()

OPENAI_API_KEY = os.getenv("OPENAI_API_KEY", "").strip()
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4.1-mini").strip()

BASE_DIR = Path(__file__).resolve().parent
START_BANNER = BASE_DIR / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"
BANNER_BYTES: bytes | None = START_BANNER.read_bytes() if START_BANNER.exists() else None


async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                text="🚀 Открыть DealBot",
                web_app=WebAppInfo(url=WEBAPP_URL),
            )
        ]
    ])

    caption = (
        "🤖 DealBot запущен!\n\n"
        "Нажми кнопку ниже, чтобы открыть панель анализа (50 свечей 1m, 500 коридоров и ИИ)."
    )

    if not update.effective_message:
        return

    if BANNER_BYTES:
        await update.effective_message.reply_photo(
            photo=BANNER_BYTES,
            caption=caption,
            reply_markup=keyboard,
        )
    else:
        await update.effective_message.reply_text(
            text=caption,
            reply_markup=keyboard,
        )


async def error_handler(update, context):
    logging.error("Ошибка Telegram: %s", context.error)


async def root(request: Request):
    feed_url = DEMO_FEED_URL or CANDLES_FEED_URL
    return JSONResponse({
        "status": "online",
        "service": "DealBot",
        "demo_mode": bool(DEMO_FEED_URL),
        "demo_token_set": bool(DEMO_TOKEN),
        "feed_configured": bool(feed_url),
        "ai_configured": bool(OPENAI_API_KEY),
    })


async def health(request: Request):
    return JSONResponse({"ok": True})


def _extract_candles_list(payload) -> list[dict]:
    if isinstance(payload, dict):
        if isinstance(payload.get("candles"), list):
            return payload["candles"]
        if isinstance(payload.get("data"), list):
            return payload["data"]
    if isinstance(payload, list):
        return payload
    return []


async def api_candles(request: Request):
    symbol = (request.query_params.get("symbol") or "EURUSD_otc").strip()
    try:
        limit = min(max(int(request.query_params.get("limit", "50")), 1), 100)
    except ValueError:
        limit = 50

    feed_url = DEMO_FEED_URL or CANDLES_FEED_URL
    if not feed_url:
        return JSONResponse({
            "symbol": symbol,
            "timeframe": "1m",
            "source": "unconfigured",
            "live": False,
            "candles": [],
        })

    headers = {}
    params = {"symbol": symbol, "timeframe": "1m", "limit": limit}

    if DEMO_TOKEN:
        headers["Authorization"] = f"Bearer {DEMO_TOKEN}"
        headers["X-Demo-Token"] = DEMO_TOKEN
        params["token"] = DEMO_TOKEN

    try:
        async with httpx.AsyncClient(timeout=8.0) as client:
            resp = await client.get(
                feed_url,
                params=params,
                headers=headers,
            )
            resp.raise_for_status()
            payload = resp.json()

        raw_candles = _extract_candles_list(payload)
        cleaned = []
        for c in raw_candles:
            if not isinstance(c, dict):
                continue
            try:
                o = float(c["open"])
                h = float(c["high"])
                l = float(c["low"])
                cl = float(c["close"])
            except (KeyError, TypeError, ValueError):
                continue
            cleaned.append({
                "open": o,
                "high": h,
                "low": l,
                "close": cl,
                "time": c.get("time") or c.get("timestamp"),
            })

        cleaned = cleaned[-limit:]
        return JSONResponse({
            "symbol": symbol,
            "timeframe": "1m",
            "source": "demo" if DEMO_FEED_URL else "feed",
            "live": len(cleaned) > 0,
            "candles": cleaned,
        })
    except Exception as exc:
        logging.warning("Ошибка потока реальных свечей для %s: %s", symbol, exc)
        return JSONResponse({
            "symbol": symbol,
            "timeframe": "1m",
            "source": "demo" if DEMO_FEED_URL else "feed",
            "live": False,
            "candles": [],
        })


def _fallback_action(indicators: dict, forecast: dict) -> str:
    total_vote = int(indicators.get("totalVote", 0) or 0)
    up_pct = int(forecast.get("upPct", 50) or 50)
    down_pct = int(forecast.get("downPct", 50) or 50)
    score = total_vote * 0.45 + (up_pct - down_pct) * 0.04
    return "КУПИТЬ" if score >= 0 else "ПРОДАТЬ"


async def api_ai_signal(request: Request):
    try:
        data = await request.json()
    except Exception:
        return JSONResponse({"error": "invalid_json"}, status_code=400)

    symbol = str(data.get("symbol") or "").strip()
    candles = data.get("candles") if isinstance(data.get("candles"), list) else []
    candles = candles[-50:]
    forecast = data.get("forecast") if isinstance(data.get("forecast"), dict) else {}
    indicators = data.get("indicators") if isinstance(data.get("indicators"), dict) else {}

    if not candles:
        return JSONResponse({"error": "no_candles"}, status_code=400)

    action = _fallback_action(indicators, forecast)
    up_pct = int(forecast.get("upPct", 50) or 50)
    down_pct = int(forecast.get("downPct", 50) or 50)
    level_pct = float(forecast.get("levelPct", 50) or 50)
    total_vote = int(indicators.get("totalVote", 0) or 0)

    reason = (
        f"Свод по {len(candles)} свечам (1m): 5 индикаторов ({total_vote:+d}/5) "
        f"и {forecast.get('corridorsCount', 500)} коридоров на 3 свечи "
        f"(ВВЕРХ {up_pct}% / ВНИЗ {down_pct}%), уровень {level_pct:.0f}%."
    )

    if not OPENAI_API_KEY:
        return JSONResponse({
            "symbol": symbol,
            "source": "formula",
            "action": action,
            "reason": reason,
        })

    prompt = (
        f"Таймфрейм: 1m. Пара: {symbol}. Проанализировано свечей назад: {len(candles)}.\n"
        f"5 индикаторов: EMA5={indicators.get('ema5')}, EMA13={indicators.get('ema13')} (голос {indicators.get('emaVote')}); "
        f"RSI(7)={indicators.get('rsi')} (голос {indicators.get('rsiVote')}); "
        f"Stochastic(5)={indicators.get('stoch')}% (голос {indicators.get('stochVote')}); "
        f"Bollinger(10,2)={indicators.get('bbPos')}% (голос {indicators.get('bbVote')}); "
        f"Momentum/ATR(5)={indicators.get('momStrength')} (голос {indicators.get('momVote')}). "
        f"Итоговый голос индикаторов: {total_vote:+d}/5.\n"
        f"Коридоры по {len(candles)} реальным свечам ({forecast.get('corridorsCount', 500)} сценариев на 3 свечи вперёд): "
        f"ВВЕРХ {up_pct}%, ВНИЗ {down_pct}%, коридор {forecast.get('low3')}..{forecast.get('high3')}.\n"
        f"Уровень свечей в диапазоне {len(candles)} свечей: {level_pct:.1f}% ({forecast.get('zoneLabel')}).\n"
        "Сверь все 5 индикаторов, 500 коридоров на 3 свечи и уровень свечей. "
        "Выбери наиболее вероятный ответ — строго КУПИТЬ или ПРОДАТЬ. "
        "Верни строго JSON без markdown: {\"action\": \"КУПИТЬ\" или \"ПРОДАТЬ\", \"reason\": \"1 короткое предложение на русском\"}."
    )

    try:
        async with httpx.AsyncClient(timeout=12.0) as client:
            resp = await client.post(
                "https://api.openai.com/v1/responses",
                headers={
                    "Authorization": f"Bearer {OPENAI_API_KEY}",
                    "Content-Type": "application/json",
                },
                json={
                    "model": OPENAI_MODEL,
                    "input": prompt,
                },
            )
            resp.raise_for_status()
            out = resp.json()
            raw = (
                str(out.get("output_text") or "")
                .strip()
                .removeprefix("```json")
                .removesuffix("```")
                .strip()
            )
            parsed = json.loads(raw)
            ai_act = str(parsed.get("action") or "").strip().upper()
            if ai_act.startswith("КУП"):
                action = "КУПИТЬ"
            elif ai_act.startswith("ПРОД"):
                action = "ПРОДАТЬ"
            ai_reason = str(parsed.get("reason") or "").strip()
            return JSONResponse({
                "symbol": symbol,
                "source": "ai",
                "action": action,
                "reason": ai_reason or reason,
            })
    except Exception as exc:
        logging.warning("Ошибка ИИ-сверки: %s", exc)
        return JSONResponse({
            "symbol": symbol,
            "source": "formula",
            "action": action,
            "reason": reason,
        })


@asynccontextmanager
async def lifespan(app):
    telegram_app = None

    if TOKEN:
        telegram_app = Application.builder().token(TOKEN).build()
        telegram_app.add_handler(CommandHandler("start", start))
        telegram_app.add_error_handler(error_handler)

        await telegram_app.initialize()
        await telegram_app.start()

        try:
            if telegram_app.updater:
                await telegram_app.updater.start_polling(drop_pending_updates=True)
        except Exception:
            await telegram_app.stop()
            await telegram_app.shutdown()
            raise

        logging.info("DealBot запущен")
    else:
        logging.warning("BOT_TOKEN не задан")

    try:
        yield
    finally:
        if telegram_app:
            try:
                if telegram_app.updater and telegram_app.updater.running:
                    await telegram_app.updater.stop()
            except Exception:
                pass
            try:
                await telegram_app.stop()
            except Exception:
                pass
            try:
                await telegram_app.shutdown()
            except Exception:
                pass


web_app = Starlette(
    routes=[
        Route("/", root),
        Route("/health", health),
        Route("/api/candles", api_candles, methods=["GET"]),
        Route("/api/ai-signal", api_ai_signal, methods=["POST"]),
    ],
    lifespan=lifespan,
)


if __name__ == "__main__":
    uvicorn.run(
        web_app,
        host="0.0.0.0",
        port=PORT,
        log_level="info",
    )
