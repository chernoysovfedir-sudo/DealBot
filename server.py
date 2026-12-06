import os
import logging
import uvicorn

from pathlib import Path
from contextlib import asynccontextmanager

from starlette.applications import Starlette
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
    "https://chernoysovfedir-sudo.github.io/DealBot/"
).strip()

PORT = int(os.getenv("PORT", "10000"))

BASE_DIR = Path(__file__).resolve().parent
START_BANNER = BASE_DIR / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"


async def start(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE
):
    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                text="🚀 Открыть DealBot",
                web_app=WebAppInfo(url=WEBAPP_URL)
            )
        ]
    ])

    caption = (
        "🤖 Добро пожаловать в DealBot!\n\n"
        "Нажми кнопку ниже, чтобы открыть платформу."
    )

    if not update.effective_message:
        return

    if START_BANNER.exists():
        with START_BANNER.open("rb") as photo:
            await update.effective_message.reply_photo(
                photo=photo,
                caption=caption,
                reply_markup=keyboard
            )
    else:
        await update.effective_message.reply_text(
            text=caption,
            reply_markup=keyboard
        )


async def error_handler(update, context):
    logging.error("Ошибка Telegram: %s", context.error)


async def root(request):
    return JSONResponse({
        "status": "online",
        "service": "DealBot"
    })


async def health(request):
    return JSONResponse({"ok": True})


@asynccontextmanager
async def lifespan(app):
    telegram_app = None

    if TOKEN:
        telegram_app = (
            Application.builder()
            .token(TOKEN)
            .build()
        )

        telegram_app.add_handler(
            CommandHandler("start", start)
        )

        telegram_app.add_error_handler(
            error_handler
        )

        await telegram_app.initialize()
        await telegram_app.start()

        try:
            if telegram_app.updater:
                await telegram_app.updater.start_polling(
                    drop_pending_updates=True
                )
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
    ],
    lifespan=lifespan
)


if __name__ == "__main__":
    uvicorn.run(
        web_app,
        host="0.0.0.0",
        port=PORT,
        log_level="info"
    )
