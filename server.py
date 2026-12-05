 
import os
import logging
import secrets

from pathlib import Path

from telegram import (
    Update,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    WebAppInfo
)

from telegram.ext import (
    Application,
    CommandHandler,
    ContextTypes
)

logging.basicConfig(
    format="%(asctime)s - %(levelname)s - %(message)s",
    level=logging.INFO
)

logging.getLogger("httpx").setLevel(logging.WARNING)

TOKEN = os.getenv("BOT_TOKEN")

WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/"
)

RENDER_URL = os.getenv(
    "RENDER_EXTERNAL_URL", ""
).rstrip("/")

PORT = int(os.getenv("PORT", "10000"))

BANNER = (
    Path(__file__).resolve().parent
    / "3e52bc51-61a3-45cd-a5da-b50c5e3f215b.png"
)


async def start(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE
):

    message = update.effective_message

    if message is None:
        return

    if update.effective_chat.type != "private":
        await message.reply_text(
            "Открой личный чат с ботом."
        )
        return

    keyboard = InlineKeyboardMarkup([
        [
            InlineKeyboardButton(
                text="🚀 Открыть DealBot",
                web_app=WebAppInfo(
                    url=WEBAPP_URL
                )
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
                reply_markup=keyboard
            )

    else:

        await message.reply_text(
            text=text,
            parse_mode="HTML",
            reply_markup=keyboard
        )


def main():

    if not TOKEN:
        raise RuntimeError(
            "Не задан BOT_TOKEN"
        )

    if not RENDER_URL:
        raise RuntimeError(
            "Не найден RENDER_EXTERNAL_URL"
        )

    app = (
        Application.builder()
        .token(TOKEN)
        .build()
    )

    app.add_handler(
        CommandHandler("start", start)
    )

    print("Запуск DealBot AI...", flush=True)

    app.run_webhook(
        listen="0.0.0.0",
        port=PORT,
        url_path="telegram",
        webhook_url=RENDER_URL + "/telegram",
        secret_token=secrets.token_urlsafe(32),
        bootstrap_retries=3
    )


if __name__ == "__main__":
    main()
