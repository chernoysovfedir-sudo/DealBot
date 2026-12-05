
import os
import logging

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

TOKEN = os.getenv("BOT_TOKEN")

WEBAPP_URL = os.getenv(
    "WEBAPP_URL",
    "https://chernoysovfedir-sudo.github.io/DealBot/"
)

BANNER = Path(__file__).resolve().parent / "banner.jpg"


async def start(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE
):

    message = update.effective_message

    if message is None:
        return

    keyboard = [
        [
            InlineKeyboardButton(
                text="🚀 Открыть DealBot",
                web_app=WebAppInfo(
                    url=WEBAPP_URL
                )
            )
        ]
    ]

    markup = InlineKeyboardMarkup(keyboard)

    text = (
        "🤖 <b>Добро пожаловать в DealBot AI!</b>\n\n"
        "🧠 Интеллектуальная платформа "
        "для изучения рынка.\n\n"
        "📊 Статистика учебных анализов\n"
        "📈 Современный интерфейс\n"
        "⚡ Удобное управление\n\n"
        "Нажми кнопку ниже, чтобы открыть "
        "приложение."
    )

    if BANNER.is_file():

        with BANNER.open("rb") as photo:

            await message.reply_photo(
                photo=photo,
                caption=text,
                parse_mode="HTML",
                reply_markup=markup
            )

    else:

        await message.reply_text(
            text=text,
            parse_mode="HTML",
            reply_markup=markup
        )


def main():

    if not TOKEN:
        raise RuntimeError(
            "Не задана переменная BOT_TOKEN"
        )

    application = (
        Application.builder()
        .token(TOKEN)
        .build()
    )

    application.add_handler(
        CommandHandler("start", start)
    )

    print("DealBot AI запущен!")

    application.run_polling()


if __name__ == "__main__":
    main()
