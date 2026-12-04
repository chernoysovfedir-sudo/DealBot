import asyncio
import json
import os
from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import pandas as pd
import pandas_ta as ta
import websockets

app = FastAPI(title="DealBot API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

WS_URL = os.getenv(
    "WS_URL",
    "wss://demo-api-eu.po.market/socket.io/?EIO=4&transport=websocket",
)
AUTH_TOKEN = os.getenv("PO_AUTH_TOKEN", "kNc5tm16XN")
AUTH_BALANCE = int(os.getenv("PO_BALANCE", "50000"))
IS_FAST_HISTORY = os.getenv("PO_FAST_HISTORY", "true").lower() == "true"
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY", "").strip()

PAIR_CONFIG = {
    "EUR/USD": {"base": 1.0842, "step": 0.0003, "decimals": 5},
    "GBP/USD": {"base": 1.2715, "step": 0.00035, "decimals": 5},
    "USD/JPY": {"base": 151.42, "step": 0.04, "decimals": 2},
    "AUD/CAD": {"base": 0.9084, "step": 0.0003, "decimals": 5},
}

TF_SECONDS = {
    "15s": 15,
    "1m": 60,
    "3m": 180,
    "5m": 300,
}


class AuthTokenPayload(BaseModel):
    token: str
    balance: int = 50000
    is_fast_history: bool = True


def build_auth_payload(
    token: str | None = None,
    balance: int | None = None,
    is_fast_history: bool | None = None,
) -> str:
    payload = {
        "token": token if token is not None else AUTH_TOKEN,
        "balance": balance if balance is not None else AUTH_BALANCE,
        "isFastHistory": is_fast_history if is_fast_history is not None else IS_FAST_HISTORY,
    }
    return f'42{json.dumps(["auth", payload], separators=(",", ":"))}'


async def probe_ws_auth(token: str | None = None, timeout_sec: float = 3.5) -> dict:
    auth_msg = build_auth_payload(token=token)
    try:
        async with websockets.connect(
            WS_URL,
            origin="https://market-qx.trade",
            open_timeout=timeout_sec,
            close_timeout=timeout_sec,
        ) as ws:
            hello = await asyncio.wait_for(ws.recv(), timeout=timeout_sec)
            if isinstance(hello, str) and hello.startswith("0"):
                await ws.send("40")
                await asyncio.wait_for(ws.recv(), timeout=timeout_sec)

            await ws.send(auth_msg)
            reply = await asyncio.wait_for(ws.recv(), timeout=timeout_sec)
            return {
                "connected": True,
                "sent": auth_msg,
                "hello": hello,
                "reply": reply,
            }
    except Exception as exc:
        return {
            "connected": False,
            "sent": auth_msg,
            "error": str(exc),
        }


def build_candles(pair: str, tf: str, count: int = 120) -> list[dict]:
    cfg = PAIR_CONFIG.get(pair, PAIR_CONFIG["EUR/USD"])
    step_sec = TF_SECONDS.get(tf, 60)
    step = cfg["step"]
    decimals = cfg["decimals"]
    price = cfg["base"]
    now = int(pd.Timestamp.utcnow().timestamp())
    candles = []

    for i in range(count, 0, -1):
        wave = ((i * 11 % 13) - 6) * step * 0.28
        open_p = round(price, decimals)
        close_p = round(price + wave, decimals)
        high_p = round(max(open_p, close_p) + step * 0.55, decimals)
        low_p = round(min(open_p, close_p) - step * 0.55, decimals)
        candles.append(
            {
                "time": now - i * step_sec,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
            }
        )
        price = close_p

    return candles


def time_machine_probability(candles: list[dict], lookahead: int = 2) -> dict:
    """Машина времени: проверяет прошлые совпадения условий и оценивает вероятность BUY/SELL."""
    df = pd.DataFrame(candles).copy()
    df["rsi"] = ta.rsi(df["close"], length=14)
    df["ema_fast"] = ta.ema(df["close"], length=9)
    df["ema_slow"] = ta.ema(df["close"], length=21)

    if len(df) < 25:
        last_close = float(df["close"].iloc[-1])
        return {
            "direction": "BUY",
            "probability": 60,
            "samples": 0,
            "buy_win_rate": 50.0,
            "sell_win_rate": 50.0,
            "rsi": 50.0,
            "ema_fast": last_close,
            "ema_slow": last_close,
        }

    def regime_code(row) -> int:
        rsi_v = row["rsi"] if pd.notna(row["rsi"]) else 50.0
        ema_up = (row["ema_fast"] if pd.notna(row["ema_fast"]) else row["close"]) >= (
            row["ema_slow"] if pd.notna(row["ema_slow"]) else row["close"]
        )
        candle_up = row["close"] >= row["open"]
        rsi_zone = 0 if rsi_v < 35 else (2 if rsi_v > 65 else 1)
        return (1 if ema_up else 0) * 10 + (1 if candle_up else 0) * 3 + rsi_zone

    df["regime"] = df.apply(regime_code, axis=1)
    current_regime = int(df["regime"].iloc[-1])

    buy_hits = 0
    sell_hits = 0

    for idx in range(15, len(df) - lookahead):
        if int(df["regime"].iloc[idx]) == current_regime:
            entry_close = float(df["close"].iloc[idx])
            future_close = float(df["close"].iloc[idx + lookahead])
            if future_close > entry_close:
                buy_hits += 1
            elif future_close < entry_close:
                sell_hits += 1

    samples = buy_hits + sell_hits
    last = df.iloc[-1]
    rsi_val = float(last["rsi"]) if pd.notna(last["rsi"]) else 50.0
    ema_fast = float(last["ema_fast"]) if pd.notna(last["ema_fast"]) else float(last["close"])
    ema_slow = float(last["ema_slow"]) if pd.notna(last["ema_slow"]) else float(last["close"])

    if samples >= 3:
        buy_rate = (buy_hits / samples) * 100.0
        sell_rate = (sell_hits / samples) * 100.0
        if buy_rate >= sell_rate:
            direction = "BUY"
            prob = int(round(min(92.0, max(55.0, buy_rate))))
        else:
            direction = "SELL"
            prob = int(round(min(92.0, max(55.0, sell_rate))))
    else:
        is_buy = ema_fast >= ema_slow and rsi_val < 70
        direction = "BUY" if is_buy else "SELL"
        buy_rate = 62.0 if is_buy else 38.0
        sell_rate = 100.0 - buy_rate
        prob = 62

    return {
        "direction": direction,
        "probability": prob,
        "samples": samples,
        "buy_win_rate": round(buy_rate, 1),
        "sell_win_rate": round(sell_rate, 1),
        "rsi": round(rsi_val, 2),
        "ema_fast": round(ema_fast, 5),
        "ema_slow": round(ema_slow, 5),
    }


async def generate_ai_note(pair: str, tf: str, tm: dict) -> str:
    base_note = (
        f"История ({tm['samples']} совп.): BUY {tm['buy_win_rate']}% / SELL {tm['sell_win_rate']}%, "
        f"RSI {tm['rsi']}. Ручной вход по сигналу {tm['direction']}."
    )
    if not GEMINI_API_KEY:
        return base_note

    try:
        from google import genai

        client = genai.Client(api_key=GEMINI_API_KEY)
        prompt = (
            f"Ты ассистент ручного трейдера DealBot. Дай 1 короткую подсказку (до 20 слов) на русском: "
            f"пара {pair}, ТФ {tf}, сигнал {tm['direction']}, вероятность {tm['probability']}%, "
            f"совпадений {tm['samples']}, RSI={tm['rsi']}. Без гарантий и автоторговли."
        )
        resp = await asyncio.to_thread(
            client.models.generate_content,
            model="gemini-2.5-flash",
            contents=prompt,
        )
        text = (resp.text or "").strip()
        return text or base_note
    except Exception:
        return base_note


@app.get("/api/health")
def health():
    return {
        "status": "ok",
        "service": "DealBot",
        "mode": "manual_demo_analysis",
        "has_token": bool(AUTH_TOKEN),
        "balance": AUTH_BALANCE,
    }


@app.post("/api/auth-token")
def update_auth_token(data: AuthTokenPayload):
    global AUTH_TOKEN, AUTH_BALANCE, IS_FAST_HISTORY
    AUTH_TOKEN = data.token.strip()
    AUTH_BALANCE = data.balance
    IS_FAST_HISTORY = data.is_fast_history
    return {
        "status": "updated",
        "balance": AUTH_BALANCE,
        "isFastHistory": IS_FAST_HISTORY,
    }


@app.get("/api/ws-test")
async def ws_test(token: str | None = Query(None)):
    return await probe_ws_auth(token=token)


@app.get("/api/analyze")
async def analyze(
    pair: str = Query("EUR/USD"),
    tf: str = Query("1m"),
    token: str | None = Query(None),
):
    candles = build_candles(pair=pair, tf=tf, count=120)
    tm = time_machine_probability(candles=candles, lookahead=2)
    last_price = candles[-1]["close"]
    note = await generate_ai_note(pair=pair, tf=tf, tm=tm)

    return {
        "pair": pair,
        "tf": tf,
        "price": last_price,
        "direction": tm["direction"],
        "confidence": tm["probability"],
        "time_machine": {
            "samples": tm["samples"],
            "buy_win_rate": tm["buy_win_rate"],
            "sell_win_rate": tm["sell_win_rate"],
        },
        "note": note,
        "auth_payload_preview": build_auth_payload(token=token),
        "indicators": {
            "rsi": tm["rsi"],
            "ema_fast": tm["ema_fast"],
            "ema_slow": tm["ema_slow"],
        },
        "candles": candles,
    }
