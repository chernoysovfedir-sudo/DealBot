from pathlib import Path
import asyncio
import json
import math
import os
import secrets

from starlette.applications import Starlette
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocketDisconnect

BASE = Path(__file__).resolve().parent
MAX_PLAYERS = 40
players = {}


async def home(request):
    return FileResponse(BASE / "index.html")


async def health(request):
    return JSONResponse({
        "status": "ok",
        "players": len(players),
        "capacity": MAX_PLAYERS
    })


async def socket(ws):
    await ws.accept()

    if len(players) >= MAX_PLAYERS:
        await ws.send_json({"type": "full"})
        await ws.close(code=1013)
        return

    pid = secrets.token_hex(8)
    used = {p["slot"] for p in players.values()}
    slot = next(i for i in range(MAX_PLAYERS) if i not in used)

    spawn = {
        "x": (slot % 5 - 2) * 3,
        "z": 950 + (slot // 5) * 3
    }

    players[pid] = {
        "id": pid,
        "slot": slot,
        **spawn,
        "y": 10,
        "yaw": 0,
        "moving": False,
        "running": False,
        "swimming": False,
        "grounded": True
    }

    try:
        await ws.send_json({
            "type": "welcome",
            "id": pid,
            "spawn": spawn
        })

        while True:
            msg = await asyncio.wait_for(
                ws.receive_text(), timeout=90
            )

            if len(msg) > 1024:
                await ws.close(code=1009)
                break

            try:
                data = json.loads(msg)

                if not isinstance(data, dict):
                    continue

                if data.get("type") != "state":
                    continue

                values = {
                    k: float(data[k])
                    for k in ("x", "y", "z", "yaw")
                }

                if not all(
                    math.isfinite(v)
                    for v in values.values()
                ):
                    continue

                values["x"] = max(
                    -1498, min(1498, values["x"])
                )

                values["z"] = max(
                    -1498, min(1498, values["z"])
                )

                values["y"] = max(
                    -30, min(200, values["y"])
                )

                values["yaw"] %= math.tau

                players[pid].update(
                    values,
                    **{
                        k: data.get(k) is True
                        for k in (
                            "moving",
                            "running",
                            "swimming",
                            "grounded"
                        )
                    }
                )

            except (
                KeyError,
                ValueError,
                TypeError,
                OverflowError
            ):
                continue

            await ws.send_json({
                "type": "world",
                "players": [
                    dict(p) for p in players.values()
                ]
            })

            await asyncio.sleep(0.035)

    except (
        WebSocketDisconnect,
        asyncio.TimeoutError,
        RuntimeError,
        OSError
    ):
        pass

    finally:
        players.pop(pid, None)


app = Starlette(routes=[
    Route("/", home),
    Route("/index.html", home),
    Route("/health", health),
    WebSocketRoute("/ws", socket)
])


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "8000")),
        ws_max_size=4096
    )
