
from pathlib import Path

from starlette.applications import Starlette
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

BASE_DIR = Path(__file__).resolve().parent


async def homepage(request):
    return FileResponse(BASE_DIR / "index.html")


async def health(request):
    return JSONResponse({
        "status": "online",
        "game": "Rust Island 3D"
    })


app = Starlette(routes=[
    Route("/", homepage),
    Route("/health", health),
])
