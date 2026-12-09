import os, math, random, time, uuid
import uvicorn
from pathlib import Path
from starlette.applications import Starlette
from starlette.responses import FileResponse, JSONResponse
from starlette.routing import Route

players, world = {}, {}
rng = random.Random(2023)

recipes = {
    "axe": {"wood": 100, "stone": 50},
    "pickaxe": {"wood": 100, "stone": 50},
    "metal_axe": {"wood": 100, "metal": 25},
    "metal_pickaxe": {"wood": 100, "metal": 25},
    "foundation": {"wood": 100},
    "wall": {"wood": 50},
    "floor": {"wood": 50},
    "door": {"wood": 75},
    "furnace": {"stone": 100},
    "metal": {"ore": 2}
}

def spawn(kind, x, z, hp=1):
    i = uuid.uuid4().hex[:12]
    world[i] = dict(
        kind=kind, x=x, z=z, hp=hp
    )

for kind, amount in [
    ("tree", 220),
    ("rock", 100),
    ("ore", 60)
]:
    for _ in range(amount):
        a = rng.uniform(0, math.tau)
        r = rng.uniform(15, 135)
        spawn(kind, math.cos(a)*r,
              math.sin(a)*r, 5)

for x, z in [(-65,-45),(75,-30),(0,95),(-75,70)]:
    for n in range(8):
        spawn("crate", x+12+n%4*2,
              z+n//4*3)

async def home(request):
    return FileResponse(
        Path(__file__).with_name("index.html")
    )

async def join(request):
    i = uuid.uuid4().hex
    players[i] = dict(
        x=0, z=10, hp=100,
        food=100, water=100,
        inv={"wood":0,"stone":0,
             "ore":0,"scrap":0},
        learned=[],
        time=time.time(),
        action=0
    )
    return JSONResponse({"id":i})

def pay(inv, cost):
    if any(inv.get(k,0)<v for k,v in cost.items()):
        return False
    for k,v in cost.items():
        inv[k] -= v
    return True

async def sync(request):
    try:
        d = await request.json()
        uid = d["id"]
        p = players[uid]
        x, z = float(d["x"]), float(d["z"])
        if not all(math.isfinite(v) for v in (x,z)):
            raise ValueError()
    except Exception:
        return JSONResponse(
            {"error":"Reconnect"}, status_code=400
        )

    now = time.time()
    dt = min(2, now-p["time"])
    p["time"] = now
    p["x"] = max(-170,min(170,x))
    p["z"] = max(-170,min(170,z))
    p["food"] = max(0,p["food"]-dt*.025)
    p["water"] = max(0,p["water"]-dt*.04)

    if min(p["food"],p["water"]) == 0:
        p["hp"] -= dt

    if p["hp"] <= 0:
        p.update(x=0,z=10,hp=100,
                 food=100,water=100)

    inv = p["inv"]
    act = d.get("act") or {}
    kind = act.get("item","")
    msg = ""

    if act and now-p["action"]>.3:
        p["action"] = now
        cmd = act.get("type")

        if cmd == "gather":
            o = world.get(act.get("target"))
            if o and math.hypot(
                o["x"]-p["x"],o["z"]-p["z"]
            ) < 5 and o["kind"] in (
                "tree","rock","ore","crate"
            ):
                resource = {
                    "tree":"wood","rock":"stone",
                    "ore":"ore","crate":"scrap"
                }[o["kind"]]
                amount = 10
                if inv.get("axe") and resource=="wood":
                    amount=35
                if inv.get("pickaxe") and resource in ("ore","stone"):
                    amount=35
                if inv.get("metal_axe") and resource=="wood":
                    amount=60
                if inv.get("metal_pickaxe") and resource in ("ore","stone"):
                    amount=60
                inv[resource]=inv.get(resource,0)+amount
                o["hp"]-=1
                msg=f"+{amount} {resource}"
                if o["hp"]<=0:
                    del world[act["target"]]

        elif cmd == "research":
            if kind in ("metal_axe","metal_pickaxe"):
                if kind not in p["learned"] and pay(inv,{"scrap":250}):
                    p["learned"].append(kind)
                    msg="Изучено"

        elif cmd == "craft":
            allowed = (
                not kind.startswith("metal_")
                or kind in p["learned"]
            )
            if kind=="metal":
                allowed=bool(inv.get("furnace"))

            if allowed and kind in recipes and pay(inv,recipes[kind]):
                inv[kind]=inv.get(kind,0)+1
                msg="Создано: "+kind
            else:
                msg="Недостаточно ресурсов или не изучено"

        elif cmd == "build":
            if kind in ("foundation","wall","floor","door"):
                if pay(inv,{kind:1}):
                    spawn(kind,round(p["x"]/3)*3,
                          round(p["z"]/3)*3+3,100)
                    msg="Построено"

        elif cmd == "drink":
            if math.hypot(p["x"],p["z"])>125:
                p["water"]=100
        elif cmd == "eat":
            if pay(inv,{"food":1}):
                p["food"]=100
        elif cmd == "forage":
            if math.hypot(p["x"],p["z"])<125:
                inv["food"]=inv.get("food",0)+1

    for i in list(players):
        if now-players[i]["time"]>60:
            del players[i]

    return JSONResponse({
        "self":p,"world":world,"msg":msg,
        "players":{
            i:{"x":v["x"],"z":v["z"]}
            for i,v in players.items() if i!=uid
        }
    })

app=Starlette(routes=[
    Route("/",home),
    Route("/join",join,methods=["POST"]),
    Route("/sync",sync,methods=["POST"])
])

if __name__=="__main__":
    uvicorn.run(app,host="0.0.0.0",
                port=int(os.getenv("PORT",8000)))
