import asyncio, os, json, time, collections, math
import websockets
KEY=os.getenv("PUMPDEV_API_KEY","").strip()
SOL="So11111111111111111111111111111111111111112"
async def run():
    if not KEY or os.getenv("TRADING_MODE")!="paper":
        raise SystemExit("Missing key or paper mode")import asyncio
import os
import json
import time
import collections
import math
import websockets

KEY = os.getenv("PUMPDEV_API_KEY", "").strip()
SOL = "So11111111111111111111111111111111111111112"

INITIAL = 1.0
ORDER = 0.05
FEE = 0.01
SLIPPAGE = 0.005

cash = INITIAL
position = None
closed = 0
wins = 0
realized = 0.0

def log(*args):
    print(*args, flush=True)

def positive(value):
    try:
        n = float(value)
        return n if math.isfinite(n) and n > 0 else 0
    except (ValueError, TypeError):
        return 0

async def run():
    global cash, position, closed, wins, realized

    if not KEY or os.getenv("TRADING_MODE") != "paper":
        raise SystemExit("PAPER MODE REQUIRED")

    log("S NEX PUMP AI V2")
    log("PAPER WALLET", cash, "SOL")
    delay = 5

    while True:
        tracked = {}
        seen = collections.OrderedDict()
        last_sub = 0
        trades = 0

        try:
            async with websockets.connect(
                "wss://pumpdev.io/ws",
                ping_interval=20
            ) as ws:

                async def send(method, **kw):
                    await ws.send(json.dumps(
                        dict(method=method, **kw)
                    ))

                await send("auth", key=KEY)

                async with asyncio.timeout(20):
                    while True:
                        e = json.loads(await ws.recv())
                        if e.get("type") == "auth":
                            authenticated = e.get("status") in (
                                "ok", "free"
                            )
                            break

                await send("subscribeNewToken")
                log("AUTH", authenticated)
                delay = 5

                if position and authenticated:
                    mint = position["mint"]
                    tracked[mint] = (
                        time.monotonic(),
                        collections.deque()
                    )
                    await send(
                        "subscribeTokenTrade",
                        keys=[mint]
                    )

                async for raw in ws:
                    try:
                        e = json.loads(raw)
                    except ValueError:
                        continue

                    now = time.monotonic()

                    if e.get("type"):
                        log("CONTROL", e.get("type"),
                            e.get("code", ""))

                        if e.get("type") == "auth":
                            authenticated = e.get("status") in (
                                "ok", "free"
                            )

                        if e.get("code") == "SUBSCRIPTION_LIMIT":
                            raise RuntimeError("Subscription limit")

                        continue

                    mint = e.get("mint")
                    kind = e.get("txType")

                    if not mint:
                        continue

                    if kind == "create":
                        log("NEW", mint)

                        if not authenticated or position:
                            continue

                        if mint in tracked or now-last_sub < 1:
                            continue

                        if tracked:
                            old = next(iter(tracked))

                            if now-tracked[old][0] < 30:
                                continue

                            await send(
                                "unsubscribeTokenTrade",
                                keys=[old]
                            )
                            del tracked[old]

                        tracked[mint] = (
                            now, collections.deque()
                        )

                        await send(
                            "subscribeTokenTrade",
                            keys=[mint]
                        )

                        last_sub = now
                        continue

                    if not authenticated:
                        continue

                    if kind not in ("buy", "sell"):
                        continue

                    if mint not in tracked:
                        continue

                    if e.get("quoteMint") != SOL:
                        continue

                    amount = positive(e.get("quoteAmount"))
                    tokens = positive(e.get("tokenAmount"))

                    if not amount or not tokens:
                        continue

                    price = amount / tokens

                    if not math.isfinite(price) or price <= 0:
                        continue

                    sig = e.get("signature")

                    if sig:
                        if sig in seen:
                            continue

                        seen[sig] = True

                        if len(seen) > 5000:
                            seen.popitem(last=False)

                    trades += 1

                    if trades == 1 or trades % 100 == 0:
                        log("TRADE DATA RECEIVED", trades)

                    q = tracked[mint][1]

                    q.append((
                        now, kind, amount,
                        e.get("traderPublicKey")
                    ))

                    while q and now-q[0][0] > 30:
                        q.popleft()

                    windows = {}

                    for seconds in (1, 3, 5, 10, 30):
                        rows = [
                            x for x in q
                            if now-x[0] <= seconds
                        ]

                        buys = sum(
                            x[2] for x in rows
                            if x[1] == "buy"
                        )

                        sells = sum(
                            x[2] for x in rows
                            if x[1] == "sell"
                        )

                        buyers = len({
                            x[3] for x in rows
                            if x[1] == "buy" and x[3]
                        })

                        windows[seconds] = (
                            buys, sells, buyers
                        )

                    buys, sells, buyers = windows[10]

                    if position and position["mint"] == mint:

                        value = (
                            position["qty"] * price
                            * (1-SLIPPAGE) * (1-FEE)
                        )

                        pnl = value-position["cost"]
                        pct = pnl/position["cost"]*100

                        position["peak"] = max(
                            position["peak"], pct
                        )

                        reason = None

                        if pct <= -5:
                            reason = "STOP LOSS"

                        elif (
                            position["peak"] >= 3
                            and pct <= position["peak"]-2
                        ):
                            reason = "TRAILING STOP"

                        elif sells > 2*max(buys, 0.1):
                            reason = "SELL PRESSURE"

                        log(
                            "OPEN POSITION",
                            mint,
                            "PNL", round(pct, 2),
                            "PEAK", round(position["peak"], 2)
                        )

                        if reason:
                            cash += value
                            realized += pnl
                            closed += 1
                            wins += int(pnl > 0)

                            log(
                                "PAPER SELL",
                                mint, reason,
                                "PNL SOL", round(pnl, 6),
                                "PNL %", round(pct, 2),
                                "CASH", round(cash, 6),
                                "CLOSED", closed,
                                "WINS", wins,
                                "TOTAL PNL", round(realized, 6)
                            )

                            position = None
                            q.clear()

                        continue

                    if position is None and cash >= ORDER:

                        if (
                            buyers >= 5
                            and buys >= 2
                            and buys >= 3*max(sells, 0.1)
                            and windows[3][0] > windows[3][1]
                        ):

                            entry = price*(1+SLIPPAGE)
                            qty = ORDER*(1-FEE)/entry

                            cash -= ORDER

                            position = {
                                "mint": mint,
                                "qty": qty,
                                "cost": ORDER,
                                "peak": -100
                            }

                            log(
                                "PAPER BUY",
                                mint,
                                "PRICE", price,
                                "BUYERS", buyers,
                                "BUY SOL", round(buys, 4),
                                "SELL SOL", round(sells, 4),
                                "CASH", round(cash, 6)
                            )

        except Exception as exc:
            log("Disconnected", type(exc).__name__)

        await asyncio.sleep(delay)
        delay = min(delay*2, 120)

if __name__ == "__main__":
    asyncio.run(run())
    delay=5
    while True:
        tracked={}
        try:
            async with websockets.connect("wss://pumpdev.io/ws",ping_interval=20) as ws:
                async def send(method, **kw):
                    await ws.send(json.dumps(dict(method=method,**kw)))
                await send("auth",key=KEY)
                async with asyncio.timeout(20):
                    while True:
                        e=json.loads(await ws.recv())
                        if e.get("type")=="auth":
                            status=e.get("status")
                            reason=e.get("reason")
                            safe_reason=reason if reason in ("connection_limit","invalid_key","expired","revoked","missing_key","invalid","expired_key") else "unspecified"
                            print("AUTH RESULT",status if status in ("ok","free","error") else "unknown",safe_reason,flush=True)
                            authenticated=status in ("ok","free")
                            break
                await send("subscribeNewToken")
                print("AUTH OK | PAPER MONITOR" if authenticated else "LAUNCH ONLY | KEY NOT ACCEPTED",flush=True)
                delay=5
                last_sub=0
                trade_count=0
                async for raw in ws:
                    try: e=json.loads(raw)
                    except ValueError: continue
                    now=time.monotonic()
                    if e.get("type"):
                        print("CONTROL",e.get("type"),e.get("code",""),flush=True)
                        if e.get("type")=="auth" and e.get("status") not in ("ok","free"):
                            authenticated=False
                            print("AUTH DOWNGRADE | LAUNCH ONLY",flush=True)
                        continue
                    mint=e.get("mint")
                    kind=e.get("txType")
                    if not mint: continue
                    if kind=="create":
                        print("NEW",mint,flush=True)
                        if not authenticated or mint in tracked or now-last_sub<1: continue
                        if len(tracked)>=1:
                            old=next(iter(tracked))
                            if now-tracked[old][0]<30: continue
                            await send("unsubscribeTokenTrade",keys=[old])
                            del tracked[old]
                        tracked[mint]=(now,collections.deque())
                        await send("subscribeTokenTrade",keys=[mint])
                        last_sub=now
                    elif kind in ("buy","sell") and mint in tracked and e.get("quoteMint")==SOL:
                        trade_count+=1; print("TRADE FIELDS", sorted(e.keys()), flush=True) if trade_count==1 else None
                        if trade_count==1 or trade_count%100==0:
                            print("TRADE DATA RECEIVED",trade_count,flush=True)
                        q=tracked[mint][1]
                        try: amount=float(e.get("quoteAmount") or 0)
                        except (ValueError,TypeError): continue
                        if not math.isfinite(amount) or amount<=0: continue
                        q.append((now,kind,amount,e.get("traderPublicKey")))
                        while q and now-q[0][0]>10: q.popleft()
                        buys=sum(x[2] for x in q if x[1]=="buy")
                        sells=sum(x[2] for x in q if x[1]=="sell")
                        wallets=len({x[3] for x in q if x[1]=="buy" and x[3]})
                        if wallets>=5 and buys>=2 and buys>=3*max(sells,0.1):
                            print("PAPER SIGNAL",mint,round(buys,3),round(sells,3),wallets,flush=True)
        except Exception as exc:
            print("Disconnected:",type(exc).__name__,flush=True)
        await asyncio.sleep(delay)
        delay=min(delay*2,120)
if __name__=="__main__":
    asyncio.run(run())
