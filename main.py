import asyncio, os, json, time, collections, math
import websockets
KEY=os.getenv("PUMPDEV_API_KEY","").strip()
SOL="So11111111111111111111111111111111111111112"
async def run():
    if not KEY or os.getenv("TRADING_MODE")!="paper":
        raise SystemExit("Missing key or paper mode")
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
                        if len(tracked)>=25:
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
