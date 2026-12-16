import asyncio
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
history = collections.deque(maxlen=20)
market = {"connected": False, "last_trade": 0, "buys": 0, "sells": 0, "buyers": 0}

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
                market["connected"] = authenticated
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
                    market.update(last_trade=time.time(), buys=buys, sells=sells, buyers=buyers, mint=mint, windows={str(k): dict(buys=v[0], sells=v[1], buyers=v[2]) for k,v in windows.items()}, large_buys=sum(1 for x in q if x[1]=="buy" and x[2]>=1), large_sells=sum(1 for x in q if x[1]=="sell" and x[2]>=1), score=round(100*(0.4*min(buyers/5,1)+0.3*min(buys/2,1)+0.3*buys/max(buys+sells,0.000001)),1))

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

                        position.update(value=value, pnl=pnl, pct=pct, price=price)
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

                            history.appendleft(dict(mint=mint, reason=reason, pnl=pnl, pct=pct, timestamp=time.time()))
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
                                "peak": -100, "value": qty*price*(1-SLIPPAGE)*(1-FEE), "price": price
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
            market["connected"] = False
            log("Disconnected", type(exc).__name__)

        await asyncio.sleep(delay)
        delay = min(delay*2, 120)

import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit
STARTED = time.time()
import urllib.request
wallet = {"balance": None, "status": "waiting", "updated": None}
def wallet_loop():
    address = os.getenv("WALLET_ADDRESS", "").strip()
    if not address:
        wallet["status"] = "not configured"
        return
    while True:
        for endpoint in (os.getenv("SOLANA_RPC_URL", "").strip(), "https://api.mainnet-beta.solana.com", "https://solana-rpc.publicnode.com", "https://rpc.ankr.com/solana"):
            if not endpoint:
                continue
            try:
                payload = json.dumps({"jsonrpc":"2.0","id":1,"method":"getBalance","params":[address,{"commitment":"confirmed"}]}).encode()
                req = urllib.request.Request(endpoint, data=payload, headers={"Content-Type":"application/json","User-Agent":"S-NEX/5.3"})
                with urllib.request.urlopen(req, timeout=8) as response:
                    result = json.load(response)
                balance = result["result"]["value"]
                if not isinstance(balance, int) or balance < 0:
                    raise ValueError("Invalid balance")
                wallet.update(balance=balance/1e9,status="ok",updated=time.time())
                break
            except Exception as exc:
                log("WALLET RPC", type(exc).__name__)
        else:
            wallet["status"] = "RPC unavailable"
        time.sleep(30)

PAGE = """<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>S NEX</title><style>
*{box-sizing:border-box}body{margin:0;background:#101827;color:#f1f5f9;font:16px system-ui}main{max-width:780px;margin:auto;padding:18px}h1{font-size:24px;margin:0}p{color:#b8c5d6;margin:8px 0}section,details{background:#1b2638;border-radius:12px;padding:16px;margin:12px 0}h2{font-size:16px;margin:0 0 8px;color:#b8c5d6}strong{font-size:30px;display:block}small{color:#b8c5d6}.green{color:#51e2a8}.red{color:#ff8794}.grid{display:grid;grid-template-columns:1fr 1fr;gap:12px}.grid section{margin:0}.row{display:flex;justify-content:space-between;gap:10px;padding:8px 0;border-bottom:1px solid #344155}.row span:last-child{text-align:right;overflow-wrap:anywhere}summary{cursor:pointer;font-weight:600}pre{white-space:pre-wrap;overflow-wrap:anywhere;font:14px system-ui}@media(max-width:480px){.grid{grid-template-columns:1fr}}
</style><main><h1>S NEX PUMP AI</h1><p id="status">Bağlanıyor...</p><div class="grid"><section><h2>GERÇEK PARAM</h2><strong id="real">—</strong><small id="walletStatus">Sadece bakiye takibi</small></section><section><h2>DENEME KASAM</h2><strong id="paper">—</strong><small>Başlangıç: 1 SOL · Sanal para</small></section></div><section><h2>TOPLAM SANAL KÂR / ZARAR</h2><strong id="pnl">—</strong><p id="counts"></p></section><section><h2>ŞU ANKİ İŞLEM</h2><strong id="action">Bekleniyor</strong><div id="position"></div></section><section><h2>SON İŞLEMLER</h2><div id="history">Henüz veri yok</div></section><details><summary>Detaylı piyasa analizi</summary><pre id="market"></pre></details><details><summary>Sistem bilgileri</summary><p id="system"></p><p>Gerçek emirler kapalı. Sanal geçmiş yeniden başlatmada silinebilir. Panel herkese açık.</p></details></main><script>
const e=id=>document.getElementById(id),sol=n=>n==null?'—':Number(n).toFixed(4)+' SOL';
function rows(id,items){e(id).replaceChildren(...items.map(([k,v])=>{const a=document.createElement('div'),b=document.createElement('span'),c=document.createElement('span');a.className='row';b.textContent=k;c.textContent=v;a.append(b,c);return a}))}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error();const d=await r.json(),p=d.position,m=d.market,w=d.wallet||{},total=d.cash+(p?p.value:0),profit=total-d.initial;
e('status').textContent=m.connected?'● Bot çalışıyor · Sanal işlem modu':'● Piyasa bağlantısı bekleniyor';e('status').className=m.connected?'green':'red';e('real').textContent=sol(w.balance);e('walletStatus').textContent=({'ok':'Sadece izleme · '+new Date(w.updated*1000).toLocaleTimeString(),'RPC unavailable':'Bakiye güncellenemedi; varsa son bilinen değer','not configured':'Cüzdan ayarı eksik','waiting':'Bakiye sorgulanıyor'})[w.status]||'Bakiye bekleniyor';e('paper').textContent=sol(total);e('pnl').textContent=(profit>0?'+':'')+sol(profit);e('pnl').className=profit>=0?'green':'red';e('counts').textContent='Kapanan: '+d.closed+' · Kârlı: '+d.wins+' · Diğer: '+(d.closed-d.wins);e('action').textContent=p?'Sanal pozisyon açık':'Alım fırsatı bekleniyor';rows('position',p?[['Yatırılan',sol(p.cost)],['Tahmini değer',sol(p.value)],['Kâr / zarar',((p.value/p.cost-1)*100).toFixed(2)+'%'],['Token',p.mint]]:[]);rows('history',d.history.length?d.history.slice(0,5).map(x=>[new Date(x.timestamp*1000).toLocaleTimeString()+' · '+x.mint.slice(0,6)+'…',sol(x.pnl)]):[['Henüz kapanan işlem yok','']]);e('market').textContent='Fırsat puanı: '+(m.score??'—')+String.fromCharCode(10)+Object.entries(m.windows||{}).map(([s,v])=>s+' sn: alış '+sol(v.buys)+' / satış '+sol(v.sells)+' / alıcı '+v.buyers).join(String.fromCharCode(10));e('system').textContent='V5.3 · Çalışma süresi: '+Math.floor(d.uptime/60)+' dk · Son veri: '+(m.last_trade?Math.max(0,Math.floor(Date.now()/1000-m.last_trade))+' sn önce':'yok')+' · Nakit: '+sol(d.cash);
}catch(err){e('status').textContent='Bağlantı kesildi · Ekrandaki değerler eski olabilir';e('status').className='red'}finally{setTimeout(refresh,1000)}}refresh();
</script></html>"""
class Dashboard(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/api/status":
            body = json.dumps(dict(wallet=wallet.copy(),initial=INITIAL,cash=cash,realized=realized,closed=closed,wins=wins,position=position.copy() if position else None,market=market.copy(),history=list(history),uptime=int(time.time()-STARTED))).encode()
            kind = "application/json"
        elif path in ("/", "/dashboard", "/index.html", ""):
            body = PAGE.encode()
            kind = "text/html; charset=utf-8"
        else:
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header("Content-Type",kind)
        self.send_header("Cache-Control","no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)
    def log_message(self,*args):
        pass

if __name__ == "__main__":
    if not KEY or os.getenv("TRADING_MODE") != "paper":
        raise SystemExit("PAPER MODE REQUIRED")
    server = ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","8080"))),Dashboard)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    threading.Thread(target=wallet_loop,daemon=True).start()
    log("V5 DASHBOARD READY")
    asyncio.run(run())
