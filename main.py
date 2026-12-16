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
        try:
            payload = json.dumps({"jsonrpc":"2.0","id":1,"method":"getBalance","params":[address,{"commitment":"confirmed"}]}).encode()
            req = urllib.request.Request("https://api.mainnet-beta.solana.com", data=payload, headers={"Content-Type":"application/json"})
            with urllib.request.urlopen(req, timeout=10) as response:
                result = json.load(response)
            wallet.update(balance=result["result"]["value"]/1e9,status="ok",updated=time.time())
        except Exception:
            wallet["status"] = "RPC unavailable"
        time.sleep(30)

PAGE = """<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>S NEX V5.1</title><style>
*{box-sizing:border-box}body{margin:0;background:#0a1020;color:#e8eef9;font:15px system-ui}main{max-width:1100px;margin:auto;padding:20px}header{display:flex;justify-content:space-between;align-items:center;flex-wrap:wrap}h1{font-size:26px;margin:0;color:#56e5b1}h2{font-size:17px;margin:0 0 14px}p{margin:8px 0;color:#aab9ce}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(240px,1fr));gap:12px}.card{background:#141e30;border:1px solid #28384e;border-radius:14px;padding:16px;margin:12px 0}.grid .card{margin:0}strong{font-size:27px;display:block;margin:8px 0}small{color:#aab9ce}.green{color:#56e5b1}.red{color:#ff8090}.amber{color:#ffd17a}.row{display:flex;justify-content:space-between;gap:12px;padding:8px 0;border-bottom:1px solid #28384e}.row span:last-child{text-align:right;overflow-wrap:anywhere}table{width:100%;border-collapse:collapse;font-size:13px}td,th{text-align:right;padding:9px 4px;border-bottom:1px solid #28384e}td:first-child,th:first-child{text-align:left}.badge{padding:6px 10px;border:1px solid #55647a;border-radius:20px;font-size:12px}progress{width:100%;accent-color:#56e5b1} .scroll{overflow-x:auto}
</style><main><header><h1>S NEX PUMP AI <small>V5.1</small></h1><span class="badge amber">GERÇEK EMİR KAPALI</span></header><p id="status">Sunucuya bağlanıyor...</p><div class="grid"><section class="card"><h2>01 · SANAL KASA</h2><small>Tahmini toplam varlık</small><strong id="equity">—</strong><div id="paper"></div></section><section class="card"><h2>02 · GERÇEK CÜZDAN</h2><small>Solana bakiyesi · yalnızca izleme</small><strong id="wallet">—</strong><p id="walletStatus"></p><small>Bu cüzdandan emir gönderilmez.</small></section><section class="card"><h2>03 · BOT DURUMU</h2><strong id="bot">—</strong><div id="stats"></div></section></div><section class="card"><h2>04 · Açık sanal işlem</h2><div id="pos">Bekleniyor</div></section><section class="card"><h2>05 · Canlı piyasa analizi</h2><div id="flow"></div><progress id="score" max="100" value="0"></progress><div class="scroll"><table><thead><tr><th>Süre</th><th>Alış SOL</th><th>Satış SOL</th><th>Alıcı</th></tr></thead><tbody id="windows"></tbody></table></div></section><section class="card"><h2>06 · Son 20 kapanan sanal işlem</h2><div id="hist"></div></section><p>Simülasyon verileri yeniden başlatmada sıfırlanabilir. Gerçek cüzdan bakiyesi herkese açık panelde gösterilir.</p></main><script>
const el=id=>document.getElementById(id),fmt=n=>n==null?'—':Number(n).toFixed(6),sol=n=>fmt(n)+' SOL';
function rows(id,items){el(id).replaceChildren(...items.map(([k,v])=>{const a=document.createElement('div');a.className='row';const b=document.createElement('span'),c=document.createElement('span');b.textContent=k;c.textContent=v;a.append(b,c);return a}))}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);const d=await r.json(),m=d.market,p=d.position,w=d.wallet||{},age=m.last_trade?Math.max(0,Math.floor(Date.now()/1000-m.last_trade)):null;
el('status').textContent='Panel bağlı · Son piyasa verisi: '+(age===null?'henüz yok':age+' sn önce');el('bot').textContent=m.connected?'Veri bağlantısı açık':'Bağlantı bekleniyor';el('bot').className=m.connected?'green':'amber';
el('equity').textContent=sol(d.cash+(p?p.value:0));rows('paper',[['Başlangıç',sol(d.initial)],['Nakit',sol(d.cash)],['İşlemdeki tahmini değer',sol(p?p.value:0)],['Gerçekleşen K/Z',sol(d.realized)]]);
el('wallet').textContent=w.balance==null?'—':sol(w.balance);el('walletStatus').textContent=({'ok':'Güncellendi','waiting':'Bakiye sorgulanıyor','not configured':'Cüzdan değişkeni eksik','RPC unavailable':'Solana bağlantısı yanıt vermedi; varsa son bilinen bakiye gösteriliyor'})[w.status]||'Cüzdan verisi bekleniyor';if(w.updated)el('walletStatus').textContent+=' · '+new Date(w.updated*1000).toLocaleTimeString();
rows('stats',[['Kapanan işlem',d.closed],['Kârlı / diğer',d.wins+' / '+(d.closed-d.wins)],['Başarı oranı',d.closed?(100*d.wins/d.closed).toFixed(1)+'%':'Henüz ölçülmedi'],['Çalışma süresi',Math.floor(d.uptime/60)+' dk']]);
rows('pos',p?[['Token',p.mint],['Maliyet',sol(p.cost)],['Tahmini değer',sol(p.value)],['Tahmini K/Z',sol(p.value-p.cost)],['Getiri',((p.value/p.cost-1)*100).toFixed(2)+'%']]:[['Durum','Alım koşulları bekleniyor']]);
rows('flow',[['Takip edilen token',m.mint||'—'],['Fırsat puanı',m.score==null?'—':m.score+'/100'],['Büyük alış / satış (≥1 SOL, 30 sn)',(m.large_buys??0)+' / '+(m.large_sells??0)]]);el('score').value=m.score||0;
el('windows').replaceChildren(...[1,3,5,10,30].map(s=>{const tr=document.createElement('tr'),v=(m.windows||{})[s]||{};for(const x of [s+' sn',fmt(v.buys),fmt(v.sells),v.buyers??'—']){const td=document.createElement('td');td.textContent=x;tr.append(td)}return tr}));
rows('hist',d.history.length?d.history.map(x=>[new Date(x.timestamp*1000).toLocaleTimeString()+' · '+x.mint.slice(0,8)+'… · '+x.reason,sol(x.pnl)]):[['Durum','Henüz kapanan işlem yok']]);
}catch(e){el('status').textContent='Panel bağlantısı kesildi: '+e.message+' · Son gösterilen veriler güncel olmayabilir'}finally{setTimeout(refresh,1000)}}refresh();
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
