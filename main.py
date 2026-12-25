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

# Large observed trades, not verified wallet wealth.
whales = collections.OrderedDict()
target_mint = os.getenv("TARGET_MINT","").strip()
paper_mode = "paused"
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
        risk_until = time.monotonic()+20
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

                if not authenticated:
                    raise RuntimeError("Authentication rejected")
                log("AUTH", authenticated)
                market["connected"] = authenticated
                delay = 5

                while True:
                    desired = position["mint"] if position else target_mint
                    if desired != next(iter(tracked), ""):
                        for old in list(tracked):
                            await send("unsubscribeTokenTrade", keys=[old])
                        tracked.clear()
                        risk_until = time.monotonic()+20
                        market["defense"] = {"level":"WARMUP","reason":"New token or reconnect"}
                        if desired:
                            tracked[desired] = (time.monotonic(), collections.deque())
                            await send("subscribeTokenTrade", keys=[desired])
                        market.update(mint=desired,last_trade=0,buys=0,sells=0,buyers=0,whale_radar=None)
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except asyncio.TimeoutError:
                        if market.get("last_trade") and time.time()-market["last_trade"]>5:
                            risk_until = time.monotonic()+20
                            market["defense"] = {"level":"LOCK","reason":"Stale trade feed"}
                        continue
                    try:
                        e = json.loads(raw)
                    except ValueError:
                        continue
                    now = time.monotonic()
                    if e.get("code") == "SUBSCRIPTION_LIMIT":
                        raise RuntimeError("Subscription limit")
                    if e.get("type"):
                        continue
                    mint = e.get("mint")
                    kind = e.get("txType")
                    if not mint or mint != desired:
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

                    trader = e.get("traderPublicKey")
                    if trader and (amount >= 1 or trader in whales):
                        record = whales.setdefault(trader, {"buy":0.0,"sell":0.0,"count":0})
                        record[kind] += amount
                        record["count"] += 1
                        record["last"] = time.time()
                        whales.move_to_end(trader)
                        if len(whales) > 1000:
                            whales.popitem(last=False)
                    trades += 1

                    if trades == 1 or trades % 100 == 0:
                        log("TRADE DATA RECEIVED", trades)

                    q = tracked[mint][1]

                    q.append((
                        now, kind, amount,
                        e.get("traderPublicKey"), price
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
                    recent = [x[4] for x in q if now-x[0]<=5]
                    swing = (max(recent)/min(recent)-1) if recent else 0
                    market["swing_pct"] = round(swing*100,2)
                    market["price"] = price
                    market.update(last_trade=time.time(), buys=buys, sells=sells, buyers=buyers, mint=mint, windows={str(k): dict(buys=v[0], sells=v[1], buyers=v[2]) for k,v in windows.items()}, large_buys=sum(1 for x in q if x[1]=="buy" and x[2]>=1), large_sells=sum(1 for x in q if x[1]=="sell" and x[2]>=1), score=round(100*(0.4*min(buyers/5,1)+0.3*min(buys/2,1)+0.3*buys/max(buys+sells,0.000001)),1))

                    large_buy = sum(x[2] for x in q if x[1]=="buy" and x[2]>=1)
                    large_sell = sum(x[2] for x in q if x[1]=="sell" and x[2]>=1)
                    market["whale_radar"] = dict(buy=large_buy,sell=large_sell,observed=len(whales),signal="RISK: large selling" if large_sell>0 and large_sell>=large_buy else "WATCH" if large_buy else "NO LARGE FLOW")
                    b3,s3,n3 = windows[3]
                    b1,s1,n1 = windows[1]
                    prices10 = [x[4] for x in q if now-x[0]<=10]
                    drawdown = 1-price/max(prices10)
                    falling = len(recent)>=3 and price < recent[0]*0.98
                    big_exit = large_sell>=1 and large_sell>1.25*large_buy
                    burst = s1>=0.5 and s1>2*max(b1,0.05)
                    distribution = falling and buys>=0.5 and sells>=0.5*buys
                    critical = (drawdown>=0.08 and s3>b3) or (burst and drawdown>=0.04)
                    warning = big_exit or burst or distribution or (s3>=0.5 and s3>1.5*max(b3,0.05))
                    if critical or warning:
                        risk_until = now+30
                    recovering = len(recent)>=4 and price>=min(recent)*1.025 and price>recent[0] and n3>=3 and b3>1.5*max(s3,0.05) and buys>sells
                    level = "CRITICAL" if critical else "WARNING" if warning else "LOCK" if now<risk_until or not recovering else "CLEAR"
                    market["defense"] = dict(level=level,reason="Sell pressure / drawdown" if critical or warning else "Waiting for confirmed recovery" if level=="LOCK" else "Recovery conditions met",drawdown_pct=round(drawdown*100,2),lock_seconds=max(0,round(risk_until-now)))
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

                        if paper_mode == "stopped":
                            reason = "MANUAL STOP"
                        elif critical:
                            reason = "DEFENSE EMERGENCY"
                        elif warning and (falling or pct<=0):
                            reason = "DEFENSE EXIT"
                        elif pct <= -5:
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
                            risk_until = max(risk_until, now+10)

                        continue

                    if paper_mode == "running" and position is None and cash >= ORDER:

                        if (
                            mint == target_mint
                            and level == "CLEAR"
                            and realized > -0.10
                            and now-tracked[mint][0] >= 10
                            and buyers >= 3
                            and buys >= 0.5
                            and buys >= 1.5*max(sells, 0.1)
                            and windows[3][0] > windows[3][1]
                            and swing > 2*(FEE+SLIPPAGE)+0.01
                            and len(recent)>=3 and recent[-1]>recent[0]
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
import hmac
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

PAGE = """<!doctype html><html lang="tr"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>S NEX PUMP AI</title><style>
*{box-sizing:border-box}body{margin:0;background:#101827;color:#f1f5f9;font:15px system-ui}main{max-width:1000px;margin:auto;padding:20px 12px}header{text-align:center;margin-bottom:24px}h1{font-size:24px;margin:0}h2{font-size:15px;letter-spacing:1px;margin:0 0 16px}h3{font-size:14px;color:#b8c5d6;margin:24px 0 8px}p{margin:8px 0;color:#b8c5d6}strong{display:block;font-size:clamp(18px,4vw,34px);overflow-wrap:anywhere}small{color:#b8c5d6}.split{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);background:#1b2638;border-radius:14px;overflow:hidden}.side{padding:clamp(10px,3vw,28px);min-width:0}.side+ .side{border-left:2px solid #52647b}.green{color:#51e2a8}.red{color:#ff8794}.row{padding:9px 0;border-bottom:1px solid #344155;display:flex;flex-wrap:wrap;justify-content:space-between;gap:4px 10px}.row span:last-child{overflow-wrap:anywhere}footer{text-align:center;font-size:12px;margin-top:16px;color:#aab9ce}.badge{font-size:12px;color:#ffd17a}
.metrics{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:5px}.metrics strong{font-size:clamp(12px,2vw,22px)}.metrics small{font-size:10px}.radar{padding:10px;border:1px solid #52647b;border-radius:8px;margin-bottom:12px;font-size:13px}button{font-size:11px;padding:5px;border:1px solid #64748b;border-radius:5px;background:#24364a;color:white}button:disabled{opacity:.45}.controls{display:flex;gap:3px;flex-wrap:wrap;margin-bottom:12px}</style><main><header><h1>S NEX PUMP AI</h1><p id="status">Bağlanıyor...</p></header><div class="radar"><b>Büyük işlem radarı</b><p id="radar">Veri bekleniyor</p><p id="defense">Savunma: veri bekleniyor</p></div><div class="split"><section class="side"><h2>GERÇEK PARAM</h2><div class="controls"><button disabled>Başlat</button><button disabled>Beklet</button><button disabled>STOP</button></div><small>Gerçek emir kapalı</small><div class="metrics"><div><small>Bakiye</small><strong id="real">—</strong></div><div><small>İşlemde</small><strong>—</strong></div><div><small>Açık adet</small><strong>—</strong></div></div><small id="walletStatus">Bakiye bekleniyor</small><h3>Gerçek işlemler</h3><p class="badge">ALIM SATIM KAPALI</p><p>Yalnızca bakiye takibi</p><h3>Açık işlemler</h3><p>Robot gerçek emir göndermiyor.</p><h3>İşlem geçmişi</h3><p>Henüz cüzdan geçmişi bağlanmadı.</p></section><section class="side"><h2>SANAL PARAM</h2><div class="controls"><button onclick="control(\'running\')">Başlat</button><button onclick="control(\'paused\')">Beklet</button><button onclick="control(\'stopped\')">STOP</button></div><div><input id="mintInput" placeholder="Token mint adresi" style="width:100%;margin:6px 0"><button onclick="selectMint()">Token seç</button><p id="target"></p></div><small id="mode">Durum bekleniyor</small><div class="metrics"><div><small>Bakiye</small><strong id="paper">—</strong></div><div><small>İşlemde</small><strong id="used">—</strong></div><div><small>Açık adet</small><strong id="openCount">—</strong></div></div><small>Başlangıç: 1 SOL</small><h3>Toplam kâr / zarar</h3><strong id="pnl">—</strong><div id="counts"></div><h3>Açık işlem</h3><p id="action">Bekleniyor</p><div id="position"></div><h3>Son 5 işlem</h3><div id="history"></div></section></div><footer>V6.1 · Sanal geçmiş yeniden başlatmada sıfırlanabilir. Panel herkese açık.</footer></main><script>
const e=id=>document.getElementById(id),sol=n=>n==null?'—':Number(n).toFixed(4)+' SOL';
function rows(id,items){e(id).replaceChildren(...items.map(([k,v])=>{const a=document.createElement('div'),b=document.createElement('span'),c=document.createElement('span');a.className='row';b.textContent=k;c.textContent=v;a.append(b,c);return a}))}
async function selectMint(){const token=prompt('Panel kontrol şifresi');if(!token)return;try{const r=await fetch('/api/target',{method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},body:JSON.stringify({mint:e('mintInput').value.trim()})});if(!r.ok)alert('Token seçilemedi. Botu beklet, açık pozisyonu kapat ve adresi kontrol et.');}catch(err){alert('Bağlantı hatası');}}
async function control(mode){const token=prompt('Panel kontrol şifresi');if(!token)return;try{const r=await fetch('/api/paper/'+mode,{method:'POST',headers:{Authorization:'Bearer '+token}});if(!r.ok)alert('Kontrol yetkisi yok. Railway DASHBOARD_TOKEN ayarı gerekli.');}catch(e){alert('Bağlantı hatası');}}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error();const d=await r.json(),p=d.position,m=d.market,w=d.wallet||{},total=d.cash+(p?p.value:0),profit=total-d.initial;
e('status').textContent=m.connected?'● Sanal bot çalışıyor':'● Piyasa bağlantısı bekleniyor';e('status').className=m.connected?'green':'red';e('real').textContent=sol(w.balance);e('walletStatus').textContent=({'ok':'Güncel · '+new Date(w.updated*1000).toLocaleTimeString(),'RPC unavailable':'Bakiye okunamadı; varsa son bilinen değer','not configured':'Cüzdan ayarı eksik','waiting':'Bakiye sorgulanıyor'})[w.status]||'Bakiye bekleniyor';e('target').textContent=d.target_mint||'Token seçilmedi';e('mode').textContent=({'running':'Çalışıyor','paused':'Bekletildi','stopped':'Durduruldu; açık pozisyon sonraki fiyat verisinde kapanır'})[d.paper_mode]+(d.controls_enabled?'':' · Kontrol şifresi ayarsız');e('paper').textContent=sol(d.cash);e('used').textContent=sol(p?p.cost:0);e('openCount').textContent=p?1:0;const def=m.defense||{};e('defense').textContent='Savunma: '+({'CRITICAL':'ACİL ÇIKIŞ','WARNING':'SATIŞ BASKISI','LOCK':'ALIM KİLİTLİ','CLEAR':'TOPARLANMA ONAYI','WARMUP':'ISINMA'}[def.level]||'Veri bekleniyor')+(def.lock_seconds?' · '+def.lock_seconds+' sn':'');e('defense').className=def.level==='CLEAR'?'green':'red';const wv=m.whale_radar;e('radar').textContent=wv?('Alım '+sol(wv.buy)+' | Satım '+sol(wv.sell)+' | '+wv.observed+' gözlenen cüzdan | '+({'RISK: large selling':'Satış riski','WATCH':'İzle','NO LARGE FLOW':'Büyük akış yok'}[wv.signal]||'İzle')):'Veri bekleniyor';e('pnl').textContent=(profit>0?'+':'')+sol(profit);e('pnl').className=profit>=0?'green':'red';rows('counts',[['Kapanan işlem',d.closed],['Kârlı / diğer',d.wins+' / '+(d.closed-d.wins)]]);e('action').textContent=p?'Sanal pozisyon açık':'Alım fırsatı bekleniyor';rows('position',p?[['Token',p.mint],['Tutar',sol(p.cost)],['Tahmini değer',sol(p.value)],['Kâr / zarar',((p.value/p.cost-1)*100).toFixed(2)+'%']]:[['Açık işlem yok','']]);rows('history',d.history.length?d.history.slice(0,5).map(x=>[new Date(x.timestamp*1000).toLocaleTimeString(),sol(x.pnl)]):[['Henüz işlem yok','']]);
}catch(err){e('status').textContent='Bağlantı kesildi · Veriler eski olabilir';e('status').className='red'}finally{setTimeout(refresh,1000)}}refresh();
</script></html>"""
class Dashboard(BaseHTTPRequestHandler):
    def do_POST(self):
        global paper_mode, target_mint
        secret = os.getenv("DASHBOARD_TOKEN", "")
        if not secret or not hmac.compare_digest(self.headers.get("Authorization",""), "Bearer "+secret):
            self.send_error(403)
            return
        if urlsplit(self.path).path == "/api/target":
            if position or paper_mode == "running":
                self.send_error(409)
                return
            import re
            try:
                size = int(self.headers.get("Content-Length","0"))
                if not 1 <= size <= 256:
                    raise ValueError()
                mint = json.loads(self.rfile.read(size))["mint"]
                if not re.fullmatch(r"[1-9A-HJ-NP-Za-km-z]{32,44}",mint):
                    raise ValueError()
            except (ValueError,KeyError,TypeError):
                self.send_error(400)
                return
            target_mint = mint
            self.send_response(204)
            self.end_headers()
            return
        mode = urlsplit(self.path).path.rsplit("/",1)[-1]
        if urlsplit(self.path).path not in ("/api/paper/running","/api/paper/paused","/api/paper/stopped"):
            self.send_error(404)
            return
        paper_mode = mode
        self.send_response(204)
        self.end_headers()
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/api/status":
            body = json.dumps(dict(version="6.1",target_mint=target_mint,paper_mode=paper_mode,controls_enabled=bool(os.getenv("DASHBOARD_TOKEN")),wallet=wallet.copy(),initial=INITIAL,cash=cash,realized=realized,closed=closed,wins=wins,position=position.copy() if position else None,market=market.copy(),history=list(history),uptime=int(time.time()-STARTED))).encode()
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
    server = ThreadingHTTPServer(("0.0.0.0",int(os.getenv("PORT","8080"))),Dashboard)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    threading.Thread(target=wallet_loop,daemon=True).start()
    log("V6 DASHBOARD READY")
    if KEY and os.getenv("TRADING_MODE") == "paper":
        asyncio.run(run())
    else:
        log("PAPER CONFIG MISSING; dashboard remains available")
        threading.Event().wait()
