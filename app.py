import asyncio, time, math
from typing import Dict, Any, List
import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

app = FastAPI(title="Crypto RSI Scanner Pro")
app.mount("/static", StaticFiles(directory="static"), name="static")

CONFIG = {
    "timeframe": "5m",
    "period": 14,
    "overbought": 70.0,
    "oversold": 30.0,
    "refresh_minutes": 15,
    "exchanges": ["Binance", "Bybit", "OKX"],
}
STATE = {
    "running": False, "last_scan": None, "started_at": None,
    "progress": 0, "total": 0, "message": "در انتظار شروع اسکن",
    "results": [], "errors": [], "markets": 0
}
SCAN_LOCK = asyncio.Lock()

class ConfigModel(BaseModel):
    timeframe: str = "5m"
    period: int = 14
    overbought: float = 70
    oversold: float = 30
    refresh_minutes: int = 15
    exchanges: List[str] = ["Binance", "Bybit", "OKX"]

TF_BINANCE = {"1m":"1m","3m":"3m","5m":"5m","15m":"15m","30m":"30m","1h":"1h","2h":"2h","4h":"4h","6h":"6h","12h":"12h","1d":"1d","1w":"1w"}
TF_BYBIT = {"1m":"1","3m":"3","5m":"5","15m":"15","30m":"30","1h":"60","2h":"120","4h":"240","6h":"360","12h":"720","1d":"D","1w":"W"}
TF_OKX = {"1m":"1m","3m":"3m","5m":"5m","15m":"15m","30m":"30m","1h":"1H","2h":"2H","4h":"4H","6h":"6H","12h":"12H","1d":"1D","1w":"1W"}

def rsi_wilder(closes, period):
    if len(closes) < period + 1:
        return None
    gains, losses = [], []
    for i in range(1, len(closes)):
        d = closes[i] - closes[i-1]
        gains.append(max(d, 0))
        losses.append(max(-d, 0))
    ag = sum(gains[:period]) / period
    al = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        ag = (ag * (period - 1) + gains[i]) / period
        al = (al * (period - 1) + losses[i]) / period
    if al == 0:
        return 100.0 if ag > 0 else 50.0
    return 100 - 100 / (1 + ag/al)

async def get_json(client, url, params=None):
    r = await client.get(url, params=params)
    r.raise_for_status()
    return r.json()

async def binance_markets(client):
    info, tickers = await asyncio.gather(
        get_json(client, "https://fapi.binance.com/fapi/v1/exchangeInfo"),
        get_json(client, "https://fapi.binance.com/fapi/v1/ticker/24hr")
    )
    tv = {x["symbol"]: x for x in tickers}
    out=[]
    for s in info.get("symbols", []):
        if s.get("status") == "TRADING" and s.get("contractType") == "PERPETUAL" and s.get("quoteAsset") == "USDT":
            t=tv.get(s["symbol"], {})
            out.append({"exchange":"Binance","symbol":s["symbol"],"display":s["baseAsset"]+"/USDT","price":t.get("lastPrice"),"change":t.get("priceChangePercent"),"volume":t.get("quoteVolume")})
    return out

async def bybit_markets(client):
    items=[]; cursor=None
    while True:
        params={"category":"linear","limit":1000}
        if cursor: params["cursor"]=cursor
        data=await get_json(client,"https://api.bybit.com/v5/market/instruments-info",params)
        result=data.get("result",{})
        items += result.get("list",[])
        cursor=result.get("nextPageCursor")
        if not cursor: break
    tick=await get_json(client,"https://api.bybit.com/v5/market/tickers",{"category":"linear"})
    tv={x["symbol"]:x for x in tick.get("result",{}).get("list",[])}
    out=[]
    for s in items:
        if s.get("status")=="Trading" and s.get("quoteCoin")=="USDT" and s.get("contractType")=="LinearPerpetual":
            t=tv.get(s["symbol"],{})
            out.append({"exchange":"Bybit","symbol":s["symbol"],"display":s.get("baseCoin","")+"/USDT","price":t.get("lastPrice"),"change":t.get("price24hPcnt"),"volume":t.get("turnover24h")})
    return out

async def okx_markets(client):
    ins=await get_json(client,"https://www.okx.com/api/v5/public/instruments",{"instType":"SWAP"})
    tick=await get_json(client,"https://www.okx.com/api/v5/market/tickers",{"instType":"SWAP"})
    tv={x["instId"]:x for x in tick.get("data",[])}
    out=[]
    for s in ins.get("data",[]):
        if s.get("state")=="live" and s.get("settleCcy")=="USDT":
            t=tv.get(s["instId"],{})
            last=float(t.get("last","0") or 0); op=float(t.get("open24h","0") or 0)
            change=((last/op)-1)*100 if op else 0
            out.append({"exchange":"OKX","symbol":s["instId"],"display":s.get("uly",s["instId"]).replace("-","/"),"price":str(last),"change":str(change),"volume":t.get("volCcy24h")})
    return out

async def candle_rsi(client, market, cfg):
    ex, sym = market["exchange"], market["symbol"]
    tf, period = cfg["timeframe"], cfg["period"]
    try:
        if ex=="Binance":
            data=await get_json(client,"https://fapi.binance.com/fapi/v1/klines",{"symbol":sym,"interval":TF_BINANCE[tf],"limit":period+60})
            closes=[float(x[4]) for x in data]
        elif ex=="Bybit":
            data=await get_json(client,"https://api.bybit.com/v5/market/kline",{"category":"linear","symbol":sym,"interval":TF_BYBIT[tf],"limit":period+60})
            rows=data.get("result",{}).get("list",[])
            closes=[float(x[4]) for x in reversed(rows)]
        else:
            data=await get_json(client,"https://www.okx.com/api/v5/market/candles",{"instId":sym,"bar":TF_OKX[tf],"limit":str(period+60)})
            rows=data.get("data",[])
            closes=[float(x[4]) for x in reversed(rows)]
        value=rsi_wilder(closes,period)
        if value is None: return None
        return {**market,"rsi":round(value,2),"status":"overbought" if value>=cfg["overbought"] else ("oversold" if value<=cfg["oversold"] else "normal")}
    except Exception as e:
        return None

async def scan_once():
    async with SCAN_LOCK:
        STATE.update(running=True,progress=0,total=0,started_at=time.time(),message="دریافت فهرست قراردادها...",errors=[])
        cfg=CONFIG.copy()
        timeout=httpx.Timeout(20.0,connect=10.0)
        limits=httpx.Limits(max_connections=20,max_keepalive_connections=10)
        async with httpx.AsyncClient(timeout=timeout,limits=limits,headers={"User-Agent":"CryptoRSIScanner/1.0"}) as client:
            markets=[]
            fetchers={"Binance":binance_markets,"Bybit":bybit_markets,"OKX":okx_markets}
            for ex in cfg["exchanges"]:
                try:
                    markets += await fetchers[ex](client)
                except Exception as e:
                    STATE["errors"].append(f"{ex}: دریافت بازار ناموفق بود ({str(e)[:100]})")
            STATE["markets"]=len(markets)
            STATE["total"]=len(markets)
            STATE["message"]=f"در حال محاسبه RSI برای {len(markets)} قرارداد..."
            sem=asyncio.Semaphore(4)
            async def one(m):
                async with sem:
                    # Pace requests to reduce the chance of exchange throttling.
                    await asyncio.sleep(0.08)
                    result=await candle_rsi(client,m,cfg)
                    STATE["progress"] += 1
                    if STATE["progress"] % 25 == 0:
                        STATE["message"]=f"در حال اسکن: {STATE['progress']} از {STATE['total']}"
                    return result
            tasks=[asyncio.create_task(one(m)) for m in markets]
            results=[]
            for fut in asyncio.as_completed(tasks):
                r=await fut
                if r and r["status"]!="normal":
                    results.append(r)
            STATE["results"]=sorted(results,key=lambda x:x["rsi"],reverse=True)
        STATE.update(running=False,last_scan=time.time(),message="اسکن تکمیل شد")

async def scan_loop():
    while True:
        try:
            await scan_once()
        except Exception as e:
            STATE.update(running=False,message=f"خطا در اسکن: {str(e)[:160]}")
        await asyncio.sleep(max(5,int(CONFIG["refresh_minutes"])*60))

@app.on_event("startup")
async def startup():
    asyncio.create_task(scan_loop())

@app.get("/", response_class=HTMLResponse)
async def home():
    with open("static/index.html","r",encoding="utf-8") as f:
        return f.read()

@app.get("/api/config")
async def get_config():
    return CONFIG

@app.post("/api/config")
async def set_config(c: ConfigModel):
    if c.timeframe not in TF_BINANCE: return {"ok":False,"error":"تایم‌فریم نامعتبر"}
    if not 2 <= c.period <= 50: return {"ok":False,"error":"دوره RSI باید بین 2 تا 50 باشد"}
    if not 50 <= c.overbought <= 95 or not 5 <= c.oversold <= 50 or c.oversold >= c.overbought:
        return {"ok":False,"error":"محدوده اشباع نامعتبر است"}
    if not 1 <= c.refresh_minutes <= 120: return {"ok":False,"error":"فاصله بروزرسانی باید بین 1 تا 120 دقیقه باشد"}
    CONFIG.update(c.model_dump())
    if not SCAN_LOCK.locked():
        asyncio.create_task(scan_once())
    return {"ok":True}

@app.get("/api/status")
async def status():
    return {k:v for k,v in STATE.items() if k not in ("results","errors")}

@app.get("/api/results")
async def results():
    return {"results":STATE["results"],"errors":STATE["errors"],"last_scan":STATE["last_scan"]}

@app.post("/api/scan")
async def manual_scan():
    if not SCAN_LOCK.locked():
        asyncio.create_task(scan_once())
        return {"ok":True}
    return {"ok":False,"error":"اسکن در حال اجراست"}
