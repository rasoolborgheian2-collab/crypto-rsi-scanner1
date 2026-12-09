
import asyncio
import time
import httpx

from typing import List
from fastapi import FastAPI
from fastapi.responses import HTMLResponse
from pydantic import BaseModel

app = FastAPI()

CFG = {
    "timeframe": "5m",
    "period": 14,
    "overbought": 70.0,
    "oversold": 30.0,
    "refresh_minutes": 15,
    "exchanges": ["Binance", "Bybit", "OKX"]
}

S = {
    "running": False,
    "last_scan": None,
    "progress": 0,
    "total": 0,
    "message": "در انتظار شروع اسکن",
    "results": [],
    "errors": [],
    "markets": 0
}

LOCK = asyncio.Lock()

TF = {
    "Binance": {
        "1m":"1m", "3m":"3m", "5m":"5m",
        "15m":"15m", "30m":"30m", "1h":"1h",
        "2h":"2h", "4h":"4h", "6h":"6h",
        "12h":"12h", "1d":"1d", "1w":"1w"
    },
    "Bybit": {
        "1m":"1", "3m":"3", "5m":"5",
        "15m":"15", "30m":"30", "1h":"60",
        "2h":"120", "4h":"240", "6h":"360",
        "12h":"720", "1d":"D", "1w":"W"
    },
    "OKX": {
        "1m":"1m", "3m":"3m", "5m":"5m",
        "15m":"15m", "30m":"30m", "1h":"1H",
        "2h":"2H", "4h":"4H", "6h":"6H",
        "12h":"12H", "1d":"1D", "1w":"1W"
    }
}


class Settings(BaseModel):
    timeframe: str = "5m"
    period: int = 14
    overbought: float = 70
    oversold: float = 30
    refresh_minutes: int = 15
    exchanges: List[str] = ["Binance", "Bybit", "OKX"]


def rsi(closes, period):
    if len(closes) <= period:
        return None

    changes = [
        closes[i] - closes[i-1]
        for i in range(1, len(closes))
    ]

    gains = sum(max(x, 0) for x in changes[:period]) / period
    losses = sum(max(-x, 0) for x in changes[:period]) / period

    for x in changes[period:]:
        gains = (gains * (period - 1) + max(x, 0)) / period
        losses = (losses * (period - 1) + max(-x, 0)) / period

    if losses == 0:
        return 100.0 if gains > 0 else 50.0

    rs = gains / losses
    return 100 - (100 / (1 + rs))


async def get(client, url, params=None):
    response = await client.get(url, params=params)
    response.raise_for_status()
    return response.json()


async def markets(client, exchange):
    output = []

    if exchange == "Binance":
        info, tickers = await asyncio.gather(
            get(client, "https://fapi.binance.com/fapi/v1/exchangeInfo"),
            get(client, "https://fapi.binance.com/fapi/v1/ticker/24hr")
        )

        ticks = {x["symbol"]: x for x in tickers}

        for x in info["symbols"]:
            if (
                x.get("status") == "TRADING"
                and x.get("contractType") == "PERPETUAL"
                and x.get("quoteAsset") == "USDT"
            ):
                t = ticks.get(x["symbol"], {})
                output.append({
                    "exchange": exchange,
                    "symbol": x["symbol"],
                    "display": x["baseAsset"] + "/USDT",
                    "price": t.get("lastPrice"),
                    "change": t.get("priceChangePercent")
                })

    elif exchange == "Bybit":
        info, tickers = await asyncio.gather(
            get(client, "https://api.bybit.com/v5/market/instruments-info", {
                "category": "linear",
                "limit": 1000
            }),
            get(client, "https://api.bybit.com/v5/market/tickers", {
                "category": "linear"
            })
        )

        ticks = {
            x["symbol"]: x
            for x in tickers["result"]["list"]
        }

        for x in info["result"]["list"]:
            if (
                x.get("status") == "Trading"
                and x.get("quoteCoin") == "USDT"
                and x.get("contractType") == "LinearPerpetual"
            ):
                t = ticks.get(x["symbol"], {})

                output.append({
                    "exchange": exchange,
                    "symbol": x["symbol"],
                    "display": x["baseCoin"] + "/USDT",
                    "price": t.get("lastPrice"),
                    "change": float(
                        t.get("price24hPcnt", 0) or 0
                    ) * 100
                })

    else:
        info, tickers = await asyncio.gather(
            get(client, "https://www.okx.com/api/v5/public/instruments", {
                "instType": "SWAP"
            }),
            get(client, "https://www.okx.com/api/v5/market/tickers", {
                "instType": "SWAP"
            })
        )

        ticks = {
            x["instId"]: x
            for x in tickers["data"]
        }

        for x in info["data"]:
            if (
                x.get("state") == "live"
                and x.get("settleCcy") == "USDT"
            ):
                t = ticks.get(x["instId"], {})

                last = float(t.get("last", 0) or 0)
                opening = float(t.get("open24h", 0) or 0)

                change = (
                    (last / opening - 1) * 100
                    if opening else 0
                )

                output.append({
                    "exchange": exchange,
                    "symbol": x["instId"],
                    "display": x["instId"].replace("-", "/"),
                    "price": last,
                    "change": change
                })

    return output


async def inspect(client, market, config):
    exchange = market["exchange"]
    symbol = market["symbol"]
    period = config["period"]
    timeframe = TF[exchange][config["timeframe"]]

    try:
        if exchange == "Binance":
            data = await get(
                client,
                "https://fapi.binance.com/fapi/v1/klines",
                {
                    "symbol": symbol,
                    "interval": timeframe,
                    "limit": period + 40
                }
            )
            closes = [float(x[4]) for x in data]

        elif exchange == "Bybit":
            data = await get(
                client,
                "https://api.bybit.com/v5/market/kline",
                {
                    "category": "linear",
                    "symbol": symbol,
                    "interval": timeframe,
                    "limit": period + 40
                }
            )

            closes = [
                float(x[4])
                for x in reversed(data["result"]["list"])
            ]

        else:
            data = await get(
                client,
                "https://www.okx.com/api/v5/market/candles",
                {
                    "instId": symbol,
                    "bar": timeframe,
                    "limit": str(period + 40)
                }
            )

            closes = [
                float(x[4])
                for x in reversed(data["data"])
            ]

        value = rsi(closes, period)

        if value is None:
            return None

        if value >= config["overbought"]:
            status = "overbought"
        elif value <= config["oversold"]:
            status = "oversold"
        else:
            status = "normal"

        return {
            **market,
            "rsi": round(value, 2),
            "status": status
        }

    except Exception:
        return None


async def scan():
    async with LOCK:
        S.update(
            running=True,
            progress=0,
            total=0,
            message="دریافت فهرست قراردادها...",
            errors=[]
        )

        config = CFG.copy()

        async with httpx.AsyncClient(
            timeout=20,
            limits=httpx.Limits(max_connections=12)
        ) as client:

            all_markets = []

            for exchange in config["exchanges"]:
                try:
                    all_markets += await markets(
                        client, exchange
                    )
                except Exception as error:
                    S["errors"].append(
                        exchange + ": " + str(error)[:100]
                    )

            S["markets"] = len(all_markets)
            S["total"] = len(all_markets)

            S["message"] = (
                f"در حال بررسی {len(all_markets)} قرارداد..."
            )

            semaphore = asyncio.Semaphore(5)

            async def job(market):
                async with semaphore:
                    result = await inspect(
                        client, market, config
                    )
                    S["progress"] += 1
                    return result

            tasks = [
                asyncio.create_task(job(m))
                for m in all_markets
            ]

            found = []

            for task in asyncio.as_completed(tasks):
                result = await task

                if result and result["status"] != "normal":
                    found.append(result)

            S["results"] = sorted(
                found,
                key=lambda x: x["rsi"],
                reverse=True
            )

        S.update(
            running=False,
            last_scan=time.time(),
            message="اسکن تکمیل شد"
        )


async def background_loop():
    while True:
        try:
            await scan()
        except Exception as error:
            S.update(
                running=False,
                message="خطای اسکن: " + str(error)[:100]
            )

        await asyncio.sleep(
            max(60, int(CFG["refresh_minutes"]) * 60)
        )


@app.on_event("startup")
async def startup():
    asyncio.create_task(background_loop())


@app.get("/", response_class=HTMLResponse)
async def home():
    with open("static/index.html", encoding="utf-8") as file:
        return file.read()


@app.get("/api/status")
async def status():
    return {
        key: value
        for key, value in S.items()
        if key not in ("results", "errors")
    }


@app.get("/api/results")
async def results():
    return {
        "results": S["results"],
        "errors": S["errors"]
    }


@app.post("/api/config")
async def config(settings: Settings):

    if (
        settings.timeframe not in TF["Binance"]
        or not 2 <= settings.period <= 50
        or not 50 <= settings.overbought <= 95
        or not 5 <= settings.oversold <= 50
        or settings.oversold >= settings.overbought
        or not 1 <= settings.refresh_minutes <= 120
    ):
        return {
            "ok": False,
            "error": "تنظیمات نامعتبر است"
        }

    if (
        not settings.exchanges
        or any(e not in TF for e in settings.exchanges)
    ):
        return {
            "ok": False,
            "error": "حداقل یک صرافی انتخاب کنید"
        }

    CFG.update(settings.model_dump())

    if not LOCK.locked():
        asyncio.create_task(scan())

    return {"ok": True}


@app.post("/api/scan")
async def manual_scan():

    if LOCK.locked():
        return {
            "ok": False,
            "error": "اسکن در حال اجراست"
        }

    asyncio.create_task(scan())

    return {"ok": True}
