import asyncio, csv, json, time
from datetime import datetime, timezone
from pathlib import Path
import aiohttp

MARKETS={
 "SPOT":("https://data-api.binance.vision","/api/v3/exchangeInfo","/api/v3/klines"),
 "USD-M PERPETUAL":("https://fapi.binance.com","/fapi/v1/exchangeInfo","/fapi/v1/klines")
}
FRAMES={"1D":"1d","4H":"4h","1H":"1h","30M":"30m"}
LIMIT=220
SEM=asyncio.Semaphore(8)
OUT=Path("reports"); OUT.mkdir(exist_ok=True)

async def get(session,url,params=None):
 async with SEM:
  for attempt in range(6):
   try:
    async with session.get(url,params=params,timeout=aiohttp.ClientTimeout(total=35)) as r:
     if r.status in (418,429):
      await asyncio.sleep(min(60,2**(attempt+1))); continue
     r.raise_for_status(); return await r.json()
   except Exception:
    if attempt==5: raise
    await asyncio.sleep(attempt+1)
 raise RuntimeError("Binance retries exhausted")

def ema(xs,n):
 if len(xs)<n:return None
 k=2/(n+1); v=sum(xs[:n])/n
 for x in xs[n:]:v=x*k+v*(1-k)
 return v

def rsi(xs,n=14):
 if len(xs)<=n:return None
 ds=[b-a for a,b in zip(xs,xs[1:])]
 gains=[max(x,0) for x in ds]; losses=[max(-x,0) for x in ds]
 ag=sum(gains[:n])/n; al=sum(losses[:n])/n
 for g,l in zip(gains[n:],losses[n:]):
  ag=(ag*(n-1)+g)/n; al=(al*(n-1)+l)/n
 return 100.0 if al==0 else 100-100/(1+ag/al)

async def get_tf(session,base,path,symbol,interval):
 raw=await get(session,base+path,{"symbol":symbol,"interval":interval,"limit":LIMIT})
 now=int(time.time()*1000)
 rows=[x for x in raw if int(x[6])<now]
 c=[float(x[4]) for x in rows]; v=[float(x[5]) for x in rows]
 if len(c)<205: raise ValueError(f"Insufficient closed candles: {len(c)}")
 return {"close":c[-1],"ema20":ema(c,20),"ema50":ema(c,50),"ema200":ema(c,200),
         "rsi":rsi(c),"rsi_prev":rsi(c[:-1]),
         "vol_ratio":v[-1]/(sum(v[-21:-1])/20) if sum(v[-21:-1]) else 0,
         "close_time":datetime.fromtimestamp(int(rows[-1][6])/1000,timezone.utc).isoformat()}

async def one(session,market,symbol,base,path):
 row={"market":market,"symbol":symbol,"status":"OK"}
 try:
  d,h4,h1,m=await asyncio.gather(*(get_tf(session,base,path,symbol,x) for x in FRAMES.values()))
  row.update(price=d["close"],rsi_1d=d["rsi"],rsi_4h=h4["rsi"],rsi_1h=h1["rsi"],rsi_30m=m["rsi"],
   ema20_1d=d["ema20"],ema50_1d=d["ema50"],ema200_1d=d["ema200"],
   ema20_4h=h4["ema20"],ema50_4h=h4["ema50"],ema20_1h=h1["ema20"],ema50_1h=h1["ema50"],
   volume_ratio_30m=m["vol_ratio"],last_closed_30m_utc=m["close_time"],
   rsi_recovery_1h=h1["rsi_prev"]<30<=h1["rsi"],rsi_recovery_30m=m["rsi_prev"]<30<=m["rsi"])
  bull=sum([d["close"]>d["ema20"]>d["ema50"]>d["ema200"],
   h4["close"]>h4["ema20"]>h4["ema50"],h1["close"]>h1["ema20"]>h1["ema50"],
   h1["rsi"]>50 and h1["rsi"]>h1["rsi_prev"],m["rsi"]>50 and m["rsi"]>m["rsi_prev"],m["vol_ratio"]>=1.2])
  bear=sum([d["close"]<d["ema20"]<d["ema50"]<d["ema200"],
   h4["close"]<h4["ema20"]<h4["ema50"],h1["close"]<h1["ema20"]<h1["ema50"],
   h1["rsi"]<50 and h1["rsi"]<h1["rsi_prev"],m["rsi"]<50 and m["rsi"]<m["rsi_prev"],m["vol_ratio"]>=1.2])
  row.update(bull_score=bull,bear_score=bear,
   signal="BULLISH WATCH" if bull>=5 and bull>bear else "BEARISH WATCH" if bear>=5 and bear>bull else "NO SETUP")
 except Exception as e: row.update(status="DATA_ERROR",error=str(e)[:220])
 return row

async def main():
 start=datetime.now(timezone.utc)
 async with aiohttp.ClientSession(headers={"User-Agent":"read-only-binance-screener/1.0"}) as s:
  tasks=[]; counts={}; market_errors={}
  for market,(base,ep,kp) in MARKETS.items():
   try:
    info=await get(s,base+ep)
   except Exception as e:
    counts[market]=0; market_errors[market]=str(e)[:220]
    continue
   if market=="SPOT":
    syms=[x["symbol"] for x in info["symbols"] if x.get("status")=="TRADING" and x.get("quoteAsset")=="USDT" and x.get("isSpotTradingAllowed",True)]
   else:
    syms=[x["symbol"] for x in info["symbols"] if x.get("status")=="TRADING" and x.get("quoteAsset")=="USDT" and x.get("contractType")=="PERPETUAL"]
   counts[market]=len(syms)
   tasks.extend(one(s,market,x,base,kp) for x in syms)
  results=await asyncio.gather(*tasks)
 end=datetime.now(timezone.utc); stamp=end.strftime("%Y%m%d_%H%M%S_UTC")
 fields=sorted({k for x in results for k in x})
 csvfile=OUT/f"scan_{stamp}.csv"
 with csvfile.open("w",newline="",encoding="utf-8") as f:
  w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(results)
 good=[x for x in results if x["status"]=="OK"]
 bulls=sorted([x for x in good if x.get("signal")=="BULLISH WATCH"],key=lambda x:x["bull_score"],reverse=True)
 bears=sorted([x for x in good if x.get("signal")=="BEARISH WATCH"],key=lambda x:x["bear_score"],reverse=True)
 lines=["# Binance USDT Screener","",f"Started: {start.isoformat()}",f"Finished: {end.isoformat()}",
 f"Active spot USDT pairs listed: {counts.get('SPOT',0)}",f"Active USD-M USDT perpetuals listed: {counts.get('USD-M PERPETUAL',0)}",
 f"Attempted: {len(results)} | Successful: {len(good)} | Errors: {len(results)-len(good)}",
 f"Market listing errors: {json.dumps(market_errors)}",
 "Timeframes: 1D trend, 4H context, 1H setup, 30m confirmation. Indicators: EMA20/50/200, Wilder RSI(14), 30m volume versus prior 20 closed candles.",
 "Only completed candles are used. Scores are screening filters, not trade recommendations.","",
 "## Bullish watchlist","","| Market | Pair | Score/6 | RSI 1D | RSI 4H | RSI 1H | RSI 30m | Vol x |","|---|---|---:|---:|---:|---:|---:|---:|"]
 for x in bulls[:50]:lines.append(f"| {x['market']} | {x['symbol']} | {x['bull_score']}/6 | {x['rsi_1d']:.1f} | {x['rsi_4h']:.1f} | {x['rsi_1h']:.1f} | {x['rsi_30m']:.1f} | {x['volume_ratio_30m']:.2f} |")
 lines+=["","## Bearish watchlist","","| Market | Pair | Score/6 | RSI 1D | RSI 4H | RSI 1H | RSI 30m | Vol x |","|---|---|---:|---:|---:|---:|---:|---:|"]
 for x in bears[:50]:lines.append(f"| {x['market']} | {x['symbol']} | {x['bear_score']}/6 | {x['rsi_1d']:.1f} | {x['rsi_4h']:.1f} | {x['rsi_1h']:.1f} | {x['rsi_30m']:.1f} | {x['volume_ratio_30m']:.2f} |")
 rec=[x for x in good if x["rsi_recovery_1h"] or x["rsi_recovery_30m"]]
 lines+=["","## RSI recovery flags",""]+[f"- {x['market']} {x['symbol']}: 1H={x['rsi_recovery_1h']}, 30m={x['rsi_recovery_30m']}" for x in rec[:100]]
 lines+=["","Full readings and per-symbol errors are in the CSV artifact."]
 md=OUT/f"scan_{stamp}.md";md.write_text("\n".join(lines),encoding="utf-8")
 summary={"started":start.isoformat(),"finished":end.isoformat(),"listed":counts,"attempted":len(results),"successful":len(good),"errors":len(results)-len(good),"bullish_watch":len(bulls),"bearish_watch":len(bears)}
 (OUT/"latest_summary.json").write_text(json.dumps(summary,indent=2))
 print(json.dumps(summary,indent=2))
 if not good: raise SystemExit("No successful pair scans. Check market listing errors.")
if __name__=="__main__":asyncio.run(main())
