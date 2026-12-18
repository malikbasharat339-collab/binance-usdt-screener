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


def rsi_series(xs,n=14):
 if len(xs)<=n:return []
 ds=[b-a for a,b in zip(xs,xs[1:])]; gains=[max(x,0) for x in ds]; losses=[max(-x,0) for x in ds]
 ag=sum(gains[:n])/n; al=sum(losses[:n])/n; vals=[None]*n+[100.0 if al==0 else 100-100/(1+ag/al)]
 for g,l in zip(gains[n:],losses[n:]):
  ag=(ag*(n-1)+g)/n; al=(al*(n-1)+l)/n; vals.append(100.0 if al==0 else 100-100/(1+ag/al))
 return vals

def ema_series(xs,n):
 if len(xs)<n:return []
 k=2/(n+1); out=[None]*(n-1); v=sum(xs[:n])/n; out.append(v)
 for x in xs[n:]:v=x*k+v*(1-k);out.append(v)
 return out

def macd_data(xs):
 a,b=ema_series(xs,12),ema_series(xs,26)
 line=[x-y if x is not None and y is not None else None for x,y in zip(a,b)]
 valid=[x for x in line if x is not None]; sigv=ema_series(valid,9)
 sig=[None]*(len(line)-len(sigv))+sigv
 hist=[x-y if x is not None and y is not None else None for x,y in zip(line,sig)]
 return line,sig,hist

def atr_value(h,l,c,n=14):
 tr=[max(h[i]-l[i],abs(h[i]-c[i-1]),abs(l[i]-c[i-1])) for i in range(1,len(c))]
 return sum(tr[-n:])/n if len(tr)>=n else None

def order_block_state(tf,bull=True):
 o,h,l,c=tf["open"],tf["high"],tf["low"],tf["closes"]; atr=atr_value(h,l,c)
 if not atr:return False,None,None
 start=max(1,len(c)-32)
 for j in range(len(c)-2,start-1,-1):
  opposing=c[j]<o[j] if bull else c[j]>o[j]
  displaced=c[j+1]>h[j]+0.8*atr if bull else c[j+1]<l[j]-0.8*atr
  if opposing and displaced:
   lo,hi=(l[j],o[j]) if bull else (o[j],h[j])
   touched=any(l[k]<=hi and h[k]>=lo for k in range(j+2,len(c)))
   near=(l[-1]<=hi and h[-1]>=lo) or lo<=c[-1]<=hi
   return bool(touched and near),lo,hi
 return False,None,None

def rsi_divergence(tf,bull=True):
 c,r=tf["close"],tf["rsi_series"]; piv=[]
 for i in range(max(2,len(c)-45),len(c)-2):
  if r[i] is None:continue
  if (bull and c[i]<=c[i-1] and c[i]<=c[i+1]) or (not bull and c[i]>=c[i-1] and c[i]>=c[i+1]):piv.append((c[i],r[i]))
 if len(piv)<2:return False
 a,b=piv[-2],piv[-1]
 return b[0]<a[0] and b[1]>a[1] if bull else b[0]>a[0] and b[1]<a[1]

async def get_tf(session,base,path,symbol,interval):
 raw=await get(session,base+path,{"symbol":symbol,"interval":interval,"limit":LIMIT})
 now=int(time.time()*1000)
 rows=[x for x in raw if int(x[6])<now]
 o=[float(x[1]) for x in rows]; h=[float(x[2]) for x in rows]; l=[float(x[3]) for x in rows]; c=[float(x[4]) for x in rows]; v=[float(x[5]) for x in rows]
 if len(c)<205: raise ValueError(f"Insufficient closed candles: {len(c)}")
 rs=rsi_series(c); ml,ms,mh=macd_data(c)
 return {"open":o,"high":h,"low":l,"closes":c,"close":c[-1],"ema20":ema(c,20),"ema50":ema(c,50),"ema200":ema(c,200),
         "rsi":rs[-1],"rsi_prev":rs[-2],"rsi_series":rs,"macd":ml[-1],"macd_signal":ms[-1],"macd_hist":mh[-1],"macd_hist_prev":mh[-2],
         "vol_ratio":v[-1]/(sum(v[-21:-1])/20) if sum(v[-21:-1]) else 0,
         "close_time":datetime.fromtimestamp(int(rows[-1][6])/1000,timezone.utc).isoformat()}

async def one(session,market,symbol,base,path):
 row={"market":market,"symbol":symbol,"status":"OK"}
 try:
  d,h4,h1,m=await asyncio.gather(*(get_tf(session,base,path,symbol,x) for x in FRAMES.values()))
  bo,blo,bhi=order_block_state(h1,True); so,slo,shi=order_block_state(h1,False)
  bull_macd=h1["macd"]>h1["macd_signal"] and h1["macd_hist"]>h1["macd_hist_prev"]
  bear_macd=h1["macd"]<h1["macd_signal"] and h1["macd_hist"]<h1["macd_hist_prev"]
  bull_div=rsi_divergence(h1,True); bear_div=rsi_divergence(h1,False)
  pl=min(h1["low"][-11:-1]); ph=max(h1["high"][-11:-1])
  bull_sweep=h1["low"][-1]<pl and h1["close"]>pl
  bear_sweep=h1["high"][-1]>ph and h1["close"]<ph
  bull_rec=h1["rsi_prev"]<30<=h1["rsi"] or m["rsi_prev"]<30<=m["rsi"]
  bear_rec=h1["rsi_prev"]>70>=h1["rsi"] or m["rsi_prev"]>70>=m["rsi"]
  row.update(rsi_recovery_bull=bull_rec,rsi_recovery_bear=bear_rec,
   bullish_order_block_filled=bo,bullish_ob_low=blo,bullish_ob_high=bhi,
   bearish_order_block_filled=so,bearish_ob_low=slo,bearish_ob_high=shi,
   macd_bullish=bull_macd,macd_bearish=bear_macd,
   bullish_rsi_divergence=bull_div,bearish_rsi_divergence=bear_div,
   bullish_liquidity_sweep=bull_sweep,bearish_liquidity_sweep=bear_sweep,
   long_categories="; ".join([n for n,v in [("RSI RECOVERY",bull_rec),("BULLISH ORDER BLOCK FILLED",bo),("MACD BULLISH",bull_macd),("BULLISH RSI DIVERGENCE",bull_div),("BULLISH LIQUIDITY SWEEP",bull_sweep)] if v]),
   short_categories="; ".join([n for n,v in [("RSI ROLLOVER",bear_rec),("BEARISH ORDER BLOCK FILLED",so),("MACD BEARISH",bear_macd),("BEARISH RSI DIVERGENCE",bear_div),("BEARISH LIQUIDITY SWEEP",bear_sweep)] if v]))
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
 categories=[
  ("RSI RECOVERY","rsi_recovery_bull"),("RSI ROLLOVER","rsi_recovery_bear"),
  ("BULLISH ORDER BLOCK FILLED","bullish_order_block_filled"),("BEARISH ORDER BLOCK FILLED","bearish_order_block_filled"),
  ("MACD BULLISH","macd_bullish"),("MACD BEARISH","macd_bearish"),
  ("BULLISH RSI DIVERGENCE","bullish_rsi_divergence"),("BEARISH RSI DIVERGENCE","bearish_rsi_divergence"),
  ("BULLISH LIQUIDITY SWEEP","bullish_liquidity_sweep"),("BEARISH LIQUIDITY SWEEP","bearish_liquidity_sweep")]
 category_counts={}
 for title,key in categories:
  matches=[x for x in good if x.get(key)]
  category_counts[title]=len(matches)
  lines += ["",f"## {title}","","| Market | Pair | Price | RSI 1H | RSI 30m | Vol x |","|---|---|---:|---:|---:|---:|"]
  for x in matches[:100]:lines.append(f"| {x['market']} | {x['symbol']} | {x['price']} | {x['rsi_1h']:.1f} | {x['rsi_30m']:.1f} | {x['volume_ratio_30m']:.2f} |")
  if not matches:lines.append("| — | No qualifying pairs | — | — | — | — |")
 rec=[x for x in good if x["rsi_recovery_1h"] or x["rsi_recovery_30m"]]
 lines+=["","## RSI recovery flags",""]+[f"- {x['market']} {x['symbol']}: 1H={x['rsi_recovery_1h']}, 30m={x['rsi_recovery_30m']}" for x in rec[:100]]
 lines+=["","Full readings and per-symbol errors are in the CSV artifact."]
 md=OUT/f"scan_{stamp}.md";md.write_text("\n".join(lines),encoding="utf-8")
 summary={"started":start.isoformat(),"finished":end.isoformat(),"listed":counts,"attempted":len(results),"successful":len(good),"errors":len(results)-len(good),"bullish_watch":len(bulls),"bearish_watch":len(bears),"category_counts":category_counts}
 (OUT/"latest_summary.json").write_text(json.dumps(summary,indent=2))
 print(json.dumps(summary,indent=2))
 if not good: raise SystemExit("No successful pair scans. Check market listing errors.")
if __name__=="__main__":asyncio.run(main())
