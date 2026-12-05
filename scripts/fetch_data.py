import json, logging, random, time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import akshare as ak
import pandas as pd
ROOT=Path(__file__).resolve().parents[1]; OUT=ROOT/"data/latest.json"; TZ=ZoneInfo("Asia/Shanghai")
logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
def get_constituents():
 d=ak.index_stock_cons_csindex(symbol="000300"); cc=next((c for c in ["成分券代码","成分股代码","证券代码"] if c in d.columns),None); nc=next((c for c in ["成分券名称","成分股名称","证券简称"] if c in d.columns),None)
 if not cc or not nc or d.empty: raise RuntimeError("沪深300成分股接口字段变化："+str(list(d.columns)))
 a=[{"code":str(r[cc]).zfill(6),"name":str(r[nc])} for _,r in d.iterrows() if str(r[cc]).isdigit()]
 if len(a)<250: raise RuntimeError("成分股数量异常："+str(len(a)))
 return a
def fetch(code):
 market="sh" if code.startswith(("6","9")) else "sz"; err=None
 for i in range(4):
  try:
   d=ak.stock_individual_fund_flow(stock=code,market=market)
   if d is None or d.empty: raise RuntimeError("资金流数据为空")
   if "日期" not in d or "主力净流入-净额" not in d: raise RuntimeError("资金流字段变化："+str(list(d.columns)))
   d=d.copy(); d["日期"]=pd.to_datetime(d["日期"],errors="coerce"); d["主力净流入-净额"]=pd.to_numeric(d["主力净流入-净额"],errors="coerce")
   if "主力净流入-净占比" in d: d["主力净流入-净占比"]=pd.to_numeric(d["主力净流入-净占比"].astype(str).str.replace("%","",regex=False),errors="coerce")
   return d.dropna(subset=["日期","主力净流入-净额"]).sort_values("日期",ascending=False)
  except Exception as e: err=e; time.sleep((i+1)*2+random.random())
 raise RuntimeError(str(err))
def build(s,d):
 d=d.head(60); nc="主力净流入-净额"; pc="主力净流入-净占比"; flows={}
 for k,n in [("1",1),("5",5),("20",20),("60",60)]:
  x=d.head(n); flows[k]={"net":round(float(x[nc].sum()),2),"strength":round(float(x[pc].dropna().mean()),4) if pc in x and x[pc].notna().any() else None,"days":len(x)} if len(x)==n else {"net":None,"strength":None,"days":len(x)}
 vals=d[nc].tolist(); streak=0
 for v in vals:
  if v>0: streak+=1
  else: break
 ratios=d[pc].dropna().tolist() if pc in d else []; r1=ratios[0] if ratios else None; r5=sum(ratios[:5])/min(5,len(ratios)) if ratios else None; r20=sum(ratios[:20])/min(20,len(ratios)) if ratios else None
 strengthen=r1 is not None and r5 is not None and r20 is not None and r1>r5>r20 and vals and vals[0]>0
 signals=[]
 if streak>=5: signals.append("连续5日流入")
 elif streak>=3: signals.append("连续3日流入")
 if strengthen: signals.append("资金强度增强")
 if flows["20"]["net"] is not None and flows["60"]["net"] is not None and flows["20"]["net"]>0 and flows["60"]["net"]>0: signals.append("中长期持续流入")
 last=d.iloc[0]; return {"code":s["code"],"name":s["name"],"close":None,"change":None,"flow":flows,"signals":signals,"positive_streak":streak,"latest_trade_date":last["日期"].strftime("%Y-%m-%d")}
def main():
 now=datetime.now(TZ); stocks=get_constituents(); out=[]; fails=[]; logging.info("沪深300成分股：%s",len(stocks))
 for i,s in enumerate(stocks,1):
  try: out.append(build(s,fetch(s["code"])))
  except Exception as e: logging.warning("%s %s",s["code"],e); fails.append(s["code"])
  if i%25==0: logging.info("进度 %s/%s，成功%s",i,len(stocks),len(out))
  time.sleep(.2+random.random()*.12)
 if len(out)<240: raise RuntimeError(f"有效数据仅{len(out)}只，低于240只，保留上次数据")
 dates=[x["latest_trade_date"] for x in out]; trade=max(set(dates),key=dates.count)
 payload={"status":"ok" if len(out)>=285 else "partial","updated_at":now.isoformat(),"trade_date":trade,"source":"Eastmoney via AkShare","index":"沪深300","constituent_count":len(stocks),"valid_count":len(out),"failed_count":len(fails),"failures":fails,"stocks":sorted(out,key=lambda x:x["code"])}
 OUT.parent.mkdir(exist_ok=True); tmp=OUT.with_suffix(".tmp"); tmp.write_text(json.dumps(payload,ensure_ascii=False,indent=2),encoding="utf-8"); tmp.replace(OUT); logging.info("完成：%s/%s",len(out),len(stocks))
if __name__=="__main__": main()
