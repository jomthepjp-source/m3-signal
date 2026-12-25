"""สัญญาณ M3 รายวัน จากคลังสาธารณะ data.binance.vision (ไม่มี API key ไม่ส่งออเดอร์)"""
import csv,io,json,re,time,zipfile,statistics,datetime as dt
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.request import urlopen
from urllib.error import HTTPError
LIST='https://s3-ap-northeast-1.amazonaws.com/data.binance.vision?delimiter=/&prefix=data/futures/um/daily/klines/'
FILE='https://data.binance.vision/data/futures/um/daily/klines/{s}/1d/{s}-1d-{d}.zip'
HERE=Path(__file__).resolve().parent;CACHE=HERE/'history.json';OUT=HERE/'signals.json'
# ไม่ใช่คริปโต (หุ้น/ETF/โลหะ/น้ำมัน) ถ้ามีสัญญาใหม่ประเภทนี้ ให้เติมชื่อที่นี่
NON={x+'USDT' for x in 'XAU XAG XPT XPD PAXG CL BZ NATGAS COPPER SNDK MU SOXL SOXS SPCX SKHYNIX SKHY KORU DRAM SNXX EWY MRVL INTC CRCL MUU QQQ SAMSUNG NBIS'.split()}
def get(url):
    for n in range(4):
        try:
            with urlopen(url,timeout=40) as r:return r.read()
        except HTTPError as e:
            if e.code==404:return None
            if n==3:raise
        except OSError:
            if n==3:raise
        time.sleep(3*(n+1))
def symbols():
    out=[];marker=''
    while True:
        x=get(LIST+('&marker='+marker if marker else '')).decode()
        out+=re.findall(r'<Prefix>data/futures/um/daily/klines/([A-Z0-9]+USDT)/</Prefix>',x)
        m=re.search(r'<NextMarker>([^<]+)</NextMarker>',x)
        if not m:return out
        marker=m.group(1)
def bar(job):
    s,d=job;raw=get(FILE.format(s=s,d=d))
    if raw is None:return s,d,None
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        for r in csv.reader(io.TextIOWrapper(z.open(z.namelist()[0]))):
            if r and r[0].isdigit():return s,d,[float(r[7]),float(r[10])]   # มูลค่าซื้อขาย, แรงซื้อ
    return s,d,None
def pick(hist,days):
    """days = 40 วันล่าสุดที่ปิดแล้ว เรียงจากเก่าไปใหม่"""
    el=[s for s,b in hist.items() if s not in NON and all(d in b and b[d] and b[d][0]>0 for d in days)]
    top=sorted(el,key=lambda s:(-statistics.median(hist[s][d][0] for d in days[-30:]),s))[:20]
    if len(top)<10:raise SystemExit(f'ข้อมูลไม่พอ: ผ่านเงื่อนไขแค่ {len(top)} เหรียญ')
    score={s:sum(hist[s][d][1]/hist[s][d][0] for d in days[-5:])/5 for s in top}
    order=sorted(top,key=score.get)
    return order[-3:][::-1],order[:3]
def main():
    today=dt.datetime.now(dt.UTC).date()
    days=[str(today-dt.timedelta(n)) for n in range(40,0,-1)]
    hist=json.loads(CACHE.read_text()) if CACHE.exists() else {}
    if bar(('BTCUSDT',days[-1]))[2] is None:
        print('คลังยังไม่มีข้อมูลของ',days[-1],'จะลองใหม่รอบหน้า');return
    syms=symbols()
    jobs=[(s,d) for s in syms for d in days if not hist.get(s,{}).get(d)]
    with ThreadPoolExecutor(16) as pool:
        for s,d,v in pool.map(bar,jobs):
            if v:hist.setdefault(s,{})[d]=v
    hist={s:{d:v for d,v in b.items() if d in days} for s,b in hist.items()}
    CACHE.write_text(json.dumps({s:b for s,b in hist.items() if b},separators=(',',':')))
    buy,sell=pick(hist,days);entry=today+dt.timedelta(1)
    log=json.loads(OUT.read_text()) if OUT.exists() else []
    if not any(x['entry']==str(entry) for x in log):
        log.insert(0,dict(entry=str(entry),close=str(entry+dt.timedelta(10)),buy=buy,sell=sell,data_to=days[-1]))
    OUT.write_text(json.dumps(log[:30],ensure_ascii=False,indent=1),encoding='utf-8')
    print(entry,'BUY',buy,'SELL',sell)
if __name__=='__main__':main()
