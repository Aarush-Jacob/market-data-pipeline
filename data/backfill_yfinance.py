import yfinance as yf
import boto3
import pandas as pd
import io
import sys
from datetime import datetime, timedelta

sys.path.append("/Users/aarushjacob/market_pipeline")
from config import AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_BUCKET_NAME, AWS_REGION

S3_PREFIX = "cleaned/backfill/"
END_DATE   = datetime.today().strftime("%Y-%m-%d")
START_DATE = (datetime.today() - timedelta(days=5*365)).strftime("%Y-%m-%d")

TICKERS = list(set([
    "AAPL","MSFT","GOOGL","AMZN","NVDA","META","TSLA","BRK-B","UNH","LLY",
    "JPM","V","XOM","AVGO","PG","MA","HD","CVX","MRK","ABBV","COST","PEP",
    "ADBE","KO","WMT","CSCO","MCD","CRM","ACN","TMO","ABT","DHR","LIN","NKE",
    "TXN","PM","NEE","RTX","AMGN","ORCL","HON","IBM","QCOM","AMD","INTU",
    "MS","UPS","GS","CAT","SPGI","BLK","AXP","GE","MDLZ","ADP","DE","T",
    "ISRG","BKNG","SYK","MMC","ZTS","CI","CB","REGN","SCHW","SO","DUK","MO",
    "TJX","AON","ELV","HUM","BSX","CME","PLD","WM","MCO","USB","F","GM",
    "BAC","WFC","C","GILD","VRTX","MRNA","BIIB","ILMN","IDXX","DXCM","MTD",
    "SHW","ECL","APD","PPG","EMR","ETN","PH","ROK","FDX","NSC","UNP","CSX",
    "DAL","UAL","AAL","LUV","JBLU","ALK","SBUX","CMG","YUM","QSR","DPZ",
    "DIS","NFLX","CMCSA","CHTR","VZ","PFE","JNJ","BMY","AZN","NVO",
    "GLD","SLV","USO","TLT","IEF","HYG","LQD","SPY","QQQ","IWM","DIA",
    "VTI","VOO","VEA","VWO","EFA","EEM","XLK","XLF","XLE","XLV","XLI",
    "XLP","XLY","XLU","XLB","XLRE","ARKK","ARKG","ARKW","ARKF","ARKQ",
    "COIN","MSTR","MARA","RIOT","SQ","PYPL","AFRM","SOFI","UPST",
    "SNOW","DDOG","NET","CRWD","ZS","OKTA","PANW","FTNT","CYBR",
    "SHOP","ETSY","EBAY","CHWY","UBER","LYFT","DASH","ABNB","EXPE",
    "ZM","DOCU","PTON","INTC","MU","KLAC","LRCX","AMAT","ASML","MCHP",
    "TWLO","HUBS","BILL","MDB","CFLT","AMT","CCI","EQIX","DLR","PSA",
    "XOM","COP","EOG","SLB","HAL","MPC","VLO","LMT","NOC","GD","BA","AXON",
    "RIVN","LCID","NKLA","SPCE","F","GM","INTC","WDC","STX",
]))

s3 = boto3.client(
    "s3",
    aws_access_key_id=AWS_ACCESS_KEY,
    aws_secret_access_key=AWS_SECRET_KEY,
    region_name=AWS_REGION,
)

def upload_parquet(df, key):
    buf = io.BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)
    s3.put_object(Bucket=AWS_BUCKET_NAME, Key=key, Body=buf.getvalue())

def backfill_ticker(ticker):
    try:
        df = yf.download(ticker, start=START_DATE, end=END_DATE,
                         auto_adjust=True, progress=False)
        if df.empty:
            return 0
        df = df.reset_index()
        df.columns = [c[0] if isinstance(c, tuple) else c for c in df.columns]
        df = df.rename(columns={
            "Date":"date","Open":"open","High":"high",
            "Low":"low","Close":"close","Volume":"volume"
        })
        df["ticker"] = ticker
        df["vwap"] = (df["high"] + df["low"] + df["close"]) / 3
        df["source"] = "yfinance_backfill"
        df["ingested_at"] = datetime.utcnow().isoformat()
        upload_parquet(df[["date","ticker","open","high","low","close","volume","vwap","source","ingested_at"]],
                       f"{S3_PREFIX}{ticker}.parquet")
        return len(df)
    except Exception as e:
        print(f"  ERROR {ticker}: {e}")
        return 0

if __name__ == "__main__":
    total = 0
    print(f"Backfill: {len(TICKERS)} tickers | {START_DATE} → {END_DATE}\n")
    for i, ticker in enumerate(TICKERS):
        count = backfill_ticker(ticker)
        total += count
        print(f"[{i+1:>3}/{len(TICKERS)}] {ticker:<8} {count} rows  |  total: {total:,}")
    print(f"\n✅ Done. {total:,} records → s3://{AWS_BUCKET_NAME}/{S3_PREFIX}")
