import requests
import boto3
import json
import time
import logging
from datetime import datetime, timedelta
import sys
sys.path.insert(0, '..')
from config import API_KEY, AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_BUCKET_NAME, AWS_REGION

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[
        logging.FileHandler('backfill.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

TICKERS = [
    "AAPL", "MSFT", "AMZN", "NVDA", "GOOGL", "META", "LLY", "AVGO", "JPM",
    "TSLA", "UNH", "V", "XOM", "MA", "JNJ", "PG", "COST", "HD", "MRK",
    "ABBV", "CVX", "CRM", "BAC", "NFLX", "AMD", "PEP", "KO", "TMO", "ORCL",
    "ACN", "MCD", "CSCO", "ABT", "GE", "DHR", "TXN", "ADBE", "PM", "CAT",
    "MS", "GS", "INTU", "ISRG", "AMGN", "AXP", "BKNG", "RTX", "SPGI", "BLK",
    "SYK", "VRTX", "GILD", "T", "MDT", "ADP", "SCHW", "C", "MMC", "ZTS",
    "PLD", "CB", "MO", "SO", "DUK", "BMY", "ETN", "AON", "CME", "ELV",
    "BSX", "WM", "ITW", "SHW", "NOC", "BDX", "TJX", "CL", "MMM", "USB",
    "PNC", "GD", "ICE", "NSC", "FDX", "EMR", "ECL", "APD", "HUM", "MET",
    "PSA", "WELL", "FCX", "TGT", "F", "GM", "ROST", "AIG", "STZ", "OXY",
    "COF", "EW", "PCAR", "CTVA", "KMB", "MCO", "DVN", "HCA", "CTAS", "KLAC",
    "MCHP", "LRCX", "AMAT", "SNPS", "CDNS", "FTNT", "ANSS", "IDXX", "WAT",
    "IQV", "RMD", "DXCM", "PAYC", "POOL", "CFG", "HBAN", "KEY", "RF",
    "MTB", "FITB", "NUE", "STLD", "ALB", "LYB", "EMN", "CE", "LIN", "IFF",
    "FMC", "CF", "MOS", "DE", "AGCO", "WMT", "NKE", "LULU", "PVH", "RL",
    "LOW", "ORLY", "AZO", "AAP", "GPC", "MAR", "HLT", "H", "CHH", "WH",
    "DAL", "UAL", "AAL", "LUV", "ALK", "UPS", "XPO", "CHRW", "EXPD", "JBHT",
    "SAIA", "ODFL", "NEE", "DUK", "SO", "D", "EXC", "AEP", "SRE", "XEL",
    "AMT", "CCI", "EQIX", "DLR", "EXR", "AVB", "EQR", "MAA", "SPG", "O",
    "VICI", "DIS", "CMCSA", "PARA", "PYPL", "SQ", "COIN", "SNOW", "DDOG",
    "MDB", "NOW", "WDAY", "UBER", "ABNB", "DASH", "SHOP", "MELI", "SE",
    "BA", "LMT", "NOC", "HII", "PFE", "BIIB", "REGN", "CVS", "MCK", "CAH",
    "CI", "CNC", "MOH", "ZM", "DOCU", "OKTA", "CRWD", "PANW", "IBM", "INFY",
    "CTSH", "LYFT", "CCL", "NCLH", "RCL", "SNAP", "PINS", "INTC", "QCOM",
    "MU", "WDC", "STX", "NTAP", "ZS", "NET", "HOOD", "SOFI", "AFRM"
]

s3 = boto3.client(
    's3',
    aws_access_key_id=AWS_ACCESS_KEY,
    aws_secret_access_key=AWS_SECRET_KEY,
    region_name=AWS_REGION
)

def fetch_historical(ticker, date_str):
    url = f"https://api.polygon.io/v2/aggs/ticker/{ticker}/range/1/day/{date_str}/{date_str}?apiKey={API_KEY}"
    try:
        r = requests.get(url, timeout=5)
        if r.status_code == 200:
            data = r.json()
            results = data.get('results', [])
            if results:
                res = results[0]
                return {
                    'ticker': ticker,
                    'date': date_str,
                    'open': res.get('o'),
                    'high': res.get('h'),
                    'low': res.get('l'),
                    'close': res.get('c'),
                    'volume': res.get('v'),
                    'vwap': res.get('vw'),
                    'transactions': res.get('n'),
                    'timestamp': datetime.utcnow().isoformat()
                }
    except Exception as e:
        logger.warning(f"Failed {ticker} {date_str}: {e}")
    return None

def write_to_s3(records, date_str):
    if not records:
        return
    key = f"raw/backfill/date={date_str}/data.json"
    body = '\n'.join(json.dumps(r) for r in records)
    s3.put_object(
        Bucket=AWS_BUCKET_NAME,
        Key=key,
        Body=body.encode('utf-8')
    )
    logger.info(f"Wrote {len(records)} records to s3://{AWS_BUCKET_NAME}/{key}")

def run_backfill(days=180):
    total_records = 0
    end_date = datetime.today()
    
    for day_offset in range(days):
        target_date = end_date - timedelta(days=day_offset)
        if target_date.weekday() >= 5:  # skip weekends
            continue
        date_str = target_date.strftime('%Y-%m-%d')
        day_records = []

        for ticker in TICKERS:
            record = fetch_historical(ticker, date_str)
            if record:
                day_records.append(record)
            time.sleep(0.05)  # rate limiting

        write_to_s3(day_records, date_str)
        total_records += len(day_records)
        logger.info(f"Date {date_str} complete — {len(day_records)} tickers | Total records: {total_records}")

    logger.info(f"Backfill complete — {total_records} total records written to S3")

if __name__ == "__main__":
    run_backfill(days=180)