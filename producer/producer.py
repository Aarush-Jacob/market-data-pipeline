import json
import time
import requests
import logging
from datetime import datetime
from kafka import KafkaProducer
import sys
sys.path.insert(0, '..')
from config import API_KEY

# Logging setup
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[
        logging.FileHandler('../data/producer.log'),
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
    "IQV", "RMD", "DXCM", "PAYC", "POOL", "STE", "CFG", "HBAN", "KEY", "RF",
    "MTB", "FITB", "NUE", "STLD", "ALB", "LYB", "EMN", "CE", "LIN", "IFF",
    "FMC", "CF", "MOS", "DE", "AGCO", "WMT", "NKE", "LULU", "PVH", "RL",
    "LOW", "ORLY", "AZO", "AAP", "GPC", "MAR", "HLT", "H", "CHH", "WH",
    "DAL", "UAL", "AAL", "LUV", "ALK", "UPS", "XPO", "CHRW", "EXPD", "JBHT",
    "SAIA", "ODFL", "WERN", "KNX", "NEE", "DUK", "SO", "D", "EXC", "AEP",
    "SRE", "XEL", "ES", "WEC", "AMT", "CCI", "EQIX", "DLR", "PSA", "EXR",
    "AVB", "EQR", "MAA", "SPG", "O", "VICI", "DIS", "CMCSA", "PARA", "FOX",
    "PYPL", "SQ", "COIN", "SNOW", "DDOG", "MDB", "NOW", "WDAY", "UBER", "ABNB",
    "DASH", "SHOP", "MELI", "SE", "BA", "LMT", "NOC", "HII", "TXT", "PFE",
    "BIIB", "REGN", "CVS", "MCK", "CAH", "CI", "CNC", "MOH", "TDOC", "ZM",
    "DOCU", "OKTA", "CRWD", "PANW", "SPLK", "GWRE", "PCTY", "IBM", "INFY",
    "CTSH", "LYFT", "GRUB", "CCL", "NCLH", "RCL", "HPQ", "WBA", "SNAP", "PINS",
    "MTCH", "BMBL", "NKE", "UAA", "HBI", "TPR", "VFC", "INTC", "QCOM", "MU",
    "WDC", "STX", "NTAP", "PSTG", "NTNX", "ZS", "NET", "FSLY", "ESTC", "SUMO",
    "DT", "NEWR", "PATH", "AMZN", "BABA", "JD", "PDD", "GRAB", "HOOD", "SOFI",
    "NU", "AFRM", "UPST", "LC", "OPEN", "RDFN", "Z", "COMP", "EXPI", "HOUS",
    "SQ", "V", "MA", "AXP", "DFS", "COF", "SYF", "ALLY", "CACC", "OMF",
    "BX", "KKR", "APO", "CG", "BAM", "ARES", "OWL", "BLUE", "FOLD", "RCKT",
    "NTLA", "BEAM", "EDIT", "CRSP", "FATE", "KYMR", "ALLO", "SANA", "CERE", "VERV",
    "MRNA", "BNTX", "NVAX", "VXRT", "OCGN", "INO", "SRNE", "DVAX", "IBRX", "CYDY",
    "PTON", "NLS", "HYFM", "XPOF", "PLNT", "VNET", "LWAY", "SKIN", "XPERI", "GENI",
    "DKNG", "RSI", "PENN", "CZR", "BYD", "RRR", "MGM", "LVS", "WYNN", "CHDN",
    "FWONK", "MSGN", "MSGS", "MSGE", "WWE", "EDR", "ENDEAVR", "TKO", "NFLX", "WMG",
    "UMG", "SPOT", "TTWO", "EA", "RBLX", "U", "PLTK", "SKLZ", "GLUU", "ZNGA",
    "TMUS", "VZ", "T", "LUMN", "FYBR", "CABO", "LBTYA", "LBTYK", "CHTR", "CMCSA",
    "WOW", "ATUS", "CNSL", "SHEN", "GNCMA", "OOMA", "NTGR", "CALX", "CIEN", "INFN",
    "LITE", "IIVI", "COHR", "VIAV", "NPTN", "AAOI", "FNSR", "OCLR", "RBBN", "ADTN",
    "CSCO", "JNPR", "ANET", "FFIV", "NTAP", "EMC", "HPE", "DELL", "LNVGY", "SNX",
    "CDW", "PCMG", "INSIGHT", "SHI", "CDWG", "GTEC", "WWT", "NWEA", "SAIC", "LDOS"
]

TICKERS = list(dict.fromkeys(TICKERS))

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )

def fetch_ticker_data(ticker):
    url = f"https://api.polygon.io/v2/aggs/ticker/{ticker}/prev?apiKey={API_KEY}"
    try:
        response = requests.get(url, timeout=5)
        if response.status_code == 200:
            data = response.json()
            results = data.get('results', [])
            if results:
                r = results[0]
                return {
                    'ticker': ticker,
                    'open': r.get('o', None),
                    'high': r.get('h', None),
                    'low': r.get('l', None),
                    'close': r.get('c', None),
                    'volume': r.get('v', None),
                    'vwap': r.get('vw', None),
                    'timestamp': datetime.utcnow().isoformat()
                }
    except Exception as e:
        logger.warning(f"Failed to fetch {ticker}: {e}")
    return None

def run_producer():
    producer = create_producer()
    event_count = 0
    logger.info(f"Starting producer with {len(TICKERS)} tickers")

    while True:
        batch_count = 0
        for ticker in TICKERS:
            data = fetch_ticker_data(ticker)
            if data and data['close']:
                producer.send('market_data', value=data)
                batch_count += 1
                event_count += 1

        producer.flush()
        logger.info(f"Batch complete — {batch_count} events sent | Total events: {event_count}")
        time.sleep(60)

if __name__ == "__main__":
    run_producer()