// =============================================================================
// CHAWIES PRO — MULTI-MARKET AGGREGATOR, SNAPSHOT & USER STATE SERVER
// =============================================================================
const express = require('express');
const fs = require('fs');
const path = require('path');

const app = express();
const PORT = Number(process.env.PORT || 3000);

app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET,POST,PUT,DELETE,OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});
app.use(express.json({ limit: '2mb' }));

// =============================================================================
// 1. UPSTREAM RATE-LIMITED REQUEST QUEUE & BACKGROUND STORE
// =============================================================================
class UpstreamRequestQueue {
  constructor({ concurrency = 4, minDelayMs = 90 } = {}) {
    this.concurrency = concurrency;
    this.minDelayMs = minDelayMs;
    this.running = 0;
    this.queue = [];
    this.lastRunAt = 0;
  }

  enqueue(fn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ fn, resolve, reject });
      this._pump();
    });
  }

  async _pump() {
    if (this.running >= this.concurrency || this.queue.length === 0) return;
    const now = Date.now();
    const waitMs = Math.max(0, this.minDelayMs - (now - this.lastRunAt));
    if (waitMs > 0) {
      setTimeout(() => this._pump(), waitMs);
      return;
    }

    const job = this.queue.shift();
    if (!job) return;
    this.running++;
    this.lastRunAt = Date.now();

    try {
      const res = await job.fn();
      job.resolve(res);
    } catch (err) {
      job.reject(err);
    } finally {
      this.running--;
      this._pump();
    }
  }
}

const okxQueue = new UpstreamRequestQueue({ concurrency: 4, minDelayMs: 110 });
const binanceQueue = new UpstreamRequestQueue({ concurrency: 6, minDelayMs: 60 });
const yahooQueue = new UpstreamRequestQueue({ concurrency: 4, minDelayMs: 90 });

const backgroundStore = {
  CRYPTO: { items: [], updatedAt: 0 },
  TOKEN: { items: [], updatedAt: 0 },
  CFD: { items: [], updatedAt: 0 },
  STOCKS: { items: [], updatedAt: 0 }
};

// =============================================================================
// 2. MARKET CATALOGS & YAHOO FINANCE / OKX / BINANCE MAPPINGS
// =============================================================================
const YAHOO_SYMBOL_MAP = {
  // FX Majors & Crosses
  EURUSD: 'EURUSD=X', GBPUSD: 'GBPUSD=X', USDJPY: 'JPY=X', USDCAD: 'CAD=X',
  AUDUSD: 'AUDUSD=X', NZDUSD: 'NZDUSD=X', USDCHF: 'CHF=X', EURGBP: 'EURGBP=X',
  EURJPY: 'EURJPY=X', EURCHF: 'EURCHF=X', EURAUD: 'EURAUD=X', EURCAD: 'EURCAD=X',
  EURNZD: 'EURNZD=X', EURTRY: 'EURTRY=X', EURSEK: 'EURSEK=X', EURNOK: 'EURNOK=X',
  GBPJPY: 'GBPJPY=X', GBPCHF: 'GBPCHF=X', GBPAUD: 'GBPAUD=X', GBPCAD: 'GBPCAD=X',
  GBPNZD: 'GBPNZD=X', GBPTRY: 'GBPTRY=X', AUDJPY: 'AUDJPY=X', AUDCAD: 'AUDCAD=X',
  AUDCHF: 'AUDCHF=X', AUDNZD: 'AUDNZD=X', NZDJPY: 'NZDJPY=X', NZDCAD: 'NZDCAD=X',
  NZDCHF: 'NZDCHF=X', CADJPY: 'CADJPY=X', CADCHF: 'CADCHF=X', CHFJPY: 'CHFJPY=X',
  USDTRY: 'TRY=X', USDMXN: 'MXN=X', USDZAR: 'ZAR=X', USDBRL: 'BRL=X',
  USDSEK: 'SEK=X', USDNOK: 'NOK=X', USDDKK: 'DKK=X', USDSGD: 'SGD=X',
  USDHKD: 'HKD=X', USDCNH: 'CNH=X', USDPLN: 'PLN=X', USDHUF: 'HUF=X',
  USDCZK: 'CZK=X', USDINR: 'INR=X', USDKRW: 'KRW=X',
  // Indices
  US500: '^GSPC', US100: '^NDX', US30: '^DJI', US2000: '^RUT',
  GER40: '^GDAXI', UK100: '^FTSE', FRA40: '^FCHI', EU50: '^STOXX50E',
  JP225: '^N225', HK50: '^HSI', AUS200: '^AXJO', DXY: 'DX-Y.NYB',
  // Metals & Energies
  XAUUSD: 'GC=F', XAGUSD: 'SI=F', XPTUSD: 'PL=F', XPDUSD: 'PA=F',
  USOIL: 'CL=F', UKOIL: 'BZ=F', NATGAS: 'NG=F', COPPER: 'HG=F',
  // Crypto CFDs
  BTCUSD: 'BTC-USD', ETHUSD: 'ETH-USD'
};

const STANDARD_OKX_X_COINS = new Set([
  'XTZ', 'XAUT', 'XEC', 'XCH', 'XDC', 'XNO', 'XVS', 'XAI', 'XION', 'XTER', 'XPL', 'XETA', 'XPR', 'XEN', 'XCN', 'XVG'
]);

const OKX_XSTOCK_UNDERLYINGS = [
  'AAPL', 'AAOI', 'ABBV', 'ACN', 'ADBE', 'ADI', 'AEHR', 'ALAB', 'AMZN', 'AMD',
  'AMAT', 'AMC', 'AMGN', 'ANT', 'APP', 'APLD', 'ARM', 'ASTS', 'ASML', 'AVGO',
  'AXTI', 'BAC', 'BB', 'BE', 'BIDU', 'BMNR', 'BOT', 'BRKB', 'BSP', 'BX',
  'CBRS', 'CEG', 'CGNX', 'CIEN', 'COIN', 'COHR', 'COST', 'CRCL', 'CRWD', 'CRWV',
  'CRM', 'CRDO', 'CSCO', 'CVNA', 'CYPH', 'DDOG', 'DELL', 'DKNG', 'FLNC', 'FLY',
  'FLEX', 'FWDI', 'GEV', 'GE', 'GILD', 'GLW', 'GME', 'GOOGL', 'GPRO', 'GS',
  'GTLB', 'HIMS', 'HOOD', 'HPE', 'HUT', 'IBM', 'IBKR', 'INTC', 'INFQ', 'IONQ',
  'IREN', 'ISRG', 'JNJ', 'JPM', 'KLAC', 'KO', 'LITE', 'LLY', 'LRCX', 'LUNR',
  'MARA', 'MCD', 'META', 'MINIMAX', 'MP', 'MPWR', 'MRVL', 'MRNA', 'MRK', 'MSTR',
  'MSFT', 'MU', 'NBIS', 'NET', 'NFLX', 'NKE', 'NOW', 'NVDA', 'NVO', 'OKTA',
  'OKLO', 'ONDS', 'ON', 'ORCL', 'OSCR', 'OUST', 'PANW', 'PDD', 'PENG', 'PEP',
  'PFE', 'PLTR', 'POPMART', 'POET', 'PURR', 'PYPL', 'QCOM', 'QNT', 'RDDT', 'RDW',
  'RIVN', 'RIOT', 'RKLB', 'ROK', 'SECZ', 'SHAZ', 'SHEIN', 'SHOP', 'SIMO', 'SKHY',
  'SMCI', 'SNDK', 'SNOW', 'SONY', 'SOFI', 'SPCX', 'STRC', 'TER', 'TEM', 'TEAM',
  'TSM', 'TSLA', 'TSEM', 'TTWO', 'TTMI', 'TWLO', 'TWST', 'TXN', 'UNH', 'USAR',
  'V', 'VICR', 'VRT', 'WDC', 'WEN', 'WMT', 'XIAOMI', 'XOM', 'ZHONGJI', 'ZM'
];
const OKX_XSTOCK_BASES = new Set(OKX_XSTOCK_UNDERLYINGS.map((u) => `X${u}`));

const SERVER_CFD_CATALOG = Object.keys(YAHOO_SYMBOL_MAP).map((sym) => ({
  symbol: sym,
  yahoo: YAHOO_SYMBOL_MAP[sym],
  tv: sym === 'BTCUSD' ? 'BINANCE:BTCUSDT'
    : sym === 'ETHUSD' ? 'BINANCE:ETHUSDT'
    : sym === 'DXY' ? 'TVC:DXY'
    : sym === 'USOIL' ? 'TVC:USOIL'
    : sym === 'UKOIL' ? 'TVC:UKOIL'
    : sym === 'US500' ? 'FOREXCOM:SPX500'
    : sym === 'US100' ? 'FOREXCOM:NSXUSD'
    : sym === 'US30' ? 'FOREXCOM:DJI'
    : sym === 'US2000' ? 'FOREXCOM:US2000'
    : sym === 'GER40' ? 'FOREXCOM:GRXEUR'
    : sym === 'UK100' ? 'FOREXCOM:UK100'
    : sym === 'FRA40' ? 'FOREXCOM:FR40EUR'
    : sym === 'EU50' ? 'FOREXCOM:EU50EUR'
    : sym === 'JP225' ? 'FOREXCOM:JP225'
    : sym === 'HK50' ? 'FOREXCOM:HK50'
    : sym === 'AUS200' ? 'FOREXCOM:AU200'
    : sym === 'NATGAS' ? 'OANDA:NATGASUSD'
    : sym === 'COPPER' ? 'OANDA:XCUUSD'
    : `OANDA:${sym}`
}));

const SERVER_STOCKS_CATALOG = [
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'ANET', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM',
  'INTC', 'HOOD', 'SOFI', 'UBER', 'SNOW', 'BABA', 'NIO', 'SHOP', 'PYPL', 'DIS',
  'ASML', 'TSM', 'AMAT', 'LRCX', 'KLAC', 'MRVL', 'ON', 'ADI', 'NXPI', 'MCHP',
  'TXN', 'DELL', 'HPE', 'CSCO', 'IBM', 'ACN', 'SNDK', 'WDC', 'STX', 'CIEN',
  'ADBE', 'NOW', 'INTU', 'PANW', 'CRWD', 'ZS', 'FTNT', 'NET', 'DDOG', 'MDB',
  'TEAM', 'WDAY', 'OKTA', 'GTLB', 'APP', 'TTWO', 'RBLX', 'SPOT', 'ROKU', 'DASH',
  'ASTS', 'RKLB', 'LUNR', 'IONQ', 'OKLO', 'SMR', 'VST', 'CEG', 'GEV', 'RIVN',
  'LCID', 'CVNA', 'HIMS', 'CELH', 'DKNG', 'ABNB', 'BKNG', 'AFRM', 'UPST', 'XYZ',
  'JPM', 'GS', 'BAC', 'MS', 'C', 'WFC', 'BLK', 'SCHW', 'AXP', 'V', 'MA', 'BRK-B',
  'LLY', 'NVO', 'UNH', 'JNJ', 'PFE', 'MRK', 'ABBV', 'TMO', 'ISRG', 'AMGN', 'GILD',
  'XOM', 'CVX', 'COP', 'SLB', 'OXY', 'BA', 'CAT', 'GE', 'HON', 'LMT', 'RTX', 'DE',
  'HD', 'LOW', 'MCD', 'SBUX', 'NKE', 'COST', 'WMT', 'PG', 'KO', 'PEP', 'T', 'VZ',
  'SPY', 'QQQ', 'IWM', 'DIA', 'GLD', 'SLV', 'TLT', 'SMH', 'XLE', 'XLF', 'XLK'
];

const OKX_EQUITY_PERP_SET = new Set([
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM',
  'INTC', 'HOOD', 'SOFI', 'UBER', 'SNOW', 'BABA', 'NIO', 'SHOP', 'PYPL', 'SPY', 'QQQ', 'IWM'
]);

function isServerTokenizedBase(base) {
  const b = String(base || '').toUpperCase();
  if (!b || b[0] !== 'X') return false;
  if (OKX_XSTOCK_BASES.has(b)) return true;
  if (STANDARD_OKX_X_COINS.has(b)) return false;
  if (b.length < 3) return false;
  const underlying = b.slice(1);
  return SERVER_STOCKS_CATALOG.includes(underlying) || OKX_EQUITY_PERP_SET.has(underlying);
}

// =============================================================================
// 3. TECHNICAL CALCULATORS & UPSTREAM FETCH HELPERS
// =============================================================================
function srvAggregateCandles(bars, factor) {
  if (!Array.isArray(bars) || bars.length === 0 || factor <= 1) return bars || [];
  const out = [];
  for (let i = 0; i < bars.length; i += factor) {
    const chunk = bars.slice(i, i + factor);
    if (!chunk.length) continue;
    out.push({
      ts: chunk[0].ts,
      o: chunk[0].o,
      h: Math.max(...chunk.map((b) => b.h)),
      l: Math.min(...chunk.map((b) => b.l)),
      c: chunk[chunk.length - 1].c,
      v: chunk.reduce((acc, b) => acc + (b.v || 0), 0)
    });
  }
  return out;
}

function srvComputeAdr21Pct(bars) {
  if (!Array.isArray(bars) || bars.length < 2) return 1.0;
  const slice = bars.slice(-21);
  let sumPct = 0;
  let cnt = 0;
  for (const b of slice) {
    if (b.l > 0 && b.h >= b.l) {
      sumPct += ((b.h - b.l) / b.l) * 100;
      cnt++;
    }
  }
  return cnt > 0 ? Number((sumPct / cnt).toFixed(2)) : 1.0;
}

function computeLastEma(bars, period) {
  if (!Array.isArray(bars) || bars.length === 0) return 0;
  const k = 2 / (period + 1);
  let ema = bars[0].c;
  for (let i = 1; i < bars.length; i++) {
    ema = bars[i].c * k + ema * (1 - k);
  }
  return ema;
}

function srvComputeEmaMap(barsE, barsV, barsC) {
  return {
    '1H_10': computeLastEma(barsE, 10),
    '1H_20': computeLastEma(barsE, 20),
    '1D_10': computeLastEma(barsV, 10),
    '1D_20': computeLastEma(barsV, 20),
    '1W_10': computeLastEma(barsC, 10),
    '1W_20': computeLastEma(barsC, 20)
  };
}

function buildPreliminaryServerAsset(c) {
  return {
    symbol: c.symbol,
    base: c.base,
    market: c.market || 'CRYPTO',
    bestExchange: c.bestExchange || 'BINANCE',
    tvSymbol: c.bestTvSymbol,
    bestTvSymbol: c.bestTvSymbol,
    price: c.price,
    open24h: c.open24h,
    vol24Usd: c.vol24Usd,
    avg7dVolM: Number((c.vol24Usd / 1e6).toFixed(2)),
    adrV21: c.market === 'TOKEN' ? 2.4 : 3.2,
    emaMap: {
      '1H_10': c.price,
      '1H_20': c.price,
      '1D_10': c.price,
      '1D_20': c.price,
      '1W_10': c.price,
      '1W_20': c.price
    },
    barsC: [],
    barsV: [],
    barsE: []
  };
}

async function fetchJsonSafe(url, timeoutMs = 8000) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: ctrl.signal,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) CHAWIES-Terminal/1.0',
        Accept: 'application/json'
      }
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

async function getSingleOkxTickerType(instId) {
  return okxQueue.enqueue(async () => {
    const json = await fetchJsonSafe(`https://www.okx.com/api/v5/market/ticker?instId=${encodeURIComponent(instId)}`, 6000);
    return json?.data?.[0] || null;
  });
}

async function fetchBinance24hTickers() {
  return binanceQueue.enqueue(async () => {
    const arr = await fetchJsonSafe('https://api.binance.com/api/v3/ticker/24hr', 10000);
    const map = new Map();
    if (!Array.isArray(arr)) return map;
    for (const t of arr) {
      if (!t.symbol || !t.symbol.endsWith('USDT')) continue;
      const base = t.symbol.slice(0, -4);
      const price = Number(t.lastPrice);
      const open24h = Number(t.openPrice);
      const vol24Usd = Number(t.quoteVolume);
      if (price > 0 && vol24Usd > 0) {
        map.set(`${base}-USDT`, { price, open24h, vol24Usd });
      }
    }
    return map;
  });
}

async function fetchBinanceKlinesAsBars(pairNoDash, interval = '15m', limit = 160) {
  return binanceQueue.enqueue(async () => {
    const url = `https://api.binance.com/api/v3/klines?symbol=${encodeURIComponent(pairNoDash)}&interval=${encodeURIComponent(interval)}&limit=${limit}`;
    const arr = await fetchJsonSafe(url, 8000);
    if (!Array.isArray(arr)) return [];
    return arr.map((k) => ({
      ts: Number(k[0]),
      o: Number(k[1]),
      h: Number(k[2]),
      l: Number(k[3]),
      c: Number(k[4]),
      v: Number(k[5])
    }));
  });
}

async function fetchOkxCandlesAsBars(instId, bar = '15m', limit = 160) {
  return okxQueue.enqueue(async () => {
    const url = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
    const json = await fetchJsonSafe(url, 8000);
    if (!Array.isArray(json?.data)) return [];
    return json.data
      .slice()
      .reverse()
      .map((k) => ({
        ts: Number(k[0]),
        o: Number(k[1]),
        h: Number(k[2]),
        l: Number(k[3]),
        c: Number(k[4]),
        v: Number(k[5])
      }));
  });
}

async function fetchStockOrForexBars(yahooSym, interval = '1h', range = '1mo') {
  return yahooQueue.enqueue(async () => {
    const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooSym)}?interval=${encodeURIComponent(interval)}&range=${encodeURIComponent(range)}`;
    const json = await fetchJsonSafe(url, 8000);
    const result = json?.chart?.result?.[0];
    if (!result || !Array.isArray(result.timestamp)) return [];
    const tsArr = result.timestamp;
    const q = result.indicators?.quote?.[0] || {};
    const bars = [];
    for (let i = 0; i < tsArr.length; i++) {
      const c = Number(q.close?.[i]);
      const o = Number(q.open?.[i]);
      const h = Number(q.high?.[i]);
      const l = Number(q.low?.[i]);
      if (!c || isNaN(c)) continue;
      bars.push({
        ts: tsArr[i] * 1000,
        o: o || c,
        h: h || c,
        l: l || c,
        c,
        v: Number(q.volume?.[i] || 0)
      });
    }
    return bars;
  });
}

// =============================================================================
// 4. BACKGROUND MULTI-EXCHANGE UNIVERSE WARMERS
// =============================================================================
async function warmCryptoAndTokenizedUniverses() {
  try {
    const [binMap, okxSpotRes, okxSwapRes] = await Promise.all([
      fetchBinance24hTickers(),
      okxQueue.enqueue(() => fetchJsonSafe('https://www.okx.com/api/v5/market/tickers?instType=SPOT', 10000)),
      okxQueue.enqueue(() => fetchJsonSafe('https://www.okx.com/api/v5/market/tickers?instType=SWAP', 10000))
    ]);

    const okxSpotMap = new Map();
    if (Array.isArray(okxSpotRes?.data)) {
      for (const d of okxSpotRes.data) {
        if (d.instId && d.instId.endsWith('-USDT')) {
          const price = Number(d.last);
          const open24h = Number(d.open24h);
          const vol24Usd = Number(d.volCcy24h || (Number(d.vol24h || 0) * price));
          if (price > 0) okxSpotMap.set(d.instId, { price, open24h, vol24Usd, instType: 'SPOT' });
        }
      }
    }

    const okxSwapMap = new Map();
    if (Array.isArray(okxSwapRes?.data)) {
      for (const d of okxSwapRes.data) {
        if (d.instId && d.instId.endsWith('-USDT-SWAP')) {
          const spotLike = d.instId.replace('-SWAP', '');
          const price = Number(d.last);
          const open24h = Number(d.open24h);
          const vol24Usd = Number(d.volCcy24h || (Number(d.vol24h || 0) * price));
          if (price > 0) okxSwapMap.set(spotLike, { price, open24h, vol24Usd, instId: d.instId, instType: 'SWAP' });
        }
      }
    }

    const tokenUniverse = [];
    const seenTokenBases = new Set();

    for (const [sym, spot] of okxSpotMap.entries()) {
      const base = sym.slice(0, -5);
      if (isServerTokenizedBase(base)) {
        seenTokenBases.add(base);
        tokenUniverse.push({
          symbol: sym,
          base,
          market: 'TOKEN',
          bestExchange: 'OKX',
          bestTvSymbol: `OKX:${base}USDT`,
          okxInstId: sym,
          price: spot.price,
          open24h: spot.open24h,
          vol24Usd: spot.vol24Usd
        });
      }
    }

    for (const [sym, swap] of okxSwapMap.entries()) {
      const base = sym.slice(0, -5);
      if (isServerTokenizedBase(base) && !seenTokenBases.has(base)) {
        seenTokenBases.add(base);
        tokenUniverse.push({
          symbol: sym,
          base,
          market: 'TOKEN',
          bestExchange: 'OKX',
          bestTvSymbol: `OKX:${base}USDT.P`,
          okxInstId: swap.instId,
          price: swap.price,
          open24h: swap.open24h,
          vol24Usd: swap.vol24Usd
        });
      }
    }

    const missingCatalog = OKX_XSTOCK_UNDERLYINGS
      .map((u) => `X${u}`)
      .filter((base) => !seenTokenBases.has(base));

    for (let i = 0; i < missingCatalog.length; i += 6) {
      const chunk = missingCatalog.slice(i, i + 6);
      await Promise.all(chunk.map(async (base) => {
        const spotId = `${base}-USDT`;
        const swapId = `${base}-USDT-SWAP`;
        const dSpot = await getSingleOkxTickerType(spotId);
        if (dSpot && Number(dSpot.last) > 0) {
          const price = Number(dSpot.last);
          tokenUniverse.push({
            symbol: spotId,
            base,
            market: 'TOKEN',
            bestExchange: 'OKX',
            bestTvSymbol: `OKX:${base}USDT`,
            okxInstId: spotId,
            price,
            open24h: Number(dSpot.open24h || price),
            vol24Usd: Number(dSpot.volCcy24h || (Number(dSpot.vol24h || 0) * price))
          });
          return;
        }
        const dSwap = await getSingleOkxTickerType(swapId);
        if (dSwap && Number(dSwap.last) > 0) {
          const price = Number(dSwap.last);
          tokenUniverse.push({
            symbol: spotId,
            base,
            market: 'TOKEN',
            bestExchange: 'OKX',
            bestTvSymbol: `OKX:${base}USDT.P`,
            okxInstId: swapId,
            price,
            open24h: Number(dSwap.open24h || price),
            vol24Usd: Number(dSwap.volCcy24h || (Number(dSwap.vol24h || 0) * price))
          });
        }
      }));
    }

    tokenUniverse.sort((a, b) => b.vol24Usd - a.vol24Usd);

    const allCryptoSyms = new Set([...binMap.keys(), ...okxSpotMap.keys()]);
    const cryptoCandidates = [];

    for (const sym of allCryptoSyms) {
      const base = sym.slice(0, -5);
      if (isServerTokenizedBase(base)) continue;
      if (/UP$|DOWN$|BULL$|BEAR$/.test(base)) continue;

      const b = binMap.get(sym);
      const o = okxSpotMap.get(sym);
      const bVol = b ? b.vol24Usd : 0;
      const oVol = o ? o.vol24Usd : 0;

      if (bVol >= oVol && b && b.price > 0) {
        cryptoCandidates.push({
          symbol: sym,
          base,
          market: 'CRYPTO',
          bestExchange: 'BINANCE',
          bestTvSymbol: `BINANCE:${base}USDT`,
          price: b.price,
          open24h: b.open24h,
          vol24Usd: b.vol24Usd
        });
      } else if (o && o.price > 0) {
        cryptoCandidates.push({
          symbol: sym,
          base,
          market: 'CRYPTO',
          bestExchange: 'OKX',
          bestTvSymbol: `OKX:${base}USDT`,
          okxInstId: sym,
          price: o.price,
          open24h: o.open24h,
          vol24Usd: o.vol24Usd
        });
      }
    }

    cryptoCandidates.sort((a, b) => b.vol24Usd - a.vol24Usd);
    const topCrypto = cryptoCandidates.slice(0, 260);

    if (backgroundStore.CRYPTO.items.length === 0) {
      backgroundStore.CRYPTO.items = topCrypto.map((c) => buildPreliminaryServerAsset(c));
      backgroundStore.CRYPTO.updatedAt = Date.now();
    }
    if (backgroundStore.TOKEN.items.length === 0) {
      backgroundStore.TOKEN.items = tokenUniverse.map((t) => buildPreliminaryServerAsset(t));
      backgroundStore.TOKEN.updatedAt = Date.now();
    }

    const existingCryptoMap = new Map(backgroundStore.CRYPTO.items.map((x) => [x.symbol, x]));
    const hydratedCrypto = [];

    for (let i = 0; i < topCrypto.length; i += 8) {
      const batch = topCrypto.slice(i, i + 8);
      await Promise.all(batch.map(async (c) => {
        const pairNoDash = `${c.base}USDT`;
        let bars15 = [];
        let bars1d = [];
        if (c.bestExchange === 'BINANCE') {
          [bars15, bars1d] = await Promise.all([
            fetchBinanceKlinesAsBars(pairNoDash, '15m', 160),
            fetchBinanceKlinesAsBars(pairNoDash, '1d', 30)
          ]);
        } else {
          [bars15, bars1d] = await Promise.all([
            fetchOkxCandlesAsBars(c.okxInstId || c.symbol, '15m', 160),
            fetchOkxCandlesAsBars(c.okxInstId || c.symbol, '1Dutc', 30)
          ]);
        }

        if (bars15.length >= 20) {
          const barsE = bars15.slice(-45);
          const barsV = srvAggregateCandles(bars15, 6);
          const barsC = bars1d.length >= 10 ? bars1d : srvAggregateCandles(bars15, 60);
          const adrV21 = srvComputeAdr21Pct(bars1d.length >= 5 ? bars1d : barsV);
          const volSlice = bars1d.slice(-7);
          const avg7dVolM = volSlice.length
            ? Number(((volSlice.reduce((s, b) => s + b.v * b.c, 0) / volSlice.length) / 1e6).toFixed(2))
            : Number((c.vol24Usd / 1e6).toFixed(2));
          const emaMap = srvComputeEmaMap(barsE, barsV, barsC);

          hydratedCrypto.push({
            symbol: c.symbol,
            base: c.base,
            market: 'CRYPTO',
            bestExchange: c.bestExchange,
            tvSymbol: c.bestTvSymbol,
            bestTvSymbol: c.bestTvSymbol,
            price: c.price,
            open24h: c.open24h,
            vol24Usd: c.vol24Usd,
            avg7dVolM,
            adrV21,
            emaMap,
            barsC,
            barsV,
            barsE
          });
        } else if (existingCryptoMap.has(c.symbol)) {
          hydratedCrypto.push({ ...existingCryptoMap.get(c.symbol), price: c.price, open24h: c.open24h, vol24Usd: c.vol24Usd });
        } else {
          hydratedCrypto.push(buildPreliminaryServerAsset(c));
        }
      }));
    }

    if (hydratedCrypto.length > 0) {
      backgroundStore.CRYPTO.items = hydratedCrypto;
      backgroundStore.CRYPTO.updatedAt = Date.now();
    }

    const existingTokenMap = new Map(backgroundStore.TOKEN.items.map((x) => [x.symbol, x]));
    const hydratedTokens = [];

    for (let i = 0; i < tokenUniverse.length; i += 4) {
      const batch = tokenUniverse.slice(i, i + 4);
      await Promise.all(batch.map(async (t) => {
        const instId = t.okxInstId || t.symbol;
        const [bars15, bars1d] = await Promise.all([
          fetchOkxCandlesAsBars(instId, '15m', 160),
          fetchOkxCandlesAsBars(instId, '1Dutc', 30)
        ]);
        if (bars15.length >= 15) {
          const barsE = bars15.slice(-45);
          const barsV = srvAggregateCandles(bars15, 6);
          const barsC = bars1d.length >= 8 ? bars1d : srvAggregateCandles(bars15, 60);
          const adrV21 = srvComputeAdr21Pct(bars1d.length >= 5 ? bars1d : barsV);
          const volSlice = bars1d.slice(-7);
          const avg7dVolM = volSlice.length
            ? Number(((volSlice.reduce((s, b) => s + b.v * b.c, 0) / volSlice.length) / 1e6).toFixed(2))
            : Number((t.vol24Usd / 1e6).toFixed(2));
          const emaMap = srvComputeEmaMap(barsE, barsV, barsC);

          hydratedTokens.push({
            symbol: t.symbol,
            base: t.base,
            market: 'TOKEN',
            bestExchange: 'OKX',
            tvSymbol: t.bestTvSymbol,
            bestTvSymbol: t.bestTvSymbol,
            price: t.price,
            open24h: t.open24h,
            vol24Usd: t.vol24Usd,
            avg7dVolM,
            adrV21,
            emaMap,
            barsC,
            barsV,
            barsE
          });
        } else if (existingTokenMap.has(t.symbol)) {
          hydratedTokens.push({ ...existingTokenMap.get(t.symbol), price: t.price, open24h: t.open24h, vol24Usd: t.vol24Usd });
        } else {
          hydratedTokens.push(buildPreliminaryServerAsset(t));
        }
      }));
    }

    if (hydratedTokens.length > 0) {
      backgroundStore.TOKEN.items = hydratedTokens;
      backgroundStore.TOKEN.updatedAt = Date.now();
    }
  } catch (err) {
    console.error('[CHAWIES] warmCryptoAndTokenizedUniverses error:', err.message);
  }
}

function buildPreliminaryEquityOrCfdAsset(sym, market, tvSymbol) {
  return {
    symbol: sym,
    base: sym,
    market,
    bestExchange: tvSymbol.split(':')[0],
    tvSymbol,
    bestTvSymbol: tvSymbol,
    price: 0,
    open24h: 0,
    vol24Usd: market === 'CFD' ? 250000000 : 120000000,
    avg7dVolM: market === 'CFD' ? 250 : 120,
    adrV21: market === 'CFD' ? 0.65 : 2.1,
    emaMap: { '1H_10': 0, '1H_20': 0, '1D_10': 0, '1D_20': 0, '1W_10': 0, '1W_20': 0 },
    barsC: [],
    barsV: [],
    barsE: []
  };
}

async function warmCfdAndStocksUniverses() {
  try {
    if (backgroundStore.CFD.items.length === 0) {
      backgroundStore.CFD.items = SERVER_CFD_CATALOG.map((c) => buildPreliminaryEquityOrCfdAsset(c.symbol, 'CFD', c.tv));
      backgroundStore.CFD.updatedAt = Date.now();
    }
    if (backgroundStore.STOCKS.items.length === 0) {
      backgroundStore.STOCKS.items = SERVER_STOCKS_CATALOG.map((sym) => {
        const tv = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;
        return buildPreliminaryEquityOrCfdAsset(sym, 'STOCKS', tv);
      });
      backgroundStore.STOCKS.updatedAt = Date.now();
    }

    const hydratedCfd = [];
    for (let i = 0; i < SERVER_CFD_CATALOG.length; i += 6) {
      const batch = SERVER_CFD_CATALOG.slice(i, i + 6);
      await Promise.all(batch.map(async (c) => {
        const [bars1h, bars1d] = await Promise.all([
          fetchStockOrForexBars(c.yahoo, '1h', '1mo'),
          fetchStockOrForexBars(c.yahoo, '1d', '3mo')
        ]);
        const ref = bars1h.length ? bars1h : bars1d;
        if (ref.length >= 5) {
          const price = ref[ref.length - 1].c;
          const prevDay = bars1d.length >= 2 ? bars1d[bars1d.length - 2].c : ref[0].o;
          const barsE = bars1h.slice(-45);
          const barsV = bars1d.slice(-40);
          const barsC = srvAggregateCandles(bars1d, 5);
          const adrV21 = srvComputeAdr21Pct(bars1d.length >= 5 ? bars1d : bars1h);
          const emaMap = srvComputeEmaMap(barsE, barsV, barsC);

          hydratedCfd.push({
            symbol: c.symbol,
            base: c.symbol,
            market: 'CFD',
            bestExchange: c.tv.split(':')[0],
            tvSymbol: c.tv,
            bestTvSymbol: c.tv,
            price,
            open24h: prevDay || price,
            vol24Usd: 350000000,
            avg7dVolM: 350,
            adrV21,
            emaMap,
            barsC,
            barsV,
            barsE
          });
        } else {
          hydratedCfd.push(buildPreliminaryEquityOrCfdAsset(c.symbol, 'CFD', c.tv));
        }
      }));
    }
    if (hydratedCfd.length > 0) {
      backgroundStore.CFD.items = hydratedCfd;
      backgroundStore.CFD.updatedAt = Date.now();
    }

    const hydratedStocks = [];
    for (let i = 0; i < SERVER_STOCKS_CATALOG.length; i += 8) {
      const batch = SERVER_STOCKS_CATALOG.slice(i, i + 8);
      await Promise.all(batch.map(async (sym) => {
        const tv = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;
        const [bars1h, bars1d] = await Promise.all([
          fetchStockOrForexBars(sym, '1h', '1mo'),
          fetchStockOrForexBars(sym, '1d', '3mo')
        ]);
        const ref = bars1h.length ? bars1h : bars1d;
        if (ref.length >= 5) {
          const price = ref[ref.length - 1].c;
          const prevDay = bars1d.length >= 2 ? bars1d[bars1d.length - 2].c : ref[0].o;
          const barsE = bars1h.slice(-45);
          const barsV = bars1d.slice(-40);
          const barsC = srvAggregateCandles(bars1d, 5);
          const adrV21 = srvComputeAdr21Pct(bars1d.length >= 5 ? bars1d : bars1h);
          const volSlice = bars1d.slice(-7);
          const avg7dVolM = volSlice.length
            ? Number(((volSlice.reduce((s, b) => s + b.v * b.c, 0) / volSlice.length) / 1e6).toFixed(2))
            : 150;
          const emaMap = srvComputeEmaMap(barsE, barsV, barsC);

          hydratedStocks.push({
            symbol: sym,
            base: sym,
            market: 'STOCKS',
            bestExchange: tv.split(':')[0],
            tvSymbol: tv,
            bestTvSymbol: tv,
            price,
            open24h: prevDay || price,
            vol24Usd: avg7dVolM * 1e6,
            avg7dVolM,
            adrV21,
            emaMap,
            barsC,
            barsV,
            barsE
          });
        } else {
          hydratedStocks.push(buildPreliminaryEquityOrCfdAsset(sym, 'STOCKS', tv));
        }
      }));
    }
    if (hydratedStocks.length > 0) {
      backgroundStore.STOCKS.items = hydratedStocks;
      backgroundStore.STOCKS.updatedAt = Date.now();
    }
  } catch (err) {
    console.error('[CHAWIES] warmCfdAndStocksUniverses error:', err.message);
  }
}

// =============================================================================
// 5. PERSISTENT USER STATE & CHART DRAWINGS STORAGE (UID-SCOPED)
// =============================================================================
const USER_STATE_DIR = path.join(__dirname, '.user_states');
try {
  if (!fs.existsSync(USER_STATE_DIR)) fs.mkdirSync(USER_STATE_DIR, { recursive: true });
} catch {}

function getUserStateFilePath(uid) {
  const safeUid = String(uid || 'anonymous').replace(/[^a-zA-Z0-9_-]/g, '_');
  return path.join(USER_STATE_DIR, `${safeUid}.json`);
}

app.get('/api/user/state', (req, res) => {
  try {
    const uid = req.query.uid;
    if (!uid) return res.status(200).json({ ok: true, data: {} });
    const filePath = getUserStateFilePath(uid);
    if (!fs.existsSync(filePath)) {
      return res.status(200).json({ ok: true, data: {} });
    }
    const raw = fs.readFileSync(filePath, 'utf8');
    return res.status(200).json({ ok: true, data: JSON.parse(raw) });
  } catch {
    return res.status(200).json({ ok: true, data: {} });
  }
});

app.post('/api/user/state', (req, res) => {
  try {
    const { uid, data } = req.body || {};
    if (!uid || !data) return res.status(200).json({ ok: true, preserved: true });
    const filePath = getUserStateFilePath(uid);
    fs.writeFileSync(filePath, JSON.stringify(data, null, 2), 'utf8');
    return res.status(200).json({ ok: true, savedAt: Date.now() });
  } catch {
    return res.status(200).json({ ok: true, preserved: true });
  }
});

// =============================================================================
// 6. SCREENER SNAPSHOT & STOCKS ENDPOINTS
// =============================================================================
app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    counts: {
      CRYPTO: backgroundStore.CRYPTO.items.length,
      TOKEN: backgroundStore.TOKEN.items.length,
      CFD: backgroundStore.CFD.items.length,
      STOCKS: backgroundStore.STOCKS.items.length
    }
  });
});

app.get('/api/stocks', (req, res) => {
  res.json({
    ok: true,
    items: backgroundStore.STOCKS.items,
    updatedAt: backgroundStore.STOCKS.updatedAt
  });
});

app.get('/api/screener/snapshot', (req, res) => {
  const t0 = Date.now();
  const universe = String(req.query.universe || 'CRYPTO').toUpperCase();
  const bucket = backgroundStore[universe] || backgroundStore.CRYPTO;
  const items = bucket.items || [];

  res.json({
    ok: true,
    universe,
    horizon: req.query.horizon || 'M',
    latencyMs: Math.max(1, Date.now() - t0),
    updatedAt: bucket.updatedAt,
    items
  });
});

// =============================================================================
// 7. STATIC ASSETS & DM CHARTS (/chart/) FALLBACK HANDLER
// =============================================================================
app.use(express.static(__dirname));

const chartDir = path.join(__dirname, 'chart');
if (fs.existsSync(chartDir)) {
  app.use('/chart', express.static(chartDir));
}

app.use('/chart', (req, res) => {
  const localChartIndex = path.join(__dirname, 'chart', 'index.html');
  if (fs.existsSync(localChartIndex)) {
    return res.sendFile(localChartIndex);
  }
  const sym = req.query.symbol || 'BTCUSDT';
  const interval = req.query.interval || '15';
  const ex = (req.query.exchange || 'BINANCE').toUpperCase();
  return res.status(200).send(`<!DOCTYPE html>
<html lang="en">
<head><meta charset="UTF-8"/><title>DM Charts Bridge — ${ex}:${sym}</title>
<style>html,body{margin:0;padding:0;width:100%;height:100%;background:#0b0e14;overflow:hidden;}</style></head>
<body>
  <div id="tv_chart_container" style="width:100%;height:100%;"></div>
  <script src="https://s3.tradingview.com/tv.js"></script>
  <script>
    new TradingView.widget({
      autosize: true,
      symbol: "${ex}:${sym}",
      interval: "${interval}",
      timezone: "Etc/UTC",
      theme: "dark",
      style: "1",
      locale: "en",
      toolbar_bg: "#11151f",
      enable_publishing: false,
      hide_side_toolbar: false,
      allow_symbol_change: true,
      container_id: "tv_chart_container"
    });
  </script>
</body></html>`);
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// =============================================================================
// 8. BOOTSTRAP SERVER & BACKGROUND WARMERS
// =============================================================================
app.listen(PORT, '0.0.0.0', () => {
  console.log(`[CHAWIES PRO] Terminal & Aggregator listening on http://0.0.0.0:${PORT}`);
  warmCryptoAndTokenizedUniverses();
  warmCfdAndStocksUniverses();
  setInterval(warmCryptoAndTokenizedUniverses, 45 * 1000);
  setInterval(warmCfdAndStocksUniverses, 90 * 1000);
});