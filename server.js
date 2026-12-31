const express = require('express');
const http = require('http');
const tls = require('tls');
const path = require('path');
const fs = require('fs');

const app = express();
const PORT = process.env.PORT || 3000;
const DM_CHARTS_ORIGIN = 'https://dmcharts.com';
const BROWSER_UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

app.set('trust proxy', 1);
app.use(express.json({ limit: '15mb' }));

// =============================================================================
// 1. MULTI-SOURCE RATE-LIMITED QUEUE & IN-MEMORY CANDLE STORE
// =============================================================================
const okxMemoryCache = new Map();
const inFlightOkxRequests = new Map();
const OKX_TICKERS_TTL_MS = 15 * 1000;
const OKX_CANDLES_TTL_MS = 60 * 1000;
const MAX_OKX_CACHE_ENTRIES = 2500;

function pruneCacheIfNeeded(map, maxEntries) {
  if (map.size <= maxEntries) return;
  const toDelete = map.size - maxEntries;
  let count = 0;
  for (const key of map.keys()) {
    map.delete(key);
    count++;
    if (count >= toDelete) break;
  }
}

class UpstreamRequestQueue {
  constructor({ concurrency = 6, minIntervalMs = 120 } = {}) {
    this.concurrency = concurrency;
    this.minIntervalMs = minIntervalMs;
    this.activeCount = 0;
    this.queue = [];
    this.pausedUntil = 0;
    this.lastDispatchAt = 0;
  }

  pauseFor(ms) {
    const target = Date.now() + ms;
    if (target > this.pausedUntil) {
      this.pausedUntil = target;
    }
  }

  enqueue(taskFn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ taskFn, resolve, reject });
      this.drain();
    });
  }

  async drain() {
    if (this.activeCount >= this.concurrency || this.queue.length === 0) {
      return;
    }
    const now = Date.now();
    if (this.pausedUntil > now) {
      setTimeout(() => this.drain(), this.pausedUntil - now + 20);
      return;
    }
    const waitSpacing = this.minIntervalMs - (now - this.lastDispatchAt);
    if (waitSpacing > 0) {
      setTimeout(() => this.drain(), waitSpacing);
      return;
    }
    const item = this.queue.shift();
    if (!item) return;
    this.activeCount++;
    this.lastDispatchAt = Date.now();
    try {
      const result = await item.taskFn();
      item.resolve(result);
    } catch (err) {
      item.reject(err);
    } finally {
      this.activeCount--;
      if (this.queue.length > 0) {
        setTimeout(() => this.drain(), this.minIntervalMs);
      }
    }
  }
}

const okxQueue = new UpstreamRequestQueue({ concurrency: 5, minIntervalMs: 140 });
const binanceQueue = new UpstreamRequestQueue({ concurrency: 10, minIntervalMs: 50 });

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchJsonWithTimeout(url, headers = {}, timeoutMs = 6000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: controller.signal,
      headers: {
        'Accept': 'application/json',
        'Accept-Language': 'en-US,en;q=0.9',
        'User-Agent': BROWSER_UA,
        ...headers
      }
    });
    clearTimeout(timer);
    return res;
  } catch (err) {
    clearTimeout(timer);
    throw err;
  }
}

async function fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, maxRetries = 3) {
  let attempt = 0;
  let currentUrl = primaryUrl;
  while (attempt <= maxRetries) {
    try {
      const response = await fetchJsonWithTimeout(currentUrl, {}, 6000);
      if (response.status === 429) {
        const retryAfter = parseInt(response.headers.get('retry-after') || '0', 10);
        const backoffMs = Math.max(retryAfter * 1000, 1000 * Math.pow(2, attempt)) + Math.floor(Math.random() * 150);
        okxQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await sleep(backoffMs);
        continue;
      }
      if (!response.ok) {
        if (fallbackUrl && currentUrl !== fallbackUrl) {
          currentUrl = fallbackUrl;
          continue;
        }
        if (response.status >= 500 && attempt < maxRetries) {
          attempt++;
          await sleep(750 * attempt);
          continue;
        }
        return null;
      }
      const json = await response.json();
      if (json && String(json.code) === '50011') {
        const backoffMs = 1000 * Math.pow(2, attempt) + Math.floor(Math.random() * 150);
        okxQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await sleep(backoffMs);
        continue;
      }
      return json;
    } catch {
      if (fallbackUrl && currentUrl !== fallbackUrl) {
        currentUrl = fallbackUrl;
        continue;
      }
      if (attempt >= maxRetries) return null;
      attempt++;
      await sleep(700 * attempt);
    }
  }
  return null;
}

// =============================================================================
// 2. BINANCE PUBLIC VISION CDN + OKX + YAHOO FINANCE DATA PROVIDERS
// =============================================================================
const BINANCE_VISION_BASES = [
  'https://data-api.binance.vision',
  'https://api.binance.com'
];

async function fetchBinance24hTickers() {
  for (const base of BINANCE_VISION_BASES) {
    try {
      const res = await fetchJsonWithTimeout(`${base}/api/v3/ticker/24hr`, {}, 6000);
      if (!res.ok) continue;
      const arr = await res.json();
      if (Array.isArray(arr) && arr.length > 0) {
        const map = new Map();
        for (const item of arr) {
          if (!item.symbol || !item.symbol.endsWith('USDT')) continue;
          const quoteVol = Number(item.quoteVolume || 0);
          const last = Number(item.lastPrice || 0);
          if (last > 0 && quoteVol > 0) {
            map.set(item.symbol, {
              symbol: item.symbol,
              last,
              open24h: Number(item.openPrice || last),
              high24h: Number(item.highPrice || last),
              low24h: Number(item.lowPrice || last),
              vol24h: Number(item.volume || 0),
              volCcy24h: quoteVol
            });
          }
        }
        return map;
      }
    } catch {}
  }
  return new Map();
}

function mapOkxBarToBinanceInterval(bar) {
  const b = String(bar || '15m').trim();
  const map = {
    '1m': '1m',
    '3m': '3m',
    '5m': '5m',
    '15m': '15m',
    '30m': '30m',
    '1H': '1h',
    '1h': '1h',
    '2H': '2h',
    '2h': '2h',
    '4H': '4h',
    '4h': '4h',
    '6H': '6h',
    '6h': '6h',
    '12H': '12h',
    '12h': '12h',
    '1Dutc': '1d',
    '1D': '1d',
    '1d': '1d'
  };
  return map[b] || '15m';
}

async function fetchBinanceKlinesAsBars(pairNoHyphen, bar, limit = 150) {
  const interval = mapOkxBarToBinanceInterval(bar);
  const cacheKey = `bn_candles_${pairNoHyphen}_${interval}_${limit}`;
  const cached = okxMemoryCache.get(cacheKey);
  if (cached && Date.now() - cached.ts < OKX_CANDLES_TTL_MS) {
    return cached.data;
  }

  return binanceQueue.enqueue(async () => {
    const again = okxMemoryCache.get(cacheKey);
    if (again && Date.now() - again.ts < OKX_CANDLES_TTL_MS) {
      return again.data;
    }
    for (const base of BINANCE_VISION_BASES) {
      try {
        const url = `${base}/api/v3/klines?symbol=${encodeURIComponent(pairNoHyphen)}&interval=${encodeURIComponent(interval)}&limit=${limit}`;
        const res = await fetchJsonWithTimeout(url, {}, 5000);
        if (!res.ok) continue;
        const rows = await res.json();
        if (Array.isArray(rows) && rows.length >= 15) {
          const bars = rows.map((r) => ({
            ts: Number(r[0]),
            o: Number(r[1]),
            h: Number(r[2]),
            l: Number(r[3]),
            c: Number(r[4]),
            v: Number(r[5]),
            quoteVol: Number(r[7] || Number(r[5]) * Number(r[4]))
          }));
          okxMemoryCache.set(cacheKey, { ts: Date.now(), data: bars });
          pruneCacheIfNeeded(okxMemoryCache, MAX_OKX_CACHE_ENTRIES);
          return bars;
        }
      } catch {}
    }
    return cached ? cached.data : null;
  });
}

async function getSingleOkxTickerType(instType) {
  const cleanType = String(instType || 'SWAP').toUpperCase();
  const cacheKey = `tickers_${cleanType}`;
  const cached = okxMemoryCache.get(cacheKey);
  if (cached && Date.now() - cached.ts < OKX_TICKERS_TTL_MS) {
    return { payload: cached.data, cacheStatus: 'HIT' };
  }
  if (inFlightOkxRequests.has(cacheKey)) {
    const shared = await inFlightOkxRequests.get(cacheKey);
    return { payload: shared, cacheStatus: 'SHARED' };
  }

  const promise = (async () => {
    try {
      const primaryUrl = `https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(cleanType)}`;
      const fallbackUrl = `https://okx.com/api/v5/market/tickers?instType=${encodeURIComponent(cleanType)}`;
      const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
      if (data && Array.isArray(data.data) && data.data.length > 0) {
        okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
        return data;
      }
      return cached ? cached.data : { code: '0', data: [] };
    } finally {
      inFlightOkxRequests.delete(cacheKey);
    }
  })();

  inFlightOkxRequests.set(cacheKey, promise);
  const payload = await promise;
  return { payload, cacheStatus: 'MISS' };
}

async function fetchOkxCandlesAsBars(instId, bar, limit = 150) {
  const cacheKey = `candles_${instId}_${bar}_${limit}`;
  const cached = okxMemoryCache.get(cacheKey);
  if (cached && Date.now() - cached.ts < OKX_CANDLES_TTL_MS) {
    return cached.data;
  }
  if (inFlightOkxRequests.has(cacheKey)) {
    return await inFlightOkxRequests.get(cacheKey);
  }

  const promise = (async () => {
    try {
      const queryStr = `instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
      const primaryUrl = `https://www.okx.com/api/v5/market/candles?${queryStr}`;
      const fallbackUrl = `https://okx.com/api/v5/market/candles?${queryStr}`;
      const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
      if (data && Array.isArray(data.data) && data.data.length > 0) {
        okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
        pruneCacheIfNeeded(okxMemoryCache, MAX_OKX_CACHE_ENTRIES);
        return data;
      }
      return cached ? cached.data : { code: '0', data: [] };
    } finally {
      inFlightOkxRequests.delete(cacheKey);
    }
  })();

  inFlightOkxRequests.set(cacheKey, promise);
  return await promise;
}

// OKX Bulk Ticker Endpoint (Cached & Queued)
app.get('/api/okx/tickers', async (req, res) => {
  const instType = String(req.query.instType || 'SPOT').toUpperCase();
  try {
    if (instType === 'ALL') {
      const [swapRes, spotRes] = await Promise.all([
        getSingleOkxTickerType('SWAP'),
        getSingleOkxTickerType('SPOT')
      ]);
      res.setHeader('X-Cache', swapRes.cacheStatus);
      return res.json({
        code: '0',
        swap: Array.isArray(swapRes.payload?.data) ? swapRes.payload.data : [],
        spot: Array.isArray(spotRes.payload?.data) ? spotRes.payload.data : []
      });
    }
    const { payload, cacheStatus } = await getSingleOkxTickerType(instType);
    res.setHeader('X-Cache', cacheStatus);
    return res.json(payload || { code: '0', data: [] });
  } catch {
    return res.json({ code: '0', data: [] });
  }
});

// OKX Candles Endpoint (Cached & Queued)
app.get('/api/okx/candles', async (req, res) => {
  const instId = String(req.query.instId || 'BTC-USDT').trim().toUpperCase();
  const bar = String(req.query.bar || '15m').trim();
  const limit = Math.min(300, Math.max(10, parseInt(String(req.query.limit || '150'), 10) || 150));
  try {
    const result = await fetchOkxCandlesAsBars(instId, bar, limit);
    return res.json(result || { code: '0', data: [] });
  } catch {
    return res.json({ code: '0', data: [] });
  }
});

// =============================================================================
// 3. STOCKS & FOREX ENDPOINT (/api/stocks) — ALPACA + YAHOO SYMBOL MAPPER
// =============================================================================
const YAHOO_SYMBOL_MAP = {
  EURUSD: 'EURUSD=X',
  GBPUSD: 'GBPUSD=X',
  USDJPY: 'USDJPY=X',
  USDCAD: 'USDCAD=X',
  AUDUSD: 'AUDUSD=X',
  NZDUSD: 'NZDUSD=X',
  USDCHF: 'USDCHF=X',
  USDTRY: 'USDTRY=X',
  EURJPY: 'EURJPY=X',
  GBPJPY: 'GBPJPY=X',
  US500: '^GSPC',
  US100: '^NDX',
  US30: '^DJI',
  GER40: '^GDAXI',
  DXY: 'DX-Y.NYB',
  XAUUSD: 'GC=F',
  XAGUSD: 'SI=F',
  USOIL: 'CL=F'
};

function resolveYahooSymbol(symbol) {
  const upper = String(symbol || '').trim().toUpperCase();
  return YAHOO_SYMBOL_MAP[upper] || upper;
}

const stocksMemoryCache = new Map();
const inFlightStocks = new Map();
const STOCKS_CACHE_TTL_MS = 45 * 1000;

async function fetchStockOrForexBars(symbol, tf = '15m') {
  const cleanSym = String(symbol || 'NVDA').trim().toUpperCase();
  const cleanTf = String(tf || '15m').trim().toLowerCase();
  const cacheKey = `stocks_${cleanSym}_${cleanTf}`;
  const cached = stocksMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < STOCKS_CACHE_TTL_MS) {
    return { bars: cached.data, cacheStatus: 'HIT' };
  }
  if (inFlightStocks.has(cacheKey)) {
    return { bars: await inFlightStocks.get(cacheKey), cacheStatus: 'SHARED' };
  }

  const promise = (async () => {
    try {
      const alpacaKey = process.env.ALPACA_KEY || '';
      const alpacaSecret = process.env.ALPACA_SECRET || '';
      const isCfdOrFx = Object.prototype.hasOwnProperty.call(YAHOO_SYMBOL_MAP, cleanSym);

      if (alpacaKey && alpacaSecret && !isCfdOrFx) {
        const tfMap = { '15m': '15Min', '1h': '1Hour', '1d': '1Day', '1w': '1Week', '1wk': '1Week' };
        const alpacaTf = tfMap[cleanTf] || '15Min';
        const aUrl = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(cleanSym)}/bars?timeframe=${encodeURIComponent(alpacaTf)}&limit=300&feed=iex`;
        const aRes = await fetchJsonWithTimeout(aUrl, {
          'APCA-API-KEY-ID': alpacaKey,
          'APCA-API-SECRET-KEY': alpacaSecret
        }, 5500);
        if (aRes.ok) {
          const aData = await aRes.json();
          if (aData && Array.isArray(aData.bars) && aData.bars.length > 0) {
            const bars = aData.bars.map((b) => ({
              time: new Date(b.t).getTime(),
              open: Number(b.o),
              high: Number(b.h),
              low: Number(b.l),
              close: Number(b.c),
              volume: Number(b.v || 0)
            }));
            stocksMemoryCache.set(cacheKey, { ts: Date.now(), data: bars });
            return bars;
          }
        }
      }

      const yahooTicker = resolveYahooSymbol(cleanSym);
      const interval = cleanTf === '1d' ? '1d' : '15m';
      const range = cleanTf === '1d' ? '1y' : '1mo';
      const urls = [
        `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooTicker)}?interval=${interval}&range=${range}&includePrePost=false`,
        `https://query2.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooTicker)}?interval=${interval}&range=${range}&includePrePost=false`
      ];

      for (const url of urls) {
        try {
          const response = await fetchJsonWithTimeout(url, {}, 5500);
          if (!response.ok) continue;
          const json = await response.json();
          const result = json?.chart?.result?.[0];
          const timestamps = result?.timestamp;
          const quote = result?.indicators?.quote?.[0];
          if (!Array.isArray(timestamps) || !quote) continue;

          const bars = [];
          for (let i = 0; i < timestamps.length; i++) {
            const o = Number(quote.open?.[i]);
            const h = Number(quote.high?.[i]);
            const l = Number(quote.low?.[i]);
            const c = Number(quote.close?.[i]);
            const v = Number(quote.volume?.[i] || 0);
            if (o > 0 && h > 0 && l > 0 && c > 0) {
              bars.push({
                time: Number(timestamps[i]) * 1000,
                open: o,
                high: h,
                low: l,
                close: c,
                volume: v
              });
            }
          }
          if (bars.length > 0) {
            stocksMemoryCache.set(cacheKey, { ts: Date.now(), data: bars });
            return bars;
          }
        } catch {}
      }
      return cached ? cached.data : [];
    } finally {
      inFlightStocks.delete(cacheKey);
    }
  })();

  inFlightStocks.set(cacheKey, promise);
  const bars = await promise;
  return { bars, cacheStatus: cached ? 'STALE' : 'MISS' };
}

app.get('/api/stocks', async (req, res) => {
  const symbol = String(req.query.symbol || 'NVDA').trim().toUpperCase();
  const tf = String(req.query.tf || '15m').trim().toLowerCase();
  const { bars, cacheStatus } = await fetchStockOrForexBars(symbol, tf);
  res.setHeader('X-Cache', cacheStatus);
  return res.json(bars);
});

// =============================================================================
// 4. BACKGROUND SCREENER AGGREGATOR & PRE-COMPUTED SNAPSHOT ENGINE (<5ms LOAD)
// =============================================================================
const STANDARD_OKX_X_COINS = new Set([
  'XRP', 'XLM', 'XMR', 'XTZ', 'XAUT', 'XEC', 'XCH', 'XDC', 'XNO', 'XVS', 'XAI', 'XION', 'XTER', 'XPL', 'XETA', 'XPR'
]);

const XSTOCK_BASE_TICKERS = new Set([
  'AAPL', 'AAOI', 'ABBV', 'ACN', 'ADBE', 'ADI', 'AEHR', 'ALAB', 'AMZN', 'AMD', 'AMAT', 'AMC', 'AMGN', 'ANT',
  'APP', 'APLD', 'ARM', 'ASTS', 'ASML', 'AVGO', 'AXTI', 'BAC', 'BB', 'BE', 'BIDU', 'BMNR', 'BOT', 'BRKB',
  'BSP', 'BX', 'CBRS', 'CEG', 'CGNX', 'CIEN', 'COIN', 'COHR', 'COST', 'CRCL', 'CRWD', 'CRWV', 'CRM', 'CRDO',
  'CSCO', 'CVNA', 'CYPH', 'DDOG', 'DELL', 'DKNG', 'FLNC', 'FLY', 'FLEX', 'FWDI', 'GEV', 'GE', 'GILD', 'GLW',
  'GME', 'GOOGL', 'GPRO', 'GS', 'GTLB', 'HIMS', 'HOOD', 'HPE', 'HUT', 'IBM', 'IBKR', 'INTC', 'INFQ', 'IONQ',
  'IREN', 'ISRG', 'JNJ', 'JPM', 'KLAC', 'KO', 'LITE', 'LLY', 'LRCX', 'LUNR', 'MARA', 'MCD', 'META', 'MINIMAX',
  'MP', 'MPWR', 'MRVL', 'MRNA', 'MRK', 'MSTR', 'MSFT', 'MU', 'NBIS', 'NET', 'NFLX', 'NKE', 'NOW', 'NVDA',
  'NVO', 'OKTA', 'OKLO', 'ONDS', 'ON', 'ORCL', 'OSCR', 'OUST', 'PANW', 'PDD', 'PENG', 'PEP', 'PFE', 'PLTR',
  'POPMART', 'POET', 'PURR', 'PYPL', 'QCOM', 'QNT', 'RDDT', 'RDW', 'RIVN', 'RIOT', 'RKLB', 'ROK', 'SECZ',
  'SHAZ', 'SHEIN', 'SHOP', 'SIMO', 'SKHY', 'SMCI', 'SNDK', 'SNOW', 'SONY', 'SOFI', 'SPCX', 'STRC', 'TER',
  'TEM', 'TEAM', 'TSM', 'TSLA', 'TSEM', 'TTWO', 'TTMI', 'TWLO', 'TWST', 'TXN', 'UNH', 'USAR', 'V', 'VICR',
  'VRT', 'WDC', 'WEN', 'WMT', 'XIAOMI', 'XOM', 'ZHONGJI', 'ZM'
]);

const SERVER_CFD_CATALOG = [
  { symbol: 'EURUSD', cat: 'FX', tv: 'OANDA:EURUSD' },
  { symbol: 'GBPUSD', cat: 'FX', tv: 'OANDA:GBPUSD' },
  { symbol: 'USDJPY', cat: 'FX', tv: 'OANDA:USDJPY' },
  { symbol: 'USDCAD', cat: 'FX', tv: 'OANDA:USDCAD' },
  { symbol: 'AUDUSD', cat: 'FX', tv: 'OANDA:AUDUSD' },
  { symbol: 'NZDUSD', cat: 'FX', tv: 'OANDA:NZDUSD' },
  { symbol: 'USDCHF', cat: 'FX', tv: 'OANDA:USDCHF' },
  { symbol: 'USDTRY', cat: 'FX', tv: 'OANDA:USDTRY' },
  { symbol: 'EURJPY', cat: 'FX', tv: 'OANDA:EURJPY' },
  { symbol: 'GBPJPY', cat: 'FX', tv: 'OANDA:GBPJPY' },
  { symbol: 'US500', cat: 'INDICES', tv: 'FOREXCOM:SPX500' },
  { symbol: 'US100', cat: 'INDICES', tv: 'FOREXCOM:NSXUSD' },
  { symbol: 'US30', cat: 'INDICES', tv: 'FOREXCOM:DJI' },
  { symbol: 'GER40', cat: 'INDICES', tv: 'FOREXCOM:GRXEUR' },
  { symbol: 'DXY', cat: 'INDICES', tv: 'TVC:DXY' },
  { symbol: 'XAUUSD', cat: 'METALS & OIL', tv: 'OANDA:XAUUSD' },
  { symbol: 'XAGUSD', cat: 'METALS & OIL', tv: 'OANDA:XAGUSD' },
  { symbol: 'USOIL', cat: 'METALS & OIL', tv: 'TVC:USOIL' },
  { symbol: 'BTCUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:BTCUSDT' },
  { symbol: 'ETHUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:ETHUSDT' }
];

const SERVER_STOCKS_CATALOG = [
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'ANET', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM'
];

const OKX_EQUITY_PERP_SET = new Set([
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM'
]);

function isServerTokenizedBase(base) {
  const clean = String(base || '').trim().toUpperCase().replace(/-USDT$/, '').replace(/USDT$/, '');
  if (!clean || clean.length < 2 || clean[0] !== 'X') return false;
  if (STANDARD_OKX_X_COINS.has(clean)) return false;
  const underlying = clean.slice(1);
  return XSTOCK_BASE_TICKERS.has(underlying) || SERVER_STOCKS_CATALOG.includes(underlying);
}

function srvAggregateCandles(bars, factor) {
  if (!bars || !bars.length) return [];
  if (factor <= 1) return bars.slice();
  const out = [];
  for (let i = 0; i < bars.length; i += factor) {
    const chunk = bars.slice(i, i + factor);
    if (!chunk.length) continue;
    let h = -Infinity, l = Infinity, v = 0, quoteVol = 0;
    for (const b of chunk) {
      if (b.h > h) h = b.h;
      if (b.l < l) l = b.l;
      v += b.v || 0;
      quoteVol += b.quoteVol || 0;
    }
    out.push({ ts: chunk[0].ts, o: chunk[0].o, h, l, c: chunk[chunk.length - 1].c, v, quoteVol });
  }
  return out;
}

function srvComputeAdr21Pct(bars) {
  if (!bars || !bars.length) return 0.5;
  const slice = bars.slice(-21);
  let sumPct = 0;
  let count = 0;
  for (const b of slice) {
    if (b && b.c > 0 && b.h >= b.l) {
      sumPct += ((b.h - b.l) / b.c) * 100;
      count++;
    }
  }
  return count > 0 ? Math.max(0.05, sumPct / count) : 0.5;
}

function srvComputeLastEma(bars, period) {
  if (!bars || !bars.length) return 0;
  const k = 2 / (period + 1);
  let ema = bars[0].c;
  for (let i = 1; i < bars.length; i++) {
    ema = bars[i].c * k + ema * (1 - k);
  }
  return ema || 0;
}

function srvComputeEmaMap(barsE, barsV, barsC, fallbackPrice) {
  const p = fallbackPrice || 0;
  return {
    '1H_10': srvComputeLastEma(barsE, 10) || p,
    '1H_20': srvComputeLastEma(barsE, 20) || p,
    '1D_10': srvComputeLastEma(barsV, 10) || p,
    '1D_20': srvComputeLastEma(barsV, 20) || p,
    '1W_10': srvComputeLastEma(barsC, 10) || p,
    '1W_20': srvComputeLastEma(barsC, 20) || p
  };
}

function parseTfMinsServer(tfStr) {
  const clean = String(tfStr || '15m').trim();
  if (clean === '1D' || clean === 'D') return 1440;
  if (clean === '1W' || clean === 'W') return 10080;
  if (clean === '1M' || clean === 'M') return 43200;
  const m = clean.toLowerCase().match(/^(\d+(?:\.\d+)?)\s*(m|min|h|hr|d|w)?$/);
  if (!m) return 15;
  const num = parseFloat(m[1]);
  const unit = m[2] || 'm';
  if (unit === 'h' || unit === 'hr') return Math.round(num * 60);
  if (unit === 'd') return Math.round(num * 1440);
  if (unit === 'w') return Math.round(num * 10080);
  return Math.round(num);
}

// Central Pre-Computed Universe Store
const backgroundStore = {
  CRYPTO: [],
  TOKEN: [],
  CFD: [],
  STOCKS: [],
  lastUpdated: { CRYPTO: 0, TOKEN: 0, CFD: 0, STOCKS: 0 },
  warmingUp: { CRYPTO: true, TOKEN: true, CFD: true, STOCKS: true }
};

function buildPreliminaryServerAsset(pair, isTokenUniverse) {
  const last = pair.last || 0;
  const open24 = pair.open24h || last;
  const high24 = pair.high24h || last;
  const low24 = pair.low24h || last;
  const estAdr = last > 0 && high24 >= low24 ? Math.max(0.25, ((high24 - low24) / last) * 100 * 0.45) : 1.2;
  const baseBar = [{ ts: Date.now(), o: open24, h: high24, l: low24, c: last, v: pair.vol24h || 0, quoteVol: pair.volCcy24h || 0 }];

  return {
    symbol: pair.symbol,
    base: pair.base,
    market: isTokenUniverse ? 'TOKEN' : 'CRYPTO',
    bestExchange: pair.bestExchange,
    tvSymbol: pair.bestTvSymbol,
    bestTvSymbol: pair.bestTvSymbol,
    price: last,
    open24h: open24,
    vol24Usd: pair.volCcy24h || 0,
    avg7dVolM: (pair.volCcy24h || 0) / 1e6,
    adrV21: estAdr,
    emaMap: { '1H_10': last, '1H_20': last, '1D_10': last, '1D_20': last, '1W_10': last, '1W_20': last },
    raw15m: baseBar,
    raw1h: baseBar,
    barsC: baseBar,
    barsV: baseBar,
    barsE: baseBar,
    isPreliminary: true
  };
}

async function warmCryptoAndTokenizedUniverses() {
  try {
    const [okxTickRes, binanceMap] = await Promise.all([
      getSingleOkxTickerType('SPOT'),
      fetchBinance24hTickers()
    ]);

    const okxRows = Array.isArray(okxTickRes?.payload?.data) ? okxTickRes.payload.data : [];
    const combinedPairs = new Map();

    // 1. Seed from OKX SPOT (includes all Crypto + OKX xStocks)
    for (const t of okxRows) {
      if (!t.instId || !t.instId.endsWith('-USDT')) continue;
      const base = t.instId.replace('-USDT', '');
      const noHyphen = `${base}USDT`;
      const isToken = isServerTokenizedBase(base);
      const okxVolUsd = Number(t.volCcy24h || 0);
      const bnData = binanceMap.get(noHyphen);
      const bnVolUsd = bnData ? bnData.volCcy24h : 0;

      // Determine highest-volume exchange for DMCharts!
      const useBinance = !isToken && bnData && bnVolUsd >= okxVolUsd;
      const bestExchange = isToken ? 'OKX' : (useBinance ? 'BINANCE' : 'OKX');
      const bestTvSymbol = `${bestExchange}:${noHyphen}`;

      combinedPairs.set(t.instId, {
        symbol: t.instId,
        base,
        noHyphen,
        isToken,
        bestExchange,
        bestTvSymbol,
        last: Number(t.last || bnData?.last || 0),
        open24h: Number(t.open24h || bnData?.open24h || t.last || 0),
        high24h: Number(t.high24h || bnData?.high24h || t.last || 0),
        low24h: Number(t.low24h || bnData?.low24h || t.last || 0),
        vol24h: Number(t.vol24h || 0),
        volCcy24h: Math.max(okxVolUsd, bnVolUsd),
        hasBinance: !!bnData
      });
    }

    // 2. Also include high-volume Binance-only USDT pairs if not on OKX
    for (const [noHyphen, bn] of binanceMap.entries()) {
      const base = noHyphen.replace(/USDT$/, '');
      const instId = `${base}-USDT`;
      if (!combinedPairs.has(instId) && bn.volCcy24h >= 5000000) {
        combinedPairs.set(instId, {
          symbol: instId,
          base,
          noHyphen,
          isToken: false,
          bestExchange: 'BINANCE',
          bestTvSymbol: `BINANCE:${noHyphen}`,
          last: bn.last,
          open24h: bn.open24h,
          high24h: bn.high24h,
          low24h: bn.low24h,
          vol24h: bn.vol24h,
          volCcy24h: bn.volCcy24h,
          hasBinance: true
        });
      }
    }

    const allList = Array.from(combinedPairs.values());
    const cryptoPairs = allList
      .filter((p) => !p.isToken && p.last > 0)
      .sort((a, b) => b.volCcy24h - a.volCcy24h)
      .slice(0, 150);

    const tokenPairs = allList
      .filter((p) => p.isToken && p.last > 0)
      .sort((a, b) => b.volCcy24h - a.volCcy24h)
      .slice(0, 200);

    // Immediately populate preliminary snapshot if store is empty so first visitors wait 0ms!
    if (backgroundStore.CRYPTO.length === 0 && cryptoPairs.length > 0) {
      backgroundStore.CRYPTO = cryptoPairs.map((p) => buildPreliminaryServerAsset(p, false));
      backgroundStore.lastUpdated.CRYPTO = Date.now();
    }
    if (backgroundStore.TOKEN.length === 0 && tokenPairs.length > 0) {
      backgroundStore.TOKEN = tokenPairs.map((p) => buildPreliminaryServerAsset(p, true));
      backgroundStore.lastUpdated.TOKEN = Date.now();
    }

    // Hydrate full 15m and 1h bars using Binance Vision CDN (for Binance-listed pairs) & OKX (for OKX-only/xStocks)
    const hydrateList = async (pairsList, isTokenUniverse, storeKey) => {
      const existingBySym = new Map((backgroundStore[storeKey] || []).map((a) => [a.symbol, a]));
      const batchSize = 10;

      for (let i = 0; i < pairsList.length; i += batchSize) {
        const chunk = pairsList.slice(i, i + batchSize);
        await Promise.allSettled(
          chunk.map(async (pair) => {
            let bars15 = null;
            let bars1h = null;

            if (pair.hasBinance && !isTokenUniverse) {
              [bars15, bars1h] = await Promise.all([
                fetchBinanceKlinesAsBars(pair.noHyphen, '15m', 140),
                fetchBinanceKlinesAsBars(pair.noHyphen, '1h', 180)
              ]);
            }

            if (!bars15 || bars15.length < 15) {
              const [okx15, okx1h] = await Promise.all([
                fetchOkxCandlesAsBars(pair.symbol, '15m', 140),
                fetchOkxCandlesAsBars(pair.symbol, '1H', 180)
              ]);
              if (okx15 && Array.isArray(okx15.data) && okx15.data.length >= 15) {
                bars15 = okx15.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
              }
              if (okx1h && Array.isArray(okx1h.data) && okx1h.data.length >= 15) {
                bars1h = okx1h.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
              }
            }

            if (!bars15 || bars15.length < 15) return;
            if (!bars1h || bars1h.length < 15) {
              bars1h = srvAggregateCandles(bars15, 4);
            }

            const barsE = bars15;
            const barsV = srvAggregateCandles(bars15, 6); // 90m default V
            const barsC = srvAggregateCandles(bars1h, 15); // 15h default C
            const price = pair.last || barsE[barsE.length - 1].c;
            const adrV21 = srvComputeAdr21Pct(barsV);

            const recent7d = bars1h.slice(-168);
            const sumQuoteVol = recent7d.reduce((s, b) => s + (b.quoteVol || 0), 0);
            const daysCovered = Math.max(1, recent7d.length / 24);
            const avg7dVolM = sumQuoteVol > 0 ? (sumQuoteVol / daysCovered) / 1e6 : (pair.volCcy24h || 0) / 1e6;

            existingBySym.set(pair.symbol, {
              symbol: pair.symbol,
              base: pair.base,
              market: isTokenUniverse ? 'TOKEN' : 'CRYPTO',
              bestExchange: pair.bestExchange,
              tvSymbol: pair.bestTvSymbol,
              bestTvSymbol: pair.bestTvSymbol,
              price,
              open24h: pair.open24h || price,
              vol24Usd: pair.volCcy24h || 0,
              avg7dVolM,
              adrV21,
              emaMap: srvComputeEmaMap(barsE, barsV, barsC, price),
              raw15m: bars15,
              raw1h: bars1h,
              barsC,
              barsV,
              barsE,
              isPreliminary: false
            });
          })
        );

        backgroundStore[storeKey] = pairsList
          .map((p) => existingBySym.get(p.symbol))
          .filter(Boolean);
        backgroundStore.lastUpdated[storeKey] = Date.now();
      }

      backgroundStore.warmingUp[storeKey] = false;
    };

    await hydrateList(cryptoPairs, false, 'CRYPTO');
    await hydrateList(tokenPairs, true, 'TOKEN');
  } catch (err) {
    console.warn('Background Crypto/Token warmup warning:', err?.message || err);
  }
}

async function warmCfdAndStocksUniverses() {
  try {
    // 1. Forex, Indices, Commodities
    const cfdOut = [];
    for (const item of SERVER_CFD_CATALOG) {
      if (item.symbol === 'BTCUSD' || item.symbol === 'ETHUSD') {
        const pair = item.symbol === 'BTCUSD' ? 'BTCUSDT' : 'ETHUSDT';
        const [b15, b1h] = await Promise.all([
          fetchBinanceKlinesAsBars(pair, '15m', 140),
          fetchBinanceKlinesAsBars(pair, '1h', 180)
        ]);
        if (b15 && b15.length >= 15) {
          const barsV = srvAggregateCandles(b15, 6);
          const barsC = srvAggregateCandles(b1h || b15, 15);
          const price = b15[b15.length - 1].c;
          cfdOut.push({
            symbol: item.symbol,
            base: item.symbol,
            market: 'CFD',
            bestExchange: 'BINANCE',
            tvSymbol: item.tv,
            bestTvSymbol: item.tv,
            price,
            open24h: b15[0].o,
            vol24Usd: 500000000,
            avg7dVolM: 500,
            adrV21: srvComputeAdr21Pct(barsV),
            emaMap: srvComputeEmaMap(b15, barsV, barsC, price),
            raw15m: b15,
            raw1h: b1h || b15,
            barsC,
            barsV,
            barsE: b15,
            isPreliminary: false
          });
          continue;
        }
      }

      const [r15, r1d] = await Promise.all([
        fetchStockOrForexBars(item.symbol, '15m'),
        fetchStockOrForexBars(item.symbol, '1d')
      ]);
      const data15 = r15.bars || [];
      const data1d = r1d.bars || [];
      if (data15.length >= 15) {
        const bars15 = data15.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }));
        const barsV = srvAggregateCandles(bars15, 6);
        const barsC = data1d.length >= 15
          ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }))
          : srvAggregateCandles(barsV, 10);
        const price = bars15[bars15.length - 1].c;
        cfdOut.push({
          symbol: item.symbol,
          base: item.symbol,
          market: 'CFD',
          bestExchange: 'OANDA',
          tvSymbol: item.tv,
          bestTvSymbol: item.tv,
          price,
          open24h: bars15[0].o,
          vol24Usd: 250000000,
          avg7dVolM: 250,
          adrV21: srvComputeAdr21Pct(barsV),
          emaMap: srvComputeEmaMap(bars15, barsV, barsC, price),
          raw15m: bars15,
          raw1h: srvAggregateCandles(bars15, 4),
          barsC,
          barsV,
          barsE: bars15,
          isPreliminary: false
        });
      }
    }
    if (cfdOut.length > 0) {
      backgroundStore.CFD = cfdOut;
      backgroundStore.lastUpdated.CFD = Date.now();
    }
    backgroundStore.warmingUp.CFD = false;

    // 2. US Stocks
    const stocksOut = [];
    for (const sym of SERVER_STOCKS_CATALOG) {
      const [r15, r1d] = await Promise.all([
        fetchStockOrForexBars(sym, '15m'),
        fetchStockOrForexBars(sym, '1d')
      ]);
      const data15 = r15.bars || [];
      const data1d = r1d.bars || [];
      if (data15.length >= 15) {
        const bars15 = data15.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }));
        const barsE = srvAggregateCandles(bars15, 4);
        const barsV = data1d.length >= 15
          ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }))
          : srvAggregateCandles(barsE, 6);
        const barsC = srvAggregateCandles(barsV, 5);
        const price = barsE[barsE.length - 1].c;
        const recent7d = barsV.slice(-7);
        const avg7dDollarVolM = recent7d.length
          ? recent7d.reduce((s, b) => s + (b.v || 0) * (b.c || price), 0) / recent7d.length / 1e6
          : 50;
        const tvSym = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;

        stocksOut.push({
          symbol: sym,
          base: sym,
          market: 'STOCKS',
          bestExchange: OKX_EQUITY_PERP_SET.has(sym) ? 'OKX' : 'NASDAQ',
          tvSymbol: tvSym,
          bestTvSymbol: tvSym,
          price,
          open24h: barsV.length >= 2 ? barsV[barsV.length - 2].c : barsE[0].o,
          vol24Usd: avg7dDollarVolM * 1e6,
          avg7dVolM: avg7dDollarVolM,
          adrV21: srvComputeAdr21Pct(barsV),
          emaMap: srvComputeEmaMap(barsE, barsV, barsC, price),
          raw15m: bars15,
          raw1h: barsE,
          barsC,
          barsV,
          barsE,
          isPreliminary: false
        });
      }
    }
    if (stocksOut.length > 0) {
      backgroundStore.STOCKS = stocksOut;
      backgroundStore.lastUpdated.STOCKS = Date.now();
    }
    backgroundStore.warmingUp.STOCKS = false;
  } catch (err) {
    console.warn('Background CFD/Stocks warmup warning:', err?.message || err);
  }
}

function projectAssetForCustomHorizon(asset, eTf, vTf, cTf) {
  if (!asset || asset.isPreliminary || !asset.raw15m || asset.raw15m.length < 15) {
    return asset;
  }
  const eMins = parseTfMinsServer(eTf || '15m');
  const vMins = parseTfMinsServer(vTf || '90m');
  const cMins = parseTfMinsServer(cTf || '15h');

  const pickBarsForMins = (mins) => {
    if (mins >= 60 && asset.raw1h && asset.raw1h.length >= 15) {
      const factor = Math.max(1, Math.round(mins / 60));
      return srvAggregateCandles(asset.raw1h, factor);
    }
    const factor = Math.max(1, Math.round(mins / 15));
    return srvAggregateCandles(asset.raw15m, factor);
  };

  const barsE = pickBarsForMins(eMins);
  const barsV = pickBarsForMins(vMins);
  const barsC = pickBarsForMins(cMins);

  return {
    symbol: asset.symbol,
    base: asset.base,
    market: asset.market,
    bestExchange: asset.bestExchange,
    tvSymbol: asset.tvSymbol,
    bestTvSymbol: asset.bestTvSymbol,
    price: asset.price,
    open24h: asset.open24h,
    vol24Usd: asset.vol24Usd,
    avg7dVolM: asset.avg7dVolM,
    adrV21: srvComputeAdr21Pct(barsV),
    emaMap: srvComputeEmaMap(barsE, barsV, barsC, asset.price),
    barsC,
    barsV,
    barsE,
    isPreliminary: false
  };
}

// Instant Pre-Computed Screener Snapshot Endpoint (<5ms response!)
app.get('/api/screener/snapshot', (req, res) => {
  const universe = String(req.query.universe || 'CRYPTO').toUpperCase();
  const eTf = String(req.query.e || '15m');
  const vTf = String(req.query.v || '90m');
  const cTf = String(req.query.c || '15h');

  if (universe === 'ALL') {
    return res.json({
      ok: true,
      warmingUp:
        backgroundStore.warmingUp.CRYPTO ||
        backgroundStore.warmingUp.TOKEN ||
        backgroundStore.warmingUp.CFD ||
        backgroundStore.warmingUp.STOCKS,
      data: {
        CRYPTO: backgroundStore.CRYPTO.map((a) => projectAssetForCustomHorizon(a, eTf, vTf, cTf)),
        TOKEN: backgroundStore.TOKEN.map((a) => projectAssetForCustomHorizon(a, eTf, vTf, cTf)),
        CFD: backgroundStore.CFD.map((a) => projectAssetForCustomHorizon(a, eTf, vTf, cTf)),
        STOCKS: backgroundStore.STOCKS.map((a) => projectAssetForCustomHorizon(a, eTf, vTf, cTf))
      }
    });
  }

  const key = ['CRYPTO', 'TOKEN', 'CFD', 'STOCKS'].includes(universe) ? universe : 'CRYPTO';
  const rawList = backgroundStore[key] || [];
  const items = rawList.map((a) => projectAssetForCustomHorizon(a, eTf, vTf, cTf));

  res.setHeader('Cache-Control', 'no-store');
  return res.json({
    ok: true,
    universe: key,
    warmingUp: !!backgroundStore.warmingUp[key],
    updatedAt: backgroundStore.lastUpdated[key] || 0,
    items
  });
});

// Start Background Warmup immediately on boot & refresh periodically
(async function startBackgroundMarketEngine() {
  await warmCryptoAndTokenizedUniverses();
  await warmCfdAndStocksUniverses();
  setInterval(() => {
    warmCryptoAndTokenizedUniverses();
  }, 30 * 1000);
  setInterval(() => {
    warmCfdAndStocksUniverses();
  }, 60 * 1000);
})();

// =============================================================================
// 5. SYMBOL NORMALIZATION & DMCHARTS EMBEDDED BRIDGE (ENGLISH EDITION)
// =============================================================================
function normalizeDmChartSymbol(rawSymbol) {
  const sym = String(rawSymbol || '').trim().toUpperCase().replace(/\s+/g, '');
  if (!sym) return '';

  const match = sym.match(/^(?:OKX:|BINANCE:)?(X[A-Z0-9]{2,})[-/]?(USDT|USDC)(?:-(?:SWAP|PERP))?(\.P)?$/);
  if (match) {
    const fullBase = match[1];
    const quote = match[2];
    const suffix = match[3] || '';
    if (!STANDARD_OKX_X_COINS.has(fullBase)) {
      return `${fullBase}${quote}${suffix}`;
    }
  }

  return sym.replace(/^((?:OKX:|BINANCE:)?[A-Z0-9]{2,})-(USDT|USDC)(\.P)?$/, '$1$2$3');
}

const DMCHARTS_INJECTED_BRIDGE = `
<style id="chawies-dm-dark-guard">
html, body, #root, #app {
  background-color: #0b0e14 !important;
  color-scheme: dark;
}
</style>
<script>
(function () {
  if (window.__CHAWIES_DM_BRIDGE__) return;
  window.__CHAWIES_DM_BRIDGE__ = true;

  var STANDARD_X_COINS = {
    XRP: 1, XLM: 1, XMR: 1, XTZ: 1, XAUT: 1, XEC: 1, XCH: 1, XDC: 1,
    XNO: 1, XVS: 1, XAI: 1, XION: 1, XTER: 1, XPL: 1, XETA: 1, XPR: 1
  };

  function normalizeDmSymbol(raw) {
    var s = String(raw || '').trim().toUpperCase().replace(/\\s+/g, '');
    if (!s) return '';
    var m = s.match(/^(?:OKX:|BINANCE:)?(X[A-Z0-9]{2,})[-\\/]?(USDT|USDC)(?:-(?:SWAP|PERP))?(\\.P)?$/);
    if (m && !STANDARD_X_COINS[m[1]]) {
      return m[1] + m[2] + (m[3] || '');
    }
    return s.replace(/^((?:OKX:|BINANCE:)?[A-Z0-9]{2,})-(USDT|USDC)(\\.P)?$/, '$1$2$3');
  }

  if (typeof window.fetch === 'function') {
    var origFetch = window.fetch.bind(window);
    window.fetch = function (input, init) {
      var reqUrl = typeof input === 'string' ? input : (input && input.url ? input.url : '');
      return origFetch(input, init).then(function (resp) {
        if (resp && resp.status === 401 && /\\/alert-relay\\/|\\/state(?:\\?|$)/i.test(reqUrl)) {
          return new Response(
            JSON.stringify({ ok: true, preserved: true, code: '0', status: 'ok', state: {}, alerts: [], drawings: [], data: {} }),
            { status: 200, headers: { 'Content-Type': 'application/json' } }
          );
        }
        return resp;
      });
    };
  }

  try {
    if (localStorage.getItem('theme') !== 'dark') {
      localStorage.setItem('theme', 'dark');
    }
  } catch (e) {}

  var searchParams = new URLSearchParams(window.location.search);
  var currentSym = normalizeDmSymbol(searchParams.get('symbol') || 'BINANCE:BTCUSDT');
  var preferredExchange = (searchParams.get('exchange') || '').toUpperCase();
  var currentRes = searchParams.get('interval') || '15';
  var symbolRetryTimer = null;
  var resultPollTimer = null;

  function triggerRealMouseClick(el) {
    if (!el) return false;
    var rect = el.getBoundingClientRect();
    var clientX = rect.left + Math.min(24, Math.max(4, rect.width / 2));
    var clientY = rect.top + Math.max(4, rect.height / 2);
    var eventInit = {
      bubbles: true,
      cancelable: true,
      view: window,
      button: 0,
      buttons: 1,
      clientX: clientX,
      clientY: clientY
    };

    try {
      if (typeof window.PointerEvent === 'function') {
        el.dispatchEvent(new PointerEvent('pointerdown', eventInit));
      }
      el.dispatchEvent(new MouseEvent('mousedown', eventInit));
      if (typeof window.PointerEvent === 'function') {
        el.dispatchEvent(new PointerEvent('pointerup', eventInit));
      }
      el.dispatchEvent(new MouseEvent('mouseup', eventInit));
      el.dispatchEvent(new MouseEvent('click', eventInit));
      if (typeof el.click === 'function') {
        el.click();
      }
    } catch (e) {
      try { el.click(); } catch (err) {}
    }
    return true;
  }

  function findMatchingResultRow(searchInput, symBtn, targetTicker, prefEx) {
    var cleanTarget = targetTicker.replace(/[\\s\\-_\\/]+/g, '');
    if (!cleanTarget) return null;

    var container = (searchInput && searchInput.closest('[role="dialog"], .modal, [class*="modal"], [class*="dialog"], [class*="popup"], [class*="popover"], [class*="search"]')) || document.body;
    var candidates = Array.from(container.querySelectorAll(
      '[role="option"], [role="row"], [data-role="list-item"], .tv-symbol-search-dialog__results .item, .tv-screener-dialog__results .item, .search-results .item, li, tr, button, a, div'
    ));

    var bestEl = null;
    var bestScore = -Infinity;

    for (var i = 0; i < candidates.length; i++) {
      var el = candidates[i];
      if (!el || el === searchInput || el === symBtn || el.contains(searchInput)) continue;

      var rect = el.getBoundingClientRect();
      if (rect.width < 110 || rect.height < 22 || rect.height > 96 || rect.top < 0 || rect.bottom > window.innerHeight) {
        continue;
      }

      var rawText = (el.textContent || '').replace(/\\s+/g, ' ').trim().toUpperCase();
      if (!rawText || rawText.length > 160) continue;

      var compactText = rawText.replace(/[\\s\\-_\\/]+/g, '');
      if (!compactText.includes(cleanTarget)) continue;

      var score = 100;
      if (prefEx && rawText.includes(prefEx)) score += 65;
      if (rawText.includes('BINANCE')) score += 45;
      if (rawText.includes('OKX')) score += 40;
      if (rawText.includes('SPOT')) score += 25;
      if (rawText.includes('CRYPTO')) score += 15;
      if (compactText.indexOf(cleanTarget) === 0) score += 30;
      score -= (rect.width * rect.height) / 10000;

      if (score > bestScore) {
        bestScore = score;
        bestEl = el;
      }
    }

    return bestEl;
  }

  function applySymbolToDmUi(sym, attempt, prefEx) {
    var targetTicker = normalizeDmSymbol(sym);
    if (!targetTicker) return false;
    var tryCount = attempt || 0;
    var activePrefEx = (prefEx || preferredExchange || '').toUpperCase();

    if (symbolRetryTimer) {
      clearTimeout(symbolRetryTimer);
      symbolRetryTimer = null;
    }
    if (resultPollTimer) {
      clearTimeout(resultPollTimer);
      resultPollTimer = null;
    }

    var buttons = Array.from(document.querySelectorAll('button'));
    var symBtn = buttons.find(function (b) {
      var r = b.getBoundingClientRect();
      if (r.width < 28 || r.height < 16 || r.top < 0 || r.top > 95 || r.left > 360) return false;
      var txt = (b.textContent || '').trim();
      return /^[A-Z0-9._:-]{2,24}(\\.P)?$/.test(txt) && txt !== 'Main' && txt !== 'Ask';
    });

    if (!symBtn) {
      if (tryCount < 15) {
        symbolRetryTimer = setTimeout(function () {
          applySymbolToDmUi(targetTicker, tryCount + 1, activePrefEx);
        }, 250);
      }
      return false;
    }

    symBtn.click();

    setTimeout(function () {
      var inputs = Array.from(document.querySelectorAll('input[type="text"], input:not([type])'));
      var searchInput = inputs.find(function (inp) {
        var r = inp.getBoundingClientRect();
        return r.width > 80 && r.height > 16;
      });
      if (!searchInput) return;

      searchInput.focus();
      var nativeSetter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
      nativeSetter.call(searchInput, targetTicker);
      searchInput.dispatchEvent(new Event('input', { bubbles: true }));
      searchInput.dispatchEvent(new Event('change', { bubbles: true }));

      var pollAttempt = 0;
      var maxPollAttempts = 8;

      function pollAndSelectResult() {
        var matchedRow = findMatchingResultRow(searchInput, symBtn, targetTicker, activePrefEx);
        if (matchedRow) {
          triggerRealMouseClick(matchedRow);
          return;
        }

        pollAttempt++;
        if (pollAttempt < maxPollAttempts) {
          resultPollTimer = setTimeout(pollAndSelectResult, 160);
        } else {
          searchInput.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true }));
          searchInput.dispatchEvent(new KeyboardEvent('keypress', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true }));
          searchInput.dispatchEvent(new KeyboardEvent('keyup', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true }));
        }
      }

      resultPollTimer = setTimeout(pollAndSelectResult, 220);
    }, 90);

    return true;
  }

  var activeChartProxy = {
    symbol: function () { return currentSym; },
    resolution: function () { return currentRes; },
    setSymbol: function (sym, cb) {
      if (sym) {
        currentSym = normalizeDmSymbol(sym);
        applySymbolToDmUi(currentSym, 0, preferredExchange);
      }
      if (typeof cb === 'function') setTimeout(cb, 50);
    },
    setResolution: function (res, cb) {
      if (res) currentRes = String(res);
      if (typeof cb === 'function') setTimeout(cb, 50);
    },
    onIntervalChanged: function () {
      return { subscribe: function () {} };
    },
    onSymbolChanged: function () {
      return { subscribe: function () {} };
    }
  };

  window.tvWidget = {
    onChartReady: function (cb) {
      if (typeof cb === 'function') setTimeout(cb, 100);
    },
    activeChart: function () {
      return activeChartProxy;
    }
  };

  window.addEventListener('message', function (ev) {
    var d = ev.data;
    if (!d || typeof d !== 'object') return;
    var nextSym = d.symbol || (d.data && d.data.symbol);
    var nextEx = d.exchange || (d.data && d.data.exchange);
    if (nextEx) {
      preferredExchange = String(nextEx).toUpperCase();
    }
    if ((d.type === 'SET_SYMBOL' || d.name === 'set-symbol') && nextSym) {
      currentSym = normalizeDmSymbol(nextSym);
      applySymbolToDmUi(currentSym, 0, preferredExchange);
    }
  });
})();
<\/script>
`;

// =============================================================================
// 5B. BACKTEST & LIVE TRADE JOURNAL BACKUP API (/api/journal)
// =============================================================================
const JOURNAL_DATA_DIR = path.join(__dirname, 'data', 'journals');

function sanitizeJournalUid(rawUid) {
  const clean = String(rawUid || 'default').trim().replace(/[^a-zA-Z0-9_-]/g, '_');
  return clean ? clean.slice(0, 96) : 'default';
}

function getJournalFilePath(uid) {
  return path.join(JOURNAL_DATA_DIR, `${sanitizeJournalUid(uid)}.json`);
}

function readUserJournalFile(uid) {
  try {
    const filePath = getJournalFilePath(uid);
    if (!fs.existsSync(filePath)) {
      return { uid: sanitizeJournalUid(uid), trades: [], settings: null, updatedAt: 0 };
    }
    const raw = fs.readFileSync(filePath, 'utf8');
    const parsed = JSON.parse(raw);
    return {
      uid: sanitizeJournalUid(uid),
      trades: Array.isArray(parsed.trades) ? parsed.trades : [],
      settings: parsed.settings && typeof parsed.settings === 'object' ? parsed.settings : null,
      updatedAt: Number(parsed.updatedAt || 0)
    };
  } catch {
    return { uid: sanitizeJournalUid(uid), trades: [], settings: null, updatedAt: 0 };
  }
}

function writeUserJournalFile(uid, payload) {
  fs.mkdirSync(JOURNAL_DATA_DIR, { recursive: true });
  const filePath = getJournalFilePath(uid);
  const tmpPath = `${filePath}.${Date.now()}.tmp`;
  const data = {
    uid: sanitizeJournalUid(uid),
    trades: Array.isArray(payload.trades) ? payload.trades : [],
    settings: payload.settings && typeof payload.settings === 'object' ? payload.settings : null,
    updatedAt: Number(payload.updatedAt || Date.now())
  };
  fs.writeFileSync(tmpPath, JSON.stringify(data), 'utf8');
  fs.renameSync(tmpPath, filePath);
  return data;
}

app.get('/api/journal', (req, res) => {
  try {
    const uid = sanitizeJournalUid(req.query.uid || req.headers['x-chawies-uid'] || 'default');
    const data = readUserJournalFile(uid);
    res.setHeader('Cache-Control', 'no-store');
    return res.json({ ok: true, ...data });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err?.message || 'Failed to read journal' });
  }
});

app.post('/api/journal', (req, res) => {
  try {
    const body = req.body || {};
    const uid = sanitizeJournalUid(body.uid || req.query.uid || req.headers['x-chawies-uid'] || 'default');
    const current = readUserJournalFile(uid);

    if (Array.isArray(body.trades)) {
      let nextTrades = [];
      if (body.mode === 'merge') {
        const byId = new Map();
        current.trades.forEach((t) => { if (t && t.id) byId.set(t.id, t); });
        body.trades.forEach((t) => {
          if (!t || !t.id) return;
          const prev = byId.get(t.id);
          if (!prev || Number(t.updatedAt || 0) >= Number(prev.updatedAt || 0)) {
            byId.set(t.id, t);
          }
        });
        nextTrades = Array.from(byId.values());
      } else {
        nextTrades = body.trades;
      }
      const saved = writeUserJournalFile(uid, {
        trades: nextTrades,
        settings: body.settings !== undefined ? body.settings : current.settings,
        updatedAt: Date.now()
      });
      return res.json({ ok: true, count: saved.trades.length, updatedAt: saved.updatedAt });
    }

    if (body.trade && typeof body.trade === 'object') {
      const trade = {
        ...body.trade,
        id: String(body.trade.id || `tr_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`),
        updatedAt: Date.now()
      };
      const idx = current.trades.findIndex((t) => t && t.id === trade.id);
      if (idx >= 0) current.trades[idx] = trade;
      else current.trades.push(trade);
      const saved = writeUserJournalFile(uid, {
        trades: current.trades,
        settings: body.settings !== undefined ? body.settings : current.settings,
        updatedAt: Date.now()
      });
      return res.status(201).json({ ok: true, trade, count: saved.trades.length, updatedAt: saved.updatedAt });
    }

    if (body.settings && typeof body.settings === 'object') {
      const saved = writeUserJournalFile(uid, {
        trades: current.trades,
        settings: body.settings,
        updatedAt: Date.now()
      });
      return res.json({ ok: true, settings: saved.settings, updatedAt: saved.updatedAt });
    }

    return res.status(400).json({ ok: false, error: 'Missing trade, trades, or settings payload' });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err?.message || 'Failed to save journal' });
  }
});

app.put('/api/journal/:id', (req, res) => {
  try {
    const body = req.body || {};
    const uid = sanitizeJournalUid(body.uid || req.query.uid || req.headers['x-chawies-uid'] || 'default');
    const id = String(req.params.id || '').trim();
    if (!id) return res.status(400).json({ ok: false, error: 'Missing trade id' });

    const current = readUserJournalFile(uid);
    const incoming = body.trade && typeof body.trade === 'object' ? body.trade : body;
    const trade = { ...incoming, id, updatedAt: Date.now() };
    const idx = current.trades.findIndex((t) => t && t.id === id);
    if (idx >= 0) current.trades[idx] = trade;
    else current.trades.push(trade);

    const saved = writeUserJournalFile(uid, {
      trades: current.trades,
      settings: current.settings,
      updatedAt: Date.now()
    });
    return res.json({ ok: true, trade, count: saved.trades.length, updatedAt: saved.updatedAt });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err?.message || 'Failed to update trade' });
  }
});

app.put('/api/journal', (req, res) => {
  try {
    const body = req.body || {};
    const uid = sanitizeJournalUid(body.uid || req.query.uid || req.headers['x-chawies-uid'] || 'default');
    const current = readUserJournalFile(uid);
    const saved = writeUserJournalFile(uid, {
      trades: Array.isArray(body.trades) ? body.trades : current.trades,
      settings: body.settings !== undefined ? body.settings : current.settings,
      updatedAt: Date.now()
    });
    return res.json({ ok: true, count: saved.trades.length, updatedAt: saved.updatedAt });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err?.message || 'Failed to update journal' });
  }
});

app.delete('/api/journal/:id', (req, res) => {
  try {
    const uid = sanitizeJournalUid(req.query.uid || req.body?.uid || req.headers['x-chawies-uid'] || 'default');
    const id = String(req.params.id || '').trim();
    if (!id) return res.status(400).json({ ok: false, error: 'Missing trade id' });

    const current = readUserJournalFile(uid);
    const nextTrades = current.trades.filter((t) => t && t.id !== id);
    const saved = writeUserJournalFile(uid, {
      trades: nextTrades,
      settings: current.settings,
      updatedAt: Date.now()
    });
    return res.json({ ok: true, deletedId: id, count: saved.trades.length, updatedAt: saved.updatedAt });
  } catch (err) {
    return res.status(500).json({ ok: false, error: err?.message || 'Failed to delete trade' });
  }
});

// =============================================================================
// 6. MAIN PAGE & DMCHARTS PROXY ROUTES (/chart/, /assets/, /dmx/*, WS TUNNEL)
// =============================================================================
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/index.html', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.all('/cdn-cgi/*', (req, res) => {
  res.status(204).end();
});

async function handleDmChartsProxy(req, res) {
  const qsIndex = req.originalUrl.indexOf('?');
  let qs = qsIndex !== -1 ? req.originalUrl.slice(qsIndex) : '';
  if (qs) {
    const params = new URLSearchParams(qs.slice(1));
    if (params.has('symbol')) {
      params.set('symbol', normalizeDmChartSymbol(params.get('symbol')));
    }
    if (params.get('exchange') && String(params.get('exchange')).toUpperCase() === 'OKX') {
      const symVal = String(params.get('symbol') || params.get('asset') || '').toUpperCase();
      if (/^X[A-Z0-9]{2,}/.test(symVal) && !STANDARD_OKX_X_COINS.has(symVal.replace(/USDT.*$/, ''))) {
        params.delete('exchange');
      }
    }
    const serialized = params.toString();
    qs = serialized ? `?${serialized}` : '';
  }

  const basePath = req.path === '/chart' ? '/chart/' : req.path;
  const upstreamUrl = `${DM_CHARTS_ORIGIN}${basePath}${qs}`;
  const controller = new AbortController();
  const timeout = setTimeout(() => controller.abort(), 12000);

  try {
    const headers = {
      'User-Agent': req.headers['user-agent'] || BROWSER_UA,
      'Accept': req.headers['accept'] || '*/*',
      'Accept-Language': 'en-US,en;q=0.9',
      'Accept-Encoding': 'identity',
      'Origin': DM_CHARTS_ORIGIN,
      'Referer': `${DM_CHARTS_ORIGIN}/chart/`
    };

    if (req.headers.cookie) {
      headers['Cookie'] = req.headers.cookie;
    }

    const fetchOptions = {
      method: req.method,
      headers,
      redirect: 'follow',
      signal: controller.signal
    };

    if (req.method !== 'GET' && req.method !== 'HEAD' && req.body && Object.keys(req.body).length > 0) {
      fetchOptions.body = JSON.stringify(req.body);
      headers['Content-Type'] = 'application/json';
    }

    const upstreamRes = await fetch(upstreamUrl, fetchOptions);
    clearTimeout(timeout);

    const isProtectedStateRoute =
      req.path.includes('/alert-relay') ||
      req.path.includes('/state') ||
      req.path.includes('/drawing') ||
      req.path.includes('/layout') ||
      req.path.includes('/session') ||
      req.path.includes('/sync');

    if ((upstreamRes.status === 401 || upstreamRes.status === 403) && isProtectedStateRoute) {
      res.removeHeader('X-Frame-Options');
      res.removeHeader('Content-Security-Policy');
      res.setHeader('Content-Type', 'application/json; charset=utf-8');
      res.setHeader('Cache-Control', 'no-store');
      return res.status(200).send(JSON.stringify({
        ok: true,
        preserved: true,
        code: '0',
        status: 'ok',
        state: {},
        alerts: [],
        drawings: [],
        data: {},
        msg: 'Preserved'
      }));
    }

    const contentType = upstreamRes.headers.get('content-type') || '';

    const setCookie = upstreamRes.headers.get('set-cookie');
    if (setCookie && !/max-age=0|expires=thu,\s*01\s*jan\s*1970/i.test(setCookie)) {
      const safeCookie = setCookie.replace(/Domain=[^;]+;?/gi, '').replace(/Secure;/gi, '').replace(/Secure$/gi, '');
      res.setHeader('Set-Cookie', safeCookie);
    }

    res.removeHeader('X-Frame-Options');
    res.removeHeader('Content-Security-Policy');

    if (contentType.includes('text/html') && req.path.startsWith('/chart')) {
      let html = await upstreamRes.text();
      if (html.includes('<head>')) {
        html = html.replace('<head>', `<head>${DMCHARTS_INJECTED_BRIDGE}`);
      } else {
        html = `${DMCHARTS_INJECTED_BRIDGE}${html}`;
      }
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      return res.status(upstreamRes.status).send(html);
    }

    if (contentType) {
      res.setHeader('Content-Type', contentType);
    }

    const cacheControl = upstreamRes.headers.get('cache-control');
    if (cacheControl) {
      res.setHeader('Cache-Control', cacheControl);
    }

    const buffer = Buffer.from(await upstreamRes.arrayBuffer());
    return res.status(upstreamRes.status).send(buffer);
  } catch {
    clearTimeout(timeout);
    if (!res.headersSent) {
      res.status(502).send('DMCharts upstream timeout');
    }
  }
}

app.all(['/chart', '/chart/*'], handleDmChartsProxy);
app.use(express.static(__dirname, { index: false, redirect: false }));
app.all('*', handleDmChartsProxy);

const server = http.createServer(app);

server.on('upgrade', (req, clientSocket, head) => {
  clientSocket.on('error', () => {});
  const upstreamSocket = tls.connect(
    { host: 'dmcharts.com', port: 443, servername: 'dmcharts.com' },
    () => {
      const forwardLines = [`${req.method} ${req.url} HTTP/${req.httpVersion}`];
      for (const [key, val] of Object.entries(req.headers)) {
        const lower = key.toLowerCase();
        if (
          lower === 'host' ||
          lower === 'origin' ||
          lower.startsWith('x-forwarded-') ||
          lower === 'forwarded'
        ) {
          continue;
        }
        if (Array.isArray(val)) {
          val.forEach((v) => forwardLines.push(`${key}: ${v}`));
        } else if (val !== undefined) {
          forwardLines.push(`${key}: ${val}`);
        }
      }
      forwardLines.push('Host: dmcharts.com');
      forwardLines.push('Origin: https://dmcharts.com');
      forwardLines.push('', '');

      upstreamSocket.write(forwardLines.join('\r\n'));
      if (head && head.length > 0) {
        upstreamSocket.write(head);
      }
      upstreamSocket.pipe(clientSocket);
      clientSocket.pipe(upstreamSocket);
    }
  );

  upstreamSocket.on('error', () => {
    try {
      clientSocket.destroy();
    } catch {}
  });
});

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal server running on port ${PORT}`);
});