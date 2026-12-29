const express = require('express');
const cors = require('cors');
const path = require('path');
const fs = require('fs');

const app = express();
const PORT = Number(process.env.PORT) || 3000;

app.use(cors());
app.use(express.json({ limit: '2mb' }));

// =============================================================================
// 0. UPSTREAM REQUEST QUEUE, TTL CACHE & IN-FLIGHT DEDUPLICATION
// =============================================================================
class UpstreamRequestQueue {
  constructor({ concurrency = 6, minIntervalMs = 50 } = {}) {
    this.concurrency = Math.max(1, Number(concurrency) || 6);
    this.minIntervalMs = Math.max(0, Number(minIntervalMs) || 0);
    this.activeCount = 0;
    this.queue = [];
    this.lastStartTime = 0;
    this.drainTimer = null;
  }

  enqueue(taskFn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ taskFn, resolve, reject });
      this._scheduleDrain();
    });
  }

  add(taskFn) {
    return this.enqueue(taskFn);
  }

  run(taskFn) {
    return this.enqueue(taskFn);
  }

  getStats() {
    return {
      concurrency: this.concurrency,
      minIntervalMs: this.minIntervalMs,
      activeCount: this.activeCount,
      pendingCount: this.queue.length
    };
  }

  _scheduleDrain() {
    if (this.drainTimer) return;
    if (this.activeCount >= this.concurrency || this.queue.length === 0) return;

    const now = Date.now();
    const elapsed = now - this.lastStartTime;
    const waitMs = Math.max(0, this.minIntervalMs - elapsed);

    this.drainTimer = setTimeout(() => {
      this.drainTimer = null;
      this._drain();
    }, waitMs);
  }

  _drain() {
    if (this.activeCount >= this.concurrency || this.queue.length === 0) {
      return;
    }

    const now = Date.now();
    const elapsed = now - this.lastStartTime;
    if (elapsed < this.minIntervalMs) {
      this._scheduleDrain();
      return;
    }

    const item = this.queue.shift();
    if (!item) return;

    this.activeCount += 1;
    this.lastStartTime = Date.now();

    Promise.resolve()
      .then(() => item.taskFn())
      .then((res) => item.resolve(res))
      .catch((err) => item.reject(err))
      .finally(() => {
        this.activeCount = Math.max(0, this.activeCount - 1);
        this._scheduleDrain();
      });

    if (this.activeCount < this.concurrency && this.queue.length > 0) {
      this._scheduleDrain();
    }
  }
}

const okxQueue = new UpstreamRequestQueue({ concurrency: 8, minIntervalMs: 85 });
const binanceQueue = new UpstreamRequestQueue({ concurrency: 12, minIntervalMs: 40 });
const marketDataQueue = new UpstreamRequestQueue({ concurrency: 8, minIntervalMs: 75 });

const responseCache = new Map();
const inFlightRequests = new Map();

function getCachedValue(key) {
  const entry = responseCache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    responseCache.delete(key);
    return null;
  }
  return entry.value;
}

function setCachedValue(key, value, ttlMs) {
  if (ttlMs <= 0) return;
  responseCache.set(key, {
    value,
    expiresAt: Date.now() + ttlMs
  });
}

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 12000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const response = await fetch(url, {
      ...options,
      signal: controller.signal,
      headers: {
        'User-Agent': 'Mozilla/5.0 (compatible; MarketTerminal/1.0)',
        Accept: 'application/json',
        ...(options.headers || {})
      }
    });
    if (!response.ok) {
      throw new Error(`HTTP ${response.status} for ${url}`);
    }
    return await response.json();
  } finally {
    clearTimeout(timer);
  }
}

// =============================================================================
// 1. OKX PROXY ENDPOINTS (/api/okx/tickers, /api/okx/candles, /api/okx/instruments)
// =============================================================================
async function getSingleOkxTickerType(instType = 'SPOT') {
  const cleanType = String(instType || 'SPOT').trim().toUpperCase();
  const cacheKey = `okx:tickers:${cleanType}`;
  const cached = getCachedValue(cacheKey);
  if (cached) return cached;

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = okxQueue
    .enqueue(async () => {
      const url = `https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(cleanType)}`;
      const payload = await fetchJsonWithTimeout(url, {}, 12000);
      const result = { payload, fetchedAt: Date.now() };
      if (payload && Array.isArray(payload.data) && payload.data.length > 0) {
        setCachedValue(cacheKey, result, 8000);
      }
      return result;
    })
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

async function fetchOkxCandlesAsBars(instId, bar = '15m', limit = 140) {
  const cleanInst = String(instId || '').trim().toUpperCase();
  const cleanBar = String(bar || '15m').trim();
  const cleanLimit = Math.min(300, Math.max(1, Number(limit) || 140));
  const cacheKey = `okx:candles:${cleanInst}:${cleanBar}:${cleanLimit}`;

  const cached = getCachedValue(cacheKey);
  if (cached) return cached;

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = okxQueue
    .enqueue(async () => {
      const url = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(cleanInst)}&bar=${encodeURIComponent(cleanBar)}&limit=${cleanLimit}`;
      const payload = await fetchJsonWithTimeout(url, {}, 12000);
      if (payload && Array.isArray(payload.data)) {
        setCachedValue(cacheKey, payload, 15000);
      }
      return payload || { code: '0', data: [] };
    })
    .catch(() => ({ code: '1', data: [] }))
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

app.get('/api/okx/tickers', async (req, res) => {
  try {
    const instType = String(req.query.instType || 'SPOT').toUpperCase();
    const result = await getSingleOkxTickerType(instType);
    res.json(result.payload || { code: '0', data: [] });
  } catch (err) {
    res.status(502).json({ code: '1', msg: err?.message || 'OKX tickers error', data: [] });
  }
});

app.get('/api/okx/candles', async (req, res) => {
  try {
    const instId = String(req.query.instId || 'BTC-USDT').toUpperCase();
    const bar = String(req.query.bar || '15m');
    const limit = Number(req.query.limit || 140);
    const payload = await fetchOkxCandlesAsBars(instId, bar, limit);
    res.json(payload);
  } catch (err) {
    res.status(502).json({ code: '1', msg: err?.message || 'OKX candles error', data: [] });
  }
});

app.get('/api/okx/instruments', async (req, res) => {
  try {
    const instType = String(req.query.instType || 'SPOT').toUpperCase();
    const cacheKey = `okx:instruments:${instType}`;
    const cached = getCachedValue(cacheKey);
    if (cached) return res.json(cached);

    const payload = await okxQueue.enqueue(() =>
      fetchJsonWithTimeout(
        `https://www.okx.com/api/v5/public/instruments?instType=${encodeURIComponent(instType)}`,
        {},
        12000
      )
    );
    if (payload && Array.isArray(payload.data)) {
      setCachedValue(cacheKey, payload, 60000);
    }
    res.json(payload || { code: '0', data: [] });
  } catch (err) {
    res.status(502).json({ code: '1', msg: err?.message || 'OKX instruments error', data: [] });
  }
});

// =============================================================================
// 2. BINANCE PROXY ENDPOINTS (/api/binance/ticker24h, /api/binance/klines, /api/binance/exchangeInfo)
// =============================================================================
async function fetchBinance24hTickers() {
  const cacheKey = 'binance:ticker24h:all';
  const cached = getCachedValue(cacheKey);
  if (cached) return cached;

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = binanceQueue
    .enqueue(async () => {
      let rawList = null;
      const endpoints = [
        'https://data-api.binance.vision/api/v3/ticker/24hr',
        'https://api.binance.com/api/v3/ticker/24hr'
      ];

      for (const url of endpoints) {
        try {
          const data = await fetchJsonWithTimeout(url, {}, 12000);
          if (Array.isArray(data) && data.length > 0) {
            rawList = data;
            break;
          }
        } catch (_) {
          // Try next endpoint
        }
      }

      const tickerMap = new Map();
      if (Array.isArray(rawList)) {
        for (const row of rawList) {
          if (!row || !row.symbol || !row.symbol.endsWith('USDT')) continue;
          const last = Number(row.lastPrice || 0);
          if (last <= 0) continue;
          tickerMap.set(row.symbol, {
            last,
            open24h: Number(row.openPrice || last),
            high24h: Number(row.highPrice || last),
            low24h: Number(row.lowPrice || last),
            vol24h: Number(row.volume || 0),
            volCcy24h: Number(row.quoteVolume || 0)
          });
        }
      }

      if (tickerMap.size > 0) {
        setCachedValue(cacheKey, tickerMap, 8000);
      }
      return tickerMap;
    })
    .catch(() => new Map())
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

async function fetchBinanceKlinesAsBars(symbol, interval = '15m', limit = 140) {
  const cleanSym = String(symbol || '').trim().toUpperCase();
  const cleanInt = String(interval || '15m').trim();
  const cleanLimit = Math.min(1000, Math.max(1, Number(limit) || 140));
  const cacheKey = `binance:klines:${cleanSym}:${cleanInt}:${cleanLimit}`;

  const cached = getCachedValue(cacheKey);
  if (cached) return cached;

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = binanceQueue
    .enqueue(async () => {
      const endpoints = [
        `https://data-api.binance.vision/api/v3/klines?symbol=${encodeURIComponent(cleanSym)}&interval=${encodeURIComponent(cleanInt)}&limit=${cleanLimit}`,
        `https://api.binance.com/api/v3/klines?symbol=${encodeURIComponent(cleanSym)}&interval=${encodeURIComponent(cleanInt)}&limit=${cleanLimit}`
      ];

      let rawKlines = null;
      for (const url of endpoints) {
        try {
          const data = await fetchJsonWithTimeout(url, {}, 12000);
          if (Array.isArray(data) && data.length > 0) {
            rawKlines = data;
            break;
          }
        } catch (_) {
          // Fallback to next Binance host
        }
      }

      if (!Array.isArray(rawKlines)) return [];

      const bars = rawKlines.map((k) => {
        const o = Number(k[1]);
        const h = Number(k[2]);
        const l = Number(k[3]);
        const c = Number(k[4]);
        const v = Number(k[5]);
        return {
          ts: Number(k[0]),
          o,
          h,
          l,
          c,
          v,
          quoteVol: Number(k[7] || v * c)
        };
      });

      if (bars.length > 0) {
        setCachedValue(cacheKey, bars, 15000);
      }
      return bars;
    })
    .catch(() => [])
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

app.get('/api/binance/ticker24h', async (req, res) => {
  try {
    const symbol = req.query.symbol ? String(req.query.symbol).toUpperCase() : null;
    const map = await fetchBinance24hTickers();
    if (symbol) {
      const item = map.get(symbol);
      if (!item) return res.status(404).json({ error: 'Symbol not found' });
      return res.json({ symbol, ...item });
    }
    const list = Array.from(map.entries()).map(([sym, val]) => ({ symbol: sym, ...val }));
    res.json(list);
  } catch (err) {
    res.status(502).json({ error: err?.message || 'Binance ticker24h error' });
  }
});

app.get('/api/binance/klines', async (req, res) => {
  try {
    const symbol = String(req.query.symbol || 'BTCUSDT').toUpperCase();
    const interval = String(req.query.interval || '15m');
    const limit = Number(req.query.limit || 140);
    const bars = await fetchBinanceKlinesAsBars(symbol, interval, limit);
    res.json(bars);
  } catch (err) {
    res.status(502).json({ error: err?.message || 'Binance klines error' });
  }
});

app.get('/api/binance/exchangeInfo', async (req, res) => {
  try {
    const cacheKey = 'binance:exchangeInfo';
    const cached = getCachedValue(cacheKey);
    if (cached) return res.json(cached);

    const payload = await binanceQueue.enqueue(() =>
      fetchJsonWithTimeout('https://data-api.binance.vision/api/v3/exchangeInfo', {}, 15000)
    );
    if (payload && Array.isArray(payload.symbols)) {
      setCachedValue(cacheKey, payload, 120000);
    }
    res.json(payload || { symbols: [] });
  } catch (err) {
    res.status(502).json({ error: err?.message || 'Binance exchangeInfo error' });
  }
});

// =============================================================================
// 3. STOCKS & FOREX ENDPOINT (/api/stocks) — ALPACA + YAHOO SYMBOL MAPPER
// =============================================================================
const YAHOO_SYMBOL_MAP = {
  // Major FX
  EURUSD: 'EURUSD=X',
  GBPUSD: 'GBPUSD=X',
  USDJPY: 'USDJPY=X',
  USDCAD: 'USDCAD=X',
  AUDUSD: 'AUDUSD=X',
  NZDUSD: 'NZDUSD=X',
  USDCHF: 'USDCHF=X',
  // EUR Crosses
  EURGBP: 'EURGBP=X',
  EURJPY: 'EURJPY=X',
  EURCHF: 'EURCHF=X',
  EURAUD: 'EURAUD=X',
  EURCAD: 'EURCAD=X',
  EURNZD: 'EURNZD=X',
  EURTRY: 'EURTRY=X',
  EURSEK: 'EURSEK=X',
  EURNOK: 'EURNOK=X',
  // GBP Crosses
  GBPJPY: 'GBPJPY=X',
  GBPCHF: 'GBPCHF=X',
  GBPAUD: 'GBPAUD=X',
  GBPCAD: 'GBPCAD=X',
  GBPNZD: 'GBPNZD=X',
  GBPTRY: 'GBPTRY=X',
  // AUD / NZD / CAD / CHF Crosses
  AUDJPY: 'AUDJPY=X',
  AUDCAD: 'AUDCAD=X',
  AUDCHF: 'AUDCHF=X',
  AUDNZD: 'AUDNZD=X',
  NZDJPY: 'NZDJPY=X',
  NZDCAD: 'NZDCAD=X',
  NZDCHF: 'NZDCHF=X',
  CADJPY: 'CADJPY=X',
  CADCHF: 'CADCHF=X',
  CHFJPY: 'CHFJPY=X',
  // Exotic & Emerging FX
  USDTRY: 'USDTRY=X',
  USDMXN: 'USDMXN=X',
  USDZAR: 'USDZAR=X',
  USDBRL: 'USDBRL=X',
  USDSEK: 'USDSEK=X',
  USDNOK: 'USDNOK=X',
  USDDKK: 'USDDKK=X',
  USDSGD: 'USDSGD=X',
  USDHKD: 'USDHKD=X',
  USDCNH: 'USDCNH=X',
  USDPLN: 'USDPLN=X',
  USDHUF: 'USDHUF=X',
  USDCZK: 'USDCZK=X',
  USDINR: 'USDINR=X',
  USDKRW: 'USDKRW=X',
  // Global Indices
  US500: '^GSPC',
  US100: '^NDX',
  US30: '^DJI',
  US2000: '^RUT',
  GER40: '^GDAXI',
  UK100: '^FTSE',
  FRA40: '^FCHI',
  EU50: '^STOXX50E',
  JP225: '^N225',
  HK50: '^HSI',
  AUS200: '^AXJO',
  DXY: 'DX-Y.NYB',
  // Metals & Energies
  XAUUSD: 'GC=F',
  XAGUSD: 'SI=F',
  XPTUSD: 'PL=F',
  XPDUSD: 'PA=F',
  USOIL: 'CL=F',
  UKOIL: 'BZ=F',
  NATGAS: 'NG=F',
  COPPER: 'HG=F'
};

function mapTimeframeToYahooParams(timeframe = '15m') {
  const tf = String(timeframe || '15m').trim();
  switch (tf) {
    case '1m':
      return { interval: '1m', range: '1d' };
    case '5m':
      return { interval: '5m', range: '5d' };
    case '15m':
      return { interval: '15m', range: '1mo' };
    case '30m':
      return { interval: '30m', range: '1mo' };
    case '1h':
    case '1H':
    case '60m':
      return { interval: '60m', range: '3mo' };
    case '4h':
    case '4H':
      return { interval: '60m', range: '6mo' };
    case '1d':
    case '1D':
      return { interval: '1d', range: '1y' };
    case '1w':
    case '1W':
    case '1wk':
      return { interval: '1wk', range: '2y' };
    default:
      return { interval: '15m', range: '1mo' };
  }
}

async function fetchAlpacaStockBars(symbol, timeframe = '15m') {
  const apiKey = process.env.ALPACA_API_KEY || process.env.APCA_API_KEY_ID;
  const apiSecret = process.env.ALPACA_API_SECRET || process.env.APCA_API_SECRET_KEY;
  if (!apiKey || !apiSecret) return null;

  const alpacaTfMap = {
    '1m': '1Min',
    '5m': '5Min',
    '15m': '15Min',
    '30m': '30Min',
    '1h': '1Hour',
    '1H': '1Hour',
    '1d': '1Day',
    '1D': '1Day'
  };
  const alpacaTf = alpacaTfMap[timeframe];
  if (!alpacaTf) return null;

  const daysBack = timeframe === '1d' || timeframe === '1D' ? 365 : 30;
  const startIso = new Date(Date.now() - daysBack * 86400 * 1000).toISOString();
  const alpacaSym = symbol.replace('-', '.');
  const url = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(alpacaSym)}/bars?timeframe=${alpacaTf}&start=${encodeURIComponent(startIso)}&limit=500&adjustment=split&feed=iex`;

  const data = await fetchJsonWithTimeout(
    url,
    {
      headers: {
        'APCA-API-KEY-ID': apiKey,
        'APCA-API-SECRET-KEY': apiSecret
      }
    },
    10000
  );

  if (!data || !Array.isArray(data.bars) || data.bars.length === 0) return null;

  return data.bars.map((b) => ({
    time: new Date(b.t).getTime(),
    open: Number(b.o),
    high: Number(b.h),
    low: Number(b.l),
    close: Number(b.c),
    volume: Number(b.v || 0)
  }));
}

async function fetchYahooChartBars(symbol, timeframe = '15m') {
  const yahooSymbol = YAHOO_SYMBOL_MAP[symbol] || symbol;
  const { interval, range } = mapTimeframeToYahooParams(timeframe);
  const hosts = ['query1.finance.yahoo.com', 'query2.finance.yahoo.com'];

  for (const host of hosts) {
    try {
      const url = `https://${host}/v8/finance/chart/${encodeURIComponent(yahooSymbol)}?interval=${encodeURIComponent(interval)}&range=${encodeURIComponent(range)}&includePrePost=false`;
      const payload = await fetchJsonWithTimeout(url, {}, 12000);
      const result = payload?.chart?.result?.[0];
      if (!result || !Array.isArray(result.timestamp)) continue;

      const timestamps = result.timestamp;
      const quote = result.indicators?.quote?.[0] || {};
      const opens = quote.open || [];
      const highs = quote.high || [];
      const lows = quote.low || [];
      const closes = quote.close || [];
      const volumes = quote.volume || [];

      const bars = [];
      for (let i = 0; i < timestamps.length; i += 1) {
        const c = closes[i];
        if (c == null || Number.isNaN(Number(c))) continue;
        const o = opens[i] != null ? Number(opens[i]) : Number(c);
        const h = highs[i] != null ? Number(highs[i]) : Math.max(o, Number(c));
        const l = lows[i] != null ? Number(lows[i]) : Math.min(o, Number(c));
        bars.push({
          time: Number(timestamps[i]) * 1000,
          open: o,
          high: h,
          low: l,
          close: Number(c),
          volume: volumes[i] != null ? Number(volumes[i]) : 0
        });
      }

      if (bars.length > 0) {
        return bars;
      }
    } catch (_) {
      // Try alternate Yahoo host
    }
  }

  return [];
}

async function fetchStockOrForexBars(symbol, timeframe = '15m') {
  const cleanSym = String(symbol || '').trim().toUpperCase();
  const cleanTf = String(timeframe || '15m').trim();
  const cacheKey = `stocks:${cleanSym}:${cleanTf}`;

  const cached = getCachedValue(cacheKey);
  if (cached) return cached;

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = marketDataQueue
    .enqueue(async () => {
      const isYahooMapped = Boolean(YAHOO_SYMBOL_MAP[cleanSym]);

      if (!isYahooMapped) {
        try {
          const alpacaBars = await fetchAlpacaStockBars(cleanSym, cleanTf);
          if (alpacaBars && alpacaBars.length > 0) {
            const resObj = { symbol: cleanSym, timeframe: cleanTf, source: 'ALPACA', bars: alpacaBars };
            setCachedValue(cacheKey, resObj, 30000);
            return resObj;
          }
        } catch (_) {
          // Fallback to Yahoo
        }
      }

      const yahooBars = await fetchYahooChartBars(cleanSym, cleanTf);
      const resObj = {
        symbol: cleanSym,
        timeframe: cleanTf,
        source: 'YAHOO',
        bars: yahooBars
      };
      if (yahooBars.length > 0) {
        setCachedValue(cacheKey, resObj, 30000);
      }
      return resObj;
    })
    .catch(() => ({ symbol: cleanSym, timeframe: cleanTf, source: 'NONE', bars: [] }))
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

app.get('/api/stocks', async (req, res) => {
  try {
    const symbol = String(req.query.symbol || 'AAPL').trim().toUpperCase();
    const timeframe = String(req.query.timeframe || req.query.interval || '15m').trim();
    const result = await fetchStockOrForexBars(symbol, timeframe);
    res.json(result);
  } catch (err) {
    res.status(502).json({ error: err?.message || 'Stocks/Forex fetch error', bars: [] });
  }
});

// =============================================================================
// 4. BACKGROUND SCREENER AGGREGATOR & PRE-COMPUTED SNAPSHOT ENGINE (<5ms LOAD)
// =============================================================================
const STANDARD_OKX_X_COINS = new Set([
  'XRP', 'XLM', 'XMR', 'XTZ', 'XAUT', 'XEC', 'XCH', 'XDC', 'XNO', 'XVS', 'XAI', 'XION',
  'XTER', 'XPL', 'XETA', 'XPR', 'XEN', 'XCN', 'XVG', 'XEM', 'XPRT', 'XRD', 'XPLA', 'XCAD',
  'XDB', 'XDEFI', 'XAVA', 'XCUR', 'XED', 'XEND', 'XHV', 'XKI', 'XMARK', 'XMON', 'XMT'
]);

const OKX_XSTOCK_UNDERLYINGS = new Set([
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
]);

const OKX_XSTOCK_BASES = new Set(
  Array.from(OKX_XSTOCK_UNDERLYINGS).map((sym) => `X${sym}`)
);

const SERVER_CFD_CATALOG = [
  // Majors (7)
  { symbol: 'EURUSD', cat: 'FX', tv: 'OANDA:EURUSD' },
  { symbol: 'GBPUSD', cat: 'FX', tv: 'OANDA:GBPUSD' },
  { symbol: 'USDJPY', cat: 'FX', tv: 'OANDA:USDJPY' },
  { symbol: 'USDCAD', cat: 'FX', tv: 'OANDA:USDCAD' },
  { symbol: 'AUDUSD', cat: 'FX', tv: 'OANDA:AUDUSD' },
  { symbol: 'NZDUSD', cat: 'FX', tv: 'OANDA:NZDUSD' },
  { symbol: 'USDCHF', cat: 'FX', tv: 'OANDA:USDCHF' },
  // EUR Crosses (9)
  { symbol: 'EURGBP', cat: 'FX', tv: 'OANDA:EURGBP' },
  { symbol: 'EURJPY', cat: 'FX', tv: 'OANDA:EURJPY' },
  { symbol: 'EURCHF', cat: 'FX', tv: 'OANDA:EURCHF' },
  { symbol: 'EURAUD', cat: 'FX', tv: 'OANDA:EURAUD' },
  { symbol: 'EURCAD', cat: 'FX', tv: 'OANDA:EURCAD' },
  { symbol: 'EURNZD', cat: 'FX', tv: 'OANDA:EURNZD' },
  { symbol: 'EURTRY', cat: 'FX', tv: 'OANDA:EURTRY' },
  { symbol: 'EURSEK', cat: 'FX', tv: 'OANDA:EURSEK' },
  { symbol: 'EURNOK', cat: 'FX', tv: 'OANDA:EURNOK' },
  // GBP Crosses (6)
  { symbol: 'GBPJPY', cat: 'FX', tv: 'OANDA:GBPJPY' },
  { symbol: 'GBPCHF', cat: 'FX', tv: 'OANDA:GBPCHF' },
  { symbol: 'GBPAUD', cat: 'FX', tv: 'OANDA:GBPAUD' },
  { symbol: 'GBPCAD', cat: 'FX', tv: 'OANDA:GBPCAD' },
  { symbol: 'GBPNZD', cat: 'FX', tv: 'OANDA:GBPNZD' },
  { symbol: 'GBPTRY', cat: 'FX', tv: 'OANDA:GBPTRY' },
  // AUD / NZD / CAD / CHF Crosses (10)
  { symbol: 'AUDJPY', cat: 'FX', tv: 'OANDA:AUDJPY' },
  { symbol: 'AUDCAD', cat: 'FX', tv: 'OANDA:AUDCAD' },
  { symbol: 'AUDCHF', cat: 'FX', tv: 'OANDA:AUDCHF' },
  { symbol: 'AUDNZD', cat: 'FX', tv: 'OANDA:AUDNZD' },
  { symbol: 'NZDJPY', cat: 'FX', tv: 'OANDA:NZDJPY' },
  { symbol: 'NZDCAD', cat: 'FX', tv: 'OANDA:NZDCAD' },
  { symbol: 'NZDCHF', cat: 'FX', tv: 'OANDA:NZDCHF' },
  { symbol: 'CADJPY', cat: 'FX', tv: 'OANDA:CADJPY' },
  { symbol: 'CADCHF', cat: 'FX', tv: 'OANDA:CADCHF' },
  { symbol: 'CHFJPY', cat: 'FX', tv: 'OANDA:CHFJPY' },
  // Exotics & Emerging FX (15)
  { symbol: 'USDTRY', cat: 'FX', tv: 'OANDA:USDTRY' },
  { symbol: 'USDMXN', cat: 'FX', tv: 'OANDA:USDMXN' },
  { symbol: 'USDZAR', cat: 'FX', tv: 'OANDA:USDZAR' },
  { symbol: 'USDBRL', cat: 'FX', tv: 'OANDA:USDBRL' },
  { symbol: 'USDSEK', cat: 'FX', tv: 'OANDA:USDSEK' },
  { symbol: 'USDNOK', cat: 'FX', tv: 'OANDA:USDNOK' },
  { symbol: 'USDDKK', cat: 'FX', tv: 'OANDA:USDDKK' },
  { symbol: 'USDSGD', cat: 'FX', tv: 'OANDA:USDSGD' },
  { symbol: 'USDHKD', cat: 'FX', tv: 'OANDA:USDHKD' },
  { symbol: 'USDCNH', cat: 'FX', tv: 'OANDA:USDCNH' },
  { symbol: 'USDPLN', cat: 'FX', tv: 'OANDA:USDPLN' },
  { symbol: 'USDHUF', cat: 'FX', tv: 'OANDA:USDHUF' },
  { symbol: 'USDCZK', cat: 'FX', tv: 'OANDA:USDCZK' },
  { symbol: 'USDINR', cat: 'FX', tv: 'OANDA:USDINR' },
  { symbol: 'USDKRW', cat: 'FX', tv: 'OANDA:USDKRW' },
  // Global Indices (12)
  { symbol: 'US500', cat: 'INDICES', tv: 'FOREXCOM:SPX500' },
  { symbol: 'US100', cat: 'INDICES', tv: 'FOREXCOM:NSXUSD' },
  { symbol: 'US30', cat: 'INDICES', tv: 'FOREXCOM:DJI' },
  { symbol: 'US2000', cat: 'INDICES', tv: 'FOREXCOM:US2000' },
  { symbol: 'GER40', cat: 'INDICES', tv: 'FOREXCOM:GRXEUR' },
  { symbol: 'UK100', cat: 'INDICES', tv: 'FOREXCOM:UK100' },
  { symbol: 'FRA40', cat: 'INDICES', tv: 'FOREXCOM:FR40EUR' },
  { symbol: 'EU50', cat: 'INDICES', tv: 'FOREXCOM:EU50EUR' },
  { symbol: 'JP225', cat: 'INDICES', tv: 'FOREXCOM:JP225' },
  { symbol: 'HK50', cat: 'INDICES', tv: 'FOREXCOM:HK50' },
  { symbol: 'AUS200', cat: 'INDICES', tv: 'FOREXCOM:AU200' },
  { symbol: 'DXY', cat: 'INDICES', tv: 'TVC:DXY' },
  // Metals & Energies (8)
  { symbol: 'XAUUSD', cat: 'METALS & OIL', tv: 'OANDA:XAUUSD' },
  { symbol: 'XAGUSD', cat: 'METALS & OIL', tv: 'OANDA:XAGUSD' },
  { symbol: 'XPTUSD', cat: 'METALS & OIL', tv: 'OANDA:XPTUSD' },
  { symbol: 'XPDUSD', cat: 'METALS & OIL', tv: 'OANDA:XPDUSD' },
  { symbol: 'USOIL', cat: 'METALS & OIL', tv: 'TVC:USOIL' },
  { symbol: 'UKOIL', cat: 'METALS & OIL', tv: 'TVC:UKOIL' },
  { symbol: 'NATGAS', cat: 'METALS & OIL', tv: 'OANDA:NATGASUSD' },
  { symbol: 'COPPER', cat: 'METALS & OIL', tv: 'OANDA:XCUUSD' },
  // Crypto CFDs (2)
  { symbol: 'BTCUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:BTCUSDT' },
  { symbol: 'ETHUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:ETHUSDT' }
];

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

function isServerTokenizedBase(base, binanceMap = null) {
  const clean = String(base || '').trim().toUpperCase().replace(/-USDT$/, '').replace(/USDT$/, '');
  if (!clean || clean[0] !== 'X') return false;
  if (OKX_XSTOCK_BASES.has(clean)) return true;
  if (clean.length < 3) return false;
  if (STANDARD_OKX_X_COINS.has(clean)) return false;
  if (binanceMap && binanceMap.has(`${clean}USDT`)) return false;
  return true;
}

const backgroundStore = {
  CRYPTO: [],
  TOKEN: [],
  CFD: [],
  STOCKS: [],
  lastUpdated: {
    CRYPTO: 0,
    TOKEN: 0,
    CFD: 0,
    STOCKS: 0
  },
  warmingUp: {
    CRYPTO: true,
    TOKEN: true,
    CFD: true,
    STOCKS: true
  }
};

function srvAggregateCandles(bars, factor) {
  if (!Array.isArray(bars) || bars.length === 0) return [];
  const step = Math.max(1, Number(factor) || 1);
  if (step === 1) return bars.slice();

  const out = [];
  for (let i = 0; i < bars.length; i += step) {
    const chunk = bars.slice(i, i + step);
    if (chunk.length === 0) continue;
    let high = -Infinity;
    let low = Infinity;
    let vol = 0;
    let quoteVol = 0;
    for (const b of chunk) {
      if (b.h > high) high = b.h;
      if (b.l < low) low = b.l;
      vol += Number(b.v || 0);
      quoteVol += Number(b.quoteVol || 0);
    }
    out.push({
      ts: chunk[0].ts,
      o: chunk[0].o,
      h: high === -Infinity ? chunk[0].h : high,
      l: low === Infinity ? chunk[0].l : low,
      c: chunk[chunk.length - 1].c,
      v: vol,
      quoteVol
    });
  }
  return out;
}

function srvComputeAdr21Pct(bars) {
  if (!Array.isArray(bars) || bars.length === 0) return 2.0;
  const slice = bars.slice(-21);
  let sumPct = 0;
  let count = 0;
  for (const b of slice) {
    const ref = b.c || b.l || 0;
    if (ref > 0 && b.h >= b.l) {
      sumPct += ((b.h - b.l) / ref) * 100;
      count += 1;
    }
  }
  return count > 0 ? Number((sumPct / count).toFixed(3)) : 2.0;
}

function srvComputeLatestEma(bars, period, fallbackPrice = 0) {
  if (!Array.isArray(bars) || bars.length === 0) return fallbackPrice;
  const closes = bars.map((b) => Number(b.c)).filter((v) => Number.isFinite(v) && v > 0);
  if (closes.length === 0) return fallbackPrice;

  const p = Math.max(1, Number(period) || 10);
  const k = 2 / (p + 1);
  let ema = closes[0];
  for (let i = 1; i < closes.length; i += 1) {
    ema = closes[i] * k + ema * (1 - k);
  }
  return ema;
}

function srvComputeEmaMap(barsE, barsV, barsC, fallbackPrice = 0) {
  return {
    '1H_10': srvComputeLatestEma(barsE, 10, fallbackPrice),
    '1H_20': srvComputeLatestEma(barsE, 20, fallbackPrice),
    '1D_10': srvComputeLatestEma(barsV, 10, fallbackPrice),
    '1D_20': srvComputeLatestEma(barsV, 20, fallbackPrice),
    '1W_10': srvComputeLatestEma(barsC, 10, fallbackPrice),
    '1W_20': srvComputeLatestEma(barsC, 20, fallbackPrice)
  };
}

function buildPreliminaryServerAsset(pair, isTokenUniverse) {
  const price = Number(pair.last || 0);
  const open24h = Number(pair.open24h || price);
  const high24h = Number(pair.high24h || Math.max(price, open24h));
  const low24h = Number(pair.low24h || Math.min(price, open24h));
  const baseBar = [
    {
      ts: Date.now(),
      o: open24h,
      h: high24h,
      l: low24h,
      c: price,
      v: Number(pair.vol24h || 0),
      quoteVol: Number(pair.volCcy24h || 0)
    }
  ];
  const estAdr =
    price > 0 && high24h > low24h
      ? Number((((high24h - low24h) / price) * 100).toFixed(3))
      : isTokenUniverse
      ? 2.4
      : 4.0;

  return {
    symbol: pair.symbol,
    base: pair.base,
    market: isTokenUniverse ? 'TOKEN' : 'CRYPTO',
    bestExchange: pair.bestExchange || 'OKX',
    tvSymbol: pair.bestTvSymbol || `OKX:${pair.noHyphen}`,
    bestTvSymbol: pair.bestTvSymbol || `OKX:${pair.noHyphen}`,
    price,
    open24h,
    vol24Usd: Number(pair.volCcy24h || 0),
    avg7dVolM: Number(pair.volCcy24h || 0) / 1e6,
    adrV21: estAdr,
    emaMap: {
      '1H_10': price,
      '1H_20': price,
      '1D_10': price,
      '1D_20': price,
      '1W_10': price,
      '1W_20': price
    },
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
    const [okxSpotRes, okxSwapRes, binanceMap] = await Promise.all([
      getSingleOkxTickerType('SPOT'),
      getSingleOkxTickerType('SWAP'),
      fetchBinance24hTickers()
    ]);

    const okxSpotRows = Array.isArray(okxSpotRes?.payload?.data) ? okxSpotRes.payload.data : [];
    const okxSwapRows = Array.isArray(okxSwapRes?.payload?.data) ? okxSwapRes.payload.data : [];
    const combinedPairs = new Map();

    // Map OKX Swap 24h USD volume so xStocks with Swap liquidity reflect full OKX volume
    const okxSwapVolByBase = new Map();
    for (const sw of okxSwapRows) {
      if (!sw.instId || !sw.instId.endsWith('-USDT-SWAP')) continue;
      const b = sw.instId.replace('-USDT-SWAP', '');
      okxSwapVolByBase.set(b, Number(sw.volCcy24h || 0));
    }

    // 1. Seed from OKX SPOT (captures ALL 160 OKX xStocks + all OKX Spot Crypto pairs)
    for (const t of okxSpotRows) {
      if (!t.instId || !t.instId.endsWith('-USDT')) continue;
      const base = t.instId.replace('-USDT', '');
      const noHyphen = `${base}USDT`;
      const isToken = isServerTokenizedBase(base, binanceMap);
      const okxVolUsd = Math.max(Number(t.volCcy24h || 0), okxSwapVolByBase.get(base) || 0);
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

    // 1b. Also check OKX SWAP for any tokenized stock pairs not already in Spot
    for (const t of okxSwapRows) {
      if (!t.instId || !t.instId.endsWith('-USDT-SWAP')) continue;
      const base = t.instId.replace('-USDT-SWAP', '');
      const spotKey = `${base}-USDT`;
      if (combinedPairs.has(spotKey)) continue;
      if (isServerTokenizedBase(base, binanceMap)) {
        const noHyphen = `${base}USDT`;
        combinedPairs.set(spotKey, {
          symbol: spotKey,
          base,
          noHyphen,
          isToken: true,
          bestExchange: 'OKX',
          bestTvSymbol: `OKX:${noHyphen}.P`,
          last: Number(t.last || 0),
          open24h: Number(t.open24h || t.last || 0),
          high24h: Number(t.high24h || t.last || 0),
          low24h: Number(t.low24h || t.last || 0),
          vol24h: Number(t.vol24h || 0),
          volCcy24h: Number(t.volCcy24h || 0),
          hasBinance: false,
          okxCandlesInstId: t.instId
        });
      }
    }

    // 2. Also include high-volume Binance-only USDT pairs if not on OKX
    for (const [noHyphen, bn] of binanceMap.entries()) {
      const base = noHyphen.replace(/USDT$/, '');
      const instId = `${base}-USDT`;
      if (!combinedPairs.has(instId) && bn.volCcy24h >= 3000000) {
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
      .slice(0, 200);

    const tokenPairs = allList
      .filter((p) => p.isToken && p.last > 0)
      .sort((a, b) => b.volCcy24h - a.volCcy24h)
      .slice(0, 350);

    // Seed all pairs immediately into store so 100% of items are visible immediately
    const syncSeedList = (pairsList, isTokenUniverse, storeKey) => {
      const prevMap = new Map((backgroundStore[storeKey] || []).map((a) => [a.symbol, a]));
      backgroundStore[storeKey] = pairsList.map((p) => {
        const prev = prevMap.get(p.symbol);
        if (prev && !prev.isPreliminary) {
          prev.price = p.last || prev.price;
          prev.open24h = p.open24h || prev.open24h;
          prev.vol24Usd = p.volCcy24h || prev.vol24Usd;
          return prev;
        }
        return buildPreliminaryServerAsset(p, isTokenUniverse);
      });
      backgroundStore.lastUpdated[storeKey] = Date.now();
    };

    if (cryptoPairs.length > 0) syncSeedList(cryptoPairs, false, 'CRYPTO');
    if (tokenPairs.length > 0) syncSeedList(tokenPairs, true, 'TOKEN');

    // Hydrate full 15m and 1h bars using Binance Vision CDN & OKX (with graceful fallback so zero items are ever dropped)
    const hydrateList = async (pairsList, isTokenUniverse, storeKey) => {
      const existingBySym = new Map((backgroundStore[storeKey] || []).map((a) => [a.symbol, a]));
      const batchSize = 12;

      for (let i = 0; i < pairsList.length; i += batchSize) {
        const chunk = pairsList.slice(i, i + batchSize);
        await Promise.allSettled(
          chunk.map(async (pair) => {
            let bars15 = null;
            let bars1h = null;
            const okxQueryId = pair.okxCandlesInstId || pair.symbol;

            if (pair.hasBinance && !isTokenUniverse) {
              [bars15, bars1h] = await Promise.all([
                fetchBinanceKlinesAsBars(pair.noHyphen, '15m', 140),
                fetchBinanceKlinesAsBars(pair.noHyphen, '1h', 180)
              ]);
            }

            if (!bars15 || bars15.length < 15) {
              const [okx15, okx1h] = await Promise.all([
                fetchOkxCandlesAsBars(okxQueryId, '15m', 140),
                fetchOkxCandlesAsBars(okxQueryId, '1H', 180)
              ]);
              if (okx15 && Array.isArray(okx15.data) && okx15.data.length > 0) {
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
              if (okx1h && Array.isArray(okx1h.data) && okx1h.data.length > 0) {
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

            // If low-volume xStock has few 15m/1H bars, fetch 1Dutc candles so it still gets full multi-day ADR & trend data
            if ((!bars15 || bars15.length < 8) && (!bars1h || bars1h.length < 8)) {
              const okx1d = await fetchOkxCandlesAsBars(okxQueryId, '1Dutc', 60);
              if (okx1d && Array.isArray(okx1d.data) && okx1d.data.length >= 2) {
                const dailyBars = okx1d.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
                if (!bars1h || bars1h.length < dailyBars.length) bars1h = dailyBars;
                if (!bars15 || bars15.length < dailyBars.length) bars15 = dailyBars;
              }
            }

            if ((!bars15 || bars15.length < 2) && bars1h && bars1h.length >= 2) {
              bars15 = bars1h;
            }
            if (!bars15 || bars15.length < 2) {
              if (!existingBySym.has(pair.symbol)) {
                existingBySym.set(pair.symbol, buildPreliminaryServerAsset(pair, isTokenUniverse));
              }
              return;
            }
            if (!bars1h || bars1h.length < 2) {
              bars1h = bars15.length >= 8 ? srvAggregateCandles(bars15, 4) : bars15;
            }

            const barsE = bars15;
            const barsV = bars15.length >= 12 ? srvAggregateCandles(bars15, 6) : bars1h;
            const barsC = bars1h.length >= 15 ? srvAggregateCandles(bars1h, 15) : bars1h;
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

function buildPreliminaryEquityOrCfdAsset(symbol, market, bestExchange, bestTvSymbol) {
  const baseBar = [{ ts: Date.now(), o: 0, h: 0, l: 0, c: 0, v: 0, quoteVol: 0 }];
  return {
    symbol,
    base: symbol,
    market,
    bestExchange,
    tvSymbol: bestTvSymbol,
    bestTvSymbol,
    price: 0,
    open24h: 0,
    vol24Usd: 0,
    avg7dVolM: 0,
    adrV21: market === 'CFD' ? 0.6 : 2.2,
    emaMap: { '1H_10': 0, '1H_20': 0, '1D_10': 0, '1D_20': 0, '1W_10': 0, '1W_20': 0 },
    raw15m: baseBar,
    raw1h: baseBar,
    barsC: baseBar,
    barsV: baseBar,
    barsE: baseBar,
    isPreliminary: true
  };
}

async function warmCfdAndStocksUniverses() {
  try {
    // 1. Pre-seed ALL 70 Forex, Metals, Energies & Global Indices immediately
    const cfdMap = new Map((backgroundStore.CFD || []).map((a) => [a.symbol, a]));
    for (const item of SERVER_CFD_CATALOG) {
      if (!cfdMap.has(item.symbol)) {
        const ex = item.tv.includes(':') ? item.tv.split(':')[0] : 'OANDA';
        cfdMap.set(item.symbol, buildPreliminaryEquityOrCfdAsset(item.symbol, 'CFD', ex, item.tv));
      }
    }
    backgroundStore.CFD = SERVER_CFD_CATALOG.map((c) => cfdMap.get(c.symbol)).filter(Boolean);
    backgroundStore.lastUpdated.CFD = Date.now();

    // Hydrate Forex/CFD in parallel batches of 8
    const cfdBatchSize = 8;
    for (let i = 0; i < SERVER_CFD_CATALOG.length; i += cfdBatchSize) {
      const chunk = SERVER_CFD_CATALOG.slice(i, i + cfdBatchSize);
      await Promise.allSettled(
        chunk.map(async (item) => {
          if (item.symbol === 'BTCUSD' || item.symbol === 'ETHUSD') {
            const pair = item.symbol === 'BTCUSD' ? 'BTCUSDT' : 'ETHUSDT';
            const [b15, b1h] = await Promise.all([
              fetchBinanceKlinesAsBars(pair, '15m', 140),
              fetchBinanceKlinesAsBars(pair, '1h', 180)
            ]);
            if (b15 && b15.length >= 10) {
              const barsV = srvAggregateCandles(b15, 6);
              const barsC = srvAggregateCandles(b1h || b15, 15);
              const price = b15[b15.length - 1].c;
              cfdMap.set(item.symbol, {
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
              return;
            }
          }

          const [r15, r1d] = await Promise.all([
            fetchStockOrForexBars(item.symbol, '15m'),
            fetchStockOrForexBars(item.symbol, '1d')
          ]);
          const data15 = r15.bars || [];
          const data1d = r1d.bars || [];
          const sourceBars = data15.length >= 10 ? data15 : data1d;
          if (sourceBars.length >= 5) {
            const bars15 = sourceBars.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }));
            const barsV = data15.length >= 12 ? srvAggregateCandles(bars15, 6) : bars15;
            const barsC = data1d.length >= 10
              ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }))
              : srvAggregateCandles(barsV, 5);
            const price = bars15[bars15.length - 1].c;
            const open24 = data1d.length >= 2 ? data1d[data1d.length - 2].close : bars15[0].o;
            const ex = item.tv.includes(':') ? item.tv.split(':')[0] : 'OANDA';
            cfdMap.set(item.symbol, {
              symbol: item.symbol,
              base: item.symbol,
              market: 'CFD',
              bestExchange: ex,
              tvSymbol: item.tv,
              bestTvSymbol: item.tv,
              price,
              open24h: open24 || price,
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
        })
      );
      backgroundStore.CFD = SERVER_CFD_CATALOG.map((c) => cfdMap.get(c.symbol)).filter(Boolean);
      backgroundStore.lastUpdated.CFD = Date.now();
    }
    backgroundStore.warmingUp.CFD = false;

    // 2. Pre-seed ALL 135+ US Stocks & ETFs immediately
    const stocksMap = new Map((backgroundStore.STOCKS || []).map((a) => [a.symbol, a]));
    for (const sym of SERVER_STOCKS_CATALOG) {
      if (!stocksMap.has(sym)) {
        const tvSym = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;
        const ex = OKX_EQUITY_PERP_SET.has(sym) ? 'OKX' : 'NASDAQ';
        stocksMap.set(sym, buildPreliminaryEquityOrCfdAsset(sym, 'STOCKS', ex, tvSym));
      }
    }
    backgroundStore.STOCKS = SERVER_STOCKS_CATALOG.map((s) => stocksMap.get(s)).filter(Boolean);
    backgroundStore.lastUpdated.STOCKS = Date.now();

    // Hydrate US Stocks in parallel batches of 8
    const stocksBatchSize = 8;
    for (let i = 0; i < SERVER_STOCKS_CATALOG.length; i += stocksBatchSize) {
      const chunk = SERVER_STOCKS_CATALOG.slice(i, i + stocksBatchSize);
      await Promise.allSettled(
        chunk.map(async (sym) => {
          const [r15, r1d] = await Promise.all([
            fetchStockOrForexBars(sym, '15m'),
            fetchStockOrForexBars(sym, '1d')
          ]);
          const data15 = r15.bars || [];
          const data1d = r1d.bars || [];
          const sourceBars = data15.length >= 10 ? data15 : data1d;
          if (sourceBars.length >= 5) {
            const bars15 = sourceBars.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }));
            const barsE = data15.length >= 12 ? srvAggregateCandles(bars15, 4) : bars15;
            const barsV = data1d.length >= 10
              ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }))
              : srvAggregateCandles(barsE, 6);
            const barsC = barsV.length >= 10 ? srvAggregateCandles(barsV, 5) : barsV;
            const price = barsE[barsE.length - 1].c;
            const recent7d = barsV.slice(-7);
            const avg7dDollarVolM = recent7d.length
              ? recent7d.reduce((s, b) => s + (b.v || 0) * (b.c || price), 0) / recent7d.length / 1e6
              : 50;
            const tvSym = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;

            stocksMap.set(sym, {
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
        })
      );
      backgroundStore.STOCKS = SERVER_STOCKS_CATALOG.map((s) => stocksMap.get(s)).filter(Boolean);
      backgroundStore.lastUpdated.STOCKS = Date.now();
    }
    backgroundStore.warmingUp.STOCKS = false;
  } catch (err) {
    console.warn('Background CFD/Stocks warmup warning:', err?.message || err);
  }
}

app.get('/api/screener/snapshot', (req, res) => {
  const marketParam = req.query.market ? String(req.query.market).trim().toUpperCase() : 'ALL';
  if (marketParam !== 'ALL' && backgroundStore[marketParam]) {
    return res.json({
      market: marketParam,
      items: backgroundStore[marketParam],
      count: backgroundStore[marketParam].length,
      lastUpdated: backgroundStore.lastUpdated[marketParam] || 0,
      warmingUp: Boolean(backgroundStore.warmingUp[marketParam])
    });
  }

  return res.json({
    CRYPTO: backgroundStore.CRYPTO,
    TOKEN: backgroundStore.TOKEN,
    CFD: backgroundStore.CFD,
    STOCKS: backgroundStore.STOCKS,
    lastUpdated: backgroundStore.lastUpdated,
    warmingUp: backgroundStore.warmingUp
  });
});

app.get('/api/screener/universe/:market', (req, res) => {
  const market = String(req.params.market || '').trim().toUpperCase();
  if (!backgroundStore[market]) {
    return res.status(404).json({ error: `Unknown universe: ${market}` });
  }
  return res.json({
    market,
    items: backgroundStore[market],
    count: backgroundStore[market].length,
    lastUpdated: backgroundStore.lastUpdated[market] || 0,
    warmingUp: Boolean(backgroundStore.warmingUp[market])
  });
});

app.get('/api/screener/status', (req, res) => {
  res.json({
    counts: {
      CRYPTO: backgroundStore.CRYPTO.length,
      TOKEN: backgroundStore.TOKEN.length,
      CFD: backgroundStore.CFD.length,
      STOCKS: backgroundStore.STOCKS.length
    },
    lastUpdated: backgroundStore.lastUpdated,
    warmingUp: backgroundStore.warmingUp,
    queues: {
      okx: okxQueue.getStats(),
      binance: binanceQueue.getStats(),
      marketData: marketDataQueue.getStats()
    }
  });
});

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    uptimeSec: Math.round(process.uptime()),
    lastUpdated: backgroundStore.lastUpdated,
    warmingUp: backgroundStore.warmingUp
  });
});

// =============================================================================
// 5. STATIC FRONTEND & SERVER BOOTSTRAP + BACKGROUND REFRESH LOOP
// =============================================================================
const distDir = path.join(__dirname, 'dist');
const publicDir = path.join(__dirname, 'public');

if (fs.existsSync(distDir)) {
  app.use(express.static(distDir));
} else if (fs.existsSync(publicDir)) {
  app.use(express.static(publicDir));
}

app.get('*', (req, res, next) => {
  if (req.path.startsWith('/api/')) return next();
  const distIndex = path.join(distDir, 'index.html');
  const publicIndex = path.join(publicDir, 'index.html');
  const rootIndex = path.join(__dirname, 'index.html');

  if (fs.existsSync(distIndex)) return res.sendFile(distIndex);
  if (fs.existsSync(publicIndex)) return res.sendFile(publicIndex);
  if (fs.existsSync(rootIndex)) return res.sendFile(rootIndex);
  return res.status(200).json({ status: 'API server running', endpoints: ['/api/screener/snapshot', '/api/stocks', '/api/okx/tickers', '/api/binance/ticker24h'] });
});

let isRefreshingCrypto = false;
let isRefreshingCfdStocks = false;

async function runCryptoRefreshCycle() {
  if (isRefreshingCrypto) return;
  isRefreshingCrypto = true;
  try {
    await warmCryptoAndTokenizedUniverses();
  } finally {
    isRefreshingCrypto = false;
  }
}

async function runCfdStocksRefreshCycle() {
  if (isRefreshingCfdStocks) return;
  isRefreshingCfdStocks = true;
  try {
    await warmCfdAndStocksUniverses();
  } finally {
    isRefreshingCfdStocks = false;
  }
}

app.listen(PORT, () => {
  console.log(`Server listening on http://localhost:${PORT}`);
  runCryptoRefreshCycle();
  runCfdStocksRefreshCycle();

  setInterval(runCryptoRefreshCycle, 45000);
  setInterval(runCfdStocksRefreshCycle, 90000);
});