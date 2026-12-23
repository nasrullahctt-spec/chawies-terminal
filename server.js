const express = require('express');
const http = require('http');
const path = require('path');
const { createProxyMiddleware } = require('http-proxy-middleware');

const app = express();
const PORT = process.env.PORT || 3000;

app.set('trust proxy', 1);

// =============================================================================
// 1. OKX HIZ SINIRI KORUMALI KUYRUK & ÖNBELLEK (164 PARİTEYİ KORUR)
// =============================================================================
const okxMemoryCache = new Map();
const OKX_TICKERS_TTL_MS = 15 * 1000;
const OKX_CANDLES_TTL_MS = 30 * 1000;

class ServerOkxQueue {
  constructor({ concurrency = 3, minIntervalMs = 220 } = {}) {
    this.concurrency = concurrency;
    this.minIntervalMs = minIntervalMs;
    this.activeCount = 0;
    this.queue = [];
    this.pausedUntil = 0;
    this.lastDispatchAt = 0;
  }

  pauseFor(ms) {
    const target = Date.now() + ms;
    if (target > this.pausedUntil) this.pausedUntil = target;
  }

  enqueue(taskFn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ taskFn, resolve, reject });
      this.drain();
    });
  }

  async drain() {
    if (this.activeCount >= this.concurrency || this.queue.length === 0) return;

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

const okxQueue = new ServerOkxQueue({ concurrency: 3, minIntervalMs: 220 });

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, maxRetries = 3) {
  let attempt = 0;
  let currentUrl = primaryUrl;

  while (attempt <= maxRetries) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 6500);

    try {
      const response = await fetch(currentUrl, {
        signal: controller.signal,
        headers: {
          'Accept': 'application/json',
          'User-Agent': 'Mozilla/5.0 (compatible; ChawiesTerminal/1.0)'
        }
      });
      clearTimeout(timer);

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
          await sleep(800 * attempt);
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
      clearTimeout(timer);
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

app.get('/api/okx/tickers', async (req, res) => {
  const instType = String(req.query.instType || 'SPOT').toUpperCase();
  const cacheKey = `tickers_${instType}`;
  const cached = okxMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < OKX_TICKERS_TTL_MS) {
    return res.json(cached.data);
  }

  try {
    if (instType === 'ALL') {
      const [swap, spot] = await Promise.all([
        okxQueue.enqueue(() => fetchOkxUpstreamWithRetry('https://okx.com', 'https://okx.com', 3)),
        okxQueue.enqueue(() => fetchOkxUpstreamWithRetry('https://okx.com', 'https://okx.com', 3))
      ]);
      const payload = { code: '0', swap: swap?.data || [], spot: spot?.data || [] };
      if (payload.swap.length > 0 || payload.spot.length > 0) {
        okxMemoryCache.set(cacheKey, { ts: Date.now(), data: payload });
      }
      return res.json(payload);
    }

    const primaryUrl = `https://okx.com{encodeURIComponent(instType)}`;
    const fallbackUrl = `https://okx.com{encodeURIComponent(instType)}`;

    const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
    if (data && Array.isArray(data.data)) {
      okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
      return res.json(data);
    }

    if (cached) return res.json(cached.data);
    return res.json({ code: '0', data: [] });
  } catch {
    if (cached) return res.json(cached.data);
    return res.json({ code: '0', data: [] });
  }
});

app.get('/api/okx/candles', async (req, res) => {
  const instId = String(req.query.instId || 'BTC-USDT').toUpperCase();
  const bar = String(req.query.bar || '15m');
  const limit = Math.min(300, Math.max(10, parseInt(String(req.query.limit || '150'), 10) || 150));

  const cacheKey = `candles_${instId}_${bar}_${limit}`;
  const cached = okxMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < OKX_CANDLES_TTL_MS) {
    return res.json(cached.data);
  }

  try {
    const queryStr = `instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
    const primaryUrl = `https://okx.com{queryStr}`;
    const fallbackUrl = `https://okx.com{queryStr}`;

    const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
    if (data && Array.isArray(data.data)) {
      okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
      return res.json(data);
    }

    if (cached) return res.json(cached.data);
    return res.json({ code: '0', data: [] });
  } catch {
    if (cached) return res.json(cached.data);
    return res.json({ code: '0', data: [] });
  }
});

// =============================================================================
// 2. ABD HİSSE SENETLERİ (/api/stocks)
// =============================================================================
const stocksMemoryCache = new Map();
const STOCKS_CACHE_TTL_MS = 45 * 1000;

app.get('/api/stocks', async (req, res) => {
  const symbol = String(req.query.symbol || 'NVDA').trim().toUpperCase();
  const tf = String(req.query.tf || '15m').trim().toLowerCase();
  const cacheKey = `stocks_${symbol}_${tf}`;
  const cached = stocksMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < STOCKS_CACHE_TTL_MS) {
    return res.json(cached.data);
  }

  const interval = tf === '1d' ? '1d' : '15m';
  const range = tf === '1d' ? '1y' : '1mo';
  const urls = [
    `https://yahoo.com{encodeURIComponent(symbol)}?interval=${interval}&range=${range}&includePrePost=false`,
    `https://yahoo.com{encodeURIComponent(symbol)}?interval=${interval}&range=${range}&includePrePost=false`
  ];

  for (const url of urls) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5500);
    try {
      const response = await fetch(url, {
        signal: controller.signal,
        headers: {
          'Accept': 'application/json',
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
        }
      });
      clearTimeout(timer);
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
        return res.json(bars);
      }
    } catch {
      clearTimeout(timer);
    }
  }

  if (cached) return res.json(cached.data);
  return res.json([]);
});

// =============================================================================
// 3. ANA SAYFA ROUTE'U
// =============================================================================
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/index.html', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// =============================================================================
// 4. DÖNGÜ KORUMALI DMCHARTS PROXY
// =============================================================================
const dmProxy = createProxyMiddleware({
  target: 'https://dmcharts.com',
  changeOrigin: true,
  ws: true,
  cookieDomainRewrite: '',
  pathRewrite: { '^/chart': '' },
  onProxyReq: function (proxyReq) {
    proxyReq.setHeader('Origin', 'https://dmcharts.com');
    proxyReq.setHeader('Referer', 'https://dmcharts.com');
  },
  onProxyRes: function (proxyRes) {
    delete proxyRes.headers['x-frame-options'];
    delete proxyRes.headers['content-security-policy'];
    // Sonsuz yönlendirme döngüsünü kıran kritik satır:
    if (proxyRes.headers.location) {
      delete proxyRes.headers.location;
      proxyRes.statusCode = 200;
    }
  }
});

app.use('/chart', dmProxy);
app.use('/', dmProxy);

const server = http.createServer(app);
server.on('upgrade', dmProxy.upgrade);

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal server running on port ${PORT}`);
});
