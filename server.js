const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const hpm = require('http-proxy-middleware');
const { createProxyMiddleware } = hpm;

const app = express();
const PORT = process.env.PORT || 3000;

// Render / reverse-proxy arkasında doğru istemci protokolü için
app.set('trust proxy', 1);

// =============================================================================
// 1. OKX HIZ SINIRI KORUMALI KUYRUK (RATE-LIMIT QUEUE) & ÖNBELLEK (CACHE)
// =============================================================================
const okxMemoryCache = new Map();
const OKX_TICKERS_TTL_MS = 10 * 1000; // 10 saniye
const OKX_CANDLES_TTL_MS = 20 * 1000; // 20 saniye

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

// OKX Toplu Ticker Endpoint (Önbellekli & Kuyruklu)
app.get('/api/okx/tickers', async (req, res) => {
  const instType = String(req.query.instType || 'SPOT').toUpperCase();
  const cacheKey = `tickers_${instType}`;
  const cached = okxMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < OKX_TICKERS_TTL_MS) {
    res.setHeader('X-Cache', 'HIT');
    return res.json(cached.data);
  }

  try {
    const primaryUrl = `https://okx.com/api/v5/market/tickers?instType=${encodeURIComponent(instType)}`;
    const fallbackUrl = `https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(instType)}`;

    const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
    if (data && Array.isArray(data.data)) {
      okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
      res.setHeader('X-Cache', 'MISS');
      return res.json(data);
    }

    if (cached) {
      res.setHeader('X-Cache', 'STALE');
      return res.json(cached.data);
    }

    return res.status(502).json({ code: '502', msg: 'OKX tickers upstream unavailable', data: [] });
  } catch (err) {
    if (cached) return res.json(cached.data);
    return res.status(500).json({ code: '500', msg: err.message, data: [] });
  }
});

// OKX Mum (Candles) Endpoint (Önbellekli & Kuyruklu)
app.get('/api/okx/candles', async (req, res) => {
  const instId = String(req.query.instId || 'BTC-USDT').toUpperCase();
  const bar = String(req.query.bar || '15m');
  const limit = Math.min(300, Math.max(10, parseInt(String(req.query.limit || '150'), 10) || 150));

  const cacheKey = `candles_${instId}_${bar}_${limit}`;
  const cached = okxMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < OKX_CANDLES_TTL_MS) {
    res.setHeader('X-Cache', 'HIT');
    return res.json(cached.data);
  }

  try {
    const queryStr = `instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
    const primaryUrl = `https://okx.com/api/v5/market/candles?${queryStr}`;
    const fallbackUrl = `https://www.okx.com/api/v5/market/candles?${queryStr}`;

    const data = await okxQueue.enqueue(() => fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, 3));
    if (data && Array.isArray(data.data)) {
      okxMemoryCache.set(cacheKey, { ts: Date.now(), data });
      res.setHeader('X-Cache', 'MISS');
      return res.json(data);
    }

    if (cached) {
      res.setHeader('X-Cache', 'STALE');
      return res.json(cached.data);
    }

    return res.status(502).json({ code: '502', msg: 'OKX candles upstream unavailable', data: [] });
  } catch (err) {
    if (cached) return res.json(cached.data);
    return res.status(500).json({ code: '500', msg: err.message, data: [] });
  }
});

// =============================================================================
// 2. ABD HİSSE SENETLERİ (/api/stocks) ENDPOINT (ÖNBELLEKLİ)
// =============================================================================
const stocksMemoryCache = new Map();
const STOCKS_CACHE_TTL_MS = 45 * 1000;

app.get('/api/stocks', async (req, res) => {
  const symbol = String(req.query.symbol || 'NVDA').trim().toUpperCase();
  const tf = String(req.query.tf || '15m').trim().toLowerCase();
  const cacheKey = `stocks_${symbol}_${tf}`;
  const cached = stocksMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < STOCKS_CACHE_TTL_MS) {
    res.setHeader('X-Cache', 'HIT');
    return res.json(cached.data);
  }

  const interval = tf === '1d' ? '1d' : '15m';
  const range = tf === '1d' ? '1y' : '1mo';
  const urls = [
    `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&range=${range}&includePrePost=false`,
    `https://query2.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${interval}&range=${range}&includePrePost=false`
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
        res.setHeader('X-Cache', 'MISS');
        return res.json(bars);
      }
    } catch {
      clearTimeout(timer);
    }
  }

  if (cached) {
    res.setHeader('X-Cache', 'STALE');
    return res.json(cached.data);
  }

  return res.status(502).json({ error: 'Stocks data unavailable', symbol, tf });
});

// =============================================================================
// 3. ANA SAYFA ROUTE'U (EN ÜSTTE KALMALI)
// =============================================================================
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/index.html', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// =============================================================================
// 4. ORİJİNAL TEMİZ DMCHARTS PROXY (302 & REDIRECT LOOP KORUMALI)
// =============================================================================
function handleProxyReq(proxyReq) {
  if (!proxyReq || proxyReq.headersSent) return;

  // Render reverse-proxy forward başlıklarının yönlendirme döngüsü oluşturmasını engelle
  proxyReq.removeHeader('x-forwarded-host');
  proxyReq.removeHeader('x-forwarded-proto');
  proxyReq.removeHeader('x-forwarded-for');
  proxyReq.removeHeader('forwarded');

  proxyReq.setHeader('Origin', 'https://dmcharts.com');
  proxyReq.setHeader('Referer', 'https://dmcharts.com/');
}

function handleProxyRes(proxyRes, req) {
  if (!proxyRes || !proxyRes.headers) return;

  // Iframe engelleyici güvenlik başlıklarını kaldır
  delete proxyRes.headers['x-frame-options'];
  delete proxyRes.headers['content-security-policy'];
  delete proxyRes.headers['content-security-policy-report-only'];

  // Akıllı yönlendirme takibi: domain temizle, /chart/çiftlenmesini ve sonsuz döngüyü önle
  if (proxyRes.headers.location) {
    let location = String(proxyRes.headers.location).trim();

    if (/^https?:\/\/(www\.)?dmcharts\.com/i.test(location)) {
      location = location.replace(/^https?:\/\/(www\.)?dmcharts\.com/i, '');
    }

    if (!location || location === '/' || location === '/chart') {
      location = '/chart/';
    } else if (location.startsWith('/?')) {
      location = `/chart${location}`;
    }

    // Aynı URL'ye tekrar yönlendirerek ERR_TOO_MANY_REDIRECTS oluşmasını engelle
    const currentUrl = String(req?.originalUrl || req?.url || '');
    if (location === currentUrl) {
      delete proxyRes.headers['location'];
    } else {
      proxyRes.headers.location = location;
    }
  }
}

function handleProxyError(err, req, res) {
  if (!res) return;
  if (typeof res.status === 'function' && !res.headersSent) {
    res.status(502).send('DMCharts proxy connection error');
  } else if (typeof res.writeHead === 'function' && !res.headersSent) {
    res.writeHead(502, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('DMCharts proxy connection error');
  } else if (typeof res.destroy === 'function') {
    res.destroy();
  }
}

// http-proxy-middleware v2 ve v3 uyumlu sürüm tespiti
function detectHpmV3() {
  if (typeof hpm.legacyCreateProxyMiddleware === 'function') {
    return true;
  }
  try {
    let dir = path.dirname(require.resolve('http-proxy-middleware'));
    for (let i = 0; i < 4; i++) {
      const pkgPath = path.join(dir, 'package.json');
      if (fs.existsSync(pkgPath)) {
        const pkg = JSON.parse(fs.readFileSync(pkgPath, 'utf8'));
        if (pkg && pkg.name === 'http-proxy-middleware') {
          return parseInt(String(pkg.version || '2').split('.')[0], 10) >= 3;
        }
      }
      const parent = path.dirname(dir);
      if (parent === dir) break;
      dir = parent;
    }
  } catch {}
  return false;
}

function buildDmProxyOptions(useV3Syntax) {
  const options = {
    target: 'https://dmcharts.com',
    changeOrigin: true,
    ws: true,
    followRedirects: true,
    secure: true,
    cookieDomainRewrite: '',
    pathRewrite: { '^/chart': '' }
  };

  if (useV3Syntax) {
    options.on = {
      proxyReq: handleProxyReq,
      proxyRes: handleProxyRes,
      error: handleProxyError
    };
  } else {
    options.onProxyReq = handleProxyReq;
    options.onProxyRes = handleProxyRes;
    options.onError = handleProxyError;
  }

  return options;
}

const isHpmV3 = detectHpmV3();
let dmProxy;
try {
  dmProxy = createProxyMiddleware(buildDmProxyOptions(isHpmV3));
} catch {
  dmProxy = createProxyMiddleware(buildDmProxyOptions(!isHpmV3));
}

// /chart ve kök alt varlıkları (JS/CSS/API/WS) için proxy
app.use('/chart', dmProxy);
app.use('/', dmProxy);

// HTTP & WebSocket sunucusunu başlat
const server = http.createServer(app);
if (dmProxy && typeof dmProxy.upgrade === 'function') {
  server.on('upgrade', dmProxy.upgrade);
}

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal server running on port ${PORT}`);
});