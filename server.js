const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const path = require('path');

const app = express();
app.use('/api', express.json());

// =========================================================================
// 1. OKX RATE-LIMIT KORUMALI KUYRUK & ÖNBELLEK (ASLA 500 HATASI VERMEZ)
// =========================================================================
const cache = new Map();
const inFlight = new Map();
let activeReqs = 0;
const queue = [];

function enqueueOkx(fn) {
  return new Promise((resolve) => {
    queue.push({ fn, resolve });
    runQueue();
  });
}

function runQueue() {
  if (activeReqs >= 3 || queue.length === 0) return;
  const { fn, resolve } = queue.shift();
  activeReqs++;
  fn()
    .then(resolve)
    .catch(() => resolve({ code: '0', data: [] }))
    .finally(() => {
      setTimeout(() => {
        activeReqs--;
        runQueue();
      }, 250);
    });
}

async function safeOkxFetch(url, ttlMs) {
  const hit = cache.get(url);
  if (hit && Date.now() - hit.ts < ttlMs) return hit.data;
  if (inFlight.has(url)) return inFlight.get(url);

  const p = enqueueOkx(async () => {
    const again = cache.get(url);
    if (again && Date.now() - again.ts < ttlMs) return again.data;

    for (let attempt = 0; attempt < 3; attempt++) {
      try {
        const res = await fetch(url, {
          headers: {
            'User-Agent': 'Mozilla/5.0',
            'Accept': 'application/json'
          }
        });
        if (res.status === 429) {
          await new Promise((r) => setTimeout(r, 1200 * (attempt + 1)));
          continue;
        }
        if (!res.ok) break;
        const text = await res.text();
        const json = JSON.parse(text);
        if (json && json.code === '50011') {
          await new Promise((r) => setTimeout(r, 1200 * (attempt + 1)));
          continue;
        }
        if (json && Array.isArray(json.data) && json.data.length > 0) {
          cache.set(url, { ts: Date.now(), data: json });
          return json;
        }
      } catch {
        await new Promise((r) => setTimeout(r, 600));
      }
    }
    return hit ? hit.data : { code: '0', data: [] };
  }).finally(() => inFlight.delete(url));

  inFlight.set(url, p);
  return p;
}

// =========================================================================
// 2. OKX TICKERS & CANDLES ENDPOINT'LERİ (TAM AÇIK URL'LER)
// =========================================================================
app.get('/api/okx/tickers', async (req, res) => {
  const instType = (req.query.instType || 'SWAP').toUpperCase();
  if (instType === 'ALL') {
    const [swap, spot] = await Promise.all([
      safeOkxFetch('https://www.okx.com/api/v5/market/tickers?instType=SWAP', 20000),
      safeOkxFetch('https://www.okx.com/api/v5/market/tickers?instType=SPOT', 20000)
    ]);
    return res.json({
      code: '0',
      swap: swap?.data || [],
      spot: spot?.data || []
    });
  }
  const url = `https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(instType)}`;
  const data = await safeOkxFetch(url, 20000);
  res.json(data);
});

app.get('/api/okx/candles', async (req, res) => {
  const { instId = 'BTC-USDT', bar = '15m', limit = '160' } = req.query;
  const url = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${encodeURIComponent(limit)}`;
  const data = await safeOkxFetch(url, 90000);
  res.json(data);
});

// =========================================================================
// 3. ABD HİSSE SENETLERİ (/api/stocks)
// =========================================================================
app.get('/api/stocks', async (req, res) => {
  try {
    const { symbol, tf = '15m' } = req.query;
    if (!symbol) return res.json([]);
    const alpacaKey = process.env.ALPACA_KEY || '';
    const alpacaSecret = process.env.ALPACA_SECRET || '';

    if (alpacaKey && alpacaSecret) {
      const tfMap = { '15m': '15Min', '1d': '1Day', '1wk': '1Week' };
      const start = new Date(Date.now() - (tf === '15m' ? 45 : 750) * 86400000).toISOString();
      const url = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(symbol)}/bars?timeframe=${tfMap[tf] || '15Min'}&start=${start}&limit=1000&feed=iex`;
      const r = await fetch(url, {
        headers: {
          'APCA-API-KEY-ID': alpacaKey,
          'APCA-API-SECRET-KEY': alpacaSecret
        }
      });
      const d = await r.json();
      if (d && Array.isArray(d.bars)) {
        return res.json(d.bars.map((b) => ({
          time: new Date(b.t).getTime(),
          open: b.o,
          high: b.h,
          low: b.l,
          close: b.c,
          volume: b.v
        })));
      }
    }

    const range = tf === '15m' ? '60d' : '2y';
    const yUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${encodeURIComponent(tf)}&range=${range}`;
    const yr = await fetch(yUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } });
    const yd = await yr.json();
    const result = yd?.chart?.result?.[0];
    if (!result || !result.timestamp) return res.json([]);
    const q = result.indicators.quote[0];
    const candles = result.timestamp.map((t, i) => ({
      time: t * 1000,
      open: q.open[i],
      high: q.high[i],
      low: q.low[i],
      close: q.close[i],
      volume: q.volume[i]
    })).filter((c) => c.close !== null && c.close !== undefined);
    res.json(candles);
  } catch {
    res.json([]);
  }
});

// =========================================================================
// 4. ORİJİNAL DMCHARTS PROXY YAPISI (WEBSOCKET UPGRADE DESTEKLİ)
// =========================================================================
const dmProxy = createProxyMiddleware({
  target: 'https://dmcharts.com',
  changeOrigin: true,
  ws: true,
  cookieDomainRewrite: '',
  followRedirects: true,
  pathRewrite: { '^/chart': '' },
  onProxyRes: function (proxyRes) {
    delete proxyRes.headers['x-frame-options'];
    delete proxyRes.headers['content-security-policy'];
  }
});

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.use('/chart', dmProxy);
app.use('/', dmProxy);

const PORT = process.env.PORT || 3000;
const server = app.listen(PORT, () => console.log(`Sunucu ${PORT} portunda calisiyor`));
server.on('upgrade', dmProxy.upgrade);
