const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const path = require('path');

const app = express();
app.use(express.json());

// 1. ABD HİSSE SENETLERİ (/api/stocks)
app.get('/api/stocks', async (req, res) => {
  try {
    const { symbol, tf = '15m' } = req.query;
    const alpacaKey = process.env.ALPACA_KEY || '';
    const alpacaSecret = process.env.ALPACA_SECRET || '';

    if (alpacaKey && alpacaSecret) {
      const tfMap = { '15m': '15Min', '1d': '1Day', '1wk': '1Week' };
      const start = new Date(Date.now() - (tf === '15m' ? 45 : 750) * 86400000).toISOString();
      const url = `https://alpaca.markets{symbol}/bars?timeframe=${tfMap[tf] || '15Min'}&start=${start}&limit=1000&feed=iex`;
      const r = await fetch(url, {
        headers: { 'APCA-API-KEY-ID': alpacaKey, 'APCA-API-SECRET-KEY': alpacaSecret }
      });
      const d = await r.json();
      if (d.bars) {
        return res.json(d.bars.map(b => ({
          time: new Date(b.t).getTime(), open: b.o, high: b.h, low: b.l, close: b.c, volume: b.v
        })));
      }
    }

    const range = tf === '15m' ? '60d' : '2y';
    const yUrl = `https://yahoo.com{symbol}?interval=${tf}&range=${range}`;
    const yr = await fetch(yUrl, { headers: { 'User-Agent': 'Mozilla/5.0' } });
    const yd = await yr.json();
    const result = yd.chart.result[0];
    const q = result.indicators.quote[0];
    const candles = result.timestamp.map((t, i) => ({
      time: t * 1000, open: q.open[i], high: q.high[i], low: q.low[i], close: q.close[i], volume: q.volume[i]
    })).filter(c => c.close !== null);
    res.json(candles);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// 2. OKX ÖNBELLEKLİ TICKER & MUM ENDPOINT'LERİ (Yeni index.html ile uyumlu)
const okxCache = new Map();
async function cachedFetch(url, ttlMs) {
  const hit = okxCache.get(url);
  if (hit && Date.now() - hit.ts < ttlMs) return hit.data;
  const r = await fetch(url, { headers: { 'User-Agent': 'Mozilla/5.0' } });
  const data = await r.json();
  if (data && data.code === '0') okxCache.set(url, { ts: Date.now(), data });
  return data;
}

app.get('/api/okx/tickers', async (req, res) => {
  try {
    const instType = (req.query.instType || 'SWAP').toUpperCase();
    if (instType === 'ALL') {
      const [swap, spot] = await Promise.all([
        cachedFetch('https://okx.com', 15000),
        cachedFetch('https://okx.com', 15000)
      ]);
      return res.json({ code: '0', swap: swap?.data || [], spot: spot?.data || [] });
    }
    res.json(await cachedFetch(`https://okx.com{instType}`, 15000));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/api/okx/candles', async (req, res) => {
  try {
    const { instId = 'BTC-USDT', bar = '15m', limit = '160' } = req.query;
    const url = `https://okx.com{encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
    res.json(await cachedFetch(url, 60000));
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// 3. ORİJİNAL DMCHARTS PROXY YAPISI (BİREBİR KORUNDU)
const dmProxy = createProxyMiddleware({
  target: 'https://dmcharts.com',
  changeOrigin: true,
  cookieDomainRewrite: "",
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
app.listen(PORT, () => console.log('Sunucu calisiyor'));
