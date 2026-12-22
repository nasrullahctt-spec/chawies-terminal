const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');

let WebSocketServer = null;
try {
  ({ WebSocketServer } = require('ws'));
} catch {
  console.warn('[WARN] "ws" paketi bulunamadı; WebSocket sunucusu pasif modda başlatılacak.');
}

const app = express();
const server = http.createServer(app);
const PORT = process.env.PORT || 3000;

app.use(express.json({ limit: '1mb' }));

// CORS & Güvenli Başlıklar
app.use((req, res, next) => {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type, Authorization');
  if (req.method === 'OPTIONS') return res.sendStatus(204);
  next();
});

// =============================================================================
// 1. MERKEZİ IN-MEMORY ÖNBELLEK (OKX TICKERS & CANDLES RATE-LIMIT KORUMASI)
// =============================================================================
const TICKER_CACHE_TTL_MS = 20 * 1000;      // 20 saniye toplu ticker önbelleği
const CANDLE_CACHE_TTL_MS = 90 * 1000;      // 90 saniye (1.5 dk) mum önbelleği

const okxTickerCache = new Map(); // instType -> { ts, data }
const okxCandleCache = new Map(); // `${instId}|${bar}|${limit}` -> { ts, data }

class ServerRateLimitedQueue {
  constructor({ concurrency = 3, spacingMs = 300 } = {}) {
    this.concurrency = concurrency;
    this.spacingMs = spacingMs;
    this.queue = [];
    this.activeCount = 0;
    this.pausedUntil = 0;
    this.lastLaunchTs = 0;
  }

  pauseFor(ms) {
    const target = Date.now() + ms;
    if (target > this.pausedUntil) this.pausedUntil = target;
  }

  enqueue(fn) {
    return new Promise((resolve) => {
      this.queue.push({ fn, resolve });
      this.pump();
    });
  }

  async pump() {
    if (this.activeCount >= this.concurrency || this.queue.length === 0) return;

    const now = Date.now();
    if (this.pausedUntil > now) {
      setTimeout(() => this.pump(), this.pausedUntil - now);
      return;
    }

    const sinceLast = now - this.lastLaunchTs;
    if (sinceLast < this.spacingMs) {
      setTimeout(() => this.pump(), this.spacingMs - sinceLast);
      return;
    }

    const item = this.queue.shift();
    if (!item) return;

    this.activeCount++;
    this.lastLaunchTs = Date.now();

    try {
      const result = await item.fn();
      item.resolve(result);
    } catch {
      item.resolve(null);
    } finally {
      this.activeCount--;
      if (this.queue.length > 0) {
        setTimeout(() => this.pump(), this.spacingMs);
      }
    }
  }
}

const okxServerQueue = new ServerRateLimitedQueue({ concurrency: 3, spacingMs: 300 });

async function fetchOkxUpstreamWithRetry(url, maxRetries = 3) {
  let attempt = 0;
  while (attempt <= maxRetries) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5000);
    try {
      const resp = await fetch(url, {
        signal: controller.signal,
        headers: {
          'User-Agent': 'CHAWIES-Terminal/1.0',
          'Accept': 'application/json'
        }
      });
      clearTimeout(timer);

      if (resp.status === 429) {
        const retryAfter = parseInt(resp.headers.get('Retry-After') || '0', 10);
        const backoffMs = Math.max(retryAfter * 1000, 1500 * Math.pow(2, attempt));
        okxServerQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await new Promise(r => setTimeout(r, backoffMs));
        continue;
      }

      if (!resp.ok) {
        if (resp.status >= 500 && attempt < maxRetries) {
          attempt++;
          await new Promise(r => setTimeout(r, 1000 * attempt));
          continue;
        }
        return null;
      }

      const json = await resp.json();
      if (json && String(json.code) === '50011') {
        const backoffMs = 1500 * Math.pow(2, attempt);
        okxServerQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await new Promise(r => setTimeout(r, backoffMs));
        continue;
      }

      return json;
    } catch {
      clearTimeout(timer);
      if (attempt >= maxRetries) return null;
      attempt++;
      await new Promise(r => setTimeout(r, 1000 * attempt));
    }
  }
  return null;
}

async function getCachedOkxTickers(instType = 'SWAP') {
  const cleanType = String(instType || 'SWAP').toUpperCase();
  const cached = okxTickerCache.get(cleanType);
  if (cached && (Date.now() - cached.ts) < TICKER_CACHE_TTL_MS) {
    return cached.data;
  }

  const url = `https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(cleanType)}`;
  const json = await fetchOkxUpstreamWithRetry(url, 3);
  if (json && Array.isArray(json.data)) {
    okxTickerCache.set(cleanType, { ts: Date.now(), data: json });
    return json;
  }
  return cached ? cached.data : { code: '0', data: [] };
}

async function getCachedOkxCandles(instId, bar = '15m', limit = 160) {
  const key = `${instId}|${bar}|${limit}`;
  const cached = okxCandleCache.get(key);
  if (cached && (Date.now() - cached.ts) < CANDLE_CACHE_TTL_MS) {
    return cached.data;
  }

  const data = await okxServerQueue.enqueue(async () => {
    const again = okxCandleCache.get(key);
    if (again && (Date.now() - again.ts) < CANDLE_CACHE_TTL_MS) {
      return again.data;
    }
    const url = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${encodeURIComponent(limit)}`;
    const json = await fetchOkxUpstreamWithRetry(url, 3);
    if (json && Array.isArray(json.data) && json.data.length > 0) {
      okxCandleCache.set(key, { ts: Date.now(), data: json });
      return json;
    }
    return again ? again.data : null;
  });

  return data || { code: '0', data: [] };
}

// =============================================================================
// 2. OKX MERKEZİ ÖNBELLEK ENDPOINT'LERİ
// =============================================================================
app.get('/api/okx/tickers', async (req, res) => {
  try {
    const { instType = 'SWAP' } = req.query;
    if (String(instType).toUpperCase() === 'ALL') {
      const [swapJson, spotJson] = await Promise.all([
        getCachedOkxTickers('SWAP'),
        getCachedOkxTickers('SPOT')
      ]);
      return res.json({
        code: '0',
        swap: swapJson?.data || [],
        spot: spotJson?.data || []
      });
    }
    const payload = await getCachedOkxTickers(instType);
    res.json(payload);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/okx/candles', async (req, res) => {
  try {
    const { instId, bar = '15m', limit = '160' } = req.query;
    if (!instId) return res.status(400).json({ error: 'instId parametresi gerekli' });
    const payload = await getCachedOkxCandles(instId, bar, Number(limit) || 160);
    res.json(payload);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.post('/api/okx/candles-batch', async (req, res) => {
  try {
    const { instIds = [], barE = '15m', barV = '30m', limitE = 160, limitV = 240 } = req.body || {};
    if (!Array.isArray(instIds) || instIds.length === 0) {
      return res.json({ results: {} });
    }
    const capped = instIds.slice(0, 40);
    const entries = await Promise.all(
      capped.map(async (instId) => {
        const [resE, resV] = await Promise.all([
          getCachedOkxCandles(instId, barE, limitE),
          getCachedOkxCandles(instId, barV, limitV)
        ]);
        return [instId, { e: resE?.data || [], v: resV?.data || [] }];
      })
    );
    res.json({ results: Object.fromEntries(entries) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// =============================================================================
// 3. ABD HİSSE SENETLERİ ENDPOINT'İ (/api/stocks)
// =============================================================================
app.get('/api/stocks', async (req, res) => {
  try {
    const { symbol, tf = '15m' } = req.query;
    if (!symbol) return res.status(400).json({ error: 'symbol parametresi gerekli' });

    const alpacaKey = process.env.ALPACA_KEY || '';
    const alpacaSecret = process.env.ALPACA_SECRET || '';

    if (alpacaKey && alpacaSecret) {
      const tfMap = { '15m': '15Min', '1d': '1Day', '1wk': '1Week' };
      const start = new Date(Date.now() - (tf === '15m' ? 45 : 750) * 86400000).toISOString();
      const url = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(symbol)}/bars?timeframe=${tfMap[tf] || '15Min'}&start=${start}&limit=1000&feed=iex`;
      const r = await fetch(url, {
        headers: { 'APCA-API-KEY-ID': alpacaKey, 'APCA-API-SECRET-KEY': alpacaSecret }
      });
      const d = await r.json();
      if (d && Array.isArray(d.bars) && d.bars.length > 0) {
        return res.json(d.bars.map(b => ({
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
    if (!result || !result.timestamp || !result.indicators?.quote?.[0]) {
      return res.json([]);
    }
    const q = result.indicators.quote[0];
    const candles = result.timestamp.map((t, i) => ({
      time: t * 1000,
      open: q.open[i],
      high: q.high[i],
      low: q.low[i],
      close: q.close[i],
      volume: q.volume[i]
    })).filter(c => c.close !== null && c.close !== undefined);
    res.json(candles);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

app.get('/api/health', (req, res) => {
  res.json({
    ok: true,
    uptimeSec: Math.round(process.uptime()),
    tickerCacheKeys: okxTickerCache.size,
    candleCacheKeys: okxCandleCache.size
  });
});

// =============================================================================
// 4. STATİK DOSYA SUNUMU (index.html & /chart)
// =============================================================================
const publicDir = path.join(__dirname, 'public');
if (fs.existsSync(publicDir)) {
  app.use(express.static(publicDir));
}
app.use(express.static(__dirname));

app.get('/', (req, res) => {
  const pubIndex = path.join(publicDir, 'index.html');
  if (fs.existsSync(pubIndex)) return res.sendFile(pubIndex);
  res.sendFile(path.join(__dirname, 'index.html'));
});

// =============================================================================
// 5. KARARLI WEBSOCKET SUNUCUSU (channels=liqs, binance_spot, /forex/ws, /crypto/ws)
// =============================================================================
if (WebSocketServer) {
  const wss = new WebSocketServer({ noServer: true });

  wss.on('connection', (ws, req) => {
    ws.isAlive = true;

    ws.on('pong', () => {
      ws.isAlive = true;
    });

    try {
      ws.send(JSON.stringify({
        type: 'connected',
        path: req.url || '/',
        ts: Date.now()
      }));
    } catch {}

    ws.on('message', (raw) => {
      const msgStr = String(raw || '');
      if (msgStr === 'ping') {
        try { ws.send('pong'); } catch {}
        return;
      }
      try {
        const parsed = JSON.parse(msgStr);
        if (parsed && (parsed.op === 'subscribe' || parsed.type === 'subscribe')) {
          ws.send(JSON.stringify({
            event: 'subscribe',
            arg: parsed.args || parsed.channel || 'ok',
            ts: Date.now()
          }));
        }
      } catch {}
    });

    ws.on('error', () => {
      // Hatalı soket event'inin Node sürecini çökertmesini engelle
    });
  });

  const wsHeartbeatInterval = setInterval(() => {
    wss.clients.forEach((client) => {
      if (client.isAlive === false) {
        try { client.terminate(); } catch {}
        return;
      }
      client.isAlive = false;
      try { client.ping(); } catch {}
    });
  }, 25000);

  wss.on('close', () => clearInterval(wsHeartbeatInterval));

  server.on('upgrade', (request, socket, head) => {
    socket.on('error', () => {});
    wss.handleUpgrade(request, socket, head, (ws) => {
      wss.emit('connection', ws, request);
    });
  });
}

server.listen(PORT, () => {
  console.log(`CHAWIES Terminal Server aktif: http://localhost:${PORT}`);
});