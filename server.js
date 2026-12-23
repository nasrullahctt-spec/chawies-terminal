const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const hpm = require('http-proxy-middleware');
const { createProxyMiddleware } = hpm;

const app = express();
const PORT = process.env.PORT || 3000;
const DM_CHARTS_ORIGIN = (process.env.DM_CHARTS_ORIGIN || process.env.DMCHART_URL || 'https://dmcharts.com').replace(/\/+$/, '');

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
// 3. ANA SAYFA ROUTE'U (EN ÜSTTE KALMALI - ASLA YÖNLENDİRME YAPMAZ)
// =============================================================================
function resolveIndexHtmlPath() {
  const rootIndex = path.join(__dirname, 'index.html');
  if (fs.existsSync(rootIndex)) return rootIndex;
  const publicIndex = path.join(__dirname, 'public', 'index.html');
  if (fs.existsSync(publicIndex)) return publicIndex;
  return rootIndex;
}

app.get('/', (req, res) => {
  res.sendFile(resolveIndexHtmlPath());
});

app.get('/index.html', (req, res) => {
  res.sendFile(resolveIndexHtmlPath());
});

// =============================================================================
// 4. DMCHARTS KOMUT KÖPRÜSÜ, BEYAZ EKRAN KORUMASI & YERLEŞİK YEDEK GRAFİK
// =============================================================================
const INJECTED_CHART_WS_GUARD_SCRIPT = `
<style id="chawies-anti-white-screen">
  html, body, #root {
    background-color: #0b0e14 !important;
    color-scheme: dark !important;
  }
</style>
<script src="https://unpkg.com/lightweight-charts@4.1.3/dist/lightweight-charts.standalone.production.js"></script>
<script>
(function () {
  if (window.__CHART_WS_GUARD_INSTALLED__) return;
  window.__CHART_WS_GUARD_INSTALLED__ = true;

  // İlk yüklemede 65 / 65m gibi DMCharts'ın 65h/4s olarak yanlış yorumladığı interval değerlerini düzelt
  try {
    var initUrl = new URL(window.location.href);
    var rawInitInt = initUrl.searchParams.get('interval') || initUrl.searchParams.get('resolution');
    if (rawInitInt) {
      var upInt = String(rawInitInt).trim().toUpperCase();
      var mappedInitInt = null;
      if (upInt === '65' || upInt === '65M' || upInt === '60' || upInt === '60M') mappedInitInt = '1h';
      else if (upInt === '15' || upInt === '15M') mappedInitInt = '15m';
      else if (upInt === '5' || upInt === '5M') mappedInitInt = '5m';
      else if (upInt === '240' || upInt === '4H') mappedInitInt = '4h';
      if (mappedInitInt) {
        if (initUrl.searchParams.has('interval')) initUrl.searchParams.set('interval', mappedInitInt);
        if (initUrl.searchParams.has('resolution')) initUrl.searchParams.set('resolution', mappedInitInt);
        window.history.replaceState(null, '', initUrl.toString());
      }
    }
  } catch (e) {}

  // 1. WebSocket Reconnect & Endpoint Guard
  var NativeWS = window.WebSocket;
  if (NativeWS) {
    var BACKOFF = [2000, 5000, 10000];
    var MAX_FAILS = 3;
    var registry = new Map();

    function getHealth(url) {
      var k = String(url || '');
      if (!registry.has(k)) registry.set(k, { fails: 0, nextAt: 0, disabled: false });
      return registry.get(k);
    }

    function makeClosedStub(url) {
      var ls = { open: [], message: [], error: [], close: [] };
      return {
        url: String(url || ''),
        readyState: NativeWS.CLOSED,
        bufferedAmount: 0,
        extensions: '',
        protocol: '',
        binaryType: 'blob',
        onopen: null, onmessage: null, onerror: null, onclose: null,
        send: function () {},
        close: function () {},
        addEventListener: function (t, f) { if (ls[t] && typeof f === 'function') ls[t].push(f); },
        removeEventListener: function (t, f) { if (ls[t]) ls[t] = ls[t].filter(function (x) { return x !== f; }); },
        dispatchEvent: function () { return false; }
      };
    }

    function SafeChartWS(url, protocols) {
      var u = String(url || '');
      if (u.indexOf('/forex/ws') !== -1 && /(USDT|USDC|BTC|ETH|SOL|XRP|DOGE|AVAX|SUI|PEPE|OKX)/i.test(u)) {
        u = u.replace('/forex/ws', '/crypto/ws');
      }
      var h = getHealth(u);
      if (h.disabled) return makeClosedStub(u);

      var waitMs = Math.max(0, h.nextAt - Date.now());
      if (waitMs > 0) {
        var real = null, closed = false;
        var ext = { open: [], message: [], error: [], close: [] };
        var proxy = {
          url: u,
          readyState: NativeWS.CONNECTING,
          bufferedAmount: 0, extensions: '', protocol: '', binaryType: 'blob',
          onopen: null, onmessage: null, onerror: null, onclose: null,
          send: function (d) { if (!closed && real && real.readyState === NativeWS.OPEN) real.send(d); },
          close: function (c, r) {
            closed = true;
            proxy.readyState = NativeWS.CLOSED;
            if (real) {
              if (real.readyState === NativeWS.CONNECTING) {
                real.addEventListener('open', function () { try { real.close(c || 1000, r || ''); } catch (e) {} }, { once: true });
              } else if (real.readyState === NativeWS.OPEN) {
                try { real.close(c || 1000, r || ''); } catch (e) {}
              }
            }
          },
          addEventListener: function (t, f) { if (ext[t]) ext[t].push(f); if (real) real.addEventListener(t, f); },
          removeEventListener: function (t, f) { if (ext[t]) ext[t] = ext[t].filter(function (x) { return x !== f; }); if (real) real.removeEventListener(t, f); }
        };
        setTimeout(function () {
          if (closed || h.disabled) { proxy.readyState = NativeWS.CLOSED; return; }
          real = new SafeChartWS(u, protocols);
          real.addEventListener('open', function (e) { proxy.readyState = NativeWS.OPEN; if (proxy.onopen) proxy.onopen(e); ext.open.forEach(function (f) { f(e); }); });
          real.addEventListener('message', function (e) { if (proxy.onmessage) proxy.onmessage(e); ext.message.forEach(function (f) { f(e); }); });
          real.addEventListener('error', function (e) { if (proxy.onerror) proxy.onerror(e); ext.error.forEach(function (f) { f(e); }); });
          real.addEventListener('close', function (e) { proxy.readyState = NativeWS.CLOSED; if (proxy.onclose) proxy.onclose(e); ext.close.forEach(function (f) { f(e); }); });
        }, waitMs);
        return proxy;
      }

      var ws = protocols !== undefined ? new NativeWS(u, protocols) : new NativeWS(u);
      var nativeClose = ws.close.bind(ws);
      var didOpen = false, intentional = false;

      ws.addEventListener('open', function () {
        didOpen = true;
        h.fails = 0;
        h.nextAt = 0;
      });
      ws.addEventListener('close', function (ev) {
        if (intentional || (ev && (ev.code === 1000 || ev.code === 1001))) return;
        if (!didOpen || (ev && ev.code !== 1000)) {
          h.fails += 1;
          if (h.fails >= MAX_FAILS) {
            h.disabled = true;
            h.nextAt = Infinity;
          } else {
            h.nextAt = Date.now() + BACKOFF[Math.min(h.fails - 1, BACKOFF.length - 1)];
          }
        }
      });
      ws.close = function (code, reason) {
        intentional = true;
        if (ws.readyState === NativeWS.CLOSING || ws.readyState === NativeWS.CLOSED) return;
        if (ws.readyState === NativeWS.CONNECTING) {
          ws.addEventListener('open', function () { try { nativeClose(code || 1000, reason || 'Normal Closure'); } catch (e) {} }, { once: true });
          return;
        }
        return nativeClose(code || 1000, reason || 'Normal Closure');
      };
      return ws;
    }

    SafeChartWS.CONNECTING = NativeWS.CONNECTING;
    SafeChartWS.OPEN = NativeWS.OPEN;
    SafeChartWS.CLOSING = NativeWS.CLOSING;
    SafeChartWS.CLOSED = NativeWS.CLOSED;
    SafeChartWS.prototype = NativeWS.prototype;
    window.WebSocket = SafeChartWS;
  }

  // 2. Beyaz Ekran Engelleyici (Chart Pane Arka Planını Her Zaman Karanlık Tutar)
  function paintWhiteContainersDark() {
    try {
      if (document.body && window.getComputedStyle(document.body).backgroundColor === 'rgb(255, 255, 255)') {
        document.body.style.setProperty('background-color', '#0b0e14', 'important');
      }
      var nodes = document.querySelectorAll('div, main, section');
      for (var i = 0; i < nodes.length; i++) {
        var el = nodes[i];
        var rect = el.getBoundingClientRect();
        if (rect.width < 180 || rect.height < 140) continue;
        var bg = window.getComputedStyle(el).backgroundColor;
        if (bg === 'rgb(255, 255, 255)' || bg === 'rgb(248, 250, 252)' || bg === 'rgb(241, 245, 249)') {
          el.style.setProperty('background-color', '#0b0e14', 'important');
        }
      }
    } catch (e) {}
  }

  // 3. OKX Tokenize Hisse & Desteklenmeyen Semboller İçin Kesintisiz Mum Katmanı
  var fallbackOverlay = {
    el: null,
    chart: null,
    candleSeries: null,
    ema10Series: null,
    ema20Series: null,
    legendEl: null,
    activeSymbol: '',
    activeTimer: null
  };

  function hideFallbackOverlay() {
    if (fallbackOverlay.el) {
      fallbackOverlay.el.style.display = 'none';
    }
  }

  function mapResToOkxBar(res) {
    var r = String(res || '15').toUpperCase();
    if (r === '1' || r === '1M') return '1m';
    if (r === '3' || r === '3M') return '3m';
    if (r === '5' || r === '5M') return '5m';
    if (r === '15' || r === '15M') return '15m';
    if (r === '30' || r === '30M') return '30m';
    if (r === '60' || r === '65' || r === '60M' || r === '65M' || r === '1H') return '1H';
    if (r === '90' || r === '120' || r === '2H') return '2H';
    if (r === '240' || r === '300' || r === '4H') return '4H';
    if (r === '1D' || r === 'D') return '1Dutc';
    if (r === '1W' || r === 'W') return '1Wutc';
    return '1H';
  }

  function resolveOkxInstId(rawSym) {
    var clean = String(rawSym || 'OKX:BTCUSDT').toUpperCase();
    if (clean.indexOf(':') !== -1) clean = clean.split(':')[1];
    clean = clean.replace(/\.P$/, '');
    if (clean.indexOf('-') !== -1) return clean;
    if (clean.endsWith('USDT')) return clean.replace(/USDT$/, '-USDT');
    return clean + '-USDT';
  }

  function calcEMA(bars, period) {
    if (!bars.length) return [];
    var k = 2 / (period + 1);
    var out = [{ time: bars[0].time, value: bars[0].close }];
    for (var i = 1; i < bars.length; i++) {
      out.push({ time: bars[i].time, value: bars[i].close * k + out[i - 1].value * (1 - k) });
    }
    return out;
  }

  async function showFallbackChartForSymbol(rawSym, rawRes) {
    if (!window.LightweightCharts || !document.body) return;

    if (!fallbackOverlay.el) {
      var wrap = document.createElement('div');
      wrap.id = 'chawies-native-candle-overlay';
      wrap.style.cssText = 'position:fixed;top:42px;left:44px;right:44px;bottom:30px;z-index:25;background:#0b0e14;display:none;flex-direction:column;';

      var legend = document.createElement('div');
      legend.style.cssText = 'position:absolute;top:8px;left:12px;z-index:30;font-family:JetBrains Mono,monospace;font-size:11px;color:#d1d4dc;background:rgba(11,14,20,0.82);padding:4px 8px;border:1px solid #1e2433;border-radius:3px;pointer-events:none;';
      wrap.appendChild(legend);

      var canvasHost = document.createElement('div');
      canvasHost.style.cssText = 'width:100%;height:100%;';
      wrap.appendChild(canvasHost);
      document.body.appendChild(wrap);

      var chart = window.LightweightCharts.createChart(canvasHost, {
        layout: { background: { type: 'solid', color: '#0b0e14' }, textColor: '#848e9c' },
        grid: { vertLines: { color: '#151a26' }, horzLines: { color: '#151a26' } },
        crosshair: { mode: window.LightweightCharts.CrosshairMode.Normal },
        rightPriceScale: { borderColor: '#1e2433' },
        timeScale: { borderColor: '#1e2433', timeVisible: true, secondsVisible: false }
      });

      var candleSeries = chart.addCandlestickSeries({
        upColor: '#089981', downColor: '#f23645',
        borderUpColor: '#089981', borderDownColor: '#f23645',
        wickUpColor: '#089981', wickDownColor: '#f23645'
      });
      var ema10Series = chart.addLineSeries({ color: '#2962ff', lineWidth: 1.5, priceLineVisible: false });
      var ema20Series = chart.addLineSeries({ color: '#f59e0b', lineWidth: 1.5, priceLineVisible: false });

      window.addEventListener('resize', function () {
        if (wrap.style.display !== 'none') {
          chart.applyOptions({ width: canvasHost.clientWidth, height: canvasHost.clientHeight });
        }
      });

      fallbackOverlay.el = wrap;
      fallbackOverlay.chart = chart;
      fallbackOverlay.candleSeries = candleSeries;
      fallbackOverlay.ema10Series = ema10Series;
      fallbackOverlay.ema20Series = ema20Series;
      fallbackOverlay.legendEl = legend;
    }

    fallbackOverlay.el.style.display = 'flex';
    fallbackOverlay.activeSymbol = rawSym;
    fallbackOverlay.legendEl.textContent = rawSym + ' · Yükleniyor...';
    fallbackOverlay.chart.applyOptions({
      width: fallbackOverlay.el.clientWidth || (window.innerWidth - 88),
      height: fallbackOverlay.el.clientHeight || (window.innerHeight - 72)
    });

    try {
      var bars = [];
      var isPureStock = /^(NASDAQ|NYSE|AMEX):/i.test(rawSym);
      if (isPureStock) {
        var stTicker = rawSym.split(':')[1].replace(/\.P$/i, '');
        var stTf = (String(rawRes).toUpperCase() === '1D' || String(rawRes).toUpperCase() === '1W') ? '1d' : '15m';
        var sr = await fetch('/api/stocks?symbol=' + encodeURIComponent(stTicker) + '&tf=' + stTf);
        var sArr = await sr.json();
        bars = (sArr || []).map(function (b) {
          return { time: Math.floor(b.time / 1000), open: b.open, high: b.high, low: b.low, close: b.close };
        });
      } else {
        var instId = resolveOkxInstId(rawSym);
        var okxBar = mapResToOkxBar(rawRes);
        var r = await fetch('/api/okx/candles?instId=' + encodeURIComponent(instId) + '&bar=' + encodeURIComponent(okxBar) + '&limit=200');
        var j = await r.json();
        var raw = (j && Array.isArray(j.data)) ? j.data.slice().reverse() : [];
        bars = raw.map(function (row) {
          return { time: Math.floor(Number(row[0]) / 1000), open: Number(row[1]), high: Number(row[2]), low: Number(row[3]), close: Number(row[4]) };
        });
      }

      if (bars.length > 0 && fallbackOverlay.activeSymbol === rawSym) {
        fallbackOverlay.candleSeries.setData(bars);
        fallbackOverlay.ema10Series.setData(calcEMA(bars, 10));
        fallbackOverlay.ema20Series.setData(calcEMA(bars, 20));
        fallbackOverlay.chart.timeScale().fitContent();
        var last = bars[bars.length - 1];
        var chgColor = last.close >= last.open ? '#089981' : '#f23645';
        fallbackOverlay.legendEl.innerHTML =
          '<span style="color:#ffffff;font-weight:800;">' + rawSym + '</span> · ' +
          'O: ' + last.open + ' · H: ' + last.high + ' · L: ' + last.low +
          ' · C: <span style="color:' + chgColor + ';font-weight:800;">' + last.close + '</span>';
      }
    } catch (e) {}
  }

  // 4. DMCharts Komut Köprüsü (Sayfa Yenilemeden Anında Ticker Değiştirme)
  var params = new URLSearchParams(window.location.search || '');
  var state = {
    symbol: params.get('symbol') || 'OKX:BTCUSDT',
    resolution: params.get('interval') || params.get('resolution') || '15',
    ready: false,
    readyCallbacks: [],
    intervalListeners: [],
    symbolListeners: [],
    busy: false,
    queuedCmd: null
  };

  function sleepMs(ms) {
    return new Promise(function (r) { setTimeout(r, ms); });
  }

  function parseSymbolCandidates(rawSym) {
    var s = String(rawSym || '').trim().toUpperCase();
    if (!s) return { exchange: '', ticker: 'BTCUSDT', fallbackTicker: '', isOkxTokenizedStock: false };
    var exchange = '';
    var ticker = s;
    if (s.indexOf(':') !== -1) {
      var parts = s.split(':');
      exchange = parts[0].trim();
      ticker = parts[1].trim();
    }
    ticker = ticker.replace('-', '');
    var fallbackTicker = '';
    // OKX tokenize hisse senetleri (örn: XCYPHUSDT -> CYPH, XMINIMAXUSDT -> MINIMAX)
    var tokMatch = ticker.match(/^X([A-Z0-9]{2,10})USDT(?:\.P)?$/);
    var isOkxTokenizedStock = Boolean(tokMatch);
    if (tokMatch) {
      fallbackTicker = tokMatch[1];
    }
    return {
      exchange: exchange,
      ticker: ticker,
      fallbackTicker: fallbackTicker,
      isOkxTokenizedStock: isOkxTokenizedStock
    };
  }

  function normalizeIntervalForDm(rawInt) {
    var r = String(rawInt || '').trim().toUpperCase();
    if (!r) return '';
    if (r === '1' || r === '1M') return '1m';
    if (r === '3' || r === '3M') return '3m';
    if (r === '5' || r === '5M') return '5m';
    if (r === '15' || r === '15M') return '15m';
    if (r === '30' || r === '30M') return '30m';
    if (r === '45' || r === '45M') return '45m';
    if (r === '60' || r === '65' || r === '60M' || r === '65M' || r === '1H') return '1h';
    if (r === '90' || r === '90M') return '90m';
    if (r === '120' || r === '2H') return '2h';
    if (r === '240' || r === '4H') return '4h';
    if (r === '1D' || r === 'D') return '1D';
    if (r === '1W' || r === 'W') return '1W';
    return rawInt;
  }

  function setReactInputValue(inputEl, val) {
    if (!inputEl) return;
    var setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value');
    if (setter && setter.set) {
      setter.set.call(inputEl, val);
    } else {
      inputEl.value = val;
    }
    inputEl.dispatchEvent(new Event('input', { bubbles: true }));
    inputEl.dispatchEvent(new Event('change', { bubbles: true }));
  }

  function findVisibleSearchInput() {
    var inputs = Array.from(document.querySelectorAll('input[type="text"], input[type="search"], input:not([type])'));
    for (var i = 0; i < inputs.length; i++) {
      var inp = inputs[i];
      var rect = inp.getBoundingClientRect();
      if (rect.width > 120 && rect.height > 18 && rect.top >= 0 && rect.top < window.innerHeight * 0.65) {
        return inp;
      }
    }
    return null;
  }

  function findSymbolTriggerButton() {
    var btns = Array.from(document.querySelectorAll('button'));
    // Iframe içindeki üst araç çubuğu y = 0..56px arasındadır
    var toolbarBtns = btns.filter(function (b) {
      var rect = b.getBoundingClientRect();
      return rect.top >= 0 && rect.top <= 56 && rect.left >= 24 && rect.left <= 340 && rect.width >= 38 && rect.height >= 18;
    });

    for (var i = 0; i < toolbarBtns.length; i++) {
      var b = toolbarBtns[i];
      var txt = (b.textContent || '').trim();
      if (!txt || txt.length > 26) continue;
      if (/^(Main|Sor|Ask|Save|Kaydet|Adsız|1s|4s|1m|3m|5m|15m|30m|45m|1h|2h|4h|65h|1D|1W|1M)$/i.test(txt)) continue;
      if (/^[A-Z0-9._-]{2,20}$/i.test(txt)) {
        return b;
      }
    }

    return toolbarBtns[0] || null;
  }

  function clickBestSearchResult(ticker, exchange) {
    var cleanTicker = ticker.replace(/\.P$/i, '').toUpperCase();
    var candidates = Array.from(document.querySelectorAll('[role="option"], [role="row"], tr, li, div, button'));
    var bestEl = null;
    var bestScore = -1;

    for (var i = 0; i < candidates.length; i++) {
      var el = candidates[i];
      var rect = el.getBoundingClientRect();
      if (rect.top < 60 || rect.height < 22 || rect.height > 74 || rect.width < 180) continue;
      var txt = (el.textContent || '').toUpperCase();
      if (!txt || txt.length > 180) continue;
      if (txt.indexOf(cleanTicker) === -1) continue;

      var score = 10;
      if (exchange && txt.indexOf(exchange) !== -1) score += 25;
      if (txt.indexOf('OKX') !== -1) score += 10;
      if (txt.indexOf('NASDAQ') !== -1 || txt.indexOf('NYSE') !== -1) score += 8;
      if (txt.indexOf(ticker) !== -1) score += 8;
      if (score > bestScore) {
        bestScore = score;
        bestEl = el;
      }
    }

    if (bestEl) {
      bestEl.click();
      return true;
    }
    return false;
  }

  function ensureDmDarkTheme() {
    paintWhiteContainersDark();
    try {
      var bodyBg = window.getComputedStyle(document.body).backgroundColor;
      if (bodyBg === 'rgb(255, 255, 255)') {
        var btns = Array.from(document.querySelectorAll('button'));
        for (var i = 0; i < btns.length; i++) {
          var b = btns[i];
          var rect = b.getBoundingClientRect();
          if (rect.top >= 0 && rect.top <= 56 && rect.left > window.innerWidth * 0.6) {
            var label = ((b.getAttribute('aria-label') || '') + ' ' + (b.getAttribute('title') || '') + ' ' + (b.textContent || '')).toLowerCase();
            if (label.indexOf('dark') !== -1 || label.indexOf('theme') !== -1 || label.indexOf('light') !== -1) {
              b.click();
              break;
            }
          }
        }
      }
    } catch (e) {}
  }

  async function executeChartCommand(nextSymbol, nextResolution) {
    if (state.busy) {
      state.queuedCmd = { symbol: nextSymbol, resolution: nextResolution };
      return;
    }
    state.busy = true;

    try {
      var effectiveSymbol = nextSymbol || state.symbol;
      var effectiveRes = nextResolution || state.resolution;

      if (nextSymbol) {
        state.symbol = nextSymbol;
        var parsed = parseSymbolCandidates(nextSymbol);

        // OKX tokenize hisse senetleri (XMINIMAX-USDT, XCYPH-USDT vb.) DMCharts'ta bulunmuyorsa
        // önce DMCharts'ta karşılığı var mı kontrol et, yoksa doğrudan OKX mum katmanını aç
        var searchInput = findVisibleSearchInput();
        if (!searchInput) {
          var symBtn = findSymbolTriggerButton();
          if (symBtn) {
            symBtn.click();
            await sleepMs(130);
            searchInput = findVisibleSearchInput();
          }
        }

        var picked = false;
        if (searchInput) {
          searchInput.focus();
          var query1 = parsed.exchange ? (parsed.exchange + ':' + parsed.ticker) : parsed.ticker;
          setReactInputValue(searchInput, query1);
          await sleepMs(220);

          picked = clickBestSearchResult(parsed.ticker, parsed.exchange);
          if (!picked && parsed.exchange) {
            setReactInputValue(searchInput, parsed.ticker);
            await sleepMs(200);
            picked = clickBestSearchResult(parsed.ticker, parsed.exchange);
          }
          if (!picked && parsed.fallbackTicker) {
            setReactInputValue(searchInput, parsed.fallbackTicker);
            await sleepMs(220);
            picked = clickBestSearchResult(parsed.fallbackTicker, '');
          }

          if (!picked && !parsed.isOkxTokenizedStock) {
            searchInput.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, which: 13, bubbles: true }));
            picked = true;
          }

          await sleepMs(100);
          if (findVisibleSearchInput()) {
            document.dispatchEvent(new KeyboardEvent('keydown', { key: 'Escape', code: 'Escape', keyCode: 27, which: 27, bubbles: true }));
          }
        }

        if (picked) {
          hideFallbackOverlay();
        } else {
          // DMCharts'ta bu ticker yoksa (örn. OKX XMINIMAX-USDT), beyaz ekran yerine gerçek OKX mumlarını göster
          await showFallbackChartForSymbol(effectiveSymbol, effectiveRes);
        }

        state.symbolListeners.forEach(function (fn) { try { fn(nextSymbol); } catch (e) {} });
      }

      if (nextResolution) {
        state.resolution = String(nextResolution);
        if (fallbackOverlay.el && fallbackOverlay.el.style.display !== 'none') {
          await showFallbackChartForSymbol(effectiveSymbol, effectiveRes);
        } else {
          var dmTf = normalizeIntervalForDm(nextResolution);
          if (dmTf) {
            var btns = Array.from(document.querySelectorAll('button'));
            var tfBtn = btns.find(function (b) {
              var r = b.getBoundingClientRect();
              return r.top >= 0 && r.top <= 56 && /^(\d+[smhdw]|65h|1D|1W|1M)$/i.test((b.textContent || '').trim());
            });
            if (tfBtn && (tfBtn.textContent || '').trim().toLowerCase() !== dmTf.toLowerCase()) {
              tfBtn.click();
              await sleepMs(110);
              var menuItems = Array.from(document.querySelectorAll('button, [role="menuitem"], [role="option"], div'));
              var targetItem = menuItems.find(function (el) {
                var r = el.getBoundingClientRect();
                return r.top > 36 && r.height > 18 && r.height < 48 && (el.textContent || '').trim().toLowerCase() === dmTf.toLowerCase();
              });
              if (targetItem) targetItem.click();
            }
          }
        }
        state.intervalListeners.forEach(function (fn) { try { fn(String(nextResolution)); } catch (e) {} });
      }

      ensureDmDarkTheme();
    } finally {
      state.busy = false;
      if (state.queuedCmd) {
        var next = state.queuedCmd;
        state.queuedCmd = null;
        executeChartCommand(next.symbol, next.resolution);
      }
    }
  }

  var activeChartApi = {
    symbol: function () { return state.symbol; },
    resolution: function () { return state.resolution; },
    setSymbol: function (sym, cb) {
      executeChartCommand(sym, null).then(function () {
        if (typeof cb === 'function') cb();
      });
    },
    setResolution: function (res, cb) {
      executeChartCommand(null, res).then(function () {
        if (typeof cb === 'function') cb();
      });
    },
    onIntervalChanged: function () {
      return { subscribe: function (_, fn) { if (typeof fn === 'function') state.intervalListeners.push(fn); } };
    },
    onSymbolChanged: function () {
      return { subscribe: function (_, fn) { if (typeof fn === 'function') state.symbolListeners.push(fn); } };
    }
  };

  window.tvWidget = {
    onChartReady: function (cb) {
      if (typeof cb !== 'function') return;
      if (state.ready) {
        cb();
      } else {
        state.readyCallbacks.push(cb);
      }
    },
    activeChart: function () {
      return activeChartApi;
    }
  };

  window.addEventListener('message', function (ev) {
    var d = ev.data;
    if (!d || typeof d !== 'object') return;
    var nextSym = d.symbol || (d.data && d.data.symbol) || d.ticker;
    var nextInt = d.interval || d.resolution || (d.data && (d.data.resolution || d.data.interval));
    if (
      d.type === 'SET_SYMBOL' ||
      d.type === 'CHANGE_SYMBOL' ||
      d.type === 'SET_INTERVAL' ||
      d.name === 'set-symbol' ||
      d.action === 'setSymbol' ||
      nextSym ||
      nextInt
    ) {
      executeChartCommand(nextSym || null, nextInt || null);
    }
  });

  // Sürekli beyaz arka plan tarayıcısı ve başlangıç senkronizasyonu
  setInterval(paintWhiteContainersDark, 400);

  var bootChecks = 0;
  var bootTimer = setInterval(function () {
    bootChecks++;
    paintWhiteContainersDark();
    var symBtn = findSymbolTriggerButton();
    if (symBtn || bootChecks > 20) {
      clearInterval(bootTimer);
      state.ready = true;
      ensureDmDarkTheme();
      while (state.readyCallbacks.length > 0) {
        var fn = state.readyCallbacks.shift();
        try { fn(); } catch (e) {}
      }
      try {
        window.parent.postMessage({ type: 'CHART_READY', symbol: state.symbol }, '*');
      } catch (e) {}

      // İlk yüklenen sembol OKX tokenize hisse ise (XMINIMAX-USDT vb.) DMCharts'ta arat veya OKX mumlarını aç
      var initialParsed = parseSymbolCandidates(state.symbol);
      if (initialParsed.isOkxTokenizedStock) {
        executeChartCommand(state.symbol, state.resolution);
      }
    }
  }, 180);
})();
</script>
`;

function renderBuiltInFallbackChartHtml(symbolParam, intervalParam) {
  const safeSym = String(symbolParam || 'OKX:BTCUSDT').replace(/[<>"']/g, '');
  const safeInt = String(intervalParam || '15').replace(/[<>"']/g, '');

  return `<!DOCTYPE html>
<html lang="tr">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>${safeSym} (${safeInt}) — CHAWIES Chart</title>
  ${INJECTED_CHART_WS_GUARD_SCRIPT}
  <script src="https://unpkg.com/lightweight-charts@4.1.3/dist/lightweight-charts.standalone.production.js"></script>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    html, body { width: 100%; height: 100%; background: #0b0e14; color: #d1d4dc; font-family: 'JetBrains Mono', monospace; overflow: hidden; }
    #chart-wrap { position: relative; width: 100%; height: 100%; display: flex; flex-direction: column; }
    #chart-toolbar { height: 28px; background: #11151f; border-bottom: 1px solid #1e2433; display: flex; align-items: center; justify-content: space-between; padding: 0 10px; font-size: 11px; gap: 8px; }
    .tf-btn { background: #0b0e14; border: 1px solid #2a3246; color: #788195; padding: 2px 6px; border-radius: 2px; font-size: 10px; font-weight: 700; cursor: pointer; }
    .tf-btn.active { background: #2962ff; border-color: #2962ff; color: #ffffff; }
    #tv-chart-canvas { flex: 1; width: 100%; min-height: 0; }
    #chart-legend { position: absolute; top: 34px; left: 10px; z-index: 10; font-size: 11px; pointer-events: none; background: rgba(11,14,20,0.72); padding: 3px 7px; border-radius: 2px; border: 1px solid #1e2433; }
  </style>
</head>
<body>
  <div id="chart-wrap">
    <div id="chart-toolbar">
      <div style="display:flex;align-items:center;gap:8px;">
        <span id="lbl-sym" style="font-weight:800;color:#ffffff;">${safeSym}</span>
        <span id="lbl-res" style="color:#699bff;font-weight:700;">${safeInt}</span>
      </div>
      <div id="tf-buttons" style="display:flex;align-items:center;gap:4px;">
        <button class="tf-btn" data-res="5">5m</button>
        <button class="tf-btn" data-res="15">15m</button>
        <button class="tf-btn" data-res="60">1h</button>
        <button class="tf-btn" data-res="90">90m</button>
        <button class="tf-btn" data-res="240">4h</button>
        <button class="tf-btn" data-res="1D">1D</button>
        <button class="tf-btn" data-res="1W">1W</button>
      </div>
    </div>
    <div id="chart-legend">Yükleniyor...</div>
    <div id="tv-chart-canvas"></div>
  </div>
  <script>
    (function () {
      var currentSymbol = ${JSON.stringify(safeSym)};
      var currentResolution = ${JSON.stringify(safeInt)};
      var intervalListeners = [];
      var symbolListeners = [];

      var container = document.getElementById('tv-chart-canvas');
      var chart = LightweightCharts.createChart(container, {
        layout: { background: { type: 'solid', color: '#0b0e14' }, textColor: '#788195' },
        grid: { vertLines: { color: '#151a26' }, horzLines: { color: '#151a26' } },
        crosshair: { mode: LightweightCharts.CrosshairMode.Normal },
        rightPriceScale: { borderColor: '#1e2433' },
        timeScale: { borderColor: '#1e2433', timeVisible: true, secondsVisible: false }
      });

      var candleSeries = chart.addCandlestickSeries({
        upColor: '#089981', downColor: '#f23645',
        borderUpColor: '#089981', borderDownColor: '#f23645',
        wickUpColor: '#089981', wickDownColor: '#f23645'
      });
      var ema10Series = chart.addLineSeries({ color: '#2962ff', lineWidth: 1.5, priceLineVisible: false });
      var ema20Series = chart.addLineSeries({ color: '#f59e0b', lineWidth: 1.5, priceLineVisible: false });

      window.addEventListener('resize', function () {
        chart.applyOptions({ width: container.clientWidth, height: container.clientHeight });
      });

      function calcEMA(bars, period) {
        if (!bars.length) return [];
        var k = 2 / (period + 1);
        var out = [{ time: bars[0].time, value: bars[0].close }];
        for (var i = 1; i < bars.length; i++) {
          var v = bars[i].close * k + out[i - 1].value * (1 - k);
          out.push({ time: bars[i].time, value: v });
        }
        return out;
      }

      function mapResToOkxBar(res) {
        var r = String(res || '15').toUpperCase();
        if (r === '5') return '5m';
        if (r === '15') return '15m';
        if (r === '30') return '30m';
        if (r === '60' || r === '65') return '1H';
        if (r === '90' || r === '120') return '2H';
        if (r === '240' || r === '300') return '4H';
        if (r === '360') return '6H';
        if (r === '720' || r === '900') return '12H';
        if (r === '1D' || r === 'D' || r === '1W' || r === 'W' || r === '1M' || r === 'M') return '1Dutc';
        return '15m';
      }

      function resolveOkxInst(sym) {
        var clean = String(sym || 'OKX:BTCUSDT').toUpperCase();
        if (clean.indexOf(':') !== -1) clean = clean.split(':')[1];
        clean = clean.replace(/\\.P$/, '');
        if (clean.endsWith('USDT')) return clean.replace(/USDT$/, '-USDT');
        return 'BTC-USDT';
      }

      function isStockSym(sym) {
        return /^(NASDAQ|NYSE|AMEX):/i.test(sym) || /\\.P$/i.test(sym);
      }

      function extractStockTicker(sym) {
        var clean = String(sym).toUpperCase();
        if (clean.indexOf(':') !== -1) clean = clean.split(':')[1];
        return clean.replace(/USDT\\.P$/, '').replace(/\\.P$/, '');
      }

      async function loadBars() {
        document.getElementById('lbl-sym').textContent = currentSymbol;
        document.getElementById('lbl-res').textContent = currentResolution;
        document.querySelectorAll('.tf-btn').forEach(function (b) {
          b.classList.toggle('active', b.dataset.res === String(currentResolution));
        });

        var bars = [];
        try {
          if (isStockSym(currentSymbol)) {
            var ticker = extractStockTicker(currentSymbol);
            var stf = (currentResolution === '1D' || currentResolution === '1W') ? '1d' : '15m';
            var r = await fetch('/api/stocks?symbol=' + encodeURIComponent(ticker) + '&tf=' + stf);
            var arr = await r.json();
            bars = (arr || []).map(function (b) {
              return { time: Math.floor(b.time / 1000), open: b.open, high: b.high, low: b.low, close: b.close };
            });
          } else {
            var instId = resolveOkxInst(currentSymbol);
            var okxBar = mapResToOkxBar(currentResolution);
            var r2 = await fetch('/api/okx/candles?instId=' + encodeURIComponent(instId) + '&bar=' + encodeURIComponent(okxBar) + '&limit=200');
            var j2 = await r2.json();
            var raw = (j2 && j2.data) ? j2.data.slice().reverse() : [];
            bars = raw.map(function (row) {
              return { time: Math.floor(Number(row[0]) / 1000), open: Number(row[1]), high: Number(row[2]), low: Number(row[3]), close: Number(row[4]) };
            });
          }
        } catch (e) {}

        if (bars.length > 0) {
          candleSeries.setData(bars);
          ema10Series.setData(calcEMA(bars, 10));
          ema20Series.setData(calcEMA(bars, 20));
          var last = bars[bars.length - 1];
          document.getElementById('chart-legend').innerHTML =
            '<span style="color:#fff;font-weight:700;">' + currentSymbol + '</span> · ' +
            'O: ' + last.open + ' H: ' + last.high + ' L: ' + last.low + ' C: <span style="color:#089981;font-weight:700;">' + last.close + '</span>';
        } else {
          document.getElementById('chart-legend').textContent = currentSymbol + ' (' + currentResolution + ')';
        }
      }

      document.getElementById('tf-buttons').addEventListener('click', function (e) {
        var btn = e.target.closest('[data-res]');
        if (!btn) return;
        var nextRes = btn.dataset.res;
        currentResolution = nextRes;
        loadBars();
        intervalListeners.forEach(function (fn) { try { fn(nextRes); } catch (err) {} });
        try {
          window.parent.postMessage({ type: 'INTERVAL_CHANGED', interval: nextRes, resolution: nextRes }, '*');
        } catch (err) {}
      });

      var activeChartApi = {
        symbol: function () { return currentSymbol; },
        resolution: function () { return currentResolution; },
        setSymbol: function (sym, cb) {
          currentSymbol = sym;
          loadBars().then(function () { if (typeof cb === 'function') cb(); });
          symbolListeners.forEach(function (fn) { try { fn(sym); } catch (e) {} });
        },
        setResolution: function (res, cb) {
          currentResolution = String(res);
          loadBars().then(function () { if (typeof cb === 'function') cb(); });
        },
        onIntervalChanged: function () {
          return { subscribe: function (_, fn) { if (typeof fn === 'function') intervalListeners.push(fn); } };
        },
        onSymbolChanged: function () {
          return { subscribe: function (_, fn) { if (typeof fn === 'function') symbolListeners.push(fn); } };
        }
      };

      window.tvWidget = {
        onChartReady: function (cb) { if (typeof cb === 'function') cb(); },
        activeChart: function () { return activeChartApi; }
      };

      window.addEventListener('message', function (ev) {
        var d = ev.data;
        if (!d || typeof d !== 'object') return;
        if (d.type === 'SET_SYMBOL' || d.name === 'set-symbol') {
          var nextSym = d.symbol || (d.data && d.data.symbol);
          var nextInt = d.interval || d.resolution || (d.data && d.data.resolution);
          var changed = false;
          if (nextSym && nextSym !== currentSymbol) { currentSymbol = nextSym; changed = true; }
          if (nextInt && String(nextInt) !== String(currentResolution)) { currentResolution = String(nextInt); changed = true; }
          if (changed) loadBars();
        }
      });

      loadBars();
    })();
  </script>
</body>
</html>`;
}

// =============================================================================
// 5. SUNUCU TARAFI YÖNLENDİRME DÖNGÜSÜ KORUMALI DMCHARTS REVERSE PROXY
// =============================================================================
async function fetchUpstreamWithoutRedirectLoop(startUrl, req, maxHops = 5) {
  const visited = new Set();
  let currentUrl = startUrl;
  let cookieJar = req.headers.cookie || '';

  for (let hop = 0; hop <= maxHops; hop++) {
    if (visited.has(currentUrl)) {
      return { ok: false, reason: 'REDIRECT_LOOP', status: 508 };
    }
    visited.add(currentUrl);

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 7000);

    try {
      const headers = {
        'User-Agent': req.headers['user-agent'] || 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
        'Accept': req.headers['accept'] || '*/*',
        'Accept-Language': req.headers['accept-language'] || 'tr-TR,tr;q=0.9,en-US;q=0.8',
        'Origin': DM_CHARTS_ORIGIN,
        'Referer': `${DM_CHARTS_ORIGIN}/`
      };
      if (cookieJar) {
        headers['Cookie'] = cookieJar;
      }

      const upstreamRes = await fetch(currentUrl, {
        method: req.method === 'HEAD' ? 'HEAD' : 'GET',
        headers,
        redirect: 'manual',
        signal: controller.signal
      });
      clearTimeout(timer);

      const setCookie = upstreamRes.headers.get('set-cookie');
      if (setCookie) {
        const parsedCookie = setCookie.split(';')[0];
        cookieJar = cookieJar ? `${cookieJar}; ${parsedCookie}` : parsedCookie;
      }

      if (upstreamRes.status >= 300 && upstreamRes.status < 400) {
        const location = upstreamRes.headers.get('location');
        if (!location) {
          return { ok: false, reason: 'EMPTY_REDIRECT', status: upstreamRes.status };
        }
        currentUrl = new URL(location, currentUrl).toString();
        continue;
      }

      return { ok: upstreamRes.ok, response: upstreamRes, status: upstreamRes.status };
    } catch (err) {
      clearTimeout(timer);
      return { ok: false, reason: err.message || 'FETCH_ERROR', status: 502 };
    }
  }

  return { ok: false, reason: 'MAX_REDIRECTS', status: 508 };
}

async function handleChartRoute(req, res) {
  try {
    // 1. Yerel disk üzerinde public/chart veya chart klasörü varsa öncelikle oradan sun
    const relSubPath = req.path.replace(/^\/chart\/?/, '') || 'index.html';
    const candidateDirs = [
      path.join(__dirname, 'public', 'chart'),
      path.join(__dirname, 'chart')
    ];

    for (const baseDir of candidateDirs) {
      const localFile = path.join(baseDir, relSubPath);
      if (localFile.startsWith(baseDir) && fs.existsSync(localFile) && fs.statSync(localFile).isFile()) {
        if (localFile.endsWith('.html')) {
          let html = fs.readFileSync(localFile, 'utf8');
          html = html.includes('<head>')
            ? html.replace('<head>', `<head>${INJECTED_CHART_WS_GUARD_SCRIPT}`)
            : INJECTED_CHART_WS_GUARD_SCRIPT + html;
          res.removeHeader('X-Frame-Options');
          res.setHeader('Content-Type', 'text/html; charset=utf-8');
          return res.status(200).send(html);
        }
        return res.sendFile(localFile);
      }
    }

    // 2. Önce https://dmcharts.com/chart/... ardından kök https://dmcharts.com/... yolunu döngü korumalı dene
    const qsIndex = req.originalUrl.indexOf('?');
    const querySuffix = qsIndex !== -1 ? req.originalUrl.slice(qsIndex) : '';
    const strippedSubPath = req.path.replace(/^\/chart/, '') || '/';

    const candidateUrls = [
      `${DM_CHARTS_ORIGIN}${req.originalUrl}`,
      `${DM_CHARTS_ORIGIN}${strippedSubPath}${querySuffix}`
    ];

    for (const targetUrl of candidateUrls) {
      const result = await fetchUpstreamWithoutRedirectLoop(targetUrl, req, 5);
      if (!result.ok || !result.response) continue;

      const upstreamRes = result.response;
      const contentType = upstreamRes.headers.get('content-type') || '';

      if (contentType.includes('text/html')) {
        let html = await upstreamRes.text();
        html = html.includes('<head>')
          ? html.replace('<head>', `<head>${INJECTED_CHART_WS_GUARD_SCRIPT}`)
          : INJECTED_CHART_WS_GUARD_SCRIPT + html;

        res.removeHeader('X-Frame-Options');
        res.removeHeader('Content-Security-Policy');
        res.setHeader('Content-Type', 'text/html; charset=utf-8');
        return res.status(200).send(html);
      }

      if (contentType) res.setHeader('Content-Type', contentType);
      const cacheCtrl = upstreamRes.headers.get('cache-control');
      if (cacheCtrl) res.setHeader('Cache-Control', cacheCtrl);
      const buf = Buffer.from(await upstreamRes.arrayBuffer());
      return res.status(upstreamRes.status).send(buf);
    }

    // 3. Upstream döngüye girerse veya erişilemezse yerleşik grafiği döndür
    const fallbackHtml = renderBuiltInFallbackChartHtml(req.query.symbol, req.query.interval || req.query.resolution);
    res.removeHeader('X-Frame-Options');
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    return res.status(200).send(fallbackHtml);
  } catch {
    const fallbackHtml = renderBuiltInFallbackChartHtml(req.query.symbol, req.query.interval || req.query.resolution);
    res.removeHeader('X-Frame-Options');
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    return res.status(200).send(fallbackHtml);
  }
}

app.all('/chart', handleChartRoute);
app.all('/chart/*', handleChartRoute);

// Cloudflare RUM 404 konsol gürültüsünü önle
app.all('/cdn-cgi/*', (req, res) => {
  res.status(204).end();
});

// Yerel statik dosyalar (varsa)
app.use(express.static(path.join(__dirname, 'public'), { index: false }));
app.use(express.static(__dirname, { index: false }));

// =============================================================================
// 6. KÖK ALT VARLIKLAR (SPA JS/CSS/API/WS) İÇİN DÖNGÜ KORUMALI PROXY
// =============================================================================
function handleProxyReq(proxyReq) {
  if (!proxyReq || proxyReq.headersSent) return;
  proxyReq.removeHeader('x-forwarded-host');
  proxyReq.removeHeader('x-forwarded-proto');
  proxyReq.removeHeader('x-forwarded-for');
  proxyReq.removeHeader('forwarded');
  proxyReq.setHeader('Origin', DM_CHARTS_ORIGIN);
  proxyReq.setHeader('Referer', `${DM_CHARTS_ORIGIN}/`);
}

function handleProxyRes(proxyRes) {
  if (!proxyRes || !proxyRes.headers) return;
  delete proxyRes.headers['x-frame-options'];
  delete proxyRes.headers['content-security-policy'];
  delete proxyRes.headers['content-security-policy-report-only'];

  if (proxyRes.headers.location) {
    delete proxyRes.headers['location'];
  }
}

function handleProxyError(err, req, res) {
  if (!res) return;
  if (typeof res.status === 'function' && !res.headersSent) {
    res.status(502).send('DMCharts upstream asset unavailable');
  } else if (typeof res.destroy === 'function') {
    res.destroy();
  }
}

function detectHpmV3() {
  if (typeof hpm.legacyCreateProxyMiddleware === 'function') return true;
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

function buildAssetProxyOptions(useV3Syntax) {
  const opts = {
    target: DM_CHARTS_ORIGIN,
    changeOrigin: true,
    ws: true,
    followRedirects: true,
    secure: true,
    cookieDomainRewrite: ''
  };
  if (useV3Syntax) {
    opts.on = { proxyReq: handleProxyReq, proxyRes: handleProxyRes, error: handleProxyError };
  } else {
    opts.onProxyReq = handleProxyReq;
    opts.onProxyRes = handleProxyRes;
    opts.onError = handleProxyError;
  }
  return opts;
}

const isHpmV3 = detectHpmV3();
let dmAssetProxy;
try {
  dmAssetProxy = createProxyMiddleware(buildAssetProxyOptions(isHpmV3));
} catch {
  dmAssetProxy = createProxyMiddleware(buildAssetProxyOptions(!isHpmV3));
}

app.use('/', dmAssetProxy);

// HTTP & WebSocket sunucusunu başlat
const server = http.createServer(app);
if (dmAssetProxy && typeof dmAssetProxy.upgrade === 'function') {
  server.on('upgrade', dmAssetProxy.upgrade);
}

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal server running on port ${PORT}`);
});