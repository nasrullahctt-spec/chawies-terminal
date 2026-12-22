const express = require('express');
const cors = require('cors');
const path = require('path');
const fs = require('fs');
const http = require('http');

const app = express();
const PORT = process.env.PORT || 3000;
const DM_CHARTS_ORIGIN = (process.env.DM_CHARTS_ORIGIN || process.env.DMCHART_URL || 'https://dmcharts.com').replace(/\/+$/, '');

app.use(cors());
app.use(express.json());

// =========================================================================
// 1. IN-MEMORY CACHE & PACED REQUEST QUEUE (OKX 429 RATE-LIMIT PROTECTION)
// =========================================================================
const TICKERS_CACHE_TTL_MS = 15 * 1000;   // 15 saniye
const CANDLES_CACHE_TTL_MS = 90 * 1000;   // 90 saniye
const STOCKS_CACHE_TTL_MS = 60 * 1000;    // 60 saniye
const MAX_CANDLES_CACHE_ENTRIES = 1200;

const tickersCache = new Map();
const inFlightTickers = new Map();

const candlesCache = new Map();
const inFlightCandles = new Map();

const stocksCache = new Map();
const inFlightStocks = new Map();

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function pruneOldestEntries(map, maxEntries) {
  if (map.size <= maxEntries) return;
  const excess = map.size - maxEntries;
  let removed = 0;
  for (const key of map.keys()) {
    map.delete(key);
    removed++;
    if (removed >= excess) break;
  }
}

// Sunucu tarafı OKX Rate-Limit Korumalı Kuyruk (Maksimum 2 eşzamanlı + 300ms gecikme)
class ServerOkxQueue {
  constructor({ concurrency = 2, minDelayMs = 300 } = {}) {
    this.concurrency = concurrency;
    this.minDelayMs = minDelayMs;
    this.queue = [];
    this.active = 0;
    this.pausedUntil = 0;
  }

  pauseFor(ms) {
    const target = Date.now() + ms;
    if (target > this.pausedUntil) {
      this.pausedUntil = target;
    }
  }

  enqueue(fn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ fn, resolve, reject });
      this.pump();
    });
  }

  async pump() {
    if (this.active >= this.concurrency || this.queue.length === 0) return;

    const now = Date.now();
    if (this.pausedUntil > now) {
      setTimeout(() => this.pump(), this.pausedUntil - now);
      return;
    }

    const item = this.queue.shift();
    if (!item) return;

    this.active++;
    const startedAt = Date.now();

    try {
      const result = await item.fn();
      item.resolve(result);
    } catch (err) {
      item.reject(err);
    } finally {
      const elapsed = Date.now() - startedAt;
      const waitMs = Math.max(0, this.minDelayMs - elapsed);
      setTimeout(() => {
        this.active--;
        this.pump();
      }, waitMs);
    }
  }
}

const serverOkxQueue = new ServerOkxQueue({ concurrency: 2, minDelayMs: 300 });

async function fetchOkxJsonWithBackoff(url, maxRetries = 3) {
  let attempt = 0;
  while (attempt <= maxRetries) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 5000);
    try {
      const res = await fetch(url, {
        signal: controller.signal,
        headers: {
          'Accept': 'application/json',
          'User-Agent': 'CHAWIES-PRO-Terminal/1.0'
        }
      });
      clearTimeout(timer);

      if (res.status === 429) {
        const retryAfter = parseInt(res.headers.get('Retry-After') || '0', 10);
        const backoffMs = Math.max(retryAfter * 1000, 1000 * Math.pow(2, attempt)) + Math.floor(Math.random() * 200);
        serverOkxQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await sleep(backoffMs);
        continue;
      }

      if (!res.ok) {
        if (res.status >= 500 && attempt < maxRetries) {
          attempt++;
          await sleep(1000 * Math.pow(2, attempt));
          continue;
        }
        return null;
      }

      const json = await res.json();
      if (json && String(json.code) === '50011') {
        const backoffMs = 1000 * Math.pow(2, attempt) + Math.floor(Math.random() * 150);
        serverOkxQueue.pauseFor(backoffMs);
        if (attempt >= maxRetries) return null;
        attempt++;
        await sleep(backoffMs);
        continue;
      }

      return json;
    } catch {
      clearTimeout(timer);
      if (attempt >= maxRetries) return null;
      attempt++;
      await sleep(1000 * Math.pow(2, attempt));
    }
  }
  return null;
}

// =========================================================================
// 2. OKX BULK TICKERS & CACHED CANDLES ENDPOINTS
// =========================================================================
async function getCachedOkxTickers(instType) {
  const key = String(instType || 'ALL').toUpperCase();
  const cached = tickersCache.get(key);
  if (cached && Date.now() - cached.ts < TICKERS_CACHE_TTL_MS) {
    return cached.payload;
  }
  if (inFlightTickers.has(key)) {
    return inFlightTickers.get(key);
  }

  const promise = (async () => {
    try {
      if (key === 'ALL') {
        const [swapRes, spotRes] = await Promise.all([
          fetchOkxJsonWithBackoff('https://www.okx.com/api/v5/market/tickers?instType=SWAP', 2),
          fetchOkxJsonWithBackoff('https://www.okx.com/api/v5/market/tickers?instType=SPOT', 2)
        ]);
        const payload = {
          code: '0',
          swap: Array.isArray(swapRes?.data) ? swapRes.data : [],
          spot: Array.isArray(spotRes?.data) ? spotRes.data : []
        };
        if (payload.swap.length > 0 || payload.spot.length > 0) {
          tickersCache.set(key, { ts: Date.now(), payload });
        }
        return payload;
      } else {
        const res = await fetchOkxJsonWithBackoff(`https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(key)}`, 2);
        const payload = res && Array.isArray(res.data) ? res : { code: '0', data: [] };
        if (payload.data.length > 0) {
          tickersCache.set(key, { ts: Date.now(), payload });
        }
        return payload;
      }
    } finally {
      inFlightTickers.delete(key);
    }
  })();

  inFlightTickers.set(key, promise);
  return promise;
}

app.get('/api/okx/tickers', async (req, res) => {
  try {
    const instType = (req.query.instType || 'ALL').toString().toUpperCase();
    const payload = await getCachedOkxTickers(instType);
    res.json(payload);
  } catch (err) {
    res.status(502).json({ error: err.message });
  }
});

async function getCachedOkxCandles(instId, bar, limit) {
  const cleanInst = String(instId || 'BTC-USDT').trim().toUpperCase();
  const cleanBar = String(bar || '15m').trim();
  const cleanLimit = Math.min(300, Math.max(20, parseInt(limit, 10) || 150));
  const cacheKey = `${cleanInst}|${cleanBar}|${cleanLimit}`;

  const hit = candlesCache.get(cacheKey);
  if (hit && Date.now() - hit.ts < CANDLES_CACHE_TTL_MS) {
    return hit.payload;
  }

  if (inFlightCandles.has(cacheKey)) {
    return inFlightCandles.get(cacheKey);
  }

  const promise = serverOkxQueue.enqueue(async () => {
    try {
      const targetUrl = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(cleanInst)}&bar=${encodeURIComponent(cleanBar)}&limit=${cleanLimit}`;
      const json = await fetchOkxJsonWithBackoff(targetUrl, 3);
      if (json && Array.isArray(json.data) && json.data.length > 0) {
        candlesCache.set(cacheKey, { ts: Date.now(), payload: json });
        pruneOldestEntries(candlesCache, MAX_CANDLES_CACHE_ENTRIES);
        return json;
      }
      return { code: '0', data: [] };
    } finally {
      inFlightCandles.delete(cacheKey);
    }
  });

  inFlightCandles.set(cacheKey, promise);
  return promise;
}

app.get('/api/okx/candles', async (req, res) => {
  try {
    const { instId = 'BTC-USDT', bar = '15m', limit = '150' } = req.query;
    const payload = await getCachedOkxCandles(instId, bar, limit);
    res.json(payload);
  } catch (err) {
    res.status(502).json({ error: err.message });
  }
});

// =========================================================================
// 3. US STOCKS (ALPACA IEX + YAHOO FINANCE FALLBACK + IN-MEMORY CACHE)
// =========================================================================
app.get('/api/stocks', async (req, res) => {
  const symbol = (req.query.symbol || 'NVDA').toString().toUpperCase().trim();
  const tf = (req.query.tf || '15m').toString().trim();
  const cacheKey = `${symbol}|${tf}`;

  const hit = stocksCache.get(cacheKey);
  if (hit && Date.now() - hit.ts < STOCKS_CACHE_TTL_MS) {
    return res.json(hit.data);
  }

  if (inFlightStocks.has(cacheKey)) {
    const shared = await inFlightStocks.get(cacheKey);
    return res.json(shared);
  }

  const promise = (async () => {
    try {
      const alpacaKey = process.env.ALPACA_KEY;
      const alpacaSecret = process.env.ALPACA_SECRET;

      if (alpacaKey && alpacaSecret) {
        const tfMap = { '15m': '15Min', '1h': '1Hour', '1d': '1Day', '1w': '1Week' };
        const alpacaTf = tfMap[tf] || '15Min';
        const url = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(symbol)}/bars?timeframe=${encodeURIComponent(alpacaTf)}&limit=300&feed=iex`;
        const response = await fetch(url, {
          headers: {
            'APCA-API-KEY-ID': alpacaKey,
            'APCA-API-SECRET-KEY': alpacaSecret
          }
        });
        const data = await response.json();
        if (data && Array.isArray(data.bars) && data.bars.length > 0) {
          const bars = data.bars.map((b) => ({
            time: new Date(b.t).getTime(),
            open: b.o,
            high: b.h,
            low: b.l,
            close: b.c,
            volume: b.v
          }));
          stocksCache.set(cacheKey, { ts: Date.now(), data: bars });
          return bars;
        }
      }

      const range = tf === '15m' ? '1mo' : '1y';
      const yUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(symbol)}?interval=${encodeURIComponent(tf)}&range=${range}`;
      const yRes = await fetch(yUrl, {
        headers: { 'User-Agent': 'Mozilla/5.0' }
      });
      const yJson = await yRes.json();
      const result = yJson?.chart?.result?.[0];
      if (!result || !Array.isArray(result.timestamp)) {
        return [];
      }

      const quote = result.indicators?.quote?.[0] || {};
      const bars = result.timestamp
        .map((ts, i) => ({
          time: ts * 1000,
          open: quote.open?.[i],
          high: quote.high?.[i],
          low: quote.low?.[i],
          close: quote.close?.[i],
          volume: quote.volume?.[i] || 0
        }))
        .filter((b) => b.open != null && b.close != null);

      if (bars.length > 0) {
        stocksCache.set(cacheKey, { ts: Date.now(), data: bars });
      }
      return bars;
    } catch (err) {
      console.error(`[/api/stocks] ${symbol} hatası:`, err.message);
      return [];
    } finally {
      inFlightStocks.delete(cacheKey);
    }
  })();

  inFlightStocks.set(cacheKey, promise);
  const bars = await promise;
  return res.json(bars);
});

// =========================================================================
// 4. INJECTED SAFE WEBSOCKET GUARD FOR PROXIED /chart/ HTML
// =========================================================================
const INJECTED_CHART_WS_GUARD_SCRIPT = `
<script>
(function () {
  if (window.__CHART_WS_GUARD_INSTALLED__) return;
  window.__CHART_WS_GUARD_INSTALLED__ = true;
  var NativeWS = window.WebSocket;
  if (!NativeWS) return;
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
})();
</script>
`;

// =========================================================================
// 5. BUILT-IN FALLBACK INTERACTIVE CHART ENGINE (IF UPSTREAM PROXY IS DOWN)
// =========================================================================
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

// =========================================================================
// 6. /chart & /chart/* ROUTE (LOCAL -> UPSTREAM DM CHARTS PROXY -> BUILT-IN FALLBACK)
// =========================================================================
async function handleChartRequest(req, res) {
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
          if (html.includes('<head>')) {
            html = html.replace('<head>', `<head>${INJECTED_CHART_WS_GUARD_SCRIPT}`);
          } else {
            html = INJECTED_CHART_WS_GUARD_SCRIPT + html;
          }
          res.removeHeader('X-Frame-Options');
          res.setHeader('Content-Type', 'text/html; charset=utf-8');
          return res.send(html);
        }
        return res.sendFile(localFile);
      }
    }

    // 2. Upstream DM Charts Reverse Proxy (https://dmcharts.com/chart/...)
    const upstreamUrl = `${DM_CHARTS_ORIGIN}${req.originalUrl}`;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 7000);

    const forwardHeaders = {
      'User-Agent': req.headers['user-agent'] || 'Mozilla/5.0',
      'Accept': req.headers['accept'] || '*/*',
      'Accept-Language': req.headers['accept-language'] || 'tr-TR,tr;q=0.9,en-US;q=0.8',
      'Referer': `${DM_CHARTS_ORIGIN}/chart/`
    };

    const upstreamRes = await fetch(upstreamUrl, {
      method: req.method,
      headers: forwardHeaders,
      signal: controller.signal
    });
    clearTimeout(timeout);

    const contentType = upstreamRes.headers.get('content-type') || '';

    // Eğer upstream HTML döndürüyorsa ve 200 OK ise: X-Frame-Options kaldır + Safe WS Guard enjekte et
    if (upstreamRes.ok && contentType.includes('text/html')) {
      let html = await upstreamRes.text();
      if (html.includes('<head>')) {
        html = html.replace('<head>', `<head>${INJECTED_CHART_WS_GUARD_SCRIPT}`);
      } else {
        html = INJECTED_CHART_WS_GUARD_SCRIPT + html;
      }
      res.removeHeader('X-Frame-Options');
      res.setHeader('Content-Type', 'text/html; charset=utf-8');
      return res.status(200).send(html);
    }

    // Eğer JS / CSS / JSON / Font / Asset dosyası ise doğrudan stream/buffer olarak aktar
    if (upstreamRes.ok && !contentType.includes('text/html')) {
      if (contentType) res.setHeader('Content-Type', contentType);
      const cacheCtrl = upstreamRes.headers.get('cache-control');
      if (cacheCtrl) res.setHeader('Cache-Control', cacheCtrl);
      const buf = Buffer.from(await upstreamRes.arrayBuffer());
      return res.status(upstreamRes.status).send(buf);
    }

    // Upstream 404/5xx dönerse veya erişilemezse asla 404 verme; dahili interaktif grafiği döndür
    const fallbackHtml = renderBuiltInFallbackChartHtml(req.query.symbol, req.query.interval || req.query.resolution);
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    return res.status(200).send(fallbackHtml);
  } catch {
    const fallbackHtml = renderBuiltInFallbackChartHtml(req.query.symbol, req.query.interval || req.query.resolution);
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    return res.status(200).send(fallbackHtml);
  }
}

app.all('/chart', handleChartRequest);
app.all('/chart/*', handleChartRequest);

// =========================================================================
// 7. STATIC FILES & ROOT SPA ENTRYPOINT
// =========================================================================
app.use(express.static(path.join(__dirname, 'public')));
app.use(express.static(__dirname));

app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// =========================================================================
// 8. HTTP SERVER & GRACEFUL WEBSOCKET UPGRADE HANDLER
// =========================================================================
const server = http.createServer(app);

server.on('upgrade', (req, socket) => {
  // İstemciden gelen tanımsız /crypto/ws, /forex/ws veya /ws upgrade isteklerinin sunucuyu kilitlemesini önle
  try {
    socket.write(
      'HTTP/1.1 503 Service Unavailable\r\n' +
      'Connection: close\r\n' +
      'Content-Type: text/plain\r\n' +
      'Retry-After: 10\r\n\r\n' +
      'WebSocket stream handled directly via OKX WS v5'
    );
    socket.destroy();
  } catch {}
});

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal Server çalışıyor -> http://localhost:${PORT}`);
  console.log(`DM Charts Route aktif -> /chart/ (Upstream: ${DM_CHARTS_ORIGIN} + Built-in Fallback)`);
});