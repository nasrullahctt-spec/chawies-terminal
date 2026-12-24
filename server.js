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
app.use(express.json({ limit: '1mb' }));

// =============================================================================
// 1. OKX HIZ SINIRI KORUMALI KUYRUK (RATE-LIMIT QUEUE) & ÖNBELLEK (CACHE)
// =============================================================================
const okxMemoryCache = new Map();
const inFlightOkxRequests = new Map();
const OKX_TICKERS_TTL_MS = 15 * 1000; // 15 saniye
const OKX_CANDLES_TTL_MS = 60 * 1000; // 60 saniye
const MAX_OKX_CACHE_ENTRIES = 1500;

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

class ServerOkxQueue {
  constructor({ concurrency = 3, minIntervalMs = 200 } = {}) {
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

const okxQueue = new ServerOkxQueue({ concurrency: 3, minIntervalMs: 200 });

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function fetchOkxUpstreamWithRetry(primaryUrl, fallbackUrl, maxRetries = 3) {
  let attempt = 0;
  let currentUrl = primaryUrl;
  while (attempt <= maxRetries) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 6000);
    try {
      const response = await fetch(currentUrl, {
        signal: controller.signal,
        headers: {
          'Accept': 'application/json',
          'Accept-Language': 'en-US,en;q=0.9',
          'User-Agent': BROWSER_UA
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

// OKX Toplu Ticker Endpoint (Önbellekli & Kuyruklu)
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

// OKX Mum (Candles) Endpoint (Önbellekli & Kuyruklu)
app.get('/api/okx/candles', async (req, res) => {
  const instId = String(req.query.instId || 'BTC-USDT').trim().toUpperCase();
  const bar = String(req.query.bar || '15m').trim();
  const limit = Math.min(300, Math.max(10, parseInt(String(req.query.limit || '150'), 10) || 150));
  const cacheKey = `candles_${instId}_${bar}_${limit}`;
  const cached = okxMemoryCache.get(cacheKey);

  if (cached && Date.now() - cached.ts < OKX_CANDLES_TTL_MS) {
    res.setHeader('X-Cache', 'HIT');
    return res.json(cached.data);
  }
  if (inFlightOkxRequests.has(cacheKey)) {
    const shared = await inFlightOkxRequests.get(cacheKey);
    res.setHeader('X-Cache', 'SHARED');
    return res.json(shared);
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
  try {
    const result = await promise;
    res.setHeader('X-Cache', cached ? 'STALE' : 'MISS');
    return res.json(result);
  } catch {
    return res.json(cached ? cached.data : { code: '0', data: [] });
  }
});

// =============================================================================
// 2. ABD HİSSE SENETLERİ (/api/stocks) ENDPOINT (ALPACA + YAHOO + ÖNBELLEK)
// =============================================================================
const stocksMemoryCache = new Map();
const inFlightStocks = new Map();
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
  if (inFlightStocks.has(cacheKey)) {
    return res.json(await inFlightStocks.get(cacheKey));
  }

  const promise = (async () => {
    try {
      const alpacaKey = process.env.ALPACA_KEY || '';
      const alpacaSecret = process.env.ALPACA_SECRET || '';
      if (alpacaKey && alpacaSecret) {
        const tfMap = { '15m': '15Min', '1h': '1Hour', '1d': '1Day', '1w': '1Week', '1wk': '1Week' };
        const alpacaTf = tfMap[tf] || '15Min';
        const aUrl = `https://data.alpaca.markets/v2/stocks/${encodeURIComponent(symbol)}/bars?timeframe=${encodeURIComponent(alpacaTf)}&limit=300&feed=iex`;
        const aRes = await fetch(aUrl, {
          headers: {
            'APCA-API-KEY-ID': alpacaKey,
            'APCA-API-SECRET-KEY': alpacaSecret
          }
        });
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
              'User-Agent': BROWSER_UA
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
            return bars;
          }
        } catch {
          clearTimeout(timer);
        }
      }
      return cached ? cached.data : [];
    } finally {
      inFlightStocks.delete(cacheKey);
    }
  })();

  inFlightStocks.set(cacheKey, promise);
  const bars = await promise;
  res.setHeader('X-Cache', cached ? 'STALE' : 'MISS');
  return res.json(bars);
});

// =============================================================================
// 3. SEMBOL NORMALİZASYONU (TOKENIZE PARİTELER İÇİN GÜNCELLENDİ)
// =============================================================================
const STANDARD_OKX_X_COINS = new Set([
  'XRP', 'XLM', 'XMR', 'XTZ', 'XAUT', 'XEC', 'XCH', 'XDC', 'XNO', 'XVS', 'XAI', 'XION', 'XTER', 'XPL', 'XETA', 'XPR'
]);

function normalizeDmChartSymbol(rawSymbol) {
  const sym = String(rawSymbol || '').trim().toUpperCase().replace(/\s+/g, '');
  if (!sym) return '';

  // Hem OKX:XCYPHUSDT hem de XCYPH-USDT / OKX:XCYPH-USDT formatlarını yakalayıp XCYPHUSDT yapar
  const match = sym.match(/^(?:OKX:)?(X[A-Z0-9]{2,})[-/]?(USDT|USDC)(?:-(?:SWAP|PERP))?(\.P)?$/);
  if (match) {
    const fullBase = match[1]; // örn: XCYPH, XMINIMAX, XRP
    const quote = match[2];
    const suffix = match[3] || '';
    if (!STANDARD_OKX_X_COINS.has(fullBase)) {
      return `${fullBase}${quote}${suffix}`; // XCYPHUSDT formatına çevir
    }
  }

  // Standart paritelerdeki tireyi temizle (örn: OKX:XRP-USDT -> OKX:XRPUSDT, XRP-USDT -> XRPUSDT)
  return sym.replace(/^((?:OKX:)?[A-Z0-9]{2,})-(USDT|USDC)(\.P)?$/, '$1$2$3');
}

// =============================================================================
// 4. DMCHARTS KARANLIK ARKA PLAN & TICKER KOMUT KÖPRÜSÜ (NATIVE DMCHARTS)
// =============================================================================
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
    // Hem OKX:XCYPHUSDT hem de XCYPH-USDT / OKX:XCYPH-USDT formatlarını XCYPHUSDT yapar
    var m = s.match(/^(?:OKX:)?(X[A-Z0-9]{2,})[-\\/]?(USDT|USDC)(?:-(?:SWAP|PERP))?(\\.P)?$/);
    if (m && !STANDARD_X_COINS[m[1]]) {
      return m[1] + m[2] + (m[3] || '');
    }
    return s.replace(/^((?:OKX:)?[A-Z0-9]{2,})-(USDT|USDC)(\\.P)?$/, '$1$2$3');
  }

  // İstemci tarafında da /alert-relay/state gibi 401 dönen isteklerin yerel çizim/oturum state'ini bozmasını engelle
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

  var currentSym = normalizeDmSymbol(new URLSearchParams(window.location.search).get('symbol') || 'OKX:BTCUSDT');
  var currentRes = new URLSearchParams(window.location.search).get('interval') || '15';
  var symbolRetryTimer = null;
  var resultPollTimer = null;

  // Gerçek fare tıklaması zinciri (Pointer + Mouse + Click) tetikleyici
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

  // Açılan sonuç listesindeki eşleşen satırı DOM'da bul
  function findMatchingResultRow(searchInput, symBtn, targetTicker) {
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
      if (rawText.includes('OKX')) score += 45;
      if (rawText.includes('SPOT')) score += 25;
      if (rawText.includes('KRIPTO') || rawText.includes('CRYPTO')) score += 15;
      if (compactText.indexOf(cleanTarget) === 0) score += 30;
      // En içteki satır elementini (wrapper yerine) seçmek için alan ağırlığı
      score -= (rect.width * rect.height) / 10000;

      if (score > bestScore) {
        bestScore = score;
        bestEl = el;
      }
    }

    return bestEl;
  }

  function applySymbolToDmUi(sym, attempt) {
    var targetTicker = normalizeDmSymbol(sym);
    if (!targetTicker) return false;
    var tryCount = attempt || 0;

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
      return /^[A-Z0-9._:-]{2,24}(\\.P)?$/.test(txt) && txt !== 'Main' && txt !== 'Sor' && txt !== 'Ask';
    });

    if (!symBtn) {
      if (tryCount < 15) {
        symbolRetryTimer = setTimeout(function () {
          applySymbolToDmUi(targetTicker, tryCount + 1);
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
        var matchedRow = findMatchingResultRow(searchInput, symBtn, targetTicker);
        if (matchedRow) {
          triggerRealMouseClick(matchedRow);
          return;
        }

        pollAttempt++;
        if (pollAttempt < maxPollAttempts) {
          resultPollTimer = setTimeout(pollAndSelectResult, 160);
        } else {
          // Son çare fallback olarak Enter tuşu gönder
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
        applySymbolToDmUi(currentSym, 0);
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
    if ((d.type === 'SET_SYMBOL' || d.name === 'set-symbol') && nextSym) {
      currentSym = normalizeDmSymbol(nextSym);
      applySymbolToDmUi(currentSym, 0);
    }
  });
})();
<\/script>
`;

// =============================================================================
// 5. ANA SAYFA VE DMCHARTS PROXY ROTALARI (/chart/, /assets/, /dmx/*, WS)
// =============================================================================
app.get('/', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

app.get('/index.html', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// Cloudflare RUM telemetri isteklerini sessizce karşıla (konsol 404 kirliliğini önler)
app.all('/cdn-cgi/*', (req, res) => {
  res.status(204).end();
});

// /chart/* ve DMCharts'ın kök dizinden çektiği tüm JS/CSS/Asset/API isteklerini proxy'le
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
      'Accept-Language': req.headers['accept-language'] || 'tr-TR,tr;q=0.9,en-US;q=0.8,en;q=0.7',
      'Accept-Encoding': 'identity',
      'Origin': DM_CHARTS_ORIGIN,
      'Referer': `${DM_CHARTS_ORIGIN}/chart/`
    };

    // Çerezleri koru (Oturum ve çizim kayıtlarının aynı origin üzerinde saklanmasını sağlar)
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

    // 401/403 Yönetimi: /alert-relay/state, oturum veya çizim state isteklerinde 401 dönse bile
    // terminal oturumunun veya yerel çizim state'inin sıfırlanmasını önle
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

    // Çerez yanıtlarını güvenli hale getir (Domain/Secure bayraklarını ve oturum silici Max-Age=0 direktiflerini temizle)
    const setCookie = upstreamRes.headers.get('set-cookie');
    if (setCookie && !/max-age=0|expires=thu,\s*01\s*jan\s*1970/i.test(setCookie)) {
      const safeCookie = setCookie.replace(/Domain=[^;]+;?/gi, '').replace(/Secure;/gi, '').replace(/Secure$/gi, '');
      res.setHeader('Set-Cookie', safeCookie);
    }

    // Iframe engelleyici başlıkları temizle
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

// Yerel diskte varsa statik dosyaları sun, yoksa DMCharts asset/API proxy'sine aktar
app.use(express.static(__dirname, { index: false, redirect: false }));
app.all('*', handleDmChartsProxy);

// HTTP & WebSocket sunucusunu başlat (DMCharts WS akışlarını dmcharts.com'a tünelle)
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