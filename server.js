/**
 * CHAWIES PRO Terminal — Unified Backend Server
 * 1. OKX Rate-Limited Queue & In-Memory Cache (/api/okx/tickers, /api/okx/candles, /api/okx/instruments)
 * 2. US Stocks OHLCV Endpoint (/api/stocks)
 * 3. DMCharts Reverse Proxy + SPA Symbol Auto-Injector (https://dmcharts.com)
 */

const express = require('express');
const http = require('http');
const https = require('https');
const path = require('path');
const { createProxyMiddleware, responseInterceptor } = require('http-proxy-middleware');

const app = express();
const PORT = Number(process.env.PORT) || 3000;

// ============================================================================
// 1. UNIVERSAL HTTP JSON FETCHER (NODE 18+ FETCH + HTTPS FALLBACK)
// ============================================================================
function fetchJsonWithTimeout(urlStr, timeoutMs = 7000) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(urlStr);
    const req = https.request(
      {
        hostname: parsed.hostname,
        port: parsed.port || 443,
        path: parsed.pathname + parsed.search,
        method: 'GET',
        headers: {
          'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) CHAWIES-Terminal/1.0',
          'Accept': 'application/json'
        }
      },
      (res) => {
        let raw = '';
        res.setEncoding('utf8');
        res.on('data', (chunk) => {
          raw += chunk;
        });
        res.on('end', () => {
          if (res.statusCode === 429) {
            const err = new Error('HTTP 429 Rate Limited');
            err.status = 429;
            err.retryAfter = Number(res.headers['retry-after'] || 2);
            return reject(err);
          }
          if (res.statusCode < 200 || res.statusCode >= 300) {
            const err = new Error(`HTTP ${res.statusCode}`);
            err.status = res.statusCode;
            return reject(err);
          }
          try {
            resolve(JSON.parse(raw));
          } catch (parseErr) {
            reject(parseErr);
          }
        });
      }
    );

    req.setTimeout(timeoutMs, () => {
      req.destroy(new Error('Request Timeout'));
    });

    req.on('error', (err) => reject(err));
    req.end();
  });
}

// ============================================================================
// 2. OKX PACED QUEUE & IN-MEMORY TTL CACHE (429 RATE-LIMIT PROTECTION)
// ============================================================================
class PacedRequestQueue {
  constructor({ concurrency = 3, minGapMs = 340 } = {}) {
    this.concurrency = concurrency;
    this.minGapMs = minGapMs;
    this.queue = [];
    this.active = 0;
    this.pausedUntil = 0;
  }

  pause(ms) {
    const target = Date.now() + ms;
    if (target > this.pausedUntil) {
      this.pausedUntil = target;
    }
  }

  enqueue(taskFn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ taskFn, resolve, reject });
      this._drain();
    });
  }

  async _drain() {
    if (this.active >= this.concurrency || this.queue.length === 0) return;

    const now = Date.now();
    if (this.pausedUntil > now) {
      setTimeout(() => this._drain(), this.pausedUntil - now);
      return;
    }

    const item = this.queue.shift();
    if (!item) return;

    this.active++;
    try {
      const result = await item.taskFn();
      item.resolve(result);
    } catch (err) {
      item.reject(err);
    } finally {
      setTimeout(() => {
        this.active--;
        this._drain();
      }, this.minGapMs);
    }
  }
}

const okxQueue = new PacedRequestQueue({ concurrency: 3, minGapMs: 340 });
const memoryCache = new Map();
const inFlightRequests = new Map();

function getCachedValue(key) {
  const entry = memoryCache.get(key);
  if (!entry) return null;
  if (Date.now() > entry.expiresAt) {
    memoryCache.delete(key);
    return null;
  }
  return entry.data;
}

function setCachedValue(key, data, ttlMs) {
  memoryCache.set(key, {
    data,
    expiresAt: Date.now() + ttlMs
  });
}

async function fetchOkxEndpointWithFallback(pathAndQuery, maxRetries = 3) {
  const hosts = ['https://www.okx.com', 'https://okx.com'];
  let attempt = 0;

  while (attempt <= maxRetries) {
    const host = hosts[attempt % hosts.length];
    const targetUrl = `${host}${pathAndQuery}`;
    try {
      const json = await fetchJsonWithTimeout(targetUrl, 7000);
      if (json && String(json.code) === '50011') {
        const waitMs = 1000 * Math.pow(2, attempt);
        okxQueue.pause(waitMs);
        attempt++;
        await new Promise((r) => setTimeout(r, waitMs));
        continue;
      }
      return json;
    } catch (err) {
      if (err && err.status === 429) {
        const waitMs = Math.max((err.retryAfter || 2) * 1000, 1200 * Math.pow(2, attempt));
        okxQueue.pause(waitMs);
        attempt++;
        await new Promise((r) => setTimeout(r, waitMs));
        continue;
      }
      if (attempt >= maxRetries) throw err;
      attempt++;
      await new Promise((r) => setTimeout(r, 600 * attempt));
    }
  }
  return null;
}

function runDeduplicatedCachedTask(cacheKey, ttlMs, workerFn) {
  const cached = getCachedValue(cacheKey);
  if (cached) return Promise.resolve(cached);

  if (inFlightRequests.has(cacheKey)) {
    return inFlightRequests.get(cacheKey);
  }

  const promise = okxQueue
    .enqueue(workerFn)
    .then((data) => {
      if (data) {
        setCachedValue(cacheKey, data, ttlMs);
      }
      return data;
    })
    .finally(() => {
      inFlightRequests.delete(cacheKey);
    });

  inFlightRequests.set(cacheKey, promise);
  return promise;
}

// GET /api/okx/tickers?instType=SPOT
app.get('/api/okx/tickers', async (req, res) => {
  const instType = String(req.query.instType || 'SPOT').toUpperCase();
  const cacheKey = `okx:tickers:${instType}`;

  try {
    const data = await runDeduplicatedCachedTask(cacheKey, 15000, () =>
      fetchOkxEndpointWithFallback(`/api/v5/market/tickers?instType=${encodeURIComponent(instType)}`)
    );
    if (!data) {
      return res.status(502).json({ code: '502', msg: 'OKX tickers unavailable', data: [] });
    }
    return res.json(data);
  } catch (err) {
    return res.status(502).json({ code: '502', msg: err.message || 'OKX tickers error', data: [] });
  }
});

// GET /api/okx/candles?instId=BTC-USDT&bar=15m&limit=150
app.get('/api/okx/candles', async (req, res) => {
  const instId = String(req.query.instId || 'BTC-USDT').toUpperCase();
  const bar = String(req.query.bar || '15m');
  const limit = Math.min(300, Math.max(10, Number(req.query.limit) || 150));
  const cacheKey = `okx:candles:${instId}:${bar}:${limit}`;

  try {
    const data = await runDeduplicatedCachedTask(cacheKey, 45000, () =>
      fetchOkxEndpointWithFallback(
        `/api/v5/market/candles?instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`
      )
    );
    if (!data) {
      return res.status(502).json({ code: '502', msg: 'OKX candles unavailable', data: [] });
    }
    return res.json(data);
  } catch (err) {
    return res.status(502).json({ code: '502', msg: err.message || 'OKX candles error', data: [] });
  }
});

// GET /api/okx/instruments?instType=SWAP
app.get('/api/okx/instruments', async (req, res) => {
  const instType = String(req.query.instType || 'SWAP').toUpperCase();
  const cacheKey = `okx:instruments:${instType}`;

  try {
    const data = await runDeduplicatedCachedTask(cacheKey, 10 * 60 * 1000, () =>
      fetchOkxEndpointWithFallback(`/api/v5/public/instruments?instType=${encodeURIComponent(instType)}`)
    );
    return res.json(data || { code: '0', data: [] });
  } catch (err) {
    return res.status(502).json({ code: '502', msg: err.message || 'OKX instruments error', data: [] });
  }
});

// ============================================================================
// 3. US STOCKS OHLCV ENDPOINT (/api/stocks?symbol=NVDA&tf=15m)
// ============================================================================
app.get('/api/stocks', async (req, res) => {
  const symbol = String(req.query.symbol || 'NVDA').trim().toUpperCase();
  const tf = String(req.query.tf || '15m').toLowerCase();
  const isDaily = tf === '1d' || tf === 'd';
  const interval = isDaily ? '1d' : '15m';
  const range = isDaily ? '6mo' : '1mo';
  const cacheKey = `stocks:${symbol}:${interval}`;

  const cached = getCachedValue(cacheKey);
  if (cached) {
    return res.json(cached);
  }

  try {
    const yahooUrl = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(
      symbol
    )}?interval=${interval}&range=${range}&includePrePost=false`;
    const json = await fetchJsonWithTimeout(yahooUrl, 6500);
    const result = json && json.chart && json.chart.result && json.chart.result[0];

    if (!result || !Array.isArray(result.timestamp) || !result.indicators || !result.indicators.quote) {
      return res.status(404).json([]);
    }

    const timestamps = result.timestamp;
    const quote = result.indicators.quote[0] || {};
    const bars = [];

    for (let i = 0; i < timestamps.length; i++) {
      const o = Number(quote.open && quote.open[i]);
      const h = Number(quote.high && quote.high[i]);
      const l = Number(quote.low && quote.low[i]);
      const c = Number(quote.close && quote.close[i]);
      const v = Number((quote.volume && quote.volume[i]) || 0);
      if (!isNaN(o) && !isNaN(h) && !isNaN(l) && !isNaN(c) && c > 0) {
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
      setCachedValue(cacheKey, bars, 60000);
    }
    return res.json(bars);
  } catch (err) {
    return res.status(502).json([]);
  }
});

// ============================================================================
// 4. SERVE TERMINAL ENTRY (index.html) ON EXACT ROOT / & /index.html
// ============================================================================
app.get(['/', '/index.html'], (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

// ============================================================================
// 5. DMCHARTS REVERSE PROXY + SPA SYMBOL & TIMEFRAME AUTO-INJECTION SCRIPT
// ============================================================================
const DMCHARTS_INJECTED_SCRIPT = `
<script id="chawies-dmcharts-bridge">
(function () {
  if (window.__CHAWIES_DM_BRIDGE_ACTIVE) return;
  window.__CHAWIES_DM_BRIDGE_ACTIVE = true;

  function parseTargetFromLocationOrPayload(rawSymInput, rawTfInput) {
    var params = new URLSearchParams(window.location.search || '');
    var rawSymbol = String(rawSymInput || params.get('symbol') || '').trim();
    var rawTf = String(rawTfInput || params.get('interval') || params.get('resolution') || params.get('tf') || '').trim();

    if (!rawSymbol) return null;

    var exchange = '';
    var ticker = rawSymbol;
    if (rawSymbol.indexOf(':') !== -1) {
      var parts = rawSymbol.split(':');
      exchange = parts[0].trim().toUpperCase();
      ticker = parts.slice(1).join(':').trim().toUpperCase();
    } else {
      ticker = rawSymbol.toUpperCase();
    }

    // Örn: OKX:XCYPHUSDT -> fullPair: XCYPHUSDT, baseAsset: XCYPH (baştaki X asla silinmez!)
    var fullPair = ticker.replace(/\\.P$/i, '').replace(/-SWAP$/i, '').replace(/-/g, '');
    var baseAsset = fullPair.replace(/USDT$/i, '').replace(/USDC$/i, '');
    if (!baseAsset) baseAsset = fullPair;

    var tfSeconds = null;
    if (rawTf) {
      if (rawTf === '1D' || rawTf === 'D') tfSeconds = 86400;
      else if (rawTf === '1W' || rawTf === 'W') tfSeconds = 604800;
      else if (rawTf === '1M' || rawTf === 'M') tfSeconds = 2592000;
      else if (/^\\d+$/.test(rawTf)) {
        var n = parseInt(rawTf, 10);
        // 15 -> 900 sn, 90 -> 5400 sn; eğer zaten >= 300 ise saniye olarak koru
        tfSeconds = n >= 300 ? n : n * 60;
      } else {
        var m = rawTf.toLowerCase().match(/^(\\d+)(m|h|d|w)$/);
        if (m) {
          var v = parseInt(m[1], 10);
          var u = m[2];
          tfSeconds = u === 'm' ? v * 60 : u === 'h' ? v * 3600 : u === 'd' ? v * 86400 : v * 604800;
        }
      }
    }

    return {
      rawSymbol: rawSymbol,
      exchange: exchange || 'OKX',
      fullPair: fullPair,
      baseAsset: baseAsset,
      assetLower: baseAsset.toLowerCase(),
      pairLower: fullPair.toLowerCase(),
      rawTf: rawTf,
      tfSeconds: tfSeconds
    };
  }

  // 1) SPA Bundle Çalışmadan Önce localStorage Kayıtlarını Güncelle
  function syncStorageWithTarget(target) {
    if (!target) return;
    try {
      var keys = Object.keys(localStorage);
      for (var i = 0; i < keys.length; i++) {
        var k = keys[i];
        var val = localStorage.getItem(k);
        if (!val) continue;

        // JSON store (Zustand / Redux / Vela state) varsa içindeki sembol/asset alanlarını güncelle
        if (val.charAt(0) === '{') {
          try {
            var parsed = JSON.parse(val);
            var mutated = false;
            var updateObj = function (obj) {
              if (!obj || typeof obj !== 'object') return;
              if (typeof obj.asset === 'string') { obj.asset = target.assetLower; mutated = true; }
              if (typeof obj.selectedAsset === 'string') { obj.selectedAsset = target.assetLower; mutated = true; }
              if (typeof obj.activeAsset === 'string') { obj.activeAsset = target.assetLower; mutated = true; }
              if (typeof obj.pair === 'string') { obj.pair = target.pairLower; mutated = true; }
              if (typeof obj.symbol === 'string') {
                obj.symbol = obj.symbol.indexOf(':') !== -1 ? target.rawSymbol : target.fullPair;
                mutated = true;
              }
              if (target.tfSeconds && typeof obj.tf === 'number') { obj.tf = target.tfSeconds; mutated = true; }
              if (target.tfSeconds && typeof obj.tf === 'string' && /^\\d+$/.test(obj.tf)) { obj.tf = String(target.tfSeconds); mutated = true; }
              if (target.rawTf && typeof obj.interval === 'string') { obj.interval = target.rawTf; mutated = true; }
              if (target.rawTf && typeof obj.resolution === 'string') { obj.resolution = target.rawTf; mutated = true; }
            };
            updateObj(parsed);
            if (parsed.state) updateObj(parsed.state);
            if (mutated) {
              localStorage.setItem(k, JSON.stringify(parsed));
            }
          } catch (e) {}
          continue;
        }

        if (/^(vela|dm|chart|selected|active|current|last).*(asset|coin|base)$/i.test(k)) {
          localStorage.setItem(k, target.assetLower);
        } else if (/^(vela|dm|chart|selected|active|current|last|tv).*(symbol|pair|ticker)$/i.test(k)) {
          localStorage.setItem(k, val.indexOf(':') !== -1 ? target.rawSymbol : target.fullPair);
        } else if (target.tfSeconds && /^(vela|dm|chart|selected|active|current|last).*(tf|timeframe)$/i.test(k)) {
          localStorage.setItem(k, String(target.tfSeconds));
        } else if (target.rawTf && (k.indexOf('lastUsedTimeBasedResolution') !== -1 || /\\.resolution$/i.test(k))) {
          localStorage.setItem(k, target.rawTf);
        }
      }

      // Yaygın Vela / DMCharts anahtarlarını da yaz
      localStorage.setItem('vela_asset', target.assetLower);
      localStorage.setItem('vela_pair', target.pairLower);
      localStorage.setItem('dm_asset', target.assetLower);
      localStorage.setItem('dm_symbol', target.rawSymbol);
      if (target.tfSeconds) {
        localStorage.setItem('vela_tf', String(target.tfSeconds));
        localStorage.setItem('dm_tf', String(target.tfSeconds));
      }
    } catch (e) {}
  }

  function setReactInputValue(inputEl, text) {
    if (!inputEl) return;
    try {
      inputEl.focus();
      var setter = Object.getOwnPropertyDescriptor(window.HTMLInputElement.prototype, 'value').set;
      if (setter) {
        setter.call(inputEl, text);
      } else {
        inputEl.value = text;
      }
      inputEl.dispatchEvent(new Event('input', { bubbles: true }));
      inputEl.dispatchEvent(new Event('change', { bubbles: true }));
    } catch (e) {
      inputEl.value = text;
    }
  }

  function isElementVisible(el) {
    if (!el || !el.getBoundingClientRect) return false;
    var r = el.getBoundingClientRect();
    return r.width > 0 && r.height > 0;
  }

  function findVisibleSearchInput() {
    var inputs = Array.prototype.slice.call(document.querySelectorAll('input'));
    for (var i = 0; i < inputs.length; i++) {
      var inp = inputs[i];
      var type = (inp.type || 'text').toLowerCase();
      if ((type === 'text' || type === 'search' || type === '') && isElementVisible(inp)) {
        return inp;
      }
    }
    return null;
  }

  function findSymbolTriggerButton() {
    var candidates = Array.prototype.slice.call(
      document.querySelectorAll('button, [role="button"], [data-testid*="symbol"], [class*="symbol"]')
    );
    var best = null;
    for (var i = 0; i < candidates.length; i++) {
      var el = candidates[i];
      if (!isElementVisible(el)) continue;
      var rect = el.getBoundingClientRect();
      // Üst araç çubuğundaki (ilk 72px) sembol seçici butonunu hedefle
      if (rect.top > 72 || rect.left > 420) continue;
      var txt = (el.innerText || el.textContent || '').trim().toUpperCase();
      if (!txt || txt.length > 28) continue;
      if (
        txt.indexOf('USDT') !== -1 ||
        txt.indexOf('USD') !== -1 ||
        txt.indexOf('/') !== -1 ||
        txt.indexOf('SEARCH') !== -1 ||
        txt.indexOf('BTC') !== -1 ||
        /^[A-Z0-9]{2,12}$/.test(txt)
      ) {
        best = el;
        break;
      }
    }
    return best;
  }

  function clickMatchingSearchResult(target) {
    var wantFull = target.fullPair.toUpperCase();
    var wantBase = target.baseAsset.toUpperCase();
    var wantSlash = wantBase + '/USDT';

    var items = Array.prototype.slice.call(
      document.querySelectorAll('[role="option"], [role="menuitem"], li, tr, [data-symbol], [class*="item"], [class*="row"], button, div')
    );

    var exactMatch = null;
    var baseMatch = null;

    for (var i = 0; i < items.length; i++) {
      var el = items[i];
      if (!isElementVisible(el)) continue;
      if (el.tagName === 'INPUT') continue;
      var rect = el.getBoundingClientRect();
      if (rect.height < 18 || rect.height > 90 || rect.width < 60) continue;

      var txt = (el.innerText || el.textContent || '').trim().toUpperCase();
      if (!txt || txt.length > 120) continue;

      if (txt.indexOf(wantFull) !== -1 || txt.indexOf(wantSlash) !== -1) {
        if (!exactMatch || (target.exchange && txt.indexOf(target.exchange) !== -1)) {
          exactMatch = el;
        }
      } else if (
        txt === wantBase ||
        txt.indexOf(wantBase + ' ') === 0 ||
        txt.indexOf(wantBase + '\\n') === 0 ||
        txt.indexOf(wantBase + '/') === 0
      ) {
        if (!baseMatch) baseMatch = el;
      }
    }

    var chosen = exactMatch || baseMatch;
    if (chosen) {
      chosen.dispatchEvent(new MouseEvent('mousedown', { bubbles: true }));
      chosen.click();
      return true;
    }
    return false;
  }

  // 2) DOM Yüklendikten Sonra Sembol Arama Kutusunu Programatik Tetikle
  var activeAutomationTimer = null;
  function triggerDomSymbolSelection(target) {
    if (!target) return;
    if (activeAutomationTimer) {
      clearTimeout(activeAutomationTimer);
      activeAutomationTimer = null;
    }

    var attempts = 0;
    var maxAttempts = 22;
    var usedFallbackQuery = false;

    function step() {
      attempts++;
      if (attempts > maxAttempts) return;

      // Sayfa başlığında veya üst barda hedef sembol zaten seçiliyse dur
      var headerText = '';
      var topEls = document.querySelectorAll('header, nav, [class*="header"], [class*="toolbar"]');
      for (var h = 0; h < topEls.length; h++) {
        headerText += ' ' + (topEls[h].innerText || '').toUpperCase();
      }
      if (
        headerText.indexOf(target.fullPair) !== -1 ||
        headerText.indexOf(target.baseAsset + '/USDT') !== -1
      ) {
        return;
      }

      var searchInput = findVisibleSearchInput();
      if (!searchInput) {
        var triggerBtn = findSymbolTriggerButton();
        if (triggerBtn) {
          triggerBtn.click();
        }
        activeAutomationTimer = setTimeout(step, 260);
        return;
      }

      var queryToType = usedFallbackQuery ? target.baseAsset : target.fullPair;
      if (searchInput.value.toUpperCase() !== queryToType) {
        setReactInputValue(searchInput, queryToType);
        activeAutomationTimer = setTimeout(step, 380);
        return;
      }

      var selected = clickMatchingSearchResult(target);
      if (selected) {
        return;
      }

      if (!usedFallbackQuery && target.baseAsset !== target.fullPair) {
        usedFallbackQuery = true;
        setReactInputValue(searchInput, target.baseAsset);
        activeAutomationTimer = setTimeout(step, 380);
        return;
      }

      // Son çare: Enter tuşu gönder
      searchInput.dispatchEvent(new KeyboardEvent('keydown', { key: 'Enter', code: 'Enter', keyCode: 13, bubbles: true }));
      activeAutomationTimer = setTimeout(step, 400);
    }

    activeAutomationTimer = setTimeout(step, 350);
  }

  var initialTarget = parseTargetFromLocationOrPayload();
  if (initialTarget) {
    syncStorageWithTarget(initialTarget);
    if (document.readyState === 'loading') {
      document.addEventListener('DOMContentLoaded', function () {
        triggerDomSymbolSelection(initialTarget);
      });
    } else {
      triggerDomSymbolSelection(initialTarget);
    }
  }

  // Üst pencereden (index.html) gelen anlık postMessage sembol değişimlerini de yakala
  window.addEventListener('message', function (event) {
    var d = event && event.data;
    if (!d || typeof d !== 'object') return;
    if (d.type === 'SET_SYMBOL' || d.type === 'SET_ASSET') {
      var nextTarget = parseTargetFromLocationOrPayload(
        d.symbol || d.pair || d.asset,
        d.interval || d.resolution || d.tf
      );
      if (nextTarget) {
        syncStorageWithTarget(nextTarget);
        triggerDomSymbolSelection(nextTarget);
      }
    }
  });
})();
</script>
`;

let hpmMajorVersion = 2;
try {
  const hpmPkg = require('http-proxy-middleware/package.json');
  hpmMajorVersion = parseInt(String(hpmPkg.version || '2').split('.')[0], 10) || 2;
} catch {}

const handleProxyResponse = responseInterceptor(async (responseBuffer, proxyRes, req, res) => {
  delete proxyRes.headers['x-frame-options'];
  delete proxyRes.headers['content-security-policy'];
  delete proxyRes.headers['content-security-policy-report-only'];
  delete proxyRes.headers['cross-origin-embedder-policy'];
  delete proxyRes.headers['cross-origin-opener-policy'];

  const contentType = String(proxyRes.headers['content-type'] || '').toLowerCase();
  if (!contentType.includes('text/html')) {
    return responseBuffer;
  }

  let html = responseBuffer.toString('utf8');
  if (/<\/body>/i.test(html)) {
    html = html.replace(/<\/body>/i, `${DMCHARTS_INJECTED_SCRIPT}\n</body>`);
  } else {
    html += `\n${DMCHARTS_INJECTED_SCRIPT}`;
  }
  return html;
});

function handleProxyError(err, req, res) {
  if (res && typeof res.writeHead === 'function' && !res.headersSent) {
    res.writeHead(502, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(`DMCharts Proxy Error: ${err && err.message ? err.message : 'Bad Gateway'}`);
  }
}

const dmProxyOptions = {
  target: 'https://dmcharts.com',
  changeOrigin: true,
  ws: true,
  secure: true,
  selfHandleResponse: true,
  pathRewrite: {
    '^/chart': ''
  }
};

if (hpmMajorVersion >= 3) {
  dmProxyOptions.on = {
    proxyRes: handleProxyResponse,
    error: handleProxyError
  };
} else {
  dmProxyOptions.onProxyRes = handleProxyResponse;
  dmProxyOptions.onError = handleProxyError;
}

const dmProxy = createProxyMiddleware(dmProxyOptions);

app.use('/chart', dmProxy);
app.use('/', dmProxy);

const server = http.createServer(app);
server.on('upgrade', dmProxy.upgrade);

server.listen(PORT, () => {
  console.log(`CHAWIES PRO Terminal & DMCharts Proxy running on http://localhost:${PORT}`);
});