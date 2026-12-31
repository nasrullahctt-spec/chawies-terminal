/* ============================================================================
 * CHAWIES PRO TERMINAL — BACKTEST & LIVE TRADE JOURNAL + 300+ ANALYTICS MODULE
 * Self-contained modular engine:
 *  - IndexedDB storage (`chawies_journal_db`, partitioned by currentUser.uid)
 *  - Client-side Canvas image compression (max 1400px, WebP/JPEG q=0.78)
 *  - Optional server JSON backup sync (/api/journal) + Export/Import JSON/CSV/PDF
 *  - Friction Cost Engine (Commission, Spread, Overnight & Friday 3x Swap)
 *  - 10-second Quick Trade Entry Drawer (Alt+J & +J triggers)
 *  - Full-screen 300+ Trade Analytics Dashboard (KPIs, Gross vs Net SVG Equity,
 *    Bullet Analytics, MFE Fixed TP Simulator, Asset/Session/MMB Matrices,
 *    100k Prop Stress Simulator, Sortable History Table & Image Lightbox)
 * ============================================================================ */
(function () {
  'use strict';

  if (window.__CHAWIES_JOURNAL_LOADED__) return;
  window.__CHAWIES_JOURNAL_LOADED__ = true;

  // ===========================================================================
  // 1. CONSTANTS & DEFAULT COST PROFILES
  // ===========================================================================
  const DB_NAME = 'chawies_journal_db';
  const DB_VERSION = 1;
  const STORE_TRADES = 'trades';
  const STORE_META = 'meta';

  const QUICK_SYMBOLS = ['XAUUSD', 'US100', 'BTC-USDT'];
  const MMB_STAGES = ['MMB1', 'MMB2', 'MMB3', 'MMB4', 'ACCMB'];
  const BULLET_TYPES = ['Bullet 1', 'Bullet 2', 'Bullet 3', 'Stack'];
  const SESSIONS = ['Asia', 'London', 'NY'];
  const RISK_PRESETS = [0.125, 0.2, 0.25, 0.5];
  const REALIZED_R_PRESETS = [-1, 0, 1, 2, 5, 7, 10];
  const MFE_R_PRESETS = [0, 1, 2, 3, 5, 7, 10];
  const QUICK_TAGS = [
    'A+ Setup',
    'Clean Flush',
    'Major Flush',
    'True Momentum',
    'Low ATR',
    'Chasing',
    'News Spike',
    'Early Exit',
    'HTF Aligned'
  ];
  const FIXED_TP_LEVELS = [2, 3, 4, 5, 6, 7, 10];
  const TARGET_TRADE_GOAL = 300;

  const DEFAULT_SETTINGS = {
    accountSize: 100000,
    useDefaultStopFallback: true,
    profiles: {
      XAUUSD: {
        label: 'XAUUSD (Gold)',
        contractSize: 100, // 100 oz / lot
        commissionType: 'pct_notional', // 0.002% round-trip (~$8.50/lot at $4250)
        commissionPct: 0.002,
        commissionPerLot: 8.5,
        spread: 0.35, // $0.35/oz
        swapType: 'points_per_lot', // -89.1 pts/lot -> $89.10/lot/night ($1/pt/lot)
        swapValue: -89.1,
        pointValuePerLot: 1.0,
        fridayMultiplier: 3,
        defaultStop: 5.0,
        refPrice: 4250
      },
      US100: {
        label: 'US100 / NAS100',
        contractSize: 1, // $1 / pt / lot
        commissionType: 'per_lot',
        commissionPct: 0,
        commissionPerLot: 0,
        spread: 1.8, // 1.8 pts
        swapType: 'usd_per_lot', // -$3.50 / lot / night
        swapValue: -3.5,
        pointValuePerLot: 1.0,
        fridayMultiplier: 3,
        defaultStop: 25.0,
        refPrice: 21500
      },
      'BTC-USDT': {
        label: 'BTC-USDT',
        contractSize: 1, // 1 BTC
        commissionType: 'pct_notional', // 0.08% round-trip taker
        commissionPct: 0.08,
        commissionPerLot: 0,
        spread: 5.0, // $5
        swapType: 'pct_notional_daily', // 0.03%/day (3x 0.01% funding)
        swapValue: -0.03,
        pointValuePerLot: 1.0,
        fridayMultiplier: 1, // crypto 24/7 no 3x Friday swap by default
        defaultStop: 450.0,
        refPrice: 95000
      },
      OTHER: {
        label: 'Other Instruments',
        contractSize: 1,
        commissionType: 'pct_notional',
        commissionPct: 0.04,
        commissionPerLot: 0,
        spread: 0,
        swapType: 'usd_per_lot',
        swapValue: 0,
        pointValuePerLot: 1.0,
        fridayMultiplier: 3,
        defaultStop: 1.0,
        refPrice: 100
      }
    }
  };

  // ===========================================================================
  // 2. MODULE STATE
  // ===========================================================================
  const jState = {
    uid: 'local_guest',
    db: null,
    trades: [],
    settings: deepClone(DEFAULT_SETTINGS),
    prefs: {
      lastMode: 'BACKTEST',
      lastSymbol: 'XAUUSD',
      lastDate: '',
      lastRiskPct: 0.125,
      lastSession: 'NY',
      lastMmb: 'MMB1',
      lastBullet: 'Bullet 1'
    },
    drawerOpen: false,
    reportOpen: false,
    lightboxTradeId: null,
    activeReportTab: 'overview', // overview | history | settings
    editingTradeId: null,
    draftImageDataUrl: '',
    draftImageInfo: '',
    draftTags: [],
    equityUnit: 'R', // 'R' | 'USD'
    mfeMissMode: 'realized', // 'realized' | 'stop'
    filters: {
      mode: 'ALL',
      symbol: 'ALL',
      session: 'ALL',
      mmb: 'ALL',
      dateFrom: '',
      dateTo: '',
      search: ''
    },
    historySort: {
      col: 'date',
      dir: 'desc'
    },
    propSim: {
      accountSize: 100000,
      profitTargetPct: 8,
      maxDailyDdPct: 5,
      maxTotalDdPct: 10,
      riskPerBulletPct: 0.125
    }
  };

  // ===========================================================================
  // 3. UTILITIES & TERMINAL BRIDGE HELPERS
  // ===========================================================================
  function deepClone(obj) {
    return JSON.parse(JSON.stringify(obj));
  }

  function esc(str) {
    return String(str ?? '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function getBridge() {
    return window.__CHAWIES_TERMINAL_BRIDGE__ || null;
  }

  function notify(msg, type = 'info') {
    const b = getBridge();
    if (b && typeof b.showToast === 'function') {
      b.showToast(msg, type);
    } else if (typeof window.showToast === 'function') {
      window.showToast(msg, type);
    }
  }

  async function confirmAction(opts) {
    const b = getBridge();
    if (b && typeof b.openCustomDialog === 'function') {
      return await b.openCustomDialog(opts);
    }
    return window.confirm(opts.desc || opts.title || 'Are you sure?');
  }

  function getActiveUid() {
    const b = getBridge();
    const u = b && typeof b.getCurrentUser === 'function' ? b.getCurrentUser() : null;
    if (u && u.uid) return String(u.uid);
    if (window.Clerk && window.Clerk.user && window.Clerk.user.id) {
      return String(window.Clerk.user.id);
    }
    return jState.uid || 'local_guest';
  }

  function canonicalSymbol(raw) {
    const s = String(raw || '').trim().toUpperCase().replace(/\s+/g, '');
    if (!s) return 'XAUUSD';
    const stripped = s.replace(/^(OANDA:|FOREXCOM:|BINANCE:|OKX:|NASDAQ:|NYSE:|TVC:)/, '');
    if (stripped === 'NAS100' || stripped === 'NDX' || stripped === 'NSXUSD' || stripped === 'USTEC') return 'US100';
    if (stripped === 'GOLD' || stripped === 'XAU/USD') return 'XAUUSD';
    if (stripped === 'BTCUSDT' || stripped === 'BTC/USDT' || stripped === 'BTCUSD') return 'BTC-USDT';
    if (stripped.endsWith('/USDT')) return stripped.replace('/USDT', '-USDT');
    return stripped;
  }

  function getCostProfileKey(symbol) {
    const canon = canonicalSymbol(symbol);
    if (canon === 'XAUUSD') return 'XAUUSD';
    if (canon === 'US100' || canon === 'NAS100') return 'US100';
    if (canon === 'BTC-USDT' || canon === 'BTCUSDT' || canon === 'BTCUSD') return 'BTC-USDT';
    return 'OTHER';
  }

  function getMergedSettings(raw) {
    const base = deepClone(DEFAULT_SETTINGS);
    if (!raw || typeof raw !== 'object') return base;
    if (Number(raw.accountSize) > 0) base.accountSize = Number(raw.accountSize);
    if (typeof raw.useDefaultStopFallback === 'boolean') {
      base.useDefaultStopFallback = raw.useDefaultStopFallback;
    }
    if (raw.profiles && typeof raw.profiles === 'object') {
      Object.keys(base.profiles).forEach((k) => {
        if (raw.profiles[k] && typeof raw.profiles[k] === 'object') {
          base.profiles[k] = { ...base.profiles[k], ...raw.profiles[k] };
        }
      });
    }
    return base;
  }

  function nowLocalDateTimeInput() {
    const d = new Date();
    const pad = (n) => String(n).padStart(2, '0');
    return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
  }

  function formatDisplayDate(dtStr) {
    if (!dtStr) return '—';
    return String(dtStr).replace('T', ' ').slice(0, 16);
  }

  function fmtR(val, withSign = true) {
    const n = Number(val || 0);
    if (!isFinite(n)) return '0.00R';
    const sign = withSign && n > 0 ? '+' : '';
    return `${sign}${n.toFixed(2)}R`;
  }

  function fmtUsd(val, withSign = true) {
    const n = Number(val || 0);
    if (!isFinite(n)) return '$0';
    const abs = Math.abs(n);
    const sign = n < 0 ? '-' : (withSign && n > 0 ? '+' : '');
    return `${sign}$${abs.toLocaleString('en-US', { minimumFractionDigits: abs < 100 ? 2 : 0, maximumFractionDigits: abs < 100 ? 2 : 0 })}`;
  }

  function fmtPct(val, decimals = 1, withSign = false) {
    const n = Number(val || 0);
    if (!isFinite(n)) return '0.0%';
    const sign = withSign && n > 0 ? '+' : '';
    return `${sign}${n.toFixed(decimals)}%`;
  }

  function getTerminalContext(overrideSymbol = null, overridePaneIdx = null) {
    const b = getBridge();
    const st = b && typeof b.getState === 'function' ? b.getState() : null;
    let sym = overrideSymbol;
    if (!sym && overridePaneIdx !== null && st && Array.isArray(st.chartPanes) && st.chartPanes[overridePaneIdx]) {
      sym = st.chartPanes[overridePaneIdx].symbol;
    }
    if (!sym && st) sym = st.selectedSymbol;
    sym = canonicalSymbol(sym || jState.prefs.lastSymbol || 'XAUUSD');

    const horizon = (st && st.activeHorizon) || 'M';
    const hObj = (st && st.horizons && st.horizons[horizon]) || { e: '15m', v: '90m', c: '15h' };
    const tfStack = `${hObj.e} / ${hObj.v} / ${hObj.c}`;
    const direction = (st && st.direction) || 'LONG';

    let price = 0;
    if (b && typeof b.findAsset === 'function') {
      const asset = b.findAsset(overrideSymbol || sym) || b.findAsset(sym);
      if (asset && Number(asset.price) > 0) price = Number(asset.price);
    }
    if (!price) {
      const hdrPrice = document.getElementById('header-active-price');
      if (hdrPrice && !overrideSymbol) {
        const parsed = parseFloat(String(hdrPrice.textContent || '').replace(/,/g, ''));
        if (isFinite(parsed) && parsed > 0) price = parsed;
      }
    }

    return { symbol: sym, horizon, tfStack, direction, price };
  }

  // ===========================================================================
  // 4. FRICTION COST ENGINE (COMMISSION, SPREAD, OVERNIGHT & FRIDAY 3X SWAP)
  // ===========================================================================
  function computeTradeMetrics(trade, settingsOverride = null) {
    const settings = settingsOverride || jState.settings;
    const accountSize = Number(settings.accountSize) > 0 ? Number(settings.accountSize) : 100000;
    const riskPct = Number(trade.riskPct) > 0 ? Number(trade.riskPct) : 0.125;
    const riskUsd = accountSize * (riskPct / 100);

    const profileKey = getCostProfileKey(trade.symbol);
    const prof = (settings.profiles && settings.profiles[profileKey]) || DEFAULT_SETTINGS.profiles.OTHER;

    const contractSize = Math.max(0.000001, Number(prof.contractSize) || 1);
    const rawStop = Number(trade.stopDistance);
    const hasExplicitStop = isFinite(rawStop) && rawStop > 0;
    const stopDistance = hasExplicitStop
      ? rawStop
      : (settings.useDefaultStopFallback && Number(prof.defaultStop) > 0 ? Number(prof.defaultStop) : 0);

    const entryPrice = Number(trade.entryPrice) > 0 ? Number(trade.entryPrice) : (Number(prof.refPrice) || 0);
    const lots = stopDistance > 0 ? riskUsd / (stopDistance * contractSize) : 0;
    const notionalUsd = lots * contractSize * entryPrice;

    // 1) Spread cost
    const spreadCostUsd = lots > 0 ? Math.max(0, Number(prof.spread) || 0) * contractSize * lots : 0;

    // 2) Commission cost (round-trip)
    let commissionUsd = 0;
    if (lots > 0) {
      if (prof.commissionType === 'pct_notional') {
        const pct = Math.max(0, Number(prof.commissionPct) || 0);
        if (notionalUsd > 0) {
          commissionUsd = notionalUsd * (pct / 100);
        } else if (Number(prof.commissionPerLot) > 0) {
          commissionUsd = lots * Number(prof.commissionPerLot);
        }
      } else {
        commissionUsd = lots * Math.max(0, Number(prof.commissionPerLot) || 0);
      }
    }

    // 3) Overnight Swap / Funding cost
    const rawNights = Math.max(0, parseInt(trade.swapNights || 0, 10) || 0);
    const friday3x = !!trade.fridayTripleSwap;
    const fridayMult = Math.max(1, Number(prof.fridayMultiplier) || 3);
    const effectiveNights = rawNights > 0
      ? (friday3x ? rawNights + (fridayMult - 1) : rawNights)
      : (friday3x ? fridayMult : 0);

    let swapCostUsd = 0;
    if (lots > 0 && effectiveNights > 0) {
      const sv = Number(prof.swapValue) || 0;
      if (prof.swapType === 'points_per_lot') {
        // Negative swapValue = cost to trader; positive = credit
        const perLotNight = (-sv) * (Number(prof.pointValuePerLot) || 1);
        swapCostUsd = perLotNight * lots * effectiveNights;
      } else if (prof.swapType === 'usd_per_lot') {
        swapCostUsd = (-sv) * lots * effectiveNights;
      } else if (prof.swapType === 'pct_notional_daily') {
        swapCostUsd = notionalUsd * ((-sv) / 100) * effectiveNights;
      }
    }

    const totalFrictionUsd = spreadCostUsd + commissionUsd + swapCostUsd;
    const frictionR = riskUsd > 0 ? totalFrictionUsd / riskUsd : 0;

    const grossR = isFinite(Number(trade.realizedR)) ? Number(trade.realizedR) : 0;
    const mfeR = isFinite(Number(trade.mfeR)) ? Math.max(0, Number(trade.mfeR)) : Math.max(0, grossR);
    const netR = grossR - frictionR;
    const grossUsd = grossR * riskUsd;
    const netUsd = grossUsd - totalFrictionUsd;

    return {
      profileKey,
      accountSize,
      riskPct,
      riskUsd,
      stopDistance,
      isEstimatedStop: !hasExplicitStop && stopDistance > 0,
      lots,
      notionalUsd,
      spreadCostUsd,
      commissionUsd,
      swapCostUsd,
      effectiveNights,
      totalFrictionUsd,
      frictionR,
      grossR,
      mfeR,
      netR,
      grossUsd,
      netUsd
    };
  }

  // ===========================================================================
  // 5. INDEXEDDB STORAGE + OPTIONAL SERVER BACKUP (/api/journal)
  // ===========================================================================
  function openJournalDb() {
    if (jState.db) return Promise.resolve(jState.db);
    return new Promise((resolve, reject) => {
      if (!window.indexedDB) {
        return reject(new Error('IndexedDB not supported'));
      }
      const req = indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = function (e) {
        const db = e.target.result;
        if (!db.objectStoreNames.contains(STORE_TRADES)) {
          const store = db.createObjectStore(STORE_TRADES, { keyPath: 'id' });
          store.createIndex('uid', 'uid', { unique: false });
          store.createIndex('date', 'date', { unique: false });
          store.createIndex('symbol', 'symbol', { unique: false });
          store.createIndex('mode', 'mode', { unique: false });
        }
        if (!db.objectStoreNames.contains(STORE_META)) {
          db.createObjectStore(STORE_META, { keyPath: 'key' });
        }
      };
      req.onsuccess = function (e) {
        jState.db = e.target.result;
        resolve(jState.db);
      };
      req.onerror = function () {
        reject(req.error || new Error('Failed to open IndexedDB'));
      };
    });
  }

  async function idbGetTradesByUid(uid) {
    try {
      const db = await openJournalDb();
      return await new Promise((resolve, reject) => {
        const tx = db.transaction(STORE_TRADES, 'readonly');
        const idx = tx.objectStore(STORE_TRADES).index('uid');
        const req = idx.getAll(uid);
        req.onsuccess = () => resolve(Array.isArray(req.result) ? req.result : []);
        req.onerror = () => reject(req.error);
      });
    } catch {
      return [];
    }
  }

  async function idbPutTrade(trade) {
    const db = await openJournalDb();
    return await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_TRADES, 'readwrite');
      tx.objectStore(STORE_TRADES).put(trade);
      tx.oncomplete = () => resolve(true);
      tx.onerror = () => reject(tx.error);
    });
  }

  async function idbPutManyTrades(trades) {
    const db = await openJournalDb();
    return await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_TRADES, 'readwrite');
      const store = tx.objectStore(STORE_TRADES);
      trades.forEach((t) => store.put(t));
      tx.oncomplete = () => resolve(true);
      tx.onerror = () => reject(tx.error);
    });
  }

  async function idbDeleteTrade(id) {
    const db = await openJournalDb();
    return await new Promise((resolve, reject) => {
      const tx = db.transaction(STORE_TRADES, 'readwrite');
      tx.objectStore(STORE_TRADES).delete(id);
      tx.oncomplete = () => resolve(true);
      tx.onerror = () => reject(tx.error);
    });
  }

  async function idbGetMeta(key) {
    try {
      const db = await openJournalDb();
      return await new Promise((resolve) => {
        const tx = db.transaction(STORE_META, 'readonly');
        const req = tx.objectStore(STORE_META).get(key);
        req.onsuccess = () => resolve(req.result ? req.result.value : null);
        req.onerror = () => resolve(null);
      });
    } catch {
      return null;
    }
  }

  async function idbPutMeta(key, value) {
    try {
      const db = await openJournalDb();
      return await new Promise((resolve) => {
        const tx = db.transaction(STORE_META, 'readwrite');
        tx.objectStore(STORE_META).put({ key, value });
        tx.oncomplete = () => resolve(true);
        tx.onerror = () => resolve(false);
      });
    } catch {
      return false;
    }
  }

  function sortTradesChrono(list) {
    return list.slice().sort((a, b) => {
      const da = String(a.date || '');
      const db = String(b.date || '');
      if (da !== db) return da < db ? -1 : 1;
      return Number(a.createdAt || 0) - Number(b.createdAt || 0);
    });
  }

  async function syncBackupWithServer(action, payload) {
    try {
      const uid = jState.uid;
      if (!uid) return null;
      if (action === 'pull') {
        const res = await fetch(`/api/journal?uid=${encodeURIComponent(uid)}`, { cache: 'no-store' });
        if (!res.ok) return null;
        return await res.json();
      }
      if (action === 'saveTrade') {
        await fetch('/api/journal', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ uid, trade: payload })
        });
      } else if (action === 'updateTrade') {
        await fetch(`/api/journal/${encodeURIComponent(payload.id)}`, {
          method: 'PUT',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ uid, trade: payload })
        });
      } else if (action === 'deleteTrade') {
        await fetch(`/api/journal/${encodeURIComponent(payload)}?uid=${encodeURIComponent(uid)}`, {
          method: 'DELETE'
        });
      } else if (action === 'pushAll') {
        await fetch('/api/journal', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({
            uid,
            trades: jState.trades,
            settings: jState.settings,
            mode: 'merge'
          })
        });
      } else if (action === 'saveSettings') {
        await fetch('/api/journal', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ uid, settings: jState.settings })
        });
      }
    } catch {
      // Non-blocking: IndexedDB is primary source of truth
    }
    return null;
  }

  async function loadUserJournal(uid) {
    jState.uid = String(uid || 'local_guest');
    const [localTrades, savedSettings, savedPrefs] = await Promise.all([
      idbGetTradesByUid(jState.uid),
      idbGetMeta(`settings_${jState.uid}`),
      idbGetMeta(`prefs_${jState.uid}`)
    ]);

    jState.trades = sortTradesChrono(localTrades);
    jState.settings = getMergedSettings(savedSettings);
    if (savedPrefs && typeof savedPrefs === 'object') {
      jState.prefs = { ...jState.prefs, ...savedPrefs };
    }
    jState.propSim.accountSize = jState.settings.accountSize;

    updateHeaderBadge();
    if (jState.reportOpen) renderReportDashboard();

    // Background merge with server optional backup (non-destructive)
    const serverData = await syncBackupWithServer('pull');
    if (serverData && serverData.ok) {
      let changed = false;
      const byId = new Map(jState.trades.map((t) => [t.id, t]));
      const toWrite = [];

      if (Array.isArray(serverData.trades) && serverData.trades.length > 0) {
        serverData.trades.forEach((st) => {
          if (!st || !st.id) return;
          const normalized = { ...st, uid: jState.uid };
          const existing = byId.get(normalized.id);
          if (!existing || Number(normalized.updatedAt || 0) > Number(existing.updatedAt || 0)) {
            byId.set(normalized.id, normalized);
            toWrite.push(normalized);
            changed = true;
          }
        });
      }

      if (toWrite.length > 0) {
        await idbPutManyTrades(toWrite);
        jState.trades = sortTradesChrono(Array.from(byId.values()));
      }

      if (!savedSettings && serverData.settings) {
        jState.settings = getMergedSettings(serverData.settings);
        await idbPutMeta(`settings_${jState.uid}`, jState.settings);
        changed = true;
      }

      // If local had trades not on server (e.g. after ephemeral server restart), push them back
      if (jState.trades.length > (serverData.trades?.length || 0)) {
        syncBackupWithServer('pushAll');
      }

      if (changed) {
        updateHeaderBadge();
        if (jState.reportOpen) renderReportDashboard();
      }
    }
  }

  // ===========================================================================
  // 6. CLIENT-SIDE CANVAS IMAGE COMPRESSION (MAX 1400PX, WEBP/JPEG 0.78)
  // ===========================================================================
  function compressImageFileOrBlob(blob) {
    return new Promise((resolve, reject) => {
      if (!blob || !blob.type || !blob.type.startsWith('image/')) {
        return reject(new Error('Not a valid image file'));
      }
      const reader = new FileReader();
      reader.onerror = () => reject(new Error('Failed to read image'));
      reader.onload = () => {
        const img = new Image();
        img.onerror = () => reject(new Error('Failed to decode image'));
        img.onload = () => {
          try {
            const maxW = 1400;
            let w = img.naturalWidth || img.width;
            let h = img.naturalHeight || img.height;
            if (w > maxW) {
              h = Math.round((h * maxW) / w);
              w = maxW;
            }
            const canvas = document.createElement('canvas');
            canvas.width = w;
            canvas.height = h;
            const ctx = canvas.getContext('2d');
            ctx.fillStyle = '#0b0e14';
            ctx.fillRect(0, 0, w, h);
            ctx.drawImage(img, 0, 0, w, h);

            let out = canvas.toDataURL('image/webp', 0.78);
            if (!out || !out.startsWith('data:image/webp')) {
              out = canvas.toDataURL('image/jpeg', 0.78);
            }
            const origKb = Math.max(1, Math.round((blob.size || 0) / 1024));
            const outKb = Math.max(1, Math.round((out.length * 0.75) / 1024));
            resolve({
              dataUrl: out,
              info: `${w}×${h} · ${origKb}KB → ${outKb}KB`
            });
          } catch (err) {
            reject(err);
          }
        };
        img.src = reader.result;
      };
      reader.readAsDataURL(blob);
    });
  }

  // ===========================================================================
  // 7. ANALYTICS ENGINE (KPIs, EQUITY, BULLETS, MFE SIM, MATRICES, PROP SIM)
  // ===========================================================================
  function getFilteredTrades() {
    const f = jState.filters;
    return jState.trades.filter((t) => {
      if (f.mode !== 'ALL' && t.mode !== f.mode) return false;
      if (f.symbol !== 'ALL' && canonicalSymbol(t.symbol) !== f.symbol) return false;
      if (f.session !== 'ALL' && t.session !== f.session) return false;
      if (f.mmb !== 'ALL' && t.mmbStage !== f.mmb) return false;
      const dOnly = String(t.date || '').slice(0, 10);
      if (f.dateFrom && dOnly && dOnly < f.dateFrom) return false;
      if (f.dateTo && dOnly && dOnly > f.dateTo) return false;
      if (f.search) {
        const q = f.search.toLowerCase();
        const hay = `${t.symbol} ${t.mmbStage} ${t.bulletType} ${t.session} ${t.notes || ''} ${(t.tags || []).join(' ')} ${t.tfStack || ''}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }

  function computeAnalytics(rawTrades) {
    const chrono = sortTradesChrono(rawTrades);
    const enriched = chrono.map((t, idx) => ({
      trade: t,
      index: idx + 1,
      m: computeTradeMetrics(t)
    }));

    const total = enriched.length;
    let wins = 0;
    let losses = 0;
    let bes = 0;

    let sumGrossR = 0;
    let sumNetR = 0;
    let sumFrictionR = 0;
    let sumGrossUsd = 0;
    let sumNetUsd = 0;
    let sumFrictionUsd = 0;

    let sumWinGrossR = 0;
    let sumLossGrossR = 0;
    let sumWinNetR = 0;
    let sumLossNetR = 0;
    let sumMfeR = 0;

    let curLossStreak = 0;
    let maxLossStreak = 0;

    let cumGrossR = 0;
    let cumNetR = 0;
    let cumGrossUsd = 0;
    let cumNetUsd = 0;
    let peakNetR = 0;
    let maxDdR = 0;
    let peakNetUsd = 0;
    let maxDdUsd = 0;

    const equityPoints = [{
      index: 0,
      date: '',
      symbol: 'Start',
      cumGrossR: 0,
      cumNetR: 0,
      cumGrossUsd: 0,
      cumNetUsd: 0,
      trade: null,
      m: null
    }];

    enriched.forEach((row) => {
      const { grossR, netR, frictionR, grossUsd, netUsd, totalFrictionUsd, mfeR } = row.m;
      sumGrossR += grossR;
      sumNetR += netR;
      sumFrictionR += frictionR;
      sumGrossUsd += grossUsd;
      sumNetUsd += netUsd;
      sumFrictionUsd += totalFrictionUsd;
      sumMfeR += mfeR;

      if (grossR > 0.0001) {
        wins++;
        sumWinGrossR += grossR;
        sumWinNetR += Math.max(0, netR);
        curLossStreak = 0;
      } else if (grossR < -0.0001) {
        losses++;
        sumLossGrossR += Math.abs(grossR);
        sumLossNetR += Math.abs(Math.min(0, netR));
        curLossStreak++;
        if (curLossStreak > maxLossStreak) maxLossStreak = curLossStreak;
      } else {
        bes++;
        if (netR < 0) sumLossNetR += Math.abs(netR);
        curLossStreak = 0;
      }

      cumGrossR += grossR;
      cumNetR += netR;
      cumGrossUsd += grossUsd;
      cumNetUsd += netUsd;

      if (cumNetR > peakNetR) peakNetR = cumNetR;
      const ddR = peakNetR - cumNetR;
      if (ddR > maxDdR) maxDdR = ddR;

      if (cumNetUsd > peakNetUsd) peakNetUsd = cumNetUsd;
      const ddUsd = peakNetUsd - cumNetUsd;
      if (ddUsd > maxDdUsd) maxDdUsd = ddUsd;

      equityPoints.push({
        index: row.index,
        date: row.trade.date,
        symbol: canonicalSymbol(row.trade.symbol),
        cumGrossR,
        cumNetR,
        cumGrossUsd,
        cumNetUsd,
        trade: row.trade,
        m: row.m
      });
    });

    const nonBe = wins + losses;
    const wrExBe = nonBe > 0 ? (wins / nonBe) * 100 : 0;
    const wrIncBe = total > 0 ? (wins / total) * 100 : 0;

    const avgWinGrossR = wins > 0 ? sumWinGrossR / wins : 0;
    const avgLossGrossR = losses > 0 ? sumLossGrossR / losses : 0;
    const avgWinNetR = wins > 0 ? sumWinNetR / wins : 0;
    const avgLossNetR = losses > 0 ? sumLossNetR / losses : 0;

    const evGrossR = total > 0 ? sumGrossR / total : 0;
    const evNetR = total > 0 ? sumNetR / total : 0;
    const avgMfeR = total > 0 ? sumMfeR / total : 0;

    const pfGross = sumLossGrossR > 0 ? sumWinGrossR / sumLossGrossR : (sumWinGrossR > 0 ? Infinity : 0);
    const pfNet = sumLossNetR > 0 ? sumWinNetR / sumLossNetR : (sumWinNetR > 0 ? Infinity : 0);

    const accSize = jState.settings.accountSize || 100000;
    const netReturnPct = accSize > 0 ? (sumNetUsd / accSize) * 100 : 0;
    const grossReturnPct = accSize > 0 ? (sumGrossUsd / accSize) * 100 : 0;
    const maxDdPct = accSize > 0 ? (maxDdUsd / accSize) * 100 : 0;

    // Group helper
    function buildGroupBreakdown(keys, keyFn) {
      const map = new Map();
      keys.forEach((k) => map.set(k, { key: k, count: 0, wins: 0, losses: 0, bes: 0, grossR: 0, netR: 0, mfeSum: 0 }));
      enriched.forEach((row) => {
        const k = keyFn(row.trade);
        if (!map.has(k)) {
          map.set(k, { key: k, count: 0, wins: 0, losses: 0, bes: 0, grossR: 0, netR: 0, mfeSum: 0 });
        }
        const g = map.get(k);
        g.count++;
        if (row.m.grossR > 0.0001) g.wins++;
        else if (row.m.grossR < -0.0001) g.losses++;
        else g.bes++;
        g.grossR += row.m.grossR;
        g.netR += row.m.netR;
        g.mfeSum += row.m.mfeR;
      });
      return Array.from(map.values()).map((g) => ({
        ...g,
        wrExBe: (g.wins + g.losses) > 0 ? (g.wins / (g.wins + g.losses)) * 100 : 0,
        wrIncBe: g.count > 0 ? (g.wins / g.count) * 100 : 0,
        evNetR: g.count > 0 ? g.netR / g.count : 0,
        avgMfe: g.count > 0 ? g.mfeSum / g.count : 0
      }));
    }

    const byBullet = buildGroupBreakdown(BULLET_TYPES, (t) => t.bulletType || 'Bullet 1');
    const bySymbol = buildGroupBreakdown(QUICK_SYMBOLS, (t) => canonicalSymbol(t.symbol));
    const bySession = buildGroupBreakdown(SESSIONS, (t) => t.session || 'NY');
    const byMmb = buildGroupBreakdown(MMB_STAGES, (t) => t.mmbStage || 'MMB1');

    // Bullet insight
    let bulletInsight = 'Log at least 2 trades to generate bullet-level insights.';
    if (total >= 2) {
      const b3 = byBullet.find((x) => x.key === 'Bullet 3');
      const st = byBullet.find((x) => x.key === 'Stack');
      const activeBullets = byBullet.filter((x) => x.count > 0);
      const worstNeg = activeBullets.filter((x) => x.netR < -0.05).sort((a, b) => a.netR - b.netR)[0];
      const bestPos = activeBullets.slice().sort((a, b) => b.evNetR - a.evNetR)[0];

      if (b3 && b3.count > 0 && b3.netR < -0.05) {
        bulletInsight = `Bullet 3 is down ${fmtR(b3.netR)} total (${b3.count} trades, WR ${fmtPct(b3.wrExBe)}); capping at 2 bullets improves Net R by +${Math.abs(b3.netR).toFixed(2)}R.`;
      } else if (st && st.count > 0 && st.netR < -0.05) {
        bulletInsight = `Stack (Add-on) is down ${fmtR(st.netR)} total (${st.count} trades); skipping add-ons improves Net R by +${Math.abs(st.netR).toFixed(2)}R.`;
      } else if (worstNeg) {
        bulletInsight = `${worstNeg.key} is down ${fmtR(worstNeg.netR)} total (${worstNeg.count} trades); filtering this entry type improves Net R by +${Math.abs(worstNeg.netR).toFixed(2)}R.`;
      } else if (bestPos) {
        bulletInsight = `Top-performing entry type is ${bestPos.key}: ${fmtR(bestPos.netR)} total across ${bestPos.count} trades (${fmtR(bestPos.evNetR)} avg Net EV).`;
      }
    }

    // MFE Fixed TP Simulator
    const missAsStop = jState.mfeMissMode === 'stop';
    const mfeSims = FIXED_TP_LEVELS.map((targetR) => {
      let hits = 0;
      let simGrossR = 0;
      let simNetR = 0;
      enriched.forEach((row) => {
        if (row.m.mfeR >= targetR) {
          hits++;
          simGrossR += targetR;
          simNetR += (targetR - row.m.frictionR);
        } else if (missAsStop) {
          simGrossR += -1;
          simNetR += (-1 - row.m.frictionR);
        } else {
          simGrossR += row.m.grossR;
          simNetR += row.m.netR;
        }
      });
      const simWr = total > 0 ? (hits / total) * 100 : 0;
      const simEv = total > 0 ? simNetR / total : 0;
      return {
        targetR,
        hits,
        wr: simWr,
        grossR: simGrossR,
        netR: simNetR,
        evNetR: simEv,
        deltaVsActual: simNetR - sumNetR
      };
    });

    let bestMfeSim = null;
    if (total > 0 && mfeSims.length > 0) {
      bestMfeSim = mfeSims.reduce((best, cur) => (cur.netR > best.netR ? cur : best), mfeSims[0]);
    }

    // 100k Prop Account Stress Simulator
    const prop = computePropSimulation(enriched, jState.propSim, evNetR);

    return {
      enriched,
      total,
      wins,
      losses,
      bes,
      wrExBe,
      wrIncBe,
      avgWinGrossR,
      avgLossGrossR,
      avgWinNetR,
      avgLossNetR,
      evGrossR,
      evNetR,
      avgMfeR,
      pfGross,
      pfNet,
      sumGrossR,
      sumNetR,
      sumFrictionR,
      sumGrossUsd,
      sumNetUsd,
      sumFrictionUsd,
      grossReturnPct,
      netReturnPct,
      maxLossStreak,
      maxDdR,
      maxDdUsd,
      maxDdPct,
      equityPoints,
      byBullet,
      bySymbol,
      bySession,
      byMmb,
      bulletInsight,
      mfeSims,
      bestMfeSim,
      prop
    };
  }

  function computePropSimulation(enriched, cfg, evNetR) {
    const startBal = Math.max(1000, Number(cfg.accountSize) || 100000);
    const targetPct = Math.max(0.5, Number(cfg.profitTargetPct) || 8);
    const maxDailyPct = Math.max(0.5, Number(cfg.maxDailyDdPct) || 5);
    const maxTotalPct = Math.max(1, Number(cfg.maxTotalDdPct) || 10);
    const riskPct = Math.max(0.01, Number(cfg.riskPerBulletPct) || 0.125);

    const targetUsd = startBal * (targetPct / 100);
    const maxDailyUsd = startBal * (maxDailyPct / 100);
    const maxTotalUsd = startBal * (maxTotalPct / 100);
    const riskPerTradeUsd = startBal * (riskPct / 100);

    let balance = startBal;
    let peakBalance = startBal;
    let worstTotalDdUsd = 0;
    let worstDailyDdUsd = 0;

    let currentDay = null;
    let dayStartBalance = startBal;
    let dayMinBalance = startBal;

    let targetReachedAt = null;
    let breachedDailyAt = null;
    let breachedTotalAt = null;

    enriched.forEach((row, i) => {
      const tradeNo = i + 1;
      const dayKey = String(row.trade.date || '').slice(0, 10) || `day_${tradeNo}`;
      if (dayKey !== currentDay) {
        currentDay = dayKey;
        dayStartBalance = balance;
        dayMinBalance = balance;
      }

      // Scale trade netR by selected prop risk per bullet
      const pnlUsd = row.m.netR * riskPerTradeUsd;
      balance += pnlUsd;

      if (balance > peakBalance) peakBalance = balance;
      if (balance < dayMinBalance) dayMinBalance = balance;

      const totalDdFromStart = Math.max(0, startBal - balance);
      const totalDdFromPeak = Math.max(0, peakBalance - balance);
      const effectiveTotalDd = Math.max(totalDdFromStart, totalDdFromPeak);
      if (effectiveTotalDd > worstTotalDdUsd) worstTotalDdUsd = effectiveTotalDd;

      const dailyDd = Math.max(0, dayStartBalance - balance);
      if (dailyDd > worstDailyDdUsd) worstDailyDdUsd = dailyDd;

      if (breachedDailyAt === null && dailyDd >= maxDailyUsd) {
        breachedDailyAt = tradeNo;
      }
      if (breachedTotalAt === null && totalDdFromStart >= maxTotalUsd) {
        breachedTotalAt = tradeNo;
      }
      if (targetReachedAt === null && (balance - startBal) >= targetUsd && breachedDailyAt === null && breachedTotalAt === null) {
        targetReachedAt = tradeNo;
      }
    });

    const worstTotalDdPct = (worstTotalDdUsd / startBal) * 100;
    const worstDailyDdPct = (worstDailyDdUsd / startBal) * 100;
    const finalReturnPct = ((balance - startBal) / startBal) * 100;

    const failed = breachedDailyAt !== null || breachedTotalAt !== null;
    const passed = !failed && targetReachedAt !== null;
    const status = failed ? 'FAIL' : (passed ? 'PASS' : 'IN PROGRESS');

    // Projected trades needed to hit profit target based on Net EV
    const targetRNeeded = targetPct / riskPct;
    const estTradesToTarget = evNetR > 0.001 ? Math.ceil(targetRNeeded / evNetR) : null;

    return {
      startBal,
      balance,
      finalReturnPct,
      targetPct,
      maxDailyPct,
      maxTotalPct,
      riskPct,
      riskPerTradeUsd,
      worstTotalDdUsd,
      worstTotalDdPct,
      worstDailyDdUsd,
      worstDailyDdPct,
      targetReachedAt,
      breachedDailyAt,
      breachedTotalAt,
      estTradesToTarget,
      status
    };
  }

  // ===========================================================================
  // 8. SVG EQUITY CURVE RENDERER (GROSS DASHED VS NET SOLID + INTERACTIVE HOVER)
  // ===========================================================================
  function buildEquitySvg(points, unit) {
    if (!points || points.length <= 1) {
      return `
        <div class="h-[220px] flex items-center justify-center text-xs text-ziks-muted font-mono border border-dashed border-ziks-border rounded-[3px] bg-ziks-bg/50">
          Log at least 1 trade to render the equity curve
        </div>
      `;
    }

    const W = 920;
    const H = 235;
    const padL = 56;
    const padR = 16;
    const padT = 16;
    const padB = 26;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;

    const getGross = (p) => (unit === 'USD' ? p.cumGrossUsd : p.cumGrossR);
    const getNet = (p) => (unit === 'USD' ? p.cumNetUsd : p.cumNetR);

    let minY = 0;
    let maxY = 0;
    points.forEach((p) => {
      const g = getGross(p);
      const n = getNet(p);
      if (g < minY) minY = g;
      if (n < minY) minY = n;
      if (g > maxY) maxY = g;
      if (n > maxY) maxY = n;
    });
    const spanY = Math.max(unit === 'USD' ? 100 : 1, maxY - minY);
    minY -= spanY * 0.1;
    maxY += spanY * 0.1;

    const maxIdx = Math.max(1, points.length - 1);
    const xOf = (i) => padL + (i / maxIdx) * plotW;
    const yOf = (v) => padT + ((maxY - v) / (maxY - minY)) * plotH;

    const grossPath = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(i).toFixed(1)},${yOf(getGross(p)).toFixed(1)}`).join(' ');
    const netPath = points.map((p, i) => `${i === 0 ? 'M' : 'L'}${xOf(i).toFixed(1)},${yOf(getNet(p)).toFixed(1)}`).join(' ');

    const zeroY = yOf(0);
    const lastNet = getNet(points[points.length - 1]);
    const netColor = lastNet >= 0 ? '#089981' : '#f23645';
    const areaPath = `${netPath} L${xOf(maxIdx).toFixed(1)},${zeroY.toFixed(1)} L${xOf(0).toFixed(1)},${zeroY.toFixed(1)} Z`;

    // Y grid ticks (5 ticks)
    const yTicks = [];
    for (let i = 0; i <= 4; i++) {
      const val = minY + ((maxY - minY) * i) / 4;
      const y = yOf(val);
      const lbl = unit === 'USD' ? fmtUsd(val, true) : `${val >= 0 ? '+' : ''}${val.toFixed(1)}R`;
      yTicks.push(`
        <line x1="${padL}" y1="${y.toFixed(1)}" x2="${W - padR}" y2="${y.toFixed(1)}" stroke="#1e2433" stroke-width="1" />
        <text x="${padL - 6}" y="${(y + 3).toFixed(1)}" text-anchor="end" fill="#788195" font-size="10" font-family="JetBrains Mono, monospace">${lbl}</text>
      `);
    }

    // X ticks
    const xTickStep = Math.max(1, Math.ceil(maxIdx / 6));
    const xTicks = [];
    for (let i = 0; i <= maxIdx; i += xTickStep) {
      xTicks.push(`<text x="${xOf(i).toFixed(1)}" y="${H - 7}" text-anchor="middle" fill="#788195" font-size="10" font-family="JetBrains Mono, monospace">#${i}</text>`);
    }

    // Interactive invisible hit zones
    const hitCircles = points.slice(1).map((p, idx) => {
      const i = idx + 1;
      const cx = xOf(i).toFixed(1);
      const cy = yOf(getNet(p)).toFixed(1);
      return `<circle cx="${cx}" cy="${cy}" r="6" fill="transparent" class="chj-eq-dot cursor-crosshair" data-eq-idx="${i}" />`;
    }).join('');

    return `
      <div class="relative w-full select-none" id="chj-equity-wrap">
        <svg viewBox="0 0 ${W} ${H}" class="w-full h-[235px] block overflow-visible" preserveAspectRatio="none">
          <defs>
            <linearGradient id="chjNetAreaGrad" x1="0" y1="0" x2="0" y2="1">
              <stop offset="0%" stop-color="${netColor}" stop-opacity="0.22" />
              <stop offset="100%" stop-color="${netColor}" stop-opacity="0.01" />
            </linearGradient>
          </defs>
          ${yTicks.join('')}
          <line x1="${padL}" y1="${zeroY.toFixed(1)}" x2="${W - padR}" y2="${zeroY.toFixed(1)}" stroke="#2a3246" stroke-width="1.2" stroke-dasharray="3,3" />
          <path d="${areaPath}" fill="url(#chjNetAreaGrad)" />
          <path d="${grossPath}" fill="none" stroke="#699bff" stroke-opacity="0.55" stroke-width="1.6" stroke-dasharray="5,4" />
          <path d="${netPath}" fill="none" stroke="${netColor}" stroke-width="2.2" />
          ${xTicks.join('')}
          <line id="chj-eq-vline" x1="0" y1="${padT}" x2="0" y2="${H - padB}" stroke="#788195" stroke-dasharray="2,2" stroke-width="1" style="display:none;" />
          <circle id="chj-eq-marker-gross" cx="0" cy="0" r="3.5" fill="#699bff" stroke="#0b0e14" stroke-width="1.5" style="display:none;" />
          <circle id="chj-eq-marker-net" cx="0" cy="0" r="4.5" fill="${netColor}" stroke="#ffffff" stroke-width="1.5" style="display:none;" />
          ${hitCircles}
        </svg>
        <div id="chj-eq-tooltip" class="hidden pointer-events-none absolute top-2 right-2 z-20 bg-[#171c29]/95 border border-[#2a3246] rounded-[3px] px-2.5 py-2 text-[10px] font-mono shadow-2xl min-w-[210px]"></div>
      </div>
    `;
  }

  function bindEquityTooltip(points, unit) {
    const wrap = document.getElementById('chj-equity-wrap');
    const tip = document.getElementById('chj-eq-tooltip');
    const vline = document.getElementById('chj-eq-vline');
    const mGross = document.getElementById('chj-eq-marker-gross');
    const mNet = document.getElementById('chj-eq-marker-net');
    if (!wrap || !tip || !points || points.length <= 1) return;

    const svg = wrap.querySelector('svg');
    if (!svg) return;

    const W = 920;
    const H = 235;
    const padL = 56;
    const padR = 16;
    const padT = 16;
    const padB = 26;
    const plotW = W - padL - padR;
    const plotH = H - padT - padB;
    const getGross = (p) => (unit === 'USD' ? p.cumGrossUsd : p.cumGrossR);
    const getNet = (p) => (unit === 'USD' ? p.cumNetUsd : p.cumNetR);

    let minY = 0;
    let maxY = 0;
    points.forEach((p) => {
      minY = Math.min(minY, getGross(p), getNet(p));
      maxY = Math.max(maxY, getGross(p), getNet(p));
    });
    const spanY = Math.max(unit === 'USD' ? 100 : 1, maxY - minY);
    minY -= spanY * 0.1;
    maxY += spanY * 0.1;

    const maxIdx = Math.max(1, points.length - 1);
    const xOf = (i) => padL + (i / maxIdx) * plotW;
    const yOf = (v) => padT + ((maxY - v) / (maxY - minY)) * plotH;

    svg.addEventListener('mousemove', (e) => {
      const rect = svg.getBoundingClientRect();
      if (!rect.width) return;
      const relX = ((e.clientX - rect.left) / rect.width) * W;
      const ratio = Math.max(0, Math.min(1, (relX - padL) / plotW));
      const idx = Math.max(1, Math.min(maxIdx, Math.round(ratio * maxIdx)));
      const pt = points[idx];
      if (!pt || !pt.trade) return;

      const cx = xOf(idx);
      const gy = yOf(getGross(pt));
      const ny = yOf(getNet(pt));

      if (vline) {
        vline.setAttribute('x1', cx.toFixed(1));
        vline.setAttribute('x2', cx.toFixed(1));
        vline.style.display = 'block';
      }
      if (mGross) {
        mGross.setAttribute('cx', cx.toFixed(1));
        mGross.setAttribute('cy', gy.toFixed(1));
        mGross.style.display = 'block';
      }
      if (mNet) {
        mNet.setAttribute('cx', cx.toFixed(1));
        mNet.setAttribute('cy', ny.toFixed(1));
        mNet.style.display = 'block';
      }

      const t = pt.trade;
      const m = pt.m;
      tip.innerHTML = `
        <div class="flex items-center justify-between gap-2 pb-1 mb-1 border-b border-[#1e2433]">
          <span class="font-bold text-white">#${pt.index} · ${esc(pt.symbol)}</span>
          <span class="text-[9px] px-1 rounded-[2px] ${t.direction === 'LONG' ? 'bg-[#089981]/20 text-[#34d399]' : 'bg-[#f23645]/20 text-[#f23645]'}">${esc(t.direction)}</span>
        </div>
        <div class="text-[9px] text-ziks-muted mb-1">${esc(formatDisplayDate(t.date))} · ${esc(t.mmbStage)} · ${esc(t.bulletType)} · ${esc(t.session)}</div>
        <div class="grid grid-cols-2 gap-x-3 gap-y-0.5 tabular-nums">
          <span class="text-ziks-muted">Trade Gross:</span><span class="text-right text-[#699bff]">${fmtR(m.grossR)}</span>
          <span class="text-ziks-muted">Friction:</span><span class="text-right text-amber-300">-${m.frictionR.toFixed(2)}R (${fmtUsd(-m.totalFrictionUsd, true)})</span>
          <span class="text-ziks-muted">Trade Net:</span><span class="text-right font-bold ${m.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]'}">${fmtR(m.netR)}</span>
          <span class="text-ziks-muted">Cum. Gross:</span><span class="text-right text-[#699bff]">${unit === 'USD' ? fmtUsd(pt.cumGrossUsd) : fmtR(pt.cumGrossR)}</span>
          <span class="text-ziks-muted">Cum. Net:</span><span class="text-right font-bold text-white">${unit === 'USD' ? fmtUsd(pt.cumNetUsd) : fmtR(pt.cumNetR)}</span>
        </div>
      `;
      tip.classList.remove('hidden');
    });

    svg.addEventListener('mouseleave', () => {
      tip.classList.add('hidden');
      if (vline) vline.style.display = 'none';
      if (mGross) mGross.style.display = 'none';
      if (mNet) mNet.style.display = 'none';
    });
  }

  // ===========================================================================
  // 9. DOM INJECTION: STYLES, DRAWER, REPORT DASHBOARD & LIGHTBOX
  // ===========================================================================
  function injectJournalStyles() {
    if (document.getElementById('chawies-journal-styles')) return;
    const style = document.createElement('style');
    style.id = 'chawies-journal-styles';
    style.textContent = `
      .chj-chip {
        padding: 3px 8px;
        border-radius: 3px;
        border: 1px solid #1e2433;
        background: #0b0e14;
        color: #848e9c;
        font-family: 'JetBrains Mono', monospace;
        font-size: 10px;
        font-weight: 600;
        cursor: pointer;
        transition: all 0.12s ease;
        user-select: none;
      }
      .chj-chip:hover { border-color: #2a3246; color: #ffffff; background: #1c2232; }
      .chj-chip.active { background: #2962ff; border-color: #2962ff; color: #ffffff; }
      .chj-chip.active-bull { background: #089981; border-color: #089981; color: #ffffff; }
      .chj-chip.active-bear { background: #f23645; border-color: #f23645; color: #ffffff; }
      .chj-chip.active-amber { background: rgba(245, 158, 11, 0.22); border-color: #f59e0b; color: #fcd34d; }
      .chj-input {
        background: #0b0e14;
        border: 1px solid #1e2433;
        border-radius: 3px;
        color: #ffffff;
        font-family: 'JetBrains Mono', monospace;
        font-size: 11px;
        padding: 4px 8px;
        outline: none;
        width: 100%;
      }
      .chj-input:focus { border-color: #2962ff; }
      .chj-label {
        font-family: 'JetBrains Mono', monospace;
        font-size: 9px;
        font-weight: 700;
        letter-spacing: 0.06em;
        text-transform: uppercase;
        color: #788195;
        margin-bottom: 4px;
        display: block;
      }
      .chj-card {
        background: #11151f;
        border: 1px solid #1e2433;
        border-radius: 3px;
      }
      @media print {
        html, body {
          position: static !important;
          height: auto !important;
          max-height: none !important;
          overflow: visible !important;
          background: #0b0e14 !important;
          color: #d1d4dc !important;
          -webkit-print-color-adjust: exact !important;
          print-color-adjust: exact !important;
        }
        #app-shell, #chj-drawer-backdrop, #chj-lightbox-modal, #toast-container, #clerk-auth-box {
          display: none !important;
        }
        #chj-report-modal {
          position: static !important;
          display: block !important;
          height: auto !important;
          overflow: visible !important;
          background: #0b0e14 !important;
        }
        #chj-report-scroll {
          overflow: visible !important;
          height: auto !important;
          max-height: none !important;
        }
        .chj-no-print { display: none !important; }
      }
    `;
    document.head.appendChild(style);
  }

  function ensureJournalModalsDOM() {
    injectJournalStyles();
    if (document.getElementById('chj-drawer-backdrop')) return;

    const root = document.createElement('div');
    root.id = 'chawies-journal-root';
    root.className = 'select-text';
    root.innerHTML = `
      <!-- Hidden JSON Import File Input -->
      <input type="file" id="chj-import-json-input" accept=".json,application/json" class="hidden" />

      <!-- ================================================================= -->
      <!-- 1. QUICK TRADE ENTRY DRAWER (ALT+J / +J / + JOURNAL)              -->
      <!-- ================================================================= -->
      <div id="chj-drawer-backdrop" class="hidden fixed inset-0 z-[90] bg-black/65 backdrop-blur-[2px] flex justify-end">
        <div id="chj-drawer-panel" class="w-full max-w-[500px] h-full bg-[#11151f] border-l border-[#2a3246] shadow-2xl flex flex-col overflow-hidden">
          <!-- Drawer Header -->
          <div class="h-[42px] px-3.5 bg-[#0b0e14] border-b border-[#1e2433] flex items-center justify-between shrink-0">
            <div class="flex items-center gap-2">
              <span class="px-1.5 py-0.5 rounded-[3px] bg-[#2962ff]/20 border border-[#2962ff]/40 font-mono text-[10px] font-bold text-[#699bff]" id="chj-drawer-badge">QUICK LOG</span>
              <h2 class="text-xs font-bold tracking-wide text-white" id="chj-drawer-title">Backtest &amp; Live Trade Log</h2>
            </div>
            <div class="flex items-center gap-2">
              <span class="text-[9px] font-mono text-ziks-muted hidden sm:inline">Alt+J · Ctrl+V Screenshot</span>
              <button type="button" id="chj-drawer-close" class="w-6 h-6 rounded-[3px] hover:bg-[#1c2232] text-ziks-muted hover:text-white flex items-center justify-center cursor-pointer">✕</button>
            </div>
          </div>

          <!-- Drawer Scrollable Form -->
          <form id="chj-trade-form" class="flex-1 min-h-0 overflow-y-auto p-3.5 space-y-3 text-xs">
            <!-- Row 1: Mode + Direction -->
            <div class="grid grid-cols-2 gap-2.5">
              <div>
                <span class="chj-label">Mode</span>
                <div class="grid grid-cols-2 gap-1" id="chj-mode-group">
                  <button type="button" data-val="BACKTEST" class="chj-chip py-1.5 text-center active">BACKTEST</button>
                  <button type="button" data-val="LIVE" class="chj-chip py-1.5 text-center">LIVE</button>
                </div>
              </div>
              <div>
                <span class="chj-label">Direction</span>
                <div class="grid grid-cols-2 gap-1" id="chj-dir-group">
                  <button type="button" data-val="LONG" class="chj-chip py-1.5 text-center active-bull">▲ LONG</button>
                  <button type="button" data-val="SHORT" class="chj-chip py-1.5 text-center">▼ SHORT</button>
                </div>
              </div>
            </div>

            <!-- Row 2: Symbol + Quick Chips + Entry Price -->
            <div>
              <div class="flex items-center justify-between mb-1">
                <span class="chj-label !mb-0">Symbol &amp; Entry Price</span>
                <div class="flex items-center gap-1" id="chj-sym-chips">
                  ${QUICK_SYMBOLS.map((s) => `<button type="button" data-sym="${s}" class="chj-chip !py-0.5 !px-1.5 !text-[9px]">${s}</button>`).join('')}
                </div>
              </div>
              <div class="grid grid-cols-12 gap-1.5">
                <input id="chj-symbol" type="text" required placeholder="XAUUSD, US100, BTC-USDT" class="chj-input col-span-7 uppercase font-bold" />
                <input id="chj-entry-price" type="number" step="any" placeholder="Price (opt.)" class="chj-input col-span-5 tabular-nums" />
              </div>
            </div>

            <!-- Row 3: Date/Time + Timeframe Stack -->
            <div class="grid grid-cols-12 gap-2">
              <div class="col-span-6">
                <div class="flex items-center justify-between mb-1">
                  <span class="chj-label !mb-0">Date &amp; Time</span>
                  <button type="button" id="chj-date-now-btn" class="text-[9px] font-mono text-[#699bff] hover:underline cursor-pointer">Now</button>
                </div>
                <input id="chj-date" type="datetime-local" required class="chj-input tabular-nums" />
              </div>
              <div class="col-span-6">
                <div class="flex items-center justify-between mb-1">
                  <span class="chj-label !mb-0">E-V-C Sequence</span>
                  <button type="button" id="chj-tf-preset-10m" class="text-[9px] font-mono text-[#34d399] hover:underline cursor-pointer">10m/1h/10h</button>
                </div>
                <input id="chj-tf-stack" type="text" placeholder="10m / 1h / 10h" class="chj-input" />
              </div>
            </div>

            <!-- Row 4: MMB Stage -->
            <div>
              <span class="chj-label">MMB Stage</span>
              <div class="grid grid-cols-5 gap-1" id="chj-mmb-group">
                ${MMB_STAGES.map((m) => `<button type="button" data-val="${m}" class="chj-chip py-1 text-center">${m}</button>`).join('')}
              </div>
            </div>

            <!-- Row 5: Bullet Type + Session -->
            <div class="grid grid-cols-12 gap-2.5">
              <div class="col-span-7">
                <span class="chj-label">Bullet / Entry Type</span>
                <div class="grid grid-cols-2 gap-1" id="chj-bullet-group">
                  ${BULLET_TYPES.map((b) => `<button type="button" data-val="${b}" class="chj-chip py-1 text-center">${b === 'Stack' ? 'Stack (Add-on)' : b}</button>`).join('')}
                </div>
              </div>
              <div class="col-span-5">
                <span class="chj-label">Session</span>
                <div class="grid grid-cols-1 gap-1" id="chj-session-group">
                  ${SESSIONS.map((s) => `<button type="button" data-val="${s}" class="chj-chip py-1 text-center">${s}</button>`).join('')}
                </div>
              </div>
            </div>

            <!-- Row 6: Risk % + Stop Distance -->
            <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#1e2433] space-y-2">
              <div class="grid grid-cols-12 gap-2 items-end">
                <div class="col-span-7">
                  <div class="flex items-center justify-between mb-1">
                    <span class="chj-label !mb-0">Risk %</span>
                    <span id="chj-risk-usd-hint" class="text-[9px] font-mono text-[#34d399] tabular-nums"></span>
                  </div>
                  <div class="flex flex-wrap gap-1 mb-1.5" id="chj-risk-chips">
                    ${RISK_PRESETS.map((r) => `<button type="button" data-val="${r}" class="chj-chip !px-1.5 !py-0.5 !text-[9px]">${r}%</button>`).join('')}
                  </div>
                  <input id="chj-risk-pct" type="number" step="0.005" min="0.01" max="10" value="0.125" class="chj-input tabular-nums" />
                </div>
                <div class="col-span-5">
                  <span class="chj-label">Stop Distance ($ / pts)</span>
                  <input id="chj-stop-dist" type="number" step="any" min="0" placeholder="e.g. 5.0 (opt.)" class="chj-input tabular-nums" />
                </div>
              </div>

              <!-- Swap Nights + Friday 3x -->
              <div class="flex flex-wrap items-center justify-between gap-2 pt-1.5 border-t border-[#1e2433]">
                <div class="flex items-center gap-1" id="chj-swap-group">
                  <span class="text-[9px] font-mono uppercase text-ziks-muted mr-1">Overnight Swap:</span>
                  <button type="button" data-val="0" class="chj-chip !px-2 !py-0.5 active">0</button>
                  <button type="button" data-val="1" class="chj-chip !px-2 !py-0.5">1</button>
                  <button type="button" data-val="2" class="chj-chip !px-2 !py-0.5">2</button>
                  <button type="button" data-val="3" class="chj-chip !px-2 !py-0.5">3+</button>
                  <input id="chj-swap-nights" type="number" min="0" max="60" value="0" class="chj-input !w-12 !py-0.5 text-center tabular-nums" />
                </div>
                <label class="inline-flex items-center gap-1.5 cursor-pointer text-[10px] font-mono text-amber-300">
                  <input id="chj-friday-swap" type="checkbox" class="accent-amber-400 cursor-pointer" />
                  <span>Fri 3x Swap</span>
                </label>
              </div>
            </div>

            <!-- Row 7: Realized R + MFE R -->
            <div class="grid grid-cols-2 gap-2.5">
              <div class="p-2 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
                <span class="chj-label">Realized R</span>
                <div class="flex flex-wrap gap-1 mb-1.5" id="chj-realized-chips">
                  ${REALIZED_R_PRESETS.map((v) => `<button type="button" data-val="${v}" class="chj-chip !px-1.5 !py-0.5 !text-[9px]">${v === 0 ? '0 (BE)' : (v > 0 ? `+${v}` : v)}</button>`).join('')}
                </div>
                <input id="chj-realized-r" type="number" step="0.05" required placeholder="e.g. 7.1 or -1" class="chj-input tabular-nums font-bold text-white" />
              </div>

              <div class="p-2 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
                <span class="chj-label text-[#34d399]">MFE R (Max Favorable)</span>
                <div class="flex flex-wrap gap-1 mb-1.5" id="chj-mfe-chips">
                  ${MFE_R_PRESETS.map((v) => `<button type="button" data-val="${v}" class="chj-chip !px-1.5 !py-0.5 !text-[9px]">${v}R</button>`).join('')}
                </div>
                <input id="chj-mfe-r" type="number" step="0.05" min="0" placeholder="e.g. 5.5" class="chj-input tabular-nums font-bold text-[#34d399]" />
              </div>
            </div>

            <!-- Live Friction & Net R Preview Strip -->
            <div id="chj-friction-preview" class="px-2.5 py-2 rounded-[3px] bg-[#171c29] border border-[#2a3246] font-mono text-[10px] tabular-nums flex flex-wrap items-center justify-between gap-2">
              <span class="text-ziks-muted">Lot: —</span>
              <span class="text-amber-300">Friction: —</span>
              <span class="font-bold text-white">Net: —</span>
            </div>

            <!-- Row 8: Screenshot Upload / Ctrl+V Dropzone -->
            <div>
              <div class="flex items-center justify-between mb-1">
                <span class="chj-label !mb-0">Chart Screenshot (Ctrl+V Paste / Upload)</span>
                <span id="chj-img-meta" class="text-[9px] font-mono text-ziks-muted"></span>
              </div>
              <input type="file" id="chj-img-file" accept="image/*" class="hidden" />
              <div id="chj-img-dropzone" class="rounded-[3px] border border-dashed border-[#2a3246] hover:border-[#2962ff] bg-[#0b0e14] p-2.5 text-center cursor-pointer transition">
                <div id="chj-img-empty" class="py-1.5">
                  <div class="text-[11px] font-mono text-ziks-text">Press <span class="text-[#699bff] font-bold">Ctrl+V</span> to paste, or click / drag &amp; drop</div>
                  <div class="text-[9px] text-ziks-muted mt-0.5">Auto Canvas compression (max 1400px · WebP/JPEG 0.78)</div>
                </div>
                <div id="chj-img-preview-wrap" class="hidden relative">
                  <img id="chj-img-preview" alt="Setup screenshot" class="w-full max-h-40 object-contain rounded-[2px] border border-[#1e2433]" />
                  <button type="button" id="chj-img-remove" class="absolute top-1 right-1 px-1.5 py-0.5 rounded-[2px] bg-[#f23645] text-white font-mono text-[9px] font-bold cursor-pointer shadow">Remove ✕</button>
                </div>
              </div>
            </div>

            <!-- Row 9: Tags & Short Note -->
            <div>
              <span class="chj-label">Setup / Execution Tags</span>
              <div class="flex flex-wrap gap-1 mb-2" id="chj-tag-chips">
                ${QUICK_TAGS.map((tg) => `<button type="button" data-tag="${esc(tg)}" class="chj-chip !px-2 !py-0.5 !text-[9px]">${esc(tg)}</button>`).join('')}
              </div>
              <textarea id="chj-notes" rows="2" placeholder="Setup notes, execution, market context..." class="chj-input resize-none font-sans text-[11px]"></textarea>
            </div>
          </form>

          <!-- Drawer Footer Actions -->
          <div class="p-3 bg-[#0b0e14] border-t border-[#1e2433] flex items-center justify-between gap-2 shrink-0">
            <button type="button" id="chj-btn-cancel" class="px-3 py-1.5 rounded-[3px] bg-[#11151f] hover:bg-[#1c2232] border border-[#1e2433] text-[11px] font-semibold text-ziks-muted hover:text-white cursor-pointer">Cancel</button>
            <div class="flex items-center gap-2">
              <button type="button" id="chj-btn-save-close" class="px-3 py-1.5 rounded-[3px] bg-[#171c29] hover:bg-[#1c2232] border border-[#2a3246] text-[11px] font-bold text-white cursor-pointer">Save &amp; Close</button>
              <button type="button" id="chj-btn-save-next" class="px-3.5 py-1.5 rounded-[3px] bg-[#089981] hover:bg-[#07826d] text-[11px] font-bold text-white cursor-pointer shadow">Save &amp; New</button>
            </div>
          </div>
        </div>
      </div>

      <!-- ================================================================= -->
      <!-- 2. FULL-SCREEN 300+ ANALYTICS & REPORT DASHBOARD                  -->
      <!-- ================================================================= -->
      <div id="chj-report-modal" class="hidden fixed inset-0 z-[85] bg-[#0b0e14] flex flex-col overflow-hidden">
        <!-- Top Bar -->
        <div class="h-[46px] px-4 bg-[#11151f] border-b border-[#1e2433] flex items-center justify-between gap-3 shrink-0">
          <div class="flex items-center gap-3 min-w-0">
            <div class="flex items-center gap-2">
              <div class="w-6 h-6 rounded-[3px] bg-gradient-to-br from-[#2962ff] to-[#089981] flex items-center justify-center font-black text-[10px] text-white">JR</div>
              <div class="leading-tight">
                <div class="text-xs font-extrabold tracking-wider text-white">CHAWIES TRADE JOURNAL &amp; 300+ REPORT</div>
                <div id="chj-report-subtitle" class="text-[10px] font-mono text-ziks-muted tabular-nums">0 trades analyzed</div>
              </div>
            </div>

            <!-- Tabs -->
            <div class="hidden md:flex items-center bg-[#0b0e14] border border-[#1e2433] rounded-[3px] p-0.5 ml-2 chj-no-print">
              <button type="button" data-rtab="overview" class="chj-rtab px-2.5 py-1 rounded-[2px] font-mono text-[10px] font-bold bg-[#2962ff] text-white cursor-pointer">Analytics &amp; Report</button>
              <button type="button" data-rtab="history" class="chj-rtab px-2.5 py-1 rounded-[2px] font-mono text-[10px] font-bold text-ziks-muted hover:text-white cursor-pointer">Trade History</button>
              <button type="button" data-rtab="settings" class="chj-rtab px-2.5 py-1 rounded-[2px] font-mono text-[10px] font-bold text-ziks-muted hover:text-white cursor-pointer">Cost Profiles</button>
            </div>
          </div>

          <div class="flex items-center gap-1.5 shrink-0 chj-no-print">
            <button type="button" id="chj-rep-add-btn" class="h-[26px] px-2.5 rounded-[3px] bg-[#089981] hover:bg-[#07826d] text-white font-mono text-[10px] font-bold cursor-pointer">+ New Trade</button>
            <button type="button" id="chj-rep-export-json" title="Full Backup (JSON + Screenshots)" class="h-[26px] px-2 rounded-[3px] bg-[#0b0e14] hover:bg-[#1c2232] border border-[#2a3246] text-ziks-text hover:text-white font-mono text-[10px] font-semibold cursor-pointer">Export JSON</button>
            <button type="button" id="chj-rep-import-json" title="Restore from JSON Backup" class="h-[26px] px-2 rounded-[3px] bg-[#0b0e14] hover:bg-[#1c2232] border border-[#2a3246] text-ziks-text hover:text-white font-mono text-[10px] font-semibold cursor-pointer">Import JSON</button>
            <button type="button" id="chj-rep-export-csv" title="Export as CSV" class="h-[26px] px-2 rounded-[3px] bg-[#0b0e14] hover:bg-[#1c2232] border border-[#2a3246] text-ziks-text hover:text-white font-mono text-[10px] font-semibold cursor-pointer">CSV</button>
            <button type="button" id="chj-rep-print-pdf" title="Print / PDF Report" class="h-[26px] px-2 rounded-[3px] bg-[#2962ff]/20 hover:bg-[#2962ff] border border-[#2962ff]/50 text-[#699bff] hover:text-white font-mono text-[10px] font-bold cursor-pointer">Print / PDF</button>
            <button type="button" id="chj-rep-close" title="Close (ESC)" class="h-[26px] w-[26px] rounded-[3px] bg-[#0b0e14] hover:bg-[#f23645] border border-[#2a3246] text-ziks-muted hover:text-white font-mono text-xs flex items-center justify-center cursor-pointer">✕</button>
          </div>
        </div>

        <!-- Mobile Tabs Bar -->
        <div class="flex md:hidden items-center bg-[#0b0e14] border-b border-[#1e2433] p-1 gap-1 chj-no-print">
          <button type="button" data-rtab="overview" class="chj-rtab flex-1 py-1 rounded-[2px] font-mono text-[10px] font-bold bg-[#2962ff] text-white cursor-pointer">Analytics</button>
          <button type="button" data-rtab="history" class="chj-rtab flex-1 py-1 rounded-[2px] font-mono text-[10px] font-bold text-ziks-muted cursor-pointer">History</button>
          <button type="button" data-rtab="settings" class="chj-rtab flex-1 py-1 rounded-[2px] font-mono text-[10px] font-bold text-ziks-muted cursor-pointer">Costs</button>
        </div>

        <!-- Global Filter Bar -->
        <div id="chj-filter-bar" class="px-4 py-2 bg-[#11151f]/80 border-b border-[#1e2433] flex flex-wrap items-center gap-2 shrink-0 text-[10px] font-mono chj-no-print">
          <div class="flex items-center gap-1">
            <span class="text-ziks-muted">MODE:</span>
            <select id="chj-flt-mode" class="chj-input !w-auto !py-1 !text-[10px]">
              <option value="ALL">ALL</option>
              <option value="BACKTEST">BACKTEST</option>
              <option value="LIVE">LIVE</option>
            </select>
          </div>
          <div class="flex items-center gap-1">
            <span class="text-ziks-muted">SYMBOL:</span>
            <select id="chj-flt-symbol" class="chj-input !w-auto !py-1 !text-[10px]">
              <option value="ALL">ALL</option>
            </select>
          </div>
          <div class="flex items-center gap-1">
            <span class="text-ziks-muted">SESSION:</span>
            <select id="chj-flt-session" class="chj-input !w-auto !py-1 !text-[10px]">
              <option value="ALL">ALL</option>
              <option value="Asia">Asia</option>
              <option value="London">London</option>
              <option value="NY">NY</option>
            </select>
          </div>
          <div class="flex items-center gap-1">
            <span class="text-ziks-muted">MMB:</span>
            <select id="chj-flt-mmb" class="chj-input !w-auto !py-1 !text-[10px]">
              <option value="ALL">ALL</option>
              ${MMB_STAGES.map((m) => `<option value="${m}">${m}</option>`).join('')}
            </select>
          </div>
          <div class="flex items-center gap-1">
            <span class="text-ziks-muted">DATE:</span>
            <input id="chj-flt-from" type="date" class="chj-input !w-auto !py-0.5 !text-[10px]" />
            <span class="text-ziks-muted">–</span>
            <input id="chj-flt-to" type="date" class="chj-input !w-auto !py-0.5 !text-[10px]" />
          </div>
          <input id="chj-flt-search" type="text" placeholder="Search notes / tags..." class="chj-input !w-36 !py-1 !text-[10px]" />
          <button type="button" id="chj-flt-reset" class="px-2 py-1 rounded-[3px] bg-[#0b0e14] hover:bg-[#1c2232] border border-[#1e2433] text-ziks-muted hover:text-white cursor-pointer">Reset</button>
        </div>

        <!-- Scrollable Dashboard Body -->
        <div id="chj-report-scroll" class="flex-1 min-h-0 overflow-y-auto p-4 space-y-4">
          <div id="chj-report-content"></div>
        </div>
      </div>

      <!-- ================================================================= -->
      <!-- 3. FULL-SIZE SCREENSHOT LIGHTBOX                                  -->
      <!-- ================================================================= -->
      <div id="chj-lightbox-modal" class="hidden fixed inset-0 z-[96] bg-black/90 backdrop-blur-xs flex items-center justify-center p-4">
        <div class="w-full max-w-6xl max-h-[94vh] bg-[#11151f] border border-[#2a3246] rounded-[3px] shadow-2xl flex flex-col overflow-hidden">
          <div class="h-[38px] px-3 bg-[#0b0e14] border-b border-[#1e2433] flex items-center justify-between gap-2 shrink-0">
            <div id="chj-lb-title" class="font-mono text-xs font-bold text-white truncate">Trade Details</div>
            <div class="flex items-center gap-2 shrink-0">
              <button type="button" id="chj-lb-edit" class="px-2.5 py-1 rounded-[3px] bg-[#2962ff] hover:bg-[#1e53e5] text-white font-mono text-[10px] font-bold cursor-pointer">Edit</button>
              <button type="button" id="chj-lb-close" class="w-6 h-6 rounded-[3px] hover:bg-[#1c2232] text-ziks-muted hover:text-white flex items-center justify-center cursor-pointer">✕</button>
            </div>
          </div>
          <div id="chj-lb-body" class="flex-1 min-h-0 overflow-y-auto p-3 grid grid-cols-1 lg:grid-cols-12 gap-3"></div>
        </div>
      </div>
    `;

    document.body.appendChild(root);
    bindDrawerEvents();
    bindReportEvents();
    bindGlobalShortcuts();
  }

  // ===========================================================================
  // 10. QUICK ENTRY DRAWER LOGIC
  // ===========================================================================
  function setChipGroupValue(containerId, value, activeClass = 'active') {
    const el = document.getElementById(containerId);
    if (!el) return;
    el.querySelectorAll('button[data-val]').forEach((btn) => {
      btn.classList.remove('active', 'active-bull', 'active-bear', 'active-amber');
      if (btn.getAttribute('data-val') === String(value)) {
        if (containerId === 'chj-dir-group') {
          btn.classList.add(value === 'SHORT' ? 'active-bear' : 'active-bull');
        } else {
          btn.classList.add(activeClass);
        }
      }
    });
  }

  function getChipGroupValue(containerId, fallback = '') {
    const el = document.getElementById(containerId);
    if (!el) return fallback;
    const active = el.querySelector('button.active, button.active-bull, button.active-bear, button.active-amber');
    return active ? active.getAttribute('data-val') : fallback;
  }

  function syncTagChipsUI() {
    const wrap = document.getElementById('chj-tag-chips');
    if (!wrap) return;
    const set = new Set(jState.draftTags);
    wrap.querySelectorAll('button[data-tag]').forEach((btn) => {
      btn.classList.toggle('active-amber', set.has(btn.getAttribute('data-tag')));
    });
  }

  function syncImagePreviewUI() {
    const emptyEl = document.getElementById('chj-img-empty');
    const wrapEl = document.getElementById('chj-img-preview-wrap');
    const imgEl = document.getElementById('chj-img-preview');
    const metaEl = document.getElementById('chj-img-meta');
    if (!emptyEl || !wrapEl || !imgEl) return;

    if (jState.draftImageDataUrl) {
      imgEl.src = jState.draftImageDataUrl;
      emptyEl.classList.add('hidden');
      wrapEl.classList.remove('hidden');
      if (metaEl) metaEl.textContent = jState.draftImageInfo || 'Image ready';
    } else {
      imgEl.removeAttribute('src');
      emptyEl.classList.remove('hidden');
      wrapEl.classList.add('hidden');
      if (metaEl) metaEl.textContent = '';
    }
  }

  function readFormDraftTrade() {
    const sym = canonicalSymbol(document.getElementById('chj-symbol')?.value || 'XAUUSD');
    const entryPriceVal = parseFloat(document.getElementById('chj-entry-price')?.value || '');
    const stopVal = parseFloat(document.getElementById('chj-stop-dist')?.value || '');
    const riskVal = parseFloat(document.getElementById('chj-risk-pct')?.value || '0.125');
    const realizedVal = parseFloat(document.getElementById('chj-realized-r')?.value || '0');
    const mfeInputRaw = document.getElementById('chj-mfe-r')?.value;
    const mfeVal = mfeInputRaw !== '' && mfeInputRaw !== undefined
      ? Math.max(0, parseFloat(mfeInputRaw))
      : Math.max(0, isFinite(realizedVal) ? realizedVal : 0);
    const swapNights = Math.max(0, parseInt(document.getElementById('chj-swap-nights')?.value || '0', 10) || 0);
    const fridayTripleSwap = !!document.getElementById('chj-friday-swap')?.checked;

    return {
      symbol: sym,
      mode: getChipGroupValue('chj-mode-group', 'BACKTEST'),
      direction: getChipGroupValue('chj-dir-group', 'LONG'),
      date: document.getElementById('chj-date')?.value || nowLocalDateTimeInput(),
      tfStack: (document.getElementById('chj-tf-stack')?.value || '').trim() || '10m / 1h / 10h',
      mmbStage: getChipGroupValue('chj-mmb-group', 'MMB1'),
      bulletType: getChipGroupValue('chj-bullet-group', 'Bullet 1'),
      session: getChipGroupValue('chj-session-group', 'NY'),
      riskPct: isFinite(riskVal) && riskVal > 0 ? riskVal : 0.125,
      entryPrice: isFinite(entryPriceVal) && entryPriceVal > 0 ? entryPriceVal : 0,
      stopDistance: isFinite(stopVal) && stopVal > 0 ? stopVal : 0,
      realizedR: isFinite(realizedVal) ? realizedVal : 0,
      mfeR: isFinite(mfeVal) ? mfeVal : 0,
      swapNights,
      fridayTripleSwap,
      imageDataUrl: jState.draftImageDataUrl || '',
      tags: jState.draftTags.slice(),
      notes: (document.getElementById('chj-notes')?.value || '').trim()
    };
  }

  function updateDrawerFrictionPreview() {
    const el = document.getElementById('chj-friction-preview');
    if (!el) return;
    const draft = readFormDraftTrade();
    const m = computeTradeMetrics(draft);
    const riskHint = document.getElementById('chj-risk-usd-hint');
    if (riskHint) {
      const accK = m.accountSize >= 1000 ? `$${(m.accountSize / 1000).toFixed(m.accountSize % 1000 === 0 ? 0 : 1)}k` : fmtUsd(m.accountSize, false);
      riskHint.textContent = `${fmtUsd(m.riskUsd, false)} / ${accK}`;
    }
    const netCls = m.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]';
    const estTag = m.isEstimatedStop ? ' (est. stop)' : '';
    el.innerHTML = `
      <span class="text-ziks-muted">Lot: <b class="text-white">${m.lots > 0 ? m.lots.toFixed(2) : '—'}</b>${estTag} · Risk: <b class="text-white">${fmtUsd(m.riskUsd, false)}</b></span>
      <span class="text-amber-300">Friction: -${m.frictionR.toFixed(2)}R (${fmtUsd(-m.totalFrictionUsd, true)})</span>
      <span class="font-bold ${netCls}">Net: ${fmtR(m.netR)} (${fmtUsd(m.netUsd)})</span>
    `;
  }

  function highlightActiveSymChip(sym) {
    const canon = canonicalSymbol(sym);
    const wrap = document.getElementById('chj-sym-chips');
    if (!wrap) return;
    wrap.querySelectorAll('button[data-sym]').forEach((b) => {
      b.classList.toggle('active', b.getAttribute('data-sym') === canon);
    });
  }

  function openQuickEntry(options = {}) {
    ensureJournalModalsDOM();
    const editTrade = options.editTrade || null;
    jState.editingTradeId = editTrade ? editTrade.id : null;

    const ctx = getTerminalContext(options.symbol || null, options.paneIdx !== undefined ? options.paneIdx : null);

    document.getElementById('chj-drawer-badge').textContent = editTrade ? 'EDIT' : 'QUICK LOG';
    document.getElementById('chj-drawer-title').textContent = editTrade
      ? `Edit Trade (${canonicalSymbol(editTrade.symbol)})`
      : 'Backtest & Live Trade Log';

    const mode = editTrade ? editTrade.mode : (jState.prefs.lastMode || 'BACKTEST');
    const dir = editTrade ? editTrade.direction : (options.direction || ctx.direction || 'LONG');
    const sym = editTrade ? canonicalSymbol(editTrade.symbol) : ctx.symbol;
    const dateVal = editTrade ? editTrade.date : (jState.prefs.lastDate || nowLocalDateTimeInput());
    const tfStack = editTrade ? editTrade.tfStack : ctx.tfStack;
    const mmb = editTrade ? editTrade.mmbStage : (jState.prefs.lastMmb || 'MMB1');
    const bullet = editTrade ? editTrade.bulletType : (jState.prefs.lastBullet || 'Bullet 1');
    const session = editTrade ? editTrade.session : (jState.prefs.lastSession || 'NY');
    const riskPct = editTrade ? editTrade.riskPct : (jState.prefs.lastRiskPct || 0.125);
    const entryPrice = editTrade ? (editTrade.entryPrice || '') : (ctx.price > 0 ? ctx.price : '');
    const stopDist = editTrade ? (editTrade.stopDistance || '') : '';
    const realizedR = editTrade ? editTrade.realizedR : '';
    const mfeR = editTrade ? editTrade.mfeR : '';
    const swapNights = editTrade ? (editTrade.swapNights || 0) : 0;
    const fridaySwap = editTrade ? !!editTrade.fridayTripleSwap : false;

    setChipGroupValue('chj-mode-group', mode);
    setChipGroupValue('chj-dir-group', dir);
    setChipGroupValue('chj-mmb-group', mmb);
    setChipGroupValue('chj-bullet-group', bullet);
    setChipGroupValue('chj-session-group', session);
    setChipGroupValue('chj-risk-chips', String(riskPct));
    setChipGroupValue('chj-swap-group', String(Math.min(3, swapNights)));
    setChipGroupValue('chj-realized-chips', editTrade ? String(realizedR) : '__none__');
    setChipGroupValue('chj-mfe-chips', editTrade ? String(mfeR) : '__none__');

    document.getElementById('chj-symbol').value = sym;
    highlightActiveSymChip(sym);
    document.getElementById('chj-entry-price').value = entryPrice;
    document.getElementById('chj-date').value = dateVal;
    document.getElementById('chj-tf-stack').value = tfStack;
    document.getElementById('chj-risk-pct').value = riskPct;
    document.getElementById('chj-stop-dist').value = stopDist;
    document.getElementById('chj-realized-r').value = realizedR;
    document.getElementById('chj-mfe-r').value = mfeR;
    document.getElementById('chj-swap-nights').value = swapNights;
    document.getElementById('chj-friday-swap').checked = fridaySwap;
    document.getElementById('chj-notes').value = editTrade ? (editTrade.notes || '') : '';

    jState.draftTags = editTrade && Array.isArray(editTrade.tags) ? editTrade.tags.slice() : [];
    jState.draftImageDataUrl = editTrade ? (editTrade.imageDataUrl || '') : '';
    jState.draftImageInfo = jState.draftImageDataUrl ? 'Saved screenshot' : '';
    syncTagChipsUI();
    syncImagePreviewUI();
    updateDrawerFrictionPreview();

    const saveNextBtn = document.getElementById('chj-btn-save-next');
    if (saveNextBtn) {
      saveNextBtn.textContent = editTrade ? 'Update & Close' : 'Save & New';
    }

    document.getElementById('chj-drawer-backdrop').classList.remove('hidden');
    jState.drawerOpen = true;
    setTimeout(() => {
      const rInput = document.getElementById('chj-realized-r');
      if (rInput && !editTrade) rInput.focus();
    }, 40);
  }

  function closeQuickEntry() {
    const bd = document.getElementById('chj-drawer-backdrop');
    if (bd) bd.classList.add('hidden');
    jState.drawerOpen = false;
    jState.editingTradeId = null;
  }

  async function saveDraftTrade(keepOpenForNext) {
    const realizedRaw = document.getElementById('chj-realized-r')?.value;
    if (realizedRaw === '' || realizedRaw === null || isNaN(parseFloat(realizedRaw))) {
      notify('Please enter Realized R or select a quick preset.', 'warn');
      document.getElementById('chj-realized-r')?.focus();
      return;
    }

    const draft = readFormDraftTrade();
    const now = Date.now();
    const isEdit = !!jState.editingTradeId;
    const existing = isEdit ? jState.trades.find((t) => t.id === jState.editingTradeId) : null;

    const record = {
      id: existing ? existing.id : `tr_${now}_${Math.random().toString(36).slice(2, 8)}`,
      uid: jState.uid,
      createdAt: existing ? existing.createdAt : now,
      updatedAt: now,
      ...draft
    };

    try {
      await idbPutTrade(record);
    } catch (err) {
      notify(`IndexedDB save error: ${err?.message || err}`, 'error');
      return;
    }

    if (existing) {
      const idx = jState.trades.findIndex((t) => t.id === record.id);
      if (idx >= 0) jState.trades[idx] = record;
    } else {
      jState.trades.push(record);
    }
    jState.trades = sortTradesChrono(jState.trades);

    // Remember fast-entry preferences
    jState.prefs = {
      lastMode: record.mode,
      lastSymbol: record.symbol,
      lastDate: record.date,
      lastRiskPct: record.riskPct,
      lastSession: record.session,
      lastMmb: record.mmbStage,
      lastBullet: record.bulletType
    };
    idbPutMeta(`prefs_${jState.uid}`, jState.prefs);

    // Optional server backup (non-blocking)
    syncBackupWithServer(isEdit ? 'updateTrade' : 'saveTrade', record);

    const m = computeTradeMetrics(record);
    updateHeaderBadge();
    if (jState.reportOpen) renderReportDashboard();

    notify(
      `${isEdit ? 'Updated' : 'Saved'}: ${record.symbol} ${record.direction} · Gross ${fmtR(m.grossR)} → Net ${fmtR(m.netR)} (#${jState.trades.length})`,
      m.netR >= 0 ? 'success' : 'info'
    );

    if (isEdit || !keepOpenForNext) {
      closeQuickEntry();
    } else {
      // Reset per-trade outcome/media fields for instant next backtest entry
      document.getElementById('chj-realized-r').value = '';
      document.getElementById('chj-mfe-r').value = '';
      document.getElementById('chj-notes').value = '';
      document.getElementById('chj-swap-nights').value = '0';
      document.getElementById('chj-friday-swap').checked = false;
      setChipGroupValue('chj-swap-group', '0');
      setChipGroupValue('chj-realized-chips', '__none__');
      setChipGroupValue('chj-mfe-chips', '__none__');
      jState.draftTags = [];
      jState.draftImageDataUrl = '';
      jState.draftImageInfo = '';
      syncTagChipsUI();
      syncImagePreviewUI();
      updateDrawerFrictionPreview();
      document.getElementById('chj-realized-r')?.focus();
    }
  }

  async function handleImageFile(blob) {
    if (!blob) return;
    try {
      const { dataUrl, info } = await compressImageFileOrBlob(blob);
      jState.draftImageDataUrl = dataUrl;
      jState.draftImageInfo = info;
      syncImagePreviewUI();
      notify(`Screenshot compressed (${info})`, 'success');
    } catch (err) {
      notify(err?.message || 'Failed to process image', 'error');
    }
  }

  function bindDrawerEvents() {
    const backdrop = document.getElementById('chj-drawer-backdrop');
    backdrop.addEventListener('click', (e) => {
      if (e.target === backdrop) closeQuickEntry();
    });
    document.getElementById('chj-drawer-close').addEventListener('click', closeQuickEntry);
    document.getElementById('chj-btn-cancel').addEventListener('click', closeQuickEntry);
    document.getElementById('chj-btn-save-close').addEventListener('click', () => saveDraftTrade(false));
    document.getElementById('chj-btn-save-next').addEventListener('click', () => saveDraftTrade(!jState.editingTradeId));

    // Chip groups
    ['chj-mode-group', 'chj-dir-group', 'chj-mmb-group', 'chj-bullet-group', 'chj-session-group'].forEach((gid) => {
      document.getElementById(gid).addEventListener('click', (e) => {
        const btn = e.target.closest('button[data-val]');
        if (!btn) return;
        setChipGroupValue(gid, btn.getAttribute('data-val'));
        updateDrawerFrictionPreview();
      });
    });

    // Quick symbols
    document.getElementById('chj-sym-chips').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-sym]');
      if (!btn) return;
      const sym = btn.getAttribute('data-sym');
      document.getElementById('chj-symbol').value = sym;
      highlightActiveSymChip(sym);
      const b = getBridge();
      if (b && typeof b.findAsset === 'function') {
        const asset = b.findAsset(sym);
        if (asset && asset.price > 0) {
          document.getElementById('chj-entry-price').value = asset.price;
        }
      }
      updateDrawerFrictionPreview();
    });

    document.getElementById('chj-symbol').addEventListener('input', (e) => {
      highlightActiveSymChip(e.target.value);
      updateDrawerFrictionPreview();
    });

    // Date now + 10m/1h/10h preset
    document.getElementById('chj-date-now-btn').addEventListener('click', () => {
      document.getElementById('chj-date').value = nowLocalDateTimeInput();
    });
    document.getElementById('chj-tf-preset-10m').addEventListener('click', () => {
      document.getElementById('chj-tf-stack').value = '10m / 1h / 10h';
    });

    // Risk presets
    document.getElementById('chj-risk-chips').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-val]');
      if (!btn) return;
      const val = btn.getAttribute('data-val');
      document.getElementById('chj-risk-pct').value = val;
      setChipGroupValue('chj-risk-chips', val);
      updateDrawerFrictionPreview();
    });

    // Swap presets
    document.getElementById('chj-swap-group').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-val]');
      if (!btn) return;
      const val = btn.getAttribute('data-val');
      document.getElementById('chj-swap-nights').value = val;
      setChipGroupValue('chj-swap-group', val);
      updateDrawerFrictionPreview();
    });

    document.getElementById('chj-friday-swap').addEventListener('change', (e) => {
      const nightsEl = document.getElementById('chj-swap-nights');
      if (e.target.checked && parseInt(nightsEl.value || '0', 10) === 0) {
        nightsEl.value = '1';
        setChipGroupValue('chj-swap-group', '1');
      }
      updateDrawerFrictionPreview();
    });

    // Realized R presets
    document.getElementById('chj-realized-chips').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-val]');
      if (!btn) return;
      const val = btn.getAttribute('data-val');
      const num = parseFloat(val);
      document.getElementById('chj-realized-r').value = val;
      setChipGroupValue('chj-realized-chips', val, num > 0 ? 'active-bull' : (num < 0 ? 'active-bear' : 'active'));
      // Auto-sync MFE if positive realized R exceeds current MFE
      const mfeEl = document.getElementById('chj-mfe-r');
      const curMfe = parseFloat(mfeEl.value || '');
      if (num > 0 && (!isFinite(curMfe) || curMfe < num)) {
        mfeEl.value = val;
        setChipGroupValue('chj-mfe-chips', val, 'active-bull');
      }
      updateDrawerFrictionPreview();
    });

    // MFE R presets
    document.getElementById('chj-mfe-chips').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-val]');
      if (!btn) return;
      const val = btn.getAttribute('data-val');
      document.getElementById('chj-mfe-r').value = val;
      setChipGroupValue('chj-mfe-chips', val, 'active-bull');
      updateDrawerFrictionPreview();
    });

    // Live friction preview on numeric edits
    ['chj-entry-price', 'chj-risk-pct', 'chj-stop-dist', 'chj-swap-nights', 'chj-realized-r', 'chj-mfe-r'].forEach((id) => {
      document.getElementById(id).addEventListener('input', updateDrawerFrictionPreview);
    });

    // Tag chips multi-select
    document.getElementById('chj-tag-chips').addEventListener('click', (e) => {
      const btn = e.target.closest('button[data-tag]');
      if (!btn) return;
      const tg = btn.getAttribute('data-tag');
      if (jState.draftTags.includes(tg)) {
        jState.draftTags = jState.draftTags.filter((x) => x !== tg);
      } else {
        jState.draftTags.push(tg);
      }
      syncTagChipsUI();
    });

    // Image file picker & drag-drop
    const dropzone = document.getElementById('chj-img-dropzone');
    const fileInput = document.getElementById('chj-img-file');
    dropzone.addEventListener('click', (e) => {
      if (e.target.closest('#chj-img-remove')) return;
      fileInput.click();
    });
    fileInput.addEventListener('change', (e) => {
      const file = e.target.files && e.target.files[0];
      if (file) handleImageFile(file);
      fileInput.value = '';
    });
    dropzone.addEventListener('dragover', (e) => {
      e.preventDefault();
      dropzone.classList.add('border-[#2962ff]');
    });
    dropzone.addEventListener('dragleave', () => {
      dropzone.classList.remove('border-[#2962ff]');
    });
    dropzone.addEventListener('drop', (e) => {
      e.preventDefault();
      dropzone.classList.remove('border-[#2962ff]');
      const file = e.dataTransfer?.files?.[0];
      if (file) handleImageFile(file);
    });
    document.getElementById('chj-img-remove').addEventListener('click', (e) => {
      e.stopPropagation();
      jState.draftImageDataUrl = '';
      jState.draftImageInfo = '';
      syncImagePreviewUI();
    });

    // Global Ctrl+V paste while drawer is open
    window.addEventListener('paste', (e) => {
      if (!jState.drawerOpen) return;
      const items = e.clipboardData?.items;
      if (!items) return;
      for (let i = 0; i < items.length; i++) {
        if (items[i].type && items[i].type.startsWith('image/')) {
          const blob = items[i].getAsFile();
          if (blob) {
            e.preventDefault();
            handleImageFile(blob);
            return;
          }
        }
      }
    });
  }

  // ===========================================================================
  // 11. REPORT DASHBOARD RENDERING (6 ANALYTICS MODULES + HISTORY + SETTINGS)
  // ===========================================================================
  function openReportDashboard(tab = 'overview') {
    ensureJournalModalsDOM();
    jState.activeReportTab = tab;
    jState.reportOpen = true;
    document.getElementById('chj-report-modal').classList.remove('hidden');
    syncReportTabsUI();
    populateFilterSymbols();
    renderReportDashboard();
  }

  function closeReportDashboard() {
    const modal = document.getElementById('chj-report-modal');
    if (modal) modal.classList.add('hidden');
    jState.reportOpen = false;
  }

  function syncReportTabsUI() {
    document.querySelectorAll('.chj-rtab').forEach((btn) => {
      const isAct = btn.getAttribute('data-rtab') === jState.activeReportTab;
      btn.classList.toggle('bg-[#2962ff]', isAct);
      btn.classList.toggle('text-white', isAct);
      btn.classList.toggle('text-ziks-muted', !isAct);
    });
    const fltBar = document.getElementById('chj-filter-bar');
    if (fltBar) {
      fltBar.classList.toggle('hidden', jState.activeReportTab === 'settings');
    }
  }

  function populateFilterSymbols() {
    const sel = document.getElementById('chj-flt-symbol');
    if (!sel) return;
    const prev = jState.filters.symbol;
    const symSet = new Set(QUICK_SYMBOLS);
    jState.trades.forEach((t) => symSet.add(canonicalSymbol(t.symbol)));
    const opts = ['<option value="ALL">ALL</option>']
      .concat(Array.from(symSet).map((s) => `<option value="${esc(s)}">${esc(s)}</option>`));
    sel.innerHTML = opts.join('');
    sel.value = symSet.has(prev) ? prev : 'ALL';
    jState.filters.symbol = sel.value;
  }

  function renderReportDashboard() {
    const container = document.getElementById('chj-report-content');
    const subEl = document.getElementById('chj-report-subtitle');
    if (!container) return;

    const filtered = getFilteredTrades();
    const stats = computeAnalytics(filtered);

    if (subEl) {
      subEl.textContent = `${filtered.length} / ${jState.trades.length} trades · Net: ${fmtR(stats.sumNetR)} (${fmtUsd(stats.sumNetUsd)}) · Account: ${fmtUsd(jState.settings.accountSize, false)}`;
    }

    if (jState.activeReportTab === 'settings') {
      container.innerHTML = renderSettingsTabHtml();
      bindSettingsTabEvents();
      return;
    }

    if (jState.activeReportTab === 'history') {
      container.innerHTML = renderHistoryTabHtml(stats.enriched);
      bindHistoryTabEvents();
      return;
    }

    // Overview Tab: All 6 Analytics Modules
    container.innerHTML = `
      ${renderKpiGridHtml(stats)}
      ${renderEquityCardHtml(stats)}
      <div class="grid grid-cols-1 xl:grid-cols-12 gap-4">
        <div class="xl:col-span-5">${renderBulletAnalyticsHtml(stats)}</div>
        <div class="xl:col-span-7">${renderMfeSimulatorHtml(stats)}</div>
      </div>
      ${renderMatricesHtml(stats)}
      ${renderPropSimulatorHtml(stats)}
      ${renderRecentHistoryPreviewHtml(stats.enriched)}
    `;

    bindEquityTooltip(stats.equityPoints, jState.equityUnit);
    bindOverviewInteractiveEvents();
    bindHistoryTabEvents();
  }

  function renderKpiGridHtml(s) {
    const goalPct = Math.min(100, (s.total / TARGET_TRADE_GOAL) * 100);
    const pfStr = !isFinite(s.pfNet) ? '∞' : s.pfNet.toFixed(2);
    const pfGrossStr = !isFinite(s.pfGross) ? '∞' : s.pfGross.toFixed(2);

    return `
      <div class="grid grid-cols-2 md:grid-cols-4 xl:grid-cols-7 gap-2.5 font-mono tabular-nums">
        <!-- 1. Total Trades & 300 Goal -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Total Trades</div>
          <div class="flex items-baseline justify-between mt-1">
            <span class="text-lg font-bold text-white">${s.total}</span>
            <span class="text-[10px] text-[#699bff]">/ ${TARGET_TRADE_GOAL}</span>
          </div>
          <div class="mt-2">
            <div class="w-full h-1.5 bg-[#0b0e14] rounded-full overflow-hidden border border-[#1e2433]">
              <div class="h-full bg-[#2962ff]" style="width:${goalPct.toFixed(1)}%"></div>
            </div>
            <div class="text-[9px] text-ziks-muted mt-1">${s.wins}W · ${s.losses}L · ${s.bes}BE (${goalPct.toFixed(0)}%)</div>
          </div>
        </div>

        <!-- 2. Win Rate -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Win Rate %</div>
          <div class="text-lg font-bold ${s.wrExBe >= 40 ? 'text-[#089981]' : 'text-white'} mt-1">${fmtPct(s.wrExBe)}</div>
          <div class="text-[9px] text-ziks-muted mt-1">Excl. BE · Incl. BE: <span class="text-ziks-text">${fmtPct(s.wrIncBe)}</span></div>
        </div>

        <!-- 3. Avg Win / Avg Loss -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Avg Win / Avg Loss</div>
          <div class="text-sm font-bold mt-1">
            <span class="text-[#089981]">+${s.avgWinNetR.toFixed(2)}R</span>
            <span class="text-ziks-muted mx-0.5">/</span>
            <span class="text-[#f23645]">-${s.avgLossNetR.toFixed(2)}R</span>
          </div>
          <div class="text-[9px] text-ziks-muted mt-1">Gross: +${s.avgWinGrossR.toFixed(2)} / -${s.avgLossGrossR.toFixed(2)} · MFE ${s.avgMfeR.toFixed(2)}R</div>
        </div>

        <!-- 4. EV / Expectancy -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Expectancy (EV)</div>
          <div class="text-lg font-bold ${s.evNetR >= 0 ? 'text-[#089981]' : 'text-[#f23645]'} mt-1">${fmtR(s.evNetR)}</div>
          <div class="text-[9px] text-ziks-muted mt-1">Gross EV: <span class="text-[#699bff]">${fmtR(s.evGrossR)}</span></div>
        </div>

        <!-- 5. Profit Factor -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Profit Factor (Net)</div>
          <div class="text-lg font-bold ${s.pfNet >= 1.5 ? 'text-[#089981]' : (s.pfNet >= 1 ? 'text-amber-300' : 'text-[#f23645]')} mt-1">${pfStr}</div>
          <div class="text-[9px] text-ziks-muted mt-1">Gross PF: <span class="text-ziks-text">${pfGrossStr}</span></div>
        </div>

        <!-- 6. Total Gross vs Net R & $ -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Total Net R / Gross</div>
          <div class="text-lg font-bold ${s.sumNetR >= 0 ? 'text-[#089981]' : 'text-[#f23645]'} mt-1">${fmtR(s.sumNetR)}</div>
          <div class="text-[9px] text-ziks-muted mt-1">
            Gross <span class="text-[#699bff]">${fmtR(s.sumGrossR)}</span> · Friction <span class="text-amber-300">-${s.sumFrictionR.toFixed(2)}R</span>
          </div>
          <div class="text-[9px] font-bold ${s.sumNetUsd >= 0 ? 'text-[#34d399]' : 'text-[#f23645]'}">${fmtUsd(s.sumNetUsd)} (${fmtPct(s.netReturnPct, 2, true)})</div>
        </div>

        <!-- 7. Max Loss Streak & Max DD -->
        <div class="chj-card p-3 flex flex-col justify-between">
          <div class="text-[9px] uppercase tracking-wider text-ziks-muted">Max DD &amp; Loss Streak</div>
          <div class="text-lg font-bold text-[#f23645] mt-1">-${s.maxDdR.toFixed(2)}R</div>
          <div class="text-[9px] text-ziks-muted mt-1">DD: <span class="text-[#f23645]">-${s.maxDdPct.toFixed(2)}%</span> · Consec. Stops: <span class="text-white font-bold">${s.maxLossStreak}</span></div>
        </div>
      </div>
    `;
  }

  function renderEquityCardHtml(s) {
    return `
      <div class="chj-card p-3.5">
        <div class="flex flex-wrap items-center justify-between gap-2 mb-2.5">
          <div class="flex items-center gap-3">
            <h3 class="text-xs font-bold uppercase tracking-wider text-white">Gross vs Net Equity Curve</h3>
            <div class="flex items-center gap-3 text-[10px] font-mono">
              <span class="inline-flex items-center gap-1.5 text-[#699bff]"><span class="w-4 border-t-2 border-dashed border-[#699bff]"></span>Gross (${fmtR(s.sumGrossR)})</span>
              <span class="inline-flex items-center gap-1.5 text-[#089981]"><span class="w-4 border-t-2 border-[#089981]"></span>Net After Costs (${fmtR(s.sumNetR)})</span>
              <span class="text-amber-300 hidden sm:inline">Friction: -${s.sumFrictionR.toFixed(2)}R (${fmtUsd(-s.sumFrictionUsd, true)})</span>
            </div>
          </div>
          <div class="inline-flex bg-[#0b0e14] border border-[#1e2433] rounded-[3px] p-0.5 font-mono text-[10px] chj-no-print">
            <button type="button" data-eq-unit="R" class="chj-eq-unit-btn px-2 py-0.5 rounded-[2px] font-bold cursor-pointer ${jState.equityUnit === 'R' ? 'bg-[#2962ff] text-white' : 'text-ziks-muted hover:text-white'}">R-Multiple</button>
            <button type="button" data-eq-unit="USD" class="chj-eq-unit-btn px-2 py-0.5 rounded-[2px] font-bold cursor-pointer ${jState.equityUnit === 'USD' ? 'bg-[#2962ff] text-white' : 'text-ziks-muted hover:text-white'}">$ Balance</button>
          </div>
        </div>
        ${buildEquitySvg(s.equityPoints, jState.equityUnit)}
      </div>
    `;
  }

  function renderBulletAnalyticsHtml(s) {
    const maxAbsNet = Math.max(1, ...s.byBullet.map((b) => Math.abs(b.netR)));
    return `
      <div class="chj-card p-3.5 h-full flex flex-col justify-between gap-3">
        <div>
          <div class="flex items-center justify-between mb-2.5">
            <h3 class="text-xs font-bold uppercase tracking-wider text-white">Bullet Performance</h3>
            <span class="text-[9px] font-mono text-ziks-muted">Bullet 1 / 2 / 3 / Stack</span>
          </div>

          <div class="overflow-x-auto">
            <table class="w-full text-left border-collapse font-mono text-[11px] tabular-nums">
              <thead>
                <tr class="border-b border-[#1e2433] text-[9px] text-ziks-muted uppercase">
                  <th class="py-1.5 pr-2">Bullet</th>
                  <th class="py-1.5 px-1.5 text-right">Trades</th>
                  <th class="py-1.5 px-1.5 text-right">WR%</th>
                  <th class="py-1.5 px-1.5 text-right">Net R</th>
                  <th class="py-1.5 pl-1.5 text-right">Avg EV</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-[#1e2433]/60">
                ${s.byBullet.map((b) => {
                  const barW = Math.min(100, (Math.abs(b.netR) / maxAbsNet) * 100);
                  const cls = b.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]';
                  const barCls = b.netR >= 0 ? 'bg-[#089981]' : 'bg-[#f23645]';
                  return `
                    <tr>
                      <td class="py-2 pr-2">
                        <div class="font-bold text-white">${esc(b.key)}</div>
                        <div class="w-24 h-1 bg-[#0b0e14] rounded-full overflow-hidden mt-1">
                          <div class="h-full ${barCls}" style="width:${b.count ? barW.toFixed(1) : 0}%"></div>
                        </div>
                      </td>
                      <td class="py-2 px-1.5 text-right text-ziks-text">${b.count}</td>
                      <td class="py-2 px-1.5 text-right text-ziks-text">${b.count ? fmtPct(b.wrExBe) : '—'}</td>
                      <td class="py-2 px-1.5 text-right font-bold ${cls}">${b.count ? fmtR(b.netR) : '—'}</td>
                      <td class="py-2 pl-1.5 text-right ${cls}">${b.count ? fmtR(b.evNetR) : '—'}</td>
                    </tr>
                  `;
                }).join('')}
              </tbody>
            </table>
          </div>
        </div>

        <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#2962ff]/35 text-[11px] leading-snug">
          <span class="font-mono text-[9px] font-bold uppercase text-[#699bff] mr-1.5">INSIGHT</span>
          <span class="text-ziks-text">${esc(s.bulletInsight)}</span>
        </div>
      </div>
    `;
  }

  function renderMfeSimulatorHtml(s) {
    const maxAbs = Math.max(1, Math.abs(s.sumNetR), ...s.mfeSims.map((x) => Math.abs(x.netR)));
    return `
      <div class="chj-card p-3.5 h-full flex flex-col justify-between gap-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 class="text-xs font-bold uppercase tracking-wider text-white">MFE Fixed TP Simulator</h3>
            <div class="text-[10px] text-ziks-muted">Fixed 2R–10R TP rule simulation from MFE R data (net after friction)</div>
          </div>
          <div class="inline-flex bg-[#0b0e14] border border-[#1e2433] rounded-[3px] p-0.5 font-mono text-[9px] chj-no-print">
            <button type="button" data-mfe-mode="realized" class="chj-mfe-mode-btn px-2 py-1 rounded-[2px] font-bold cursor-pointer ${jState.mfeMissMode === 'realized' ? 'bg-[#2962ff] text-white' : 'text-ziks-muted hover:text-white'}">Non-Hit: Keep Realized R</button>
            <button type="button" data-mfe-mode="stop" class="chj-mfe-mode-btn px-2 py-1 rounded-[2px] font-bold cursor-pointer ${jState.mfeMissMode === 'stop' ? 'bg-[#2962ff] text-white' : 'text-ziks-muted hover:text-white'}">Non-Hit: Count as -1R</button>
          </div>
        </div>

        <div class="overflow-x-auto">
          <table class="w-full text-left border-collapse font-mono text-[11px] tabular-nums">
            <thead>
              <tr class="border-b border-[#1e2433] text-[9px] text-ziks-muted uppercase">
                <th class="py-1.5 pr-2">Fixed TP</th>
                <th class="py-1.5 px-1.5 text-right">Hits</th>
                <th class="py-1.5 px-1.5 text-right">WR%</th>
                <th class="py-1.5 px-1.5 text-right">Total Net R</th>
                <th class="py-1.5 px-1.5 text-right">Net EV</th>
                <th class="py-1.5 pl-1.5 text-right">Delta (Δ)</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-[#1e2433]/60">
              <tr class="bg-[#0b0e14]/70">
                <td class="py-1.5 pr-2 font-bold text-[#699bff]">Realized</td>
                <td class="py-1.5 px-1.5 text-right text-ziks-muted">${s.wins}/${s.total}</td>
                <td class="py-1.5 px-1.5 text-right text-ziks-text">${fmtPct(s.wrIncBe)}</td>
                <td class="py-1.5 px-1.5 text-right font-bold ${s.sumNetR >= 0 ? 'text-[#089981]' : 'text-[#f23645]'}">${fmtR(s.sumNetR)}</td>
                <td class="py-1.5 px-1.5 text-right text-ziks-text">${fmtR(s.evNetR)}</td>
                <td class="py-1.5 pl-1.5 text-right text-ziks-muted">Base</td>
              </tr>
              ${s.mfeSims.map((row) => {
                const isBest = s.bestMfeSim && s.bestMfeSim.targetR === row.targetR && s.total > 0;
                const barW = Math.min(100, (Math.abs(row.netR) / maxAbs) * 100);
                const cls = row.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]';
                const dCls = row.deltaVsActual >= 0 ? 'text-[#34d399]' : 'text-[#f23645]';
                return `
                  <tr class="${isBest ? 'bg-[#089981]/12' : ''}">
                    <td class="py-1.5 pr-2">
                      <div class="flex items-center gap-1.5">
                        <span class="font-bold text-white">${row.targetR}R TP</span>
                        ${isBest ? `<span class="px-1 py-0.2 rounded-[2px] bg-[#089981] text-white text-[8px] font-bold">BEST</span>` : ''}
                      </div>
                      <div class="w-24 h-1 bg-[#0b0e14] rounded-full overflow-hidden mt-0.5">
                        <div class="h-full ${row.netR >= 0 ? 'bg-[#089981]' : 'bg-[#f23645]'}" style="width:${s.total ? barW.toFixed(1) : 0}%"></div>
                      </div>
                    </td>
                    <td class="py-1.5 px-1.5 text-right text-ziks-text">${row.hits}</td>
                    <td class="py-1.5 px-1.5 text-right text-ziks-text">${s.total ? fmtPct(row.wr) : '—'}</td>
                    <td class="py-1.5 px-1.5 text-right font-bold ${cls}">${s.total ? fmtR(row.netR) : '—'}</td>
                    <td class="py-1.5 px-1.5 text-right ${cls}">${s.total ? fmtR(row.evNetR) : '—'}</td>
                    <td class="py-1.5 pl-1.5 text-right font-semibold ${dCls}">${s.total ? fmtR(row.deltaVsActual) : '—'}</td>
                  </tr>
                `;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>
    `;
  }

  function renderMatrixTableCard(title, rows) {
    return `
      <div class="chj-card p-3.5">
        <h3 class="text-xs font-bold uppercase tracking-wider text-white mb-2">${esc(title)}</h3>
        <div class="overflow-x-auto">
          <table class="w-full text-left border-collapse font-mono text-[11px] tabular-nums">
            <thead>
              <tr class="border-b border-[#1e2433] text-[9px] text-ziks-muted uppercase">
                <th class="py-1 pr-2">Category</th>
                <th class="py-1 px-1.5 text-right">Trades</th>
                <th class="py-1 px-1.5 text-right">WR%</th>
                <th class="py-1 px-1.5 text-right">Net R</th>
                <th class="py-1 px-1.5 text-right">EV</th>
                <th class="py-1 pl-1.5 text-right">Avg MFE</th>
              </tr>
            </thead>
            <tbody class="divide-y divide-[#1e2433]/60">
              ${rows.map((r) => {
                const cls = r.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]';
                return `
                  <tr>
                    <td class="py-1.5 pr-2 font-bold text-white">${esc(r.key)}</td>
                    <td class="py-1.5 px-1.5 text-right text-ziks-text">${r.count}</td>
                    <td class="py-1.5 px-1.5 text-right text-ziks-text">${r.count ? fmtPct(r.wrExBe) : '—'}</td>
                    <td class="py-1.5 px-1.5 text-right font-bold ${cls}">${r.count ? fmtR(r.netR) : '—'}</td>
                    <td class="py-1.5 px-1.5 text-right ${cls}">${r.count ? fmtR(r.evNetR) : '—'}</td>
                    <td class="py-1.5 pl-1.5 text-right text-amber-300">${r.count ? `${r.avgMfe.toFixed(2)}R` : '—'}</td>
                  </tr>
                `;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>
    `;
  }

  function renderMatricesHtml(s) {
    return `
      <div class="grid grid-cols-1 lg:grid-cols-3 gap-4">
        ${renderMatrixTableCard('Symbol Performance', s.bySymbol)}
        ${renderMatrixTableCard('Session Performance', s.bySession)}
        ${renderMatrixTableCard('MMB Stage Performance', s.byMmb)}
      </div>
    `;
  }

  function renderPropSimulatorHtml(s) {
    const p = s.prop;
    const statusBadge = p.status === 'PASS'
      ? 'bg-[#089981]/20 border-[#089981] text-[#34d399]'
      : p.status === 'FAIL'
        ? 'bg-[#f23645]/20 border-[#f23645] text-[#f23645]'
        : 'bg-[#2962ff]/20 border-[#2962ff] text-[#699bff]';

    const reasonText = p.status === 'PASS'
      ? `Reached the ${p.targetPct}% profit target on trade #${p.targetReachedAt} with zero rule breaches.`
      : p.status === 'FAIL'
        ? (p.breachedDailyAt ? `Breached Max Daily DD (${p.maxDailyPct}%) on trade #${p.breachedDailyAt}.` : `Breached Max Total DD (${p.maxTotalPct}%) on trade #${p.breachedTotalAt}.`)
        : (p.estTradesToTarget
          ? `Target not yet reached. At current Net EV (${fmtR(s.evNetR)}), estimated ~${p.estTradesToTarget} trades required.`
          : 'Current sequence has negative or flat Net EV; unable to project trades to target.');

    return `
      <div class="chj-card p-3.5 space-y-3">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h3 class="text-xs font-bold uppercase tracking-wider text-white">Prop Account Stress Simulator</h3>
            <div class="text-[10px] text-ziks-muted">Stress-tests your actual trade sequence against bullet risk and prop drawdown rules</div>
          </div>
          <span class="px-2.5 py-1 rounded-[3px] border font-mono text-xs font-extrabold ${statusBadge}">
            ${p.status}
          </span>
        </div>

        <div class="grid grid-cols-2 sm:grid-cols-5 gap-2.5 font-mono chj-no-print">
          <div>
            <span class="chj-label">Account Size ($)</span>
            <input id="chj-prop-acc" type="number" step="10000" min="5000" value="${p.startBal}" class="chj-input tabular-nums" />
          </div>
          <div>
            <span class="chj-label">Profit Target (%)</span>
            <div class="flex gap-1">
              <input id="chj-prop-target" type="number" step="0.5" min="1" value="${p.targetPct}" class="chj-input tabular-nums" />
              <button type="button" data-ptarget="8" class="chj-prop-quick chj-chip">8%</button>
              <button type="button" data-ptarget="10" class="chj-prop-quick chj-chip">10%</button>
            </div>
          </div>
          <div>
            <span class="chj-label">Max Daily DD (%)</span>
            <input id="chj-prop-ddd" type="number" step="0.5" min="1" value="${p.maxDailyPct}" class="chj-input tabular-nums" />
          </div>
          <div>
            <span class="chj-label">Max Total DD (%)</span>
            <input id="chj-prop-tdd" type="number" step="0.5" min="1" value="${p.maxTotalPct}" class="chj-input tabular-nums" />
          </div>
          <div>
            <span class="chj-label">Risk per Bullet (%)</span>
            <select id="chj-prop-risk" class="chj-input tabular-nums">
              ${[0.125, 0.2, 0.25, 0.375, 0.5, 1.0].map((r) => `<option value="${r}" ${Math.abs(p.riskPct - r) < 0.001 ? 'selected' : ''}>${r}% (${fmtUsd(p.startBal * r / 100, false)})</option>`).join('')}
            </select>
          </div>
        </div>

        <div class="grid grid-cols-2 lg:grid-cols-4 gap-2.5 font-mono tabular-nums">
          <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
            <div class="text-[9px] text-ziks-muted uppercase">Hit ${p.targetPct}% Target</div>
            <div class="text-sm font-bold text-white mt-0.5">${p.targetReachedAt ? `Trade #${p.targetReachedAt}` : (p.estTradesToTarget ? `~${p.estTradesToTarget} Trades (Est.)` : '—')}</div>
          </div>
          <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
            <div class="text-[9px] text-ziks-muted uppercase">Worst Total DD</div>
            <div class="text-sm font-bold ${p.worstTotalDdPct >= p.maxTotalPct ? 'text-[#f23645]' : 'text-amber-300'} mt-0.5">-${p.worstTotalDdPct.toFixed(2)}% (${fmtUsd(-p.worstTotalDdUsd, true)})</div>
          </div>
          <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
            <div class="text-[9px] text-ziks-muted uppercase">Worst Daily DD</div>
            <div class="text-sm font-bold ${p.worstDailyDdPct >= p.maxDailyPct ? 'text-[#f23645]' : 'text-amber-300'} mt-0.5">-${p.worstDailyDdPct.toFixed(2)}% (${fmtUsd(-p.worstDailyDdUsd, true)})</div>
          </div>
          <div class="p-2.5 rounded-[3px] bg-[#0b0e14] border border-[#1e2433]">
            <div class="text-[9px] text-ziks-muted uppercase">Simulated Ending Balance</div>
            <div class="text-sm font-bold ${p.finalReturnPct >= 0 ? 'text-[#089981]' : 'text-[#f23645]'} mt-0.5">${fmtUsd(p.balance, false)} (${fmtPct(p.finalReturnPct, 2, true)})</div>
          </div>
        </div>

        <div class="text-[11px] font-mono text-ziks-text bg-[#0b0e14] border border-[#1e2433] rounded-[3px] px-3 py-2">
          ${esc(reasonText)}
        </div>
      </div>
    `;
  }

  function renderRecentHistoryPreviewHtml(enriched) {
    const preview = enriched.slice().reverse().slice(0, 15);
    return `
      <div class="chj-card p-3.5">
        <div class="flex items-center justify-between mb-2">
          <h3 class="text-xs font-bold uppercase tracking-wider text-white">Recent Trades (${preview.length} / ${enriched.length})</h3>
          <button type="button" id="chj-goto-full-history" class="text-[10px] font-mono font-bold text-[#699bff] hover:underline cursor-pointer chj-no-print">Open Full History →</button>
        </div>
        ${buildTradesTableHtml(preview, false)}
      </div>
    `;
  }

  function renderHistoryTabHtml(enriched) {
    const sorted = enriched.slice().sort((a, b) => {
      const col = jState.historySort.col;
      const dir = jState.historySort.dir === 'asc' ? 1 : -1;
      let va = 0;
      let vb = 0;
      if (col === 'date') return (String(a.trade.date || '').localeCompare(String(b.trade.date || ''))) * dir;
      if (col === 'symbol') return (canonicalSymbol(a.trade.symbol).localeCompare(canonicalSymbol(b.trade.symbol))) * dir;
      if (col === 'grossR') { va = a.m.grossR; vb = b.m.grossR; }
      else if (col === 'netR') { va = a.m.netR; vb = b.m.netR; }
      else if (col === 'mfeR') { va = a.m.mfeR; vb = b.m.mfeR; }
      else if (col === 'frictionR') { va = a.m.frictionR; vb = b.m.frictionR; }
      return (va - vb) * dir;
    });

    return `
      <div class="chj-card p-3.5">
        <div class="flex items-center justify-between mb-2.5">
          <h3 class="text-xs font-bold uppercase tracking-wider text-white">Full Trade History (${sorted.length} Trades)</h3>
          <span class="text-[10px] font-mono text-ziks-muted">Click a row to inspect chart screenshot · Click column headers to sort</span>
        </div>
        ${buildTradesTableHtml(sorted, true)}
      </div>
    `;
  }

  function buildTradesTableHtml(rows, sortable) {
    if (!rows.length) {
      return `<div class="py-8 text-center text-xs font-mono text-ziks-muted">No trades match the active filters.</div>`;
    }
    const sortArrow = (c) => (sortable && jState.historySort.col === c ? (jState.historySort.dir === 'desc' ? ' ↓' : ' ↑') : '');
    const thCls = (c) => sortable ? `cursor-pointer hover:text-white chj-sort-th` : '';

    return `
      <div class="overflow-x-auto">
        <table class="w-full text-left border-collapse font-mono text-[11px] tabular-nums">
          <thead>
            <tr class="border-b border-[#1e2433] text-[9px] text-ziks-muted uppercase">
              <th class="py-1.5 pr-2">#</th>
              <th class="py-1.5 px-1.5 ${thCls('date')}" data-sort="date">Date${sortArrow('date')}</th>
              <th class="py-1.5 px-1.5">Mode</th>
              <th class="py-1.5 px-1.5 ${thCls('symbol')}" data-sort="symbol">Symbol${sortArrow('symbol')}</th>
              <th class="py-1.5 px-1.5">Dir</th>
              <th class="py-1.5 px-1.5">MMB / Bullet</th>
              <th class="py-1.5 px-1.5">Session</th>
              <th class="py-1.5 px-1.5 text-right ${thCls('grossR')}" data-sort="grossR">Gross R${sortArrow('grossR')}</th>
              <th class="py-1.5 px-1.5 text-right ${thCls('frictionR')}" data-sort="frictionR">Friction${sortArrow('frictionR')}</th>
              <th class="py-1.5 px-1.5 text-right ${thCls('netR')}" data-sort="netR">Net R${sortArrow('netR')}</th>
              <th class="py-1.5 px-1.5 text-right ${thCls('mfeR')}" data-sort="mfeR">MFE${sortArrow('mfeR')}</th>
              <th class="py-1.5 px-1.5">Chart</th>
              <th class="py-1.5 px-1.5">Notes / Tags</th>
              <th class="py-1.5 pl-1.5 text-right chj-no-print">Actions</th>
            </tr>
          </thead>
          <tbody class="divide-y divide-[#1e2433]/60">
            ${rows.map((row) => {
              const t = row.trade;
              const m = row.m;
              const dirCls = t.direction === 'LONG' ? 'bg-[#089981]/20 text-[#34d399]' : 'bg-[#f23645]/20 text-[#f23645]';
              const netCls = m.netR > 0 ? 'text-[#089981]' : (m.netR < 0 ? 'text-[#f23645]' : 'text-ziks-muted');
              const tagsHtml = (t.tags || []).slice(0, 2).map((tg) => `<span class="px-1 rounded-[2px] bg-amber-500/15 text-amber-300 text-[8px]">${esc(tg)}</span>`).join(' ');
              return `
                <tr class="hover:bg-[#1c2232]/70 cursor-pointer chj-trade-row" data-tid="${esc(t.id)}">
                  <td class="py-1.5 pr-2 text-ziks-muted">${row.index}</td>
                  <td class="py-1.5 px-1.5 whitespace-nowrap text-ziks-text">${esc(formatDisplayDate(t.date))}</td>
                  <td class="py-1.5 px-1.5"><span class="px-1 py-0.2 rounded-[2px] text-[9px] ${t.mode === 'LIVE' ? 'bg-[#089981]/20 text-[#34d399]' : 'bg-[#2962ff]/20 text-[#699bff]'}">${esc(t.mode)}</span></td>
                  <td class="py-1.5 px-1.5 font-bold text-white">${esc(canonicalSymbol(t.symbol))}</td>
                  <td class="py-1.5 px-1.5"><span class="px-1 py-0.2 rounded-[2px] text-[9px] font-bold ${dirCls}">${esc(t.direction)}</span></td>
                  <td class="py-1.5 px-1.5 whitespace-nowrap text-ziks-text">${esc(t.mmbStage)} · <span class="text-ziks-muted">${esc(t.bulletType)}</span></td>
                  <td class="py-1.5 px-1.5 text-ziks-muted">${esc(t.session)}</td>
                  <td class="py-1.5 px-1.5 text-right text-[#699bff]">${fmtR(m.grossR)}</td>
                  <td class="py-1.5 px-1.5 text-right text-amber-300">-${m.frictionR.toFixed(2)}R</td>
                  <td class="py-1.5 px-1.5 text-right font-bold ${netCls}">${fmtR(m.netR)}</td>
                  <td class="py-1.5 px-1.5 text-right text-[#34d399]">${m.mfeR.toFixed(2)}R</td>
                  <td class="py-1.5 px-1.5">
                    ${t.imageDataUrl
                      ? `<img src="${t.imageDataUrl}" alt="chart" class="w-10 h-6 object-cover rounded-[2px] border border-[#2a3246]" />`
                      : `<span class="text-[9px] text-ziks-muted">—</span>`}
                  </td>
                  <td class="py-1.5 px-1.5 max-w-[180px] truncate font-sans text-[10px]">
                    ${tagsHtml} <span class="text-ziks-muted">${esc(t.notes || '')}</span>
                  </td>
                  <td class="py-1.5 pl-1.5 text-right whitespace-nowrap chj-no-print">
                    <button type="button" class="chj-row-edit px-1.5 py-0.5 rounded-[2px] bg-[#0b0e14] hover:bg-[#2962ff] border border-[#2a3246] text-[9px] text-ziks-text hover:text-white cursor-pointer mr-1" data-tid="${esc(t.id)}">Edit</button>
                    <button type="button" class="chj-row-del px-1.5 py-0.5 rounded-[2px] bg-[#0b0e14] hover:bg-[#f23645] border border-[#2a3246] text-[9px] text-[#f23645] hover:text-white cursor-pointer" data-tid="${esc(t.id)}">Delete</button>
                  </td>
                </tr>
              `;
            }).join('')}
          </tbody>
        </table>
      </div>
    `;
  }

  // ===========================================================================
  // 12. SETTINGS TAB (FRICTION COST PROFILES)
  // ===========================================================================
  function renderSettingsTabHtml() {
    const s = jState.settings;
    const keys = ['XAUUSD', 'US100', 'BTC-USDT', 'OTHER'];
    return `
      <div class="max-w-4xl mx-auto space-y-4">
        <div class="chj-card p-4 space-y-3">
          <div class="flex items-center justify-between">
            <div>
              <h3 class="text-xs font-bold uppercase tracking-wider text-white">Account &amp; Friction Cost Settings</h3>
              <div class="text-[10px] text-ziks-muted">All Net R and Net $ analytics use these instrument cost profiles.</div>
            </div>
            <button type="button" id="chj-set-reset" class="px-2.5 py-1 rounded-[3px] bg-[#0b0e14] hover:bg-[#f23645]/20 border border-[#2a3246] text-[10px] font-mono text-ziks-muted hover:text-[#f23645] cursor-pointer">Reset to Defaults</button>
          </div>

          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3 font-mono">
            <div>
              <span class="chj-label">Base Account Size ($)</span>
              <input id="chj-set-acc" type="number" step="5000" min="1000" value="${s.accountSize}" class="chj-input tabular-nums" />
            </div>
            <div class="flex items-center pt-4">
              <label class="inline-flex items-center gap-2 text-xs text-ziks-text cursor-pointer">
                <input id="chj-set-fallback-stop" type="checkbox" ${s.useDefaultStopFallback ? 'checked' : ''} class="accent-[#2962ff] cursor-pointer" />
                <span>Estimate friction using profile default stop when stop distance is omitted</span>
              </label>
            </div>
          </div>
        </div>

        <div class="grid grid-cols-1 md:grid-cols-2 gap-3">
          ${keys.map((k) => {
            const p = s.profiles[k];
            const commLabel = p.commissionType === 'pct_notional' ? 'Commission (% round-trip)' : 'Commission ($ / lot)';
            const commVal = p.commissionType === 'pct_notional' ? p.commissionPct : p.commissionPerLot;
            const swapLabel = p.swapType === 'points_per_lot'
              ? 'Overnight Swap (pts / lot)'
              : (p.swapType === 'pct_notional_daily' ? 'Daily Funding (% notional)' : 'Overnight Swap ($ / lot)');
            return `
              <div class="chj-card p-3.5 space-y-2.5 font-mono" data-prof-key="${k}">
                <div class="flex items-center justify-between border-b border-[#1e2433] pb-1.5">
                  <span class="text-xs font-bold text-white">${esc(p.label)}</span>
                  <span class="text-[9px] text-[#699bff]">1 Lot = ${p.contractSize} units</span>
                </div>
                <div class="grid grid-cols-2 gap-2">
                  <div>
                    <span class="chj-label">${commLabel}</span>
                    <input data-pf="comm" type="number" step="any" value="${commVal}" class="chj-input tabular-nums" />
                  </div>
                  <div>
                    <span class="chj-label">Default Spread ($ / pt)</span>
                    <input data-pf="spread" type="number" step="any" value="${p.spread}" class="chj-input tabular-nums" />
                  </div>
                  <div>
                    <span class="chj-label">${swapLabel}</span>
                    <input data-pf="swap" type="number" step="any" value="${p.swapValue}" class="chj-input tabular-nums" />
                  </div>
                  <div>
                    <span class="chj-label">Default Stop ($ / pt)</span>
                    <input data-pf="defaultStop" type="number" step="any" value="${p.defaultStop}" class="chj-input tabular-nums" />
                  </div>
                </div>
              </div>
            `;
          }).join('')}
        </div>

        <div class="flex justify-end">
          <button type="button" id="chj-set-save" class="px-4 py-2 rounded-[3px] bg-[#089981] hover:bg-[#07826d] text-white font-mono text-xs font-bold cursor-pointer shadow">Save Cost Profiles</button>
        </div>
      </div>
    `;
  }

  function bindSettingsTabEvents() {
    document.getElementById('chj-set-save')?.addEventListener('click', async () => {
      const next = deepClone(jState.settings);
      next.accountSize = Math.max(1000, Number(document.getElementById('chj-set-acc')?.value) || 100000);
      next.useDefaultStopFallback = !!document.getElementById('chj-set-fallback-stop')?.checked;

      document.querySelectorAll('[data-prof-key]').forEach((card) => {
        const k = card.getAttribute('data-prof-key');
        const p = next.profiles[k];
        if (!p) return;
        const comm = parseFloat(card.querySelector('[data-pf="comm"]')?.value || '0');
        const spread = parseFloat(card.querySelector('[data-pf="spread"]')?.value || '0');
        const swap = parseFloat(card.querySelector('[data-pf="swap"]')?.value || '0');
        const defStop = parseFloat(card.querySelector('[data-pf="defaultStop"]')?.value || '0');
        if (p.commissionType === 'pct_notional') p.commissionPct = isFinite(comm) ? comm : 0;
        else p.commissionPerLot = isFinite(comm) ? comm : 0;
        p.spread = isFinite(spread) ? spread : 0;
        p.swapValue = isFinite(swap) ? swap : 0;
        p.defaultStop = isFinite(defStop) && defStop > 0 ? defStop : p.defaultStop;
      });

      jState.settings = next;
      jState.propSim.accountSize = next.accountSize;
      await idbPutMeta(`settings_${jState.uid}`, next);
      syncBackupWithServer('saveSettings');
      notify('Cost profiles saved and Net R metrics updated.', 'success');
    });

    document.getElementById('chj-set-reset')?.addEventListener('click', async () => {
      jState.settings = deepClone(DEFAULT_SETTINGS);
      await idbPutMeta(`settings_${jState.uid}`, jState.settings);
      syncBackupWithServer('saveSettings');
      renderReportDashboard();
      notify('Cost profiles reset to defaults.', 'info');
    });
  }

  // ===========================================================================
  // 13. LIGHTBOX + HISTORY + OVERVIEW EVENTS
  // ===========================================================================
  function openLightbox(tradeId) {
    const trade = jState.trades.find((t) => t.id === tradeId);
    if (!trade) return;
    jState.lightboxTradeId = tradeId;
    const m = computeTradeMetrics(trade);

    document.getElementById('chj-lb-title').textContent =
      `${canonicalSymbol(trade.symbol)} · ${trade.direction} · ${formatDisplayDate(trade.date)} · ${trade.mmbStage} / ${trade.bulletType}`;

    const body = document.getElementById('chj-lb-body');
    body.innerHTML = `
      <div class="lg:col-span-8 bg-[#0b0e14] border border-[#1e2433] rounded-[3px] flex items-center justify-center min-h-[260px] p-2">
        ${trade.imageDataUrl
          ? `<img src="${trade.imageDataUrl}" alt="Trade Screenshot" class="max-w-full max-h-[76vh] object-contain rounded-[2px]" />`
          : `<div class="text-xs font-mono text-ziks-muted">No chart screenshot attached to this trade.</div>`}
      </div>
      <div class="lg:col-span-4 space-y-2.5 font-mono text-[11px] tabular-nums">
        <div class="p-3 rounded-[3px] bg-[#0b0e14] border border-[#1e2433] space-y-1.5">
          <div class="flex justify-between"><span class="text-ziks-muted">Mode / Session:</span><span class="text-white font-bold">${esc(trade.mode)} · ${esc(trade.session)}</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">E-V-C Sequence:</span><span class="text-[#699bff]">${esc(trade.tfStack || '—')}</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">MMB / Bullet:</span><span class="text-white">${esc(trade.mmbStage)} · ${esc(trade.bulletType)}</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">Risk / Size:</span><span class="text-white">${trade.riskPct}% (${fmtUsd(m.riskUsd, false)}) · ${m.lots.toFixed(2)} lot</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">Stop / Entry:</span><span class="text-white">${trade.stopDistance || (m.stopDistance + ' (est.)')} · ${trade.entryPrice || '—'}</span></div>
        </div>

        <div class="p-3 rounded-[3px] bg-[#0b0e14] border border-[#1e2433] space-y-1.5">
          <div class="flex justify-between"><span class="text-ziks-muted">Gross R / $:</span><span class="text-[#699bff] font-bold">${fmtR(m.grossR)} (${fmtUsd(m.grossUsd)})</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">Commission + Spread:</span><span class="text-amber-300">-${fmtUsd(m.commissionUsd + m.spreadCostUsd, false)}</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">Swap (${m.effectiveNights}n):</span><span class="text-amber-300">-${fmtUsd(m.swapCostUsd, false)}</span></div>
          <div class="flex justify-between border-t border-[#1e2433] pt-1.5"><span class="text-white font-bold">Net R / $:</span><span class="font-bold ${m.netR >= 0 ? 'text-[#089981]' : 'text-[#f23645]'}">${fmtR(m.netR)} (${fmtUsd(m.netUsd)})</span></div>
          <div class="flex justify-between"><span class="text-ziks-muted">MFE (Max R):</span><span class="text-[#34d399] font-bold">${m.mfeR.toFixed(2)}R</span></div>
        </div>

        ${(trade.tags && trade.tags.length) ? `
          <div class="flex flex-wrap gap-1">
            ${trade.tags.map((tg) => `<span class="px-2 py-0.5 rounded-[2px] bg-amber-500/15 border border-amber-500/35 text-amber-300 text-[10px]">${esc(tg)}</span>`).join('')}
          </div>
        ` : ''}

        <div class="p-3 rounded-[3px] bg-[#0b0e14] border border-[#1e2433] font-sans text-xs text-ziks-text whitespace-pre-wrap min-h-[70px]">
          ${esc(trade.notes || 'No notes added.')}
        </div>
      </div>
    `;

    document.getElementById('chj-lightbox-modal').classList.remove('hidden');
  }

  function closeLightbox() {
    document.getElementById('chj-lightbox-modal')?.classList.add('hidden');
    jState.lightboxTradeId = null;
  }

  function bindOverviewInteractiveEvents() {
    document.querySelectorAll('.chj-eq-unit-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        jState.equityUnit = btn.getAttribute('data-eq-unit');
        renderReportDashboard();
      });
    });

    document.querySelectorAll('.chj-mfe-mode-btn').forEach((btn) => {
      btn.addEventListener('click', () => {
        jState.mfeMissMode = btn.getAttribute('data-mfe-mode');
        renderReportDashboard();
      });
    });

    document.getElementById('chj-goto-full-history')?.addEventListener('click', () => {
      jState.activeReportTab = 'history';
      syncReportTabsUI();
      renderReportDashboard();
    });

    // Prop Simulator live controls
    const reSim = () => {
      jState.propSim.accountSize = Math.max(1000, Number(document.getElementById('chj-prop-acc')?.value) || 100000);
      jState.propSim.profitTargetPct = Math.max(0.5, Number(document.getElementById('chj-prop-target')?.value) || 8);
      jState.propSim.maxDailyDdPct = Math.max(0.5, Number(document.getElementById('chj-prop-ddd')?.value) || 5);
      jState.propSim.maxTotalDdPct = Math.max(1, Number(document.getElementById('chj-prop-tdd')?.value) || 10);
      jState.propSim.riskPerBulletPct = Math.max(0.01, Number(document.getElementById('chj-prop-risk')?.value) || 0.125);
      renderReportDashboard();
    };
    ['chj-prop-acc', 'chj-prop-target', 'chj-prop-ddd', 'chj-prop-tdd', 'chj-prop-risk'].forEach((id) => {
      document.getElementById(id)?.addEventListener('change', reSim);
    });
    document.querySelectorAll('.chj-prop-quick').forEach((btn) => {
      btn.addEventListener('click', () => {
        jState.propSim.profitTargetPct = Number(btn.getAttribute('data-ptarget'));
        renderReportDashboard();
      });
    });
  }

  function bindHistoryTabEvents() {
    document.querySelectorAll('.chj-sort-th').forEach((th) => {
      th.addEventListener('click', () => {
        const col = th.getAttribute('data-sort');
        if (jState.historySort.col === col) {
          jState.historySort.dir = jState.historySort.dir === 'desc' ? 'asc' : 'desc';
        } else {
          jState.historySort.col = col;
          jState.historySort.dir = 'desc';
        }
        renderReportDashboard();
      });
    });

    document.querySelectorAll('.chj-trade-row').forEach((tr) => {
      tr.addEventListener('click', (e) => {
        if (e.target.closest('.chj-row-edit') || e.target.closest('.chj-row-del')) return;
        openLightbox(tr.getAttribute('data-tid'));
      });
    });

    document.querySelectorAll('.chj-row-edit').forEach((btn) => {
      btn.addEventListener('click', (e) => {
        e.stopPropagation();
        const t = jState.trades.find((x) => x.id === btn.getAttribute('data-tid'));
        if (t) openQuickEntry({ editTrade: t });
      });
    });

    document.querySelectorAll('.chj-row-del').forEach((btn) => {
      btn.addEventListener('click', async (e) => {
        e.stopPropagation();
        const id = btn.getAttribute('data-tid');
        const t = jState.trades.find((x) => x.id === id);
        if (!t) return;
        const ok = await confirmAction({
          title: 'Delete Trade',
          desc: `Permanently delete ${canonicalSymbol(t.symbol)} (${formatDisplayDate(t.date)})?`,
          confirmText: 'Delete',
          danger: true
        });
        if (!ok) return;
        await idbDeleteTrade(id);
        jState.trades = jState.trades.filter((x) => x.id !== id);
        syncBackupWithServer('deleteTrade', id);
        updateHeaderBadge();
        renderReportDashboard();
        notify('Trade deleted.', 'info');
      });
    });
  }

  // ===========================================================================
  // 14. EXPORT JSON / IMPORT JSON / EXPORT CSV / PRINT PDF
  // ===========================================================================
  function downloadBlob(blob, filename) {
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    setTimeout(() => {
      a.remove();
      URL.revokeObjectURL(url);
    }, 200);
  }

  function exportJsonBackup() {
    const payload = {
      app: 'CHAWIES_PRO_JOURNAL',
      version: 1,
      exportedAt: new Date().toISOString(),
      uid: jState.uid,
      settings: jState.settings,
      trades: jState.trades
    };
    const dateTag = new Date().toISOString().slice(0, 10);
    downloadBlob(
      new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' }),
      `chawies-journal-backup-${dateTag}.json`
    );
    notify(`Exported ${jState.trades.length} trades to JSON backup.`, 'success');
  }

  async function importJsonBackup(file) {
    if (!file) return;
    try {
      const text = await file.text();
      const parsed = JSON.parse(text);
      const list = Array.isArray(parsed) ? parsed : (Array.isArray(parsed?.trades) ? parsed.trades : null);
      if (!list) {
        notify('Invalid JSON backup file.', 'error');
        return;
      }

      const now = Date.now();
      const byId = new Map(jState.trades.map((t) => [t.id, t]));
      const toSave = [];
      list.forEach((raw, idx) => {
        if (!raw || typeof raw !== 'object') return;
        const id = String(raw.id || `imp_${now}_${idx}`);
        const rec = {
          ...raw,
          id,
          uid: jState.uid,
          symbol: canonicalSymbol(raw.symbol || 'XAUUSD'),
          createdAt: Number(raw.createdAt || now + idx),
          updatedAt: Number(raw.updatedAt || now)
        };
        byId.set(id, rec);
        toSave.push(rec);
      });

      if (toSave.length > 0) {
        await idbPutManyTrades(toSave);
      }
      if (parsed && parsed.settings && typeof parsed.settings === 'object') {
        jState.settings = getMergedSettings(parsed.settings);
        await idbPutMeta(`settings_${jState.uid}`, jState.settings);
      }

      jState.trades = sortTradesChrono(Array.from(byId.values()));
      syncBackupWithServer('pushAll');
      updateHeaderBadge();
      populateFilterSymbols();
      renderReportDashboard();
      notify(`Restored ${toSave.length} trades from JSON backup.`, 'success');
    } catch (err) {
      notify(`JSON import error: ${err?.message || err}`, 'error');
    }
  }

  function exportCsvReport() {
    const filtered = sortTradesChrono(getFilteredTrades());
    if (!filtered.length) {
      notify('No trades to export.', 'warn');
      return;
    }
    const headers = [
      'No', 'Date', 'Mode', 'Symbol', 'Direction', 'Timeframes', 'MMB', 'Bullet', 'Session',
      'RiskPct', 'RiskUsd', 'EntryPrice', 'StopDistance', 'Lots',
      'GrossR', 'GrossUsd', 'CommissionUsd', 'SpreadUsd', 'SwapNights', 'Friday3x', 'SwapUsd',
      'FrictionR', 'NetR', 'NetUsd', 'MfeR', 'Tags', 'Notes'
    ];
    const csvEsc = (v) => `"${String(v ?? '').replace(/"/g, '""')}"`;
    const lines = [headers.join(',')];
    filtered.forEach((t, idx) => {
      const m = computeTradeMetrics(t);
      lines.push([
        idx + 1,
        t.date,
        t.mode,
        canonicalSymbol(t.symbol),
        t.direction,
        t.tfStack,
        t.mmbStage,
        t.bulletType,
        t.session,
        t.riskPct,
        m.riskUsd.toFixed(2),
        t.entryPrice || '',
        t.stopDistance || '',
        m.lots.toFixed(4),
        m.grossR.toFixed(2),
        m.grossUsd.toFixed(2),
        m.commissionUsd.toFixed(2),
        m.spreadCostUsd.toFixed(2),
        t.swapNights || 0,
        t.fridayTripleSwap ? 'YES' : 'NO',
        m.swapCostUsd.toFixed(2),
        m.frictionR.toFixed(4),
        m.netR.toFixed(2),
        m.netUsd.toFixed(2),
        m.mfeR.toFixed(2),
        (t.tags || []).join('|'),
        t.notes || ''
      ].map(csvEsc).join(','));
    });

    const dateTag = new Date().toISOString().slice(0, 10);
    downloadBlob(
      new Blob(['\uFEFF' + lines.join('\n')], { type: 'text/csv;charset=utf-8' }),
      `chawies-journal-${dateTag}.csv`
    );
    notify(`Exported ${filtered.length} trades to CSV.`, 'success');
  }

  function bindReportEvents() {
    document.querySelectorAll('.chj-rtab').forEach((btn) => {
      btn.addEventListener('click', () => {
        jState.activeReportTab = btn.getAttribute('data-rtab');
        syncReportTabsUI();
        renderReportDashboard();
      });
    });

    document.getElementById('chj-rep-close').addEventListener('click', closeReportDashboard);
    document.getElementById('chj-rep-add-btn').addEventListener('click', () => openQuickEntry());
    document.getElementById('chj-rep-export-json').addEventListener('click', exportJsonBackup);
    document.getElementById('chj-rep-import-json').addEventListener('click', () => {
      document.getElementById('chj-import-json-input').click();
    });
    document.getElementById('chj-import-json-input').addEventListener('change', (e) => {
      const f = e.target.files && e.target.files[0];
      if (f) importJsonBackup(f);
      e.target.value = '';
    });
    document.getElementById('chj-rep-export-csv').addEventListener('click', exportCsvReport);
    document.getElementById('chj-rep-print-pdf').addEventListener('click', () => {
      if (jState.activeReportTab === 'settings') {
        jState.activeReportTab = 'overview';
        syncReportTabsUI();
        renderReportDashboard();
      }
      setTimeout(() => window.print(), 80);
    });

    // Filters
    const bindFlt = (id, key, evt = 'change') => {
      document.getElementById(id).addEventListener(evt, (e) => {
        jState.filters[key] = e.target.value;
        renderReportDashboard();
      });
    };
    bindFlt('chj-flt-mode', 'mode');
    bindFlt('chj-flt-symbol', 'symbol');
    bindFlt('chj-flt-session', 'session');
    bindFlt('chj-flt-mmb', 'mmb');
    bindFlt('chj-flt-from', 'dateFrom');
    bindFlt('chj-flt-to', 'dateTo');
    bindFlt('chj-flt-search', 'search', 'input');

    document.getElementById('chj-flt-reset').addEventListener('click', () => {
      jState.filters = { mode: 'ALL', symbol: 'ALL', session: 'ALL', mmb: 'ALL', dateFrom: '', dateTo: '', search: '' };
      document.getElementById('chj-flt-mode').value = 'ALL';
      document.getElementById('chj-flt-symbol').value = 'ALL';
      document.getElementById('chj-flt-session').value = 'ALL';
      document.getElementById('chj-flt-mmb').value = 'ALL';
      document.getElementById('chj-flt-from').value = '';
      document.getElementById('chj-flt-to').value = '';
      document.getElementById('chj-flt-search').value = '';
      renderReportDashboard();
    });

    // Lightbox events
    const lbModal = document.getElementById('chj-lightbox-modal');
    lbModal.addEventListener('click', (e) => {
      if (e.target === lbModal) closeLightbox();
    });
    document.getElementById('chj-lb-close').addEventListener('click', closeLightbox);
    document.getElementById('chj-lb-edit').addEventListener('click', () => {
      const t = jState.trades.find((x) => x.id === jState.lightboxTradeId);
      closeLightbox();
      if (t) openQuickEntry({ editTrade: t });
    });
  }

  function bindGlobalShortcuts() {
    window.addEventListener('keydown', (e) => {
      // Alt+J toggles Quick Entry Drawer
      if (e.altKey && !e.ctrlKey && !e.metaKey && (e.key === 'j' || e.key === 'J')) {
        e.preventDefault();
        if (jState.drawerOpen) closeQuickEntry();
        else openQuickEntry();
        return;
      }

      if (e.key === 'Escape') {
        const customDlg = document.getElementById('custom-dialog-modal');
        if (customDlg && !customDlg.classList.contains('hidden')) return;
        if (jState.lightboxTradeId) {
          closeLightbox();
        } else if (jState.drawerOpen) {
          closeQuickEntry();
        } else if (jState.reportOpen) {
          closeReportDashboard();
        }
      }
    });
  }

  function updateHeaderBadge() {
    const badge = document.getElementById('journal-report-count-badge');
    if (badge) {
      badge.textContent = String(jState.trades.length);
    }
  }

  // ===========================================================================
  // 15. PUBLIC API & AUTO-INITIALIZATION
  // ===========================================================================
  window.ChawiesJournal = {
    openQuickEntry(opts = {}) {
      openQuickEntry(opts);
    },
    openQuickForSymbol(symbol, event) {
      if (event) event.stopPropagation();
      openQuickEntry({ symbol });
    },
    openQuickForPane(paneIdx, event) {
      if (event) event.stopPropagation();
      openQuickEntry({ paneIdx });
    },
    openReport(tab = 'overview') {
      openReportDashboard(tab);
    },
    onUserReady(user) {
      ensureJournalModalsDOM();
      const uid = user && user.uid ? user.uid : getActiveUid();
      loadUserJournal(uid);
    },
    onUserLogout() {
      closeLightbox();
      closeQuickEntry();
      closeReportDashboard();
      jState.trades = [];
      jState.uid = 'local_guest';
      updateHeaderBadge();
    },
    getStats() {
      return computeAnalytics(getFilteredTrades());
    },
    getTrades() {
      return jState.trades.slice();
    },
    computeTradeMetrics
  };

  function bootJournal() {
    ensureJournalModalsDOM();
    const uid = getActiveUid();
    loadUserJournal(uid);
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', bootJournal);
  } else {
    bootJournal();
  }
})();
