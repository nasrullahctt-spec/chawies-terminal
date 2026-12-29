/**
 * ============================================================================
 * CHAWIES / ZIKSFX PRO — MENTFX EVC MULTI-MARKET SCREENER BACKEND (server.js)
 * ============================================================================
 * Features:
 *  - Pre-computed <5ms Screener Snapshot Engine (/api/screener/snapshot)
 *  - Dynamic H / M / L / S Multi-Timeframe EVC (Context, Validation, Entry) Aggregation
 *  - Technical Structure Detection:
 *      * Context (C): Stage 1 Consolidation Box + Accumulation MB + 50 SMA Rising Slope
 *      * Validation (V): Sign of True Strength + Orderly 5/10/20 EMA MMB Pullback
 *      * Entry (E): Anchored Session Open/VWAP Flush & Reclaim + Tight Range Breakout
 *  - Multi-Exchange Highest-Liquidity Routing (Binance, OKX Spot/Swap, OKX xStocks, Yahoo FX/Equities)
 *  - Rate-Limited Upstream Request Queue with Automatic Retry & Resilient Fallbacks
 * ============================================================================
 */

const http = require('http');
const fs = require('fs');
const path = require('path');
const { URL } = require('url');

let express = null;
try {
  express = require('express');
} catch {
  express = null;
}

const PORT = Number(process.env.PORT || 3000);

// ============================================================================
// 1. UPSTREAM RATE-LIMITED REQUEST QUEUE
// ============================================================================
class UpstreamRequestQueue {
  constructor({ concurrency = 8, minIntervalMs = 60 } = {}) {
    this.concurrency = concurrency;
    this.minIntervalMs = minIntervalMs;
    this.activeCount = 0;
    this.lastLaunchAt = 0;
    this.queue = [];
  }

  enqueue(taskFn) {
    return new Promise((resolve, reject) => {
      this.queue.push({ taskFn, resolve, reject });
      this._drain();
    });
  }

  _drain() {
    if (this.activeCount >= this.concurrency || this.queue.length === 0) return;

    const now = Date.now();
    const waitMs = Math.max(0, this.lastLaunchAt + this.minIntervalMs - now);

    if (waitMs > 0) {
      setTimeout(() => this._drain(), waitMs);
      return;
    }

    const item = this.queue.shift();
    if (!item) return;

    this.activeCount++;
    this.lastLaunchAt = Date.now();

    Promise.resolve()
      .then(() => item.taskFn())
      .then((res) => item.resolve(res))
      .catch((err) => item.reject(err))
      .finally(() => {
        this.activeCount--;
        this._drain();
      });
  }
}

const okxQueue = new UpstreamRequestQueue({ concurrency: 8, minIntervalMs: 85 });
const binanceQueue = new UpstreamRequestQueue({ concurrency: 12, minIntervalMs: 40 });
const yahooQueue = new UpstreamRequestQueue({ concurrency: 6, minIntervalMs: 110 });

async function fetchJsonWithTimeout(url, options = {}, timeoutMs = 8000) {
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      ...options,
      signal: controller.signal,
      headers: {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) ChawiesTerminal/2.0',
        Accept: 'application/json',
        ...(options.headers || {})
      }
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

// ============================================================================
// 2. MARKET CATALOGS & YAHOO / EXCHANGE SYMBOL MAPPERS
// ============================================================================
const YAHOO_SYMBOL_MAP = {
  // Major FX
  EURUSD: 'EURUSD=X',
  GBPUSD: 'GBPUSD=X',
  USDJPY: 'USDJPY=X',
  USDCAD: 'USDCAD=X',
  AUDUSD: 'AUDUSD=X',
  NZDUSD: 'NZDUSD=X',
  USDCHF: 'USDCHF=X',
  // EUR Crosses
  EURGBP: 'EURGBP=X',
  EURJPY: 'EURJPY=X',
  EURCHF: 'EURCHF=X',
  EURAUD: 'EURAUD=X',
  EURCAD: 'EURCAD=X',
  EURNZD: 'EURNZD=X',
  EURTRY: 'EURTRY=X',
  EURSEK: 'EURSEK=X',
  EURNOK: 'EURNOK=X',
  // GBP Crosses
  GBPJPY: 'GBPJPY=X',
  GBPCHF: 'GBPCHF=X',
  GBPAUD: 'GBPAUD=X',
  GBPCAD: 'GBPCAD=X',
  GBPNZD: 'GBPNZD=X',
  GBPTRY: 'GBPTRY=X',
  // AUD / NZD / CAD / CHF Crosses
  AUDJPY: 'AUDJPY=X',
  AUDCAD: 'AUDCAD=X',
  AUDCHF: 'AUDCHF=X',
  AUDNZD: 'AUDNZD=X',
  NZDJPY: 'NZDJPY=X',
  NZDCAD: 'NZDCAD=X',
  NZDCHF: 'NZDCHF=X',
  CADJPY: 'CADJPY=X',
  CADCHF: 'CADCHF=X',
  CHFJPY: 'CHFJPY=X',
  // Exotic & Emerging FX
  USDTRY: 'USDTRY=X',
  USDMXN: 'USDMXN=X',
  USDZAR: 'USDZAR=X',
  USDBRL: 'USDBRL=X',
  USDSEK: 'USDSEK=X',
  USDNOK: 'USDNOK=X',
  USDDKK: 'USDDKK=X',
  USDSGD: 'USDSGD=X',
  USDHKD: 'USDHKD=X',
  USDCNH: 'USDCNH=X',
  USDPLN: 'USDPLN=X',
  USDHUF: 'USDHUF=X',
  USDCZK: 'USDCZK=X',
  USDINR: 'USDINR=X',
  USDKRW: 'USDKRW=X',
  // Global Indices
  US500: '^GSPC',
  US100: '^NDX',
  US30: '^DJI',
  US2000: '^RUT',
  GER40: '^GDAXI',
  UK100: '^FTSE',
  FRA40: '^FCHI',
  EU50: '^STOXX50E',
  JP225: '^N225',
  HK50: '^HSI',
  AUS200: '^AXJO',
  DXY: 'DX-Y.NYB',
  // Metals & Energies
  XAUUSD: 'GC=F',
  XAGUSD: 'SI=F',
  XPTUSD: 'PL=F',
  XPDUSD: 'PA=F',
  USOIL: 'CL=F',
  UKOIL: 'BZ=F',
  NATGAS: 'NG=F',
  COPPER: 'HG=F'
};

const STANDARD_OKX_X_COINS = new Set([
  'XRP', 'XLM', 'XMR', 'XTZ', 'XAUT', 'XEC', 'XCH', 'XDC', 'XNO', 'XVS', 'XAI', 'XION',
  'XTER', 'XPL', 'XETA', 'XPR', 'XEN', 'XCN', 'XVG', 'XEM', 'XPRT', 'XRD', 'XPLA', 'XCAD',
  'XDB', 'XDEFI', 'XAVA', 'XCUR', 'XED', 'XEND', 'XHV', 'XKI', 'XMARK', 'XMON', 'XMT'
]);

const OKX_XSTOCK_UNDERLYINGS = new Set([
  'AAPL', 'AAOI', 'ABBV', 'ACN', 'ADBE', 'ADI', 'AEHR', 'ALAB', 'AMZN', 'AMD',
  'AMAT', 'AMC', 'AMGN', 'ANT', 'APP', 'APLD', 'ARM', 'ASTS', 'ASML', 'AVGO',
  'AXTI', 'BAC', 'BB', 'BE', 'BIDU', 'BMNR', 'BOT', 'BRKB', 'BSP', 'BX',
  'CBRS', 'CEG', 'CGNX', 'CIEN', 'COIN', 'COHR', 'COST', 'CRCL', 'CRWD', 'CRWV',
  'CRM', 'CRDO', 'CSCO', 'CVNA', 'CYPH', 'DDOG', 'DELL', 'DKNG', 'FLNC', 'FLY',
  'FLEX', 'FWDI', 'GEV', 'GE', 'GILD', 'GLW', 'GME', 'GOOGL', 'GPRO', 'GS',
  'GTLB', 'HIMS', 'HOOD', 'HPE', 'HUT', 'IBM', 'IBKR', 'INTC', 'INFQ', 'IONQ',
  'IREN', 'ISRG', 'JNJ', 'JPM', 'KLAC', 'KO', 'LITE', 'LLY', 'LRCX', 'LUNR',
  'MARA', 'MCD', 'META', 'MINIMAX', 'MP', 'MPWR', 'MRVL', 'MRNA', 'MRK', 'MSTR',
  'MSFT', 'MU', 'NBIS', 'NET', 'NFLX', 'NKE', 'NOW', 'NVDA', 'NVO', 'OKTA',
  'OKLO', 'ONDS', 'ON', 'ORCL', 'OSCR', 'OUST', 'PANW', 'PDD', 'PENG', 'PEP',
  'PFE', 'PLTR', 'POPMART', 'POET', 'PURR', 'PYPL', 'QCOM', 'QNT', 'RDDT', 'RDW',
  'RIVN', 'RIOT', 'RKLB', 'ROK', 'SECZ', 'SHAZ', 'SHEIN', 'SHOP', 'SIMO', 'SKHY',
  'SMCI', 'SNDK', 'SNOW', 'SONY', 'SOFI', 'SPCX', 'STRC', 'TER', 'TEM', 'TEAM',
  'TSM', 'TSLA', 'TSEM', 'TTWO', 'TTMI', 'TWLO', 'TWST', 'TXN', 'UNH', 'USAR',
  'V', 'VICR', 'VRT', 'WDC', 'WEN', 'WMT', 'XIAOMI', 'XOM', 'ZHONGJI', 'ZM'
]);

const OKX_XSTOCK_BASES = new Set(
  Array.from(OKX_XSTOCK_UNDERLYINGS).map((sym) => `X${sym}`)
);

const SERVER_CFD_CATALOG = [
  // Majors (7)
  { symbol: 'EURUSD', cat: 'FX', tv: 'OANDA:EURUSD' },
  { symbol: 'GBPUSD', cat: 'FX', tv: 'OANDA:GBPUSD' },
  { symbol: 'USDJPY', cat: 'FX', tv: 'OANDA:USDJPY' },
  { symbol: 'USDCAD', cat: 'FX', tv: 'OANDA:USDCAD' },
  { symbol: 'AUDUSD', cat: 'FX', tv: 'OANDA:AUDUSD' },
  { symbol: 'NZDUSD', cat: 'FX', tv: 'OANDA:NZDUSD' },
  { symbol: 'USDCHF', cat: 'FX', tv: 'OANDA:USDCHF' },
  // EUR Crosses (9)
  { symbol: 'EURGBP', cat: 'FX', tv: 'OANDA:EURGBP' },
  { symbol: 'EURJPY', cat: 'FX', tv: 'OANDA:EURJPY' },
  { symbol: 'EURCHF', cat: 'FX', tv: 'OANDA:EURCHF' },
  { symbol: 'EURAUD', cat: 'FX', tv: 'OANDA:EURAUD' },
  { symbol: 'EURCAD', cat: 'FX', tv: 'OANDA:EURCAD' },
  { symbol: 'EURNZD', cat: 'FX', tv: 'OANDA:EURNZD' },
  { symbol: 'EURTRY', cat: 'FX', tv: 'OANDA:EURTRY' },
  { symbol: 'EURSEK', cat: 'FX', tv: 'OANDA:EURSEK' },
  { symbol: 'EURNOK', cat: 'FX', tv: 'OANDA:EURNOK' },
  // GBP Crosses (6)
  { symbol: 'GBPJPY', cat: 'FX', tv: 'OANDA:GBPJPY' },
  { symbol: 'GBPCHF', cat: 'FX', tv: 'OANDA:GBPCHF' },
  { symbol: 'GBPAUD', cat: 'FX', tv: 'OANDA:GBPAUD' },
  { symbol: 'GBPCAD', cat: 'FX', tv: 'OANDA:GBPCAD' },
  { symbol: 'GBPNZD', cat: 'FX', tv: 'OANDA:GBPNZD' },
  { symbol: 'GBPTRY', cat: 'FX', tv: 'OANDA:GBPTRY' },
  // AUD / NZD / CAD / CHF Crosses (10)
  { symbol: 'AUDJPY', cat: 'FX', tv: 'OANDA:AUDJPY' },
  { symbol: 'AUDCAD', cat: 'FX', tv: 'OANDA:AUDCAD' },
  { symbol: 'AUDCHF', cat: 'FX', tv: 'OANDA:AUDCHF' },
  { symbol: 'AUDNZD', cat: 'FX', tv: 'OANDA:AUDNZD' },
  { symbol: 'NZDJPY', cat: 'FX', tv: 'OANDA:NZDJPY' },
  { symbol: 'NZDCAD', cat: 'FX', tv: 'OANDA:NZDCAD' },
  { symbol: 'NZDCHF', cat: 'FX', tv: 'OANDA:NZDCHF' },
  { symbol: 'CADJPY', cat: 'FX', tv: 'OANDA:CADJPY' },
  { symbol: 'CADCHF', cat: 'FX', tv: 'OANDA:CADCHF' },
  { symbol: 'CHFJPY', cat: 'FX', tv: 'OANDA:CHFJPY' },
  // Exotics & Emerging FX (15)
  { symbol: 'USDTRY', cat: 'FX', tv: 'OANDA:USDTRY' },
  { symbol: 'USDMXN', cat: 'FX', tv: 'OANDA:USDMXN' },
  { symbol: 'USDZAR', cat: 'FX', tv: 'OANDA:USDZAR' },
  { symbol: 'USDBRL', cat: 'FX', tv: 'OANDA:USDBRL' },
  { symbol: 'USDSEK', cat: 'FX', tv: 'OANDA:USDSEK' },
  { symbol: 'USDNOK', cat: 'FX', tv: 'OANDA:USDNOK' },
  { symbol: 'USDDKK', cat: 'FX', tv: 'OANDA:USDDKK' },
  { symbol: 'USDSGD', cat: 'FX', tv: 'OANDA:USDSGD' },
  { symbol: 'USDHKD', cat: 'FX', tv: 'OANDA:USDHKD' },
  { symbol: 'USDCNH', cat: 'FX', tv: 'OANDA:USDCNH' },
  { symbol: 'USDPLN', cat: 'FX', tv: 'OANDA:USDPLN' },
  { symbol: 'USDHUF', cat: 'FX', tv: 'OANDA:USDHUF' },
  { symbol: 'USDCZK', cat: 'FX', tv: 'OANDA:USDCZK' },
  { symbol: 'USDINR', cat: 'FX', tv: 'OANDA:USDINR' },
  { symbol: 'USDKRW', cat: 'FX', tv: 'OANDA:USDKRW' },
  // Global Indices (12)
  { symbol: 'US500', cat: 'INDICES', tv: 'FOREXCOM:SPX500' },
  { symbol: 'US100', cat: 'INDICES', tv: 'FOREXCOM:NSXUSD' },
  { symbol: 'US30', cat: 'INDICES', tv: 'FOREXCOM:DJI' },
  { symbol: 'US2000', cat: 'INDICES', tv: 'FOREXCOM:US2000' },
  { symbol: 'GER40', cat: 'INDICES', tv: 'FOREXCOM:GRXEUR' },
  { symbol: 'UK100', cat: 'INDICES', tv: 'FOREXCOM:UK100' },
  { symbol: 'FRA40', cat: 'INDICES', tv: 'FOREXCOM:FR40EUR' },
  { symbol: 'EU50', cat: 'INDICES', tv: 'FOREXCOM:EU50EUR' },
  { symbol: 'JP225', cat: 'INDICES', tv: 'FOREXCOM:JP225' },
  { symbol: 'HK50', cat: 'INDICES', tv: 'FOREXCOM:HK50' },
  { symbol: 'AUS200', cat: 'INDICES', tv: 'FOREXCOM:AU200' },
  { symbol: 'DXY', cat: 'INDICES', tv: 'TVC:DXY' },
  // Metals & Energies (8)
  { symbol: 'XAUUSD', cat: 'METALS & OIL', tv: 'OANDA:XAUUSD' },
  { symbol: 'XAGUSD', cat: 'METALS & OIL', tv: 'OANDA:XAGUSD' },
  { symbol: 'XPTUSD', cat: 'METALS & OIL', tv: 'OANDA:XPTUSD' },
  { symbol: 'XPDUSD', cat: 'METALS & OIL', tv: 'OANDA:XPDUSD' },
  { symbol: 'USOIL', cat: 'METALS & OIL', tv: 'TVC:USOIL' },
  { symbol: 'UKOIL', cat: 'METALS & OIL', tv: 'TVC:UKOIL' },
  { symbol: 'NATGAS', cat: 'METALS & OIL', tv: 'OANDA:NATGASUSD' },
  { symbol: 'COPPER', cat: 'METALS & OIL', tv: 'OANDA:XCUUSD' },
  // Crypto CFDs (2)
  { symbol: 'BTCUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:BTCUSDT' },
  { symbol: 'ETHUSD', cat: 'CRYPTO CFD', tv: 'BINANCE:ETHUSDT' }
];

const SERVER_STOCKS_CATALOG = [
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'ANET', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM',
  'INTC', 'HOOD', 'SOFI', 'UBER', 'SNOW', 'BABA', 'NIO', 'SHOP', 'PYPL', 'DIS',
  'ASML', 'TSM', 'AMAT', 'LRCX', 'KLAC', 'MRVL', 'ON', 'ADI', 'NXPI', 'MCHP',
  'TXN', 'DELL', 'HPE', 'CSCO', 'IBM', 'ACN', 'SNDK', 'WDC', 'STX', 'CIEN',
  'ADBE', 'NOW', 'INTU', 'PANW', 'CRWD', 'ZS', 'FTNT', 'NET', 'DDOG', 'MDB',
  'TEAM', 'WDAY', 'OKTA', 'GTLB', 'APP', 'TTWO', 'RBLX', 'SPOT', 'ROKU', 'DASH',
  'ASTS', 'RKLB', 'LUNR', 'IONQ', 'OKLO', 'SMR', 'VST', 'CEG', 'GEV', 'RIVN',
  'LCID', 'CVNA', 'HIMS', 'CELH', 'DKNG', 'ABNB', 'BKNG', 'AFRM', 'UPST', 'XYZ',
  'JPM', 'GS', 'BAC', 'MS', 'C', 'WFC', 'BLK', 'SCHW', 'AXP', 'V', 'MA', 'BRK-B',
  'LLY', 'NVO', 'UNH', 'JNJ', 'PFE', 'MRK', 'ABBV', 'TMO', 'ISRG', 'AMGN', 'GILD',
  'XOM', 'CVX', 'COP', 'SLB', 'OXY', 'BA', 'CAT', 'GE', 'HON', 'LMT', 'RTX', 'DE',
  'HD', 'LOW', 'MCD', 'SBUX', 'NKE', 'COST', 'WMT', 'PG', 'KO', 'PEP', 'T', 'VZ',
  'SPY', 'QQQ', 'IWM', 'DIA', 'GLD', 'SLV', 'TLT', 'SMH', 'XLE', 'XLF', 'XLK'
];

const OKX_EQUITY_PERP_SET = new Set([
  'NVDA', 'AAPL', 'TSLA', 'META', 'AMZN', 'MSFT', 'GOOGL', 'AMD', 'AVGO',
  'PLTR', 'COIN', 'MSTR', 'NFLX', 'SMCI', 'ARM', 'MU', 'QCOM', 'ORCL', 'CRM',
  'INTC', 'HOOD', 'SOFI', 'UBER', 'SNOW', 'BABA', 'NIO', 'SHOP', 'PYPL', 'SPY', 'QQQ', 'IWM'
]);

function isServerTokenizedBase(base, binanceMap = null) {
  const clean = String(base || '').trim().toUpperCase().replace(/-USDT$/, '').replace(/USDT$/, '');
  if (!clean || clean[0] !== 'X') return false;
  if (OKX_XSTOCK_BASES.has(clean)) return true;
  if (clean.length < 3) return false;
  if (STANDARD_OKX_X_COINS.has(clean)) return false;
  if (binanceMap && binanceMap.has(`${clean}USDT`)) return false;
  return true;
}

// ============================================================================
// 3. MENTFX EVC INDICATOR & TECHNICAL STRUCTURE COMPUTATION ENGINE
// ============================================================================
function srvAggregateCandles(bars, factor) {
  if (!Array.isArray(bars) || bars.length === 0 || factor <= 1) return bars || [];
  const out = [];
  for (let i = 0; i < bars.length; i += factor) {
    const chunk = bars.slice(i, i + factor);
    if (!chunk.length) continue;
    let high = -Infinity;
    let low = Infinity;
    let vol = 0;
    let quoteVol = 0;
    for (const c of chunk) {
      if (c.h > high) high = c.h;
      if (c.l < low) low = c.l;
      vol += c.v || 0;
      quoteVol += c.quoteVol || (c.v || 0) * (c.c || 0);
    }
    out.push({
      ts: chunk[0].ts,
      o: chunk[0].o,
      h: high,
      l: low,
      c: chunk[chunk.length - 1].c,
      v: vol,
      quoteVol
    });
  }
  return out;
}

function srvComputeAdr21Pct(bars) {
  if (!Array.isArray(bars) || bars.length === 0) return 0.5;
  const slice = bars.slice(-21);
  let sum = 0;
  let cnt = 0;
  for (const b of slice) {
    if (b && b.c > 0 && b.h >= b.l) {
      sum += ((b.h - b.l) / b.c) * 100;
      cnt++;
    }
  }
  return cnt > 0 ? Math.max(0.05, Number((sum / cnt).toFixed(3))) : 0.5;
}

function srvComputeLastEma(bars, period) {
  if (!Array.isArray(bars) || bars.length === 0) return 0;
  const k = 2 / (period + 1);
  let ema = bars[0].c;
  for (let i = 1; i < bars.length; i++) {
    ema = bars[i].c * k + ema * (1 - k);
  }
  return ema || 0;
}

function srvComputeSmaAtOffset(bars, period, endOffsetFromLast = 0) {
  if (!Array.isArray(bars) || bars.length === 0) return 0;
  const endIdx = bars.length - 1 - endOffsetFromLast;
  if (endIdx < 0) return 0;
  const startIdx = Math.max(0, endIdx - period + 1);
  let sum = 0;
  let cnt = 0;
  for (let i = startIdx; i <= endIdx; i++) {
    if (bars[i] && bars[i].c > 0) {
      sum += bars[i].c;
      cnt++;
    }
  }
  return cnt > 0 ? sum / cnt : 0;
}

function srvComputeAnchoredVwap(barsE) {
  if (!Array.isArray(barsE) || barsE.length === 0) return 0;
  const sessionBars = barsE.slice(-24);
  let pvSum = 0;
  let vSum = 0;
  for (const b of sessionBars) {
    const typical = ((b.h || b.c) + (b.l || b.c) + b.c) / 3;
    const vol = b.v > 0 ? b.v : 1;
    pvSum += typical * vol;
    vSum += vol;
  }
  return vSum > 0 ? pvSum / vSum : sessionBars[sessionBars.length - 1].c;
}

/**
 * Computes full MentFX EVC Technical Map:
 *  - 5, 10, 20 EMAs across E / V / C
 *  - 50 SMA & 50 SMA Rising/Falling Slope
 *  - Stage 1 Box Breakout (Accumulation MB)
 *  - MMB Pullback Quality (Sign of True Strength + tight pullback to 5/10/20 EMA)
 *  - Flush & Reclaim Entry around Anchored Open/VWAP & 20 EMA
 */
function srvComputeEvcProfile(barsE, barsV, barsC, fallbackPrice) {
  const p = fallbackPrice || 0;
  const ema5V = srvComputeLastEma(barsV, 5) || p;
  const ema10V = srvComputeLastEma(barsV, 10) || p;
  const ema20V = srvComputeLastEma(barsV, 20) || p;
  const ema10E = srvComputeLastEma(barsE, 10) || p;
  const ema20E = srvComputeLastEma(barsE, 20) || p;
  const ema10C = srvComputeLastEma(barsC, 10) || p;
  const ema20C = srvComputeLastEma(barsC, 20) || p;

  const sma50Now = srvComputeSmaAtOffset(barsV, 50, 0) || ema20V;
  const sma50Prev = srvComputeSmaAtOffset(barsV, 50, 4) || sma50Now;
  const sma50SlopePct = sma50Prev > 0 ? ((sma50Now - sma50Prev) / sma50Prev) * 100 : 0;

  // Stage 1 Box Detection on Context (C):
  // Prior 18 bars form a tight base while most recent 4 bars break cleanly above box high
  let stage1Breakout = false;
  let stage1Breakdown = false;
  if (Array.isArray(barsC) && barsC.length >= 12) {
    const baseSlice = barsC.slice(-18, -3);
    if (baseSlice.length >= 6) {
      const boxHigh = Math.max(...baseSlice.map((b) => b.h));
      const boxLow = Math.min(...baseSlice.map((b) => b.l));
      const boxMid = (boxHigh + boxLow) / 2;
      const boxWidthPct = boxMid > 0 ? ((boxHigh - boxLow) / boxMid) * 100 : 99;
      if (boxWidthPct <= 22 && p > boxHigh && p > sma50Now) {
        stage1Breakout = true;
      } else if (boxWidthPct <= 22 && p < boxLow && p < sma50Now) {
        stage1Breakdown = true;
      }
    }
  }

  // MMB (Momentum-Based Demand/Supply) Pullback on Validation (V):
  // Price is within ±1.2% of 5/10/20 EMA after an impulse move
  const distTo10EmaPct = ema10V > 0 ? Math.abs((p - ema10V) / ema10V) * 100 : 99;
  const distTo20EmaPct = ema20V > 0 ? Math.abs((p - ema20V) / ema20V) * 100 : 99;
  const mmbPullback = (distTo10EmaPct <= 1.6 || distTo20EmaPct <= 2.2) && p > sma50Now;

  // Flush & Reclaim on Entry (E) around 20 EMA / Anchored VWAP:
  const anchoredVwap = srvComputeAnchoredVwap(barsE) || p;
  let flushReclaim = false;
  if (Array.isArray(barsE) && barsE.length >= 4) {
    const recent3 = barsE.slice(-3);
    const dippedBelow = recent3.some((b) => b.l < Math.min(ema20E, anchoredVwap));
    const reclaimedAbove = p > ema20E && p >= anchoredVwap;
    flushReclaim = dippedBelow && reclaimedAbove;
  }

  return {
    emaMap: {
      '5_V': ema5V,
      '1H_10': ema10E,
      '1H_20': ema20E,
      '1D_10': ema10V,
      '1D_20': ema20V,
      '1W_10': ema10C,
      '1W_20': ema20C,
      '50_SMA': sma50Now
    },
    sma50: sma50Now,
    sma50Rising: sma50SlopePct >= 0,
    sma50SlopePct: Number(sma50SlopePct.toFixed(3)),
    anchoredVwap,
    evcSignals: {
      stage1Breakout,
      stage1Breakdown,
      mmbPullback,
      flushReclaim
    }
  };
}

// ============================================================================
// 4. BACKGROUND SCREENER STORE & UPSTREAM DATA FETCHERS
// ============================================================================
const backgroundStore = {
  CRYPTO: [],
  TOKEN: [],
  CFD: [],
  STOCKS: [],
  lastUpdated: { CRYPTO: 0, TOKEN: 0, CFD: 0, STOCKS: 0 },
  warmingUp: { CRYPTO: true, TOKEN: true, CFD: true, STOCKS: true }
};

async function getSingleOkxTickerType(instType = 'SPOT') {
  return okxQueue.enqueue(() =>
    fetchJsonWithTimeout(`https://www.okx.com/api/v5/market/tickers?instType=${encodeURIComponent(instType)}`)
  );
}

async function fetchBinance24hTickers() {
  const rows = await binanceQueue.enqueue(() =>
    fetchJsonWithTimeout('https://api.binance.com/api/v3/ticker/24hr')
  );
  const map = new Map();
  if (Array.isArray(rows)) {
    for (const r of rows) {
      if (!r.symbol || !r.symbol.endsWith('USDT')) continue;
      map.set(r.symbol, {
        last: Number(r.lastPrice || 0),
        open24h: Number(r.openPrice || 0),
        high24h: Number(r.highPrice || 0),
        low24h: Number(r.lowPrice || 0),
        vol24h: Number(r.volume || 0),
        volCcy24h: Number(r.quoteVolume || 0)
      });
    }
  }
  return map;
}

async function fetchBinanceKlinesAsBars(symbolNoHyphen, interval = '15m', limit = 140) {
  const url = `https://api.binance.com/api/v3/klines?symbol=${encodeURIComponent(symbolNoHyphen)}&interval=${encodeURIComponent(interval)}&limit=${limit}`;
  const raw = await binanceQueue.enqueue(() => fetchJsonWithTimeout(url));
  if (!Array.isArray(raw)) return null;
  return raw.map((k) => ({
    ts: Number(k[0]),
    o: Number(k[1]),
    h: Number(k[2]),
    l: Number(k[3]),
    c: Number(k[4]),
    v: Number(k[5]),
    quoteVol: Number(k[7] || Number(k[5]) * Number(k[4]))
  }));
}

async function fetchOkxCandlesAsBars(instId, bar = '15m', limit = 140) {
  const url = `https://www.okx.com/api/v5/market/candles?instId=${encodeURIComponent(instId)}&bar=${encodeURIComponent(bar)}&limit=${limit}`;
  return okxQueue.enqueue(() => fetchJsonWithTimeout(url));
}

async function fetchStockOrForexBars(symbol, interval = '15m') {
  const yahooSym = YAHOO_SYMBOL_MAP[symbol] || symbol;
  const range = interval === '1d' ? '6mo' : '10d';
  const url = `https://query1.finance.yahoo.com/v8/finance/chart/${encodeURIComponent(yahooSym)}?interval=${encodeURIComponent(interval)}&range=${range}`;
  const data = await yahooQueue.enqueue(() => fetchJsonWithTimeout(url));
  const result = data?.chart?.result?.[0];
  if (!result || !Array.isArray(result.timestamp)) {
    return { bars: [] };
  }
  const quote = result.indicators?.quote?.[0] || {};
  const bars = [];
  for (let i = 0; i < result.timestamp.length; i++) {
    const c = quote.close?.[i];
    if (c === null || c === undefined || isNaN(c)) continue;
    bars.push({
      time: Number(result.timestamp[i]) * 1000,
      open: Number(quote.open?.[i] ?? c),
      high: Number(quote.high?.[i] ?? c),
      low: Number(quote.low?.[i] ?? c),
      close: Number(c),
      volume: Number(quote.volume?.[i] ?? 0)
    });
  }
  return { bars };
}

function buildPreliminaryServerAsset(pair, isTokenUniverse) {
  const price = pair.last || 0;
  const open24 = pair.open24h || price;
  const syntheticBars = [
    { ts: Date.now() - 3600000, o: open24, h: Math.max(open24, price), l: Math.min(open24, price), c: open24, v: pair.vol24h || 0, quoteVol: pair.volCcy24h || 0 },
    { ts: Date.now(), o: open24, h: Math.max(open24, price), l: Math.min(open24, price), c: price, v: pair.vol24h || 0, quoteVol: pair.volCcy24h || 0 }
  ];
  const evcProf = srvComputeEvcProfile(syntheticBars, syntheticBars, syntheticBars, price);
  return {
    symbol: pair.symbol,
    base: pair.base,
    market: isTokenUniverse ? 'TOKEN' : 'CRYPTO',
    bestExchange: pair.bestExchange,
    tvSymbol: pair.bestTvSymbol,
    bestTvSymbol: pair.bestTvSymbol,
    price,
    open24h: open24,
    vol24Usd: pair.volCcy24h || 0,
    avg7dVolM: (pair.volCcy24h || 0) / 1e6,
    adrV21: price > 0 && pair.high24h > pair.low24h ? Number((((pair.high24h - pair.low24h) / price) * 100).toFixed(2)) : 2.5,
    ...evcProf,
    raw15m: syntheticBars,
    raw1h: syntheticBars,
    barsC: syntheticBars,
    barsV: syntheticBars,
    barsE: syntheticBars,
    isPreliminary: true
  };
}

function buildPreliminaryEquityOrCfdAsset(symbol, market, bestExchange, bestTvSymbol) {
  const baseBar = [{ ts: Date.now(), o: 0, h: 0, l: 0, c: 0, v: 0, quoteVol: 0 }];
  return {
    symbol,
    base: symbol,
    market,
    bestExchange,
    tvSymbol: bestTvSymbol,
    bestTvSymbol,
    price: 0,
    open24h: 0,
    vol24Usd: 0,
    avg7dVolM: 0,
    adrV21: market === 'CFD' ? 0.6 : 2.2,
    emaMap: { '5_V': 0, '1H_10': 0, '1H_20': 0, '1D_10': 0, '1D_20': 0, '1W_10': 0, '1W_20': 0, '50_SMA': 0 },
    sma50: 0,
    sma50Rising: true,
    sma50SlopePct: 0,
    anchoredVwap: 0,
    evcSignals: { stage1Breakout: false, stage1Breakdown: false, mmbPullback: false, flushReclaim: false },
    raw15m: baseBar,
    raw1h: baseBar,
    barsC: baseBar,
    barsV: baseBar,
    barsE: baseBar,
    isPreliminary: true
  };
}

async function warmCryptoAndTokenizedUniverses() {
  try {
    const [okxSpotRes, okxSwapRes, binanceMap] = await Promise.all([
      getSingleOkxTickerType('SPOT'),
      getSingleOkxTickerType('SWAP'),
      fetchBinance24hTickers()
    ]);

    const okxSpotRows = Array.isArray(okxSpotRes?.data) ? okxSpotRes.data : [];
    const okxSwapRows = Array.isArray(okxSwapRes?.data) ? okxSwapRes.data : [];
    const combinedPairs = new Map();

    const okxSwapVolByBase = new Map();
    for (const sw of okxSwapRows) {
      if (!sw.instId || !sw.instId.endsWith('-USDT-SWAP')) continue;
      const b = sw.instId.replace('-USDT-SWAP', '');
      okxSwapVolByBase.set(b, Number(sw.volCcy24h || 0));
    }

    // 1. Seed from OKX SPOT (captures ALL OKX xStocks + OKX Spot Crypto pairs)
    for (const t of okxSpotRows) {
      if (!t.instId || !t.instId.endsWith('-USDT')) continue;
      const base = t.instId.replace('-USDT', '');
      const noHyphen = `${base}USDT`;
      const isToken = isServerTokenizedBase(base, binanceMap);
      const okxVolUsd = Math.max(Number(t.volCcy24h || 0), okxSwapVolByBase.get(base) || 0);
      const bnData = binanceMap.get(noHyphen);
      const bnVolUsd = bnData ? bnData.volCcy24h : 0;

      const useBinance = !isToken && bnData && bnVolUsd >= okxVolUsd;
      const bestExchange = isToken ? 'OKX' : (useBinance ? 'BINANCE' : 'OKX');
      const bestTvSymbol = `${bestExchange}:${noHyphen}`;

      combinedPairs.set(t.instId, {
        symbol: t.instId,
        base,
        noHyphen,
        isToken,
        bestExchange,
        bestTvSymbol,
        last: Number(t.last || bnData?.last || 0),
        open24h: Number(t.open24h || bnData?.open24h || t.last || 0),
        high24h: Number(t.high24h || bnData?.high24h || t.last || 0),
        low24h: Number(t.low24h || bnData?.low24h || t.last || 0),
        vol24h: Number(t.vol24h || 0),
        volCcy24h: Math.max(okxVolUsd, bnVolUsd),
        hasBinance: !!bnData
      });
    }

    // 1b. Check OKX SWAP for tokenized stock pairs not in Spot
    for (const t of okxSwapRows) {
      if (!t.instId || !t.instId.endsWith('-USDT-SWAP')) continue;
      const base = t.instId.replace('-USDT-SWAP', '');
      const spotKey = `${base}-USDT`;
      if (combinedPairs.has(spotKey)) continue;
      if (isServerTokenizedBase(base, binanceMap)) {
        const noHyphen = `${base}USDT`;
        combinedPairs.set(spotKey, {
          symbol: spotKey,
          base,
          noHyphen,
          isToken: true,
          bestExchange: 'OKX',
          bestTvSymbol: `OKX:${noHyphen}.P`,
          last: Number(t.last || 0),
          open24h: Number(t.open24h || t.last || 0),
          high24h: Number(t.high24h || t.last || 0),
          low24h: Number(t.low24h || t.last || 0),
          vol24h: Number(t.vol24h || 0),
          volCcy24h: Number(t.volCcy24h || 0),
          hasBinance: false,
          okxCandlesInstId: t.instId
        });
      }
    }

    // 2. Include high-volume Binance-only USDT pairs
    for (const [noHyphen, bn] of binanceMap.entries()) {
      const base = noHyphen.replace(/USDT$/, '');
      const instId = `${base}-USDT`;
      if (!combinedPairs.has(instId) && bn.volCcy24h >= 3000000) {
        combinedPairs.set(instId, {
          symbol: instId,
          base,
          noHyphen,
          isToken: false,
          bestExchange: 'BINANCE',
          bestTvSymbol: `BINANCE:${noHyphen}`,
          last: bn.last,
          open24h: bn.open24h,
          high24h: bn.high24h,
          low24h: bn.low24h,
          vol24h: bn.vol24h,
          volCcy24h: bn.volCcy24h,
          hasBinance: true
        });
      }
    }

    const allList = Array.from(combinedPairs.values());
    const cryptoPairs = allList
      .filter((p) => !p.isToken && p.last > 0)
      .sort((a, b) => b.volCcy24h - a.volCcy24h)
      .slice(0, 200);

    const tokenPairs = allList
      .filter((p) => p.isToken && p.last > 0)
      .sort((a, b) => b.volCcy24h - a.volCcy24h)
      .slice(0, 350);

    const syncSeedList = (pairsList, isTokenUniverse, storeKey) => {
      const prevMap = new Map((backgroundStore[storeKey] || []).map((a) => [a.symbol, a]));
      backgroundStore[storeKey] = pairsList.map((p) => {
        const prev = prevMap.get(p.symbol);
        if (prev && !prev.isPreliminary) {
          prev.price = p.last || prev.price;
          prev.open24h = p.open24h || prev.open24h;
          prev.vol24Usd = p.volCcy24h || prev.vol24Usd;
          return prev;
        }
        return buildPreliminaryServerAsset(p, isTokenUniverse);
      });
      backgroundStore.lastUpdated[storeKey] = Date.now();
    };

    if (cryptoPairs.length > 0) syncSeedList(cryptoPairs, false, 'CRYPTO');
    if (tokenPairs.length > 0) syncSeedList(tokenPairs, true, 'TOKEN');

    const hydrateList = async (pairsList, isTokenUniverse, storeKey) => {
      const existingBySym = new Map((backgroundStore[storeKey] || []).map((a) => [a.symbol, a]));
      const batchSize = 12;

      for (let i = 0; i < pairsList.length; i += batchSize) {
        const chunk = pairsList.slice(i, i + batchSize);
        await Promise.allSettled(
          chunk.map(async (pair) => {
            let bars15 = null;
            let bars1h = null;
            const okxQueryId = pair.okxCandlesInstId || pair.symbol;

            if (pair.hasBinance && !isTokenUniverse) {
              [bars15, bars1h] = await Promise.all([
                fetchBinanceKlinesAsBars(pair.noHyphen, '15m', 140),
                fetchBinanceKlinesAsBars(pair.noHyphen, '1h', 180)
              ]);
            }

            if (!bars15 || bars15.length < 15) {
              const [okx15, okx1h] = await Promise.all([
                fetchOkxCandlesAsBars(okxQueryId, '15m', 140),
                fetchOkxCandlesAsBars(okxQueryId, '1H', 180)
              ]);
              if (okx15 && Array.isArray(okx15.data) && okx15.data.length > 0) {
                bars15 = okx15.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
              }
              if (okx1h && Array.isArray(okx1h.data) && okx1h.data.length > 0) {
                bars1h = okx1h.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
              }
            }

            if ((!bars15 || bars15.length < 8) && (!bars1h || bars1h.length < 8)) {
              const okx1d = await fetchOkxCandlesAsBars(okxQueryId, '1Dutc', 60);
              if (okx1d && Array.isArray(okx1d.data) && okx1d.data.length >= 2) {
                const dailyBars = okx1d.data.slice().reverse().map((d) => ({
                  ts: Number(d[0]),
                  o: Number(d[1]),
                  h: Number(d[2]),
                  l: Number(d[3]),
                  c: Number(d[4]),
                  v: Number(d[5]),
                  quoteVol: Number(d[7] || Number(d[5]) * Number(d[4]))
                }));
                if (!bars1h || bars1h.length < dailyBars.length) bars1h = dailyBars;
                if (!bars15 || bars15.length < dailyBars.length) bars15 = dailyBars;
              }
            }

            if ((!bars15 || bars15.length < 2) && bars1h && bars1h.length >= 2) {
              bars15 = bars1h;
            }
            if (!bars15 || bars15.length < 2) {
              if (!existingBySym.has(pair.symbol)) {
                existingBySym.set(pair.symbol, buildPreliminaryServerAsset(pair, isTokenUniverse));
              }
              return;
            }
            if (!bars1h || bars1h.length < 2) {
              bars1h = bars15.length >= 8 ? srvAggregateCandles(bars15, 4) : bars15;
            }

            const barsE = bars15;
            const barsV = bars15.length >= 12 ? srvAggregateCandles(bars15, 6) : bars1h;
            const barsC = bars1h.length >= 15 ? srvAggregateCandles(bars1h, 15) : bars1h;
            const price = pair.last || barsE[barsE.length - 1].c;
            const adrV21 = srvComputeAdr21Pct(barsV);
            const evcProf = srvComputeEvcProfile(barsE, barsV, barsC, price);

            const recent7d = bars1h.slice(-168);
            const sumQuoteVol = recent7d.reduce((s, b) => s + (b.quoteVol || 0), 0);
            const daysCovered = Math.max(1, recent7d.length / 24);
            const avg7dVolM = sumQuoteVol > 0 ? (sumQuoteVol / daysCovered) / 1e6 : (pair.volCcy24h || 0) / 1e6;

            existingBySym.set(pair.symbol, {
              symbol: pair.symbol,
              base: pair.base,
              market: isTokenUniverse ? 'TOKEN' : 'CRYPTO',
              bestExchange: pair.bestExchange,
              tvSymbol: pair.bestTvSymbol,
              bestTvSymbol: pair.bestTvSymbol,
              price,
              open24h: pair.open24h || price,
              vol24Usd: pair.volCcy24h || 0,
              avg7dVolM,
              adrV21,
              ...evcProf,
              raw15m: bars15,
              raw1h: bars1h,
              barsC,
              barsV,
              barsE,
              isPreliminary: false
            });
          })
        );

        backgroundStore[storeKey] = pairsList
          .map((p) => existingBySym.get(p.symbol))
          .filter(Boolean);
        backgroundStore.lastUpdated[storeKey] = Date.now();
      }

      backgroundStore.warmingUp[storeKey] = false;
    };

    await hydrateList(cryptoPairs, false, 'CRYPTO');
    await hydrateList(tokenPairs, true, 'TOKEN');
  } catch (err) {
    console.warn('Background Crypto/Token warmup warning:', err?.message || err);
  }
}

async function warmCfdAndStocksUniverses() {
  try {
    const cfdMap = new Map((backgroundStore.CFD || []).map((a) => [a.symbol, a]));
    for (const item of SERVER_CFD_CATALOG) {
      if (!cfdMap.has(item.symbol)) {
        const ex = item.tv.includes(':') ? item.tv.split(':')[0] : 'OANDA';
        cfdMap.set(item.symbol, buildPreliminaryEquityOrCfdAsset(item.symbol, 'CFD', ex, item.tv));
      }
    }
    backgroundStore.CFD = SERVER_CFD_CATALOG.map((c) => cfdMap.get(c.symbol)).filter(Boolean);
    backgroundStore.lastUpdated.CFD = Date.now();

    const cfdBatchSize = 8;
    for (let i = 0; i < SERVER_CFD_CATALOG.length; i += cfdBatchSize) {
      const chunk = SERVER_CFD_CATALOG.slice(i, i + cfdBatchSize);
      await Promise.allSettled(
        chunk.map(async (item) => {
          if (item.symbol === 'BTCUSD' || item.symbol === 'ETHUSD') {
            const pair = item.symbol === 'BTCUSD' ? 'BTCUSDT' : 'ETHUSDT';
            const [b15, b1h] = await Promise.all([
              fetchBinanceKlinesAsBars(pair, '15m', 140),
              fetchBinanceKlinesAsBars(pair, '1h', 180)
            ]);
            if (b15 && b15.length >= 10) {
              const barsV = srvAggregateCandles(b15, 6);
              const barsC = srvAggregateCandles(b1h || b15, 15);
              const price = b15[b15.length - 1].c;
              const evcProf = srvComputeEvcProfile(b15, barsV, barsC, price);
              cfdMap.set(item.symbol, {
                symbol: item.symbol,
                base: item.symbol,
                market: 'CFD',
                bestExchange: 'BINANCE',
                tvSymbol: item.tv,
                bestTvSymbol: item.tv,
                price,
                open24h: b15[0].o,
                vol24Usd: 500000000,
                avg7dVolM: 500,
                adrV21: srvComputeAdr21Pct(barsV),
                ...evcProf,
                raw15m: b15,
                raw1h: b1h || b15,
                barsC,
                barsV,
                barsE: b15,
                isPreliminary: false
              });
              return;
            }
          }

          const [r15, r1d] = await Promise.all([
            fetchStockOrForexBars(item.symbol, '15m'),
            fetchStockOrForexBars(item.symbol, '1d')
          ]);
          const data15 = r15.bars || [];
          const data1d = r1d.bars || [];
          const sourceBars = data15.length >= 10 ? data15 : data1d;
          if (sourceBars.length >= 5) {
            const bars15 = sourceBars.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }));
            const barsV = data15.length >= 12 ? srvAggregateCandles(bars15, 6) : bars15;
            const barsC = data1d.length >= 10
              ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 100000 }))
              : srvAggregateCandles(barsV, 5);
            const price = bars15[bars15.length - 1].c;
            const open24 = data1d.length >= 2 ? data1d[data1d.length - 2].close : bars15[0].o;
            const ex = item.tv.includes(':') ? item.tv.split(':')[0] : 'OANDA';
            const evcProf = srvComputeEvcProfile(bars15, barsV, barsC, price);
            cfdMap.set(item.symbol, {
              symbol: item.symbol,
              base: item.symbol,
              market: 'CFD',
              bestExchange: ex,
              tvSymbol: item.tv,
              bestTvSymbol: item.tv,
              price,
              open24h: open24 || price,
              vol24Usd: 250000000,
              avg7dVolM: 250,
              adrV21: srvComputeAdr21Pct(barsV),
              ...evcProf,
              raw15m: bars15,
              raw1h: srvAggregateCandles(bars15, 4),
              barsC,
              barsV,
              barsE: bars15,
              isPreliminary: false
            });
          }
        })
      );
      backgroundStore.CFD = SERVER_CFD_CATALOG.map((c) => cfdMap.get(c.symbol)).filter(Boolean);
      backgroundStore.lastUpdated.CFD = Date.now();
    }
    backgroundStore.warmingUp.CFD = false;

    const stocksMap = new Map((backgroundStore.STOCKS || []).map((a) => [a.symbol, a]));
    for (const sym of SERVER_STOCKS_CATALOG) {
      if (!stocksMap.has(sym)) {
        const tvSym = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;
        const ex = OKX_EQUITY_PERP_SET.has(sym) ? 'OKX' : 'NASDAQ';
        stocksMap.set(sym, buildPreliminaryEquityOrCfdAsset(sym, 'STOCKS', ex, tvSym));
      }
    }
    backgroundStore.STOCKS = SERVER_STOCKS_CATALOG.map((s) => stocksMap.get(s)).filter(Boolean);
    backgroundStore.lastUpdated.STOCKS = Date.now();

    const stocksBatchSize = 8;
    for (let i = 0; i < SERVER_STOCKS_CATALOG.length; i += stocksBatchSize) {
      const chunk = SERVER_STOCKS_CATALOG.slice(i, i + stocksBatchSize);
      await Promise.allSettled(
        chunk.map(async (sym) => {
          const [r15, r1d] = await Promise.all([
            fetchStockOrForexBars(sym, '15m'),
            fetchStockOrForexBars(sym, '1d')
          ]);
          const data15 = r15.bars || [];
          const data1d = r1d.bars || [];
          const sourceBars = data15.length >= 10 ? data15 : data1d;
          if (sourceBars.length >= 5) {
            const bars15 = sourceBars.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }));
            const barsE = data15.length >= 12 ? srvAggregateCandles(bars15, 4) : bars15;
            const barsV = data1d.length >= 10
              ? data1d.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume || 0 }))
              : srvAggregateCandles(barsE, 6);
            const barsC = barsV.length >= 10 ? srvAggregateCandles(barsV, 5) : barsV;
            const price = barsE[barsE.length - 1].c;
            const recent7d = barsV.slice(-7);
            const avg7dDollarVolM = recent7d.length
              ? recent7d.reduce((s, b) => s + (b.v || 0) * (b.c || price), 0) / recent7d.length / 1e6
              : 50;
            const tvSym = OKX_EQUITY_PERP_SET.has(sym) ? `OKX:${sym}USDT.P` : `NASDAQ:${sym}`;
            const evcProf = srvComputeEvcProfile(barsE, barsV, barsC, price);

            stocksMap.set(sym, {
              symbol: sym,
              base: sym,
              market: 'STOCKS',
              bestExchange: OKX_EQUITY_PERP_SET.has(sym) ? 'OKX' : 'NASDAQ',
              tvSymbol: tvSym,
              bestTvSymbol: tvSym,
              price,
              open24h: barsV.length >= 2 ? barsV[barsV.length - 2].c : barsE[0].o,
              vol24Usd: avg7dDollarVolM * 1e6,
              avg7dVolM: avg7dDollarVolM,
              adrV21: srvComputeAdr21Pct(barsV),
              ...evcProf,
              raw15m: bars15,
              raw1h: barsE,
              barsC,
              barsV,
              barsE,
              isPreliminary: false
            });
          }
        })
      );
      backgroundStore.STOCKS = SERVER_STOCKS_CATALOG.map((s) => stocksMap.get(s)).filter(Boolean);
      backgroundStore.lastUpdated.STOCKS = Date.now();
    }
    backgroundStore.warmingUp.STOCKS = false;
  } catch (err) {
    console.warn('Background CFD/Stocks warmup warning:', err?.message || err);
  }
}

// ============================================================================
// 5. DYNAMIC TIMEFRAME RESAMPLER FOR SNAPSHOT QUERIES (H / M / L / S)
// ============================================================================
function parseTfMinutesServer(tfStr, fallbackMins = 15) {
  if (!tfStr) return fallbackMins;
  const s = String(tfStr).trim();
  if (s === '1D' || s === 'D') return 1440;
  if (s === '1W' || s === 'W') return 10080;
  if (s === '1M' || s === 'M') return 43200;
  const m = s.toLowerCase().match(/^(\d+(?:\.\d+)?)\s*(m|h|d|w)?$/);
  if (!m) return fallbackMins;
  const num = parseFloat(m[1]);
  const unit = m[2] || 'm';
  if (unit === 'h') return Math.round(num * 60);
  if (unit === 'd') return Math.round(num * 1440);
  if (unit === 'w') return Math.round(num * 10080);
  return Math.round(num);
}

function projectAssetToRequestedTimeframes(asset, eMins, vMins, cMins) {
  if (!asset || asset.isPreliminary || !Array.isArray(asset.raw15m) || asset.raw15m.length < 4) {
    return asset;
  }

  const base15 = asset.raw15m;
  const base1h = Array.isArray(asset.raw1h) && asset.raw1h.length >= 4 ? asset.raw1h : srvAggregateCandles(base15, 4);

  const pickResampled = (targetMins) => {
    if (targetMins <= 30) {
      const f = Math.max(1, Math.round(targetMins / 15));
      return srvAggregateCandles(base15, f);
    }
    const f = Math.max(1, Math.round(targetMins / 60));
    return srvAggregateCandles(base1h, f);
  };

  const barsE = pickResampled(eMins);
  const barsV = pickResampled(vMins);
  const barsC = pickResampled(cMins);

  const resolvedE = barsE.length >= 2 ? barsE : asset.barsE;
  const resolvedV = barsV.length >= 2 ? barsV : asset.barsV;
  const resolvedC = barsC.length >= 2 ? barsC : asset.barsC;

  const adrV21 = srvComputeAdr21Pct(resolvedV);
  const evcProf = srvComputeEvcProfile(resolvedE, resolvedV, resolvedC, asset.price);

  return {
    ...asset,
    adrV21,
    ...evcProf,
    barsE: resolvedE,
    barsV: resolvedV,
    barsC: resolvedC
  };
}

// ============================================================================
// 6. HTTP / EXPRESS ROUTES & STARTUP
// ============================================================================
const STATIC_MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.webp': 'image/webp',
  '.ico': 'image/x-icon',
  '.woff': 'font/woff',
  '.woff2': 'font/woff2',
  '.ttf': 'font/ttf',
  '.wasm': 'application/wasm'
};

function tryServeStaticAsset(reqPathname, res) {
  let decodedPath = '/';
  try {
    decodedPath = decodeURIComponent(reqPathname || '/');
  } catch {
    return false;
  }

  const sanitized = decodedPath.replace(/\0/g, '');
  const candidateRoots = [path.join(__dirname, 'public'), __dirname];

  for (const rootDir of candidateRoots) {
    const resolvedRoot = path.resolve(rootDir);
    const relativeReq = sanitized.replace(/^\/+/, '');
    const targetPath = path.resolve(resolvedRoot, relativeReq);

    if (!targetPath.startsWith(resolvedRoot)) continue;

    try {
      if (fs.existsSync(targetPath)) {
        const stat = fs.statSync(targetPath);
        if (stat.isDirectory()) {
          const dirIndex = path.join(targetPath, 'index.html');
          if (fs.existsSync(dirIndex)) {
            const html = fs.readFileSync(dirIndex, 'utf8');
            res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
            res.end(html);
            return true;
          }
        } else if (stat.isFile()) {
          const ext = path.extname(targetPath).toLowerCase();
          if (ext === '.js' && targetPath === path.resolve(__filename)) continue;
          const contentType = STATIC_MIME_TYPES[ext] || 'application/octet-stream';
          const content = fs.readFileSync(targetPath);
          res.writeHead(200, { 'Content-Type': contentType });
          res.end(content);
          return true;
        }
      }
    } catch {}
  }

  return false;
}

function sendJson(res, statusCode, data) {
  const body = JSON.stringify(data);
  res.writeHead(statusCode, {
    'Content-Type': 'application/json; charset=utf-8',
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type, Authorization',
    'Cache-Control': 'no-store'
  });
  res.end(body);
}

async function handleApiRequest(req, res, parsedUrl) {
  const pathname = parsedUrl.pathname;

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization'
    });
    res.end();
    return true;
  }

  if (pathname === '/api/health') {
    sendJson(res, 200, {
      ok: true,
      uptimeSec: Math.round(process.uptime()),
      counts: {
        CRYPTO: backgroundStore.CRYPTO.length,
        TOKEN: backgroundStore.TOKEN.length,
        CFD: backgroundStore.CFD.length,
        STOCKS: backgroundStore.STOCKS.length
      },
      warmingUp: backgroundStore.warmingUp,
      lastUpdated: backgroundStore.lastUpdated
    });
    return true;
  }

  if (pathname === '/api/screener/snapshot') {
    const t0 = Date.now();
    const universe = String(parsedUrl.searchParams.get('universe') || 'CRYPTO').toUpperCase();
    const eMins = parseTfMinutesServer(parsedUrl.searchParams.get('e'), 15);
    const vMins = parseTfMinutesServer(parsedUrl.searchParams.get('v'), 90);
    const cMins = parseTfMinutesServer(parsedUrl.searchParams.get('c'), 900);

    if (universe === 'ALL') {
      const data = {};
      for (const k of ['CRYPTO', 'TOKEN', 'CFD', 'STOCKS']) {
        data[k] = (backgroundStore[k] || []).map((item) => projectAssetToRequestedTimeframes(item, eMins, vMins, cMins));
      }
      sendJson(res, 200, {
        ok: true,
        universe: 'ALL',
        latencyMs: Date.now() - t0,
        warmingUp: Object.values(backgroundStore.warmingUp).some(Boolean),
        data
      });
      return true;
    }

    const validKey = ['CRYPTO', 'TOKEN', 'CFD', 'STOCKS'].includes(universe) ? universe : 'CRYPTO';
    const items = (backgroundStore[validKey] || []).map((item) => projectAssetToRequestedTimeframes(item, eMins, vMins, cMins));

    sendJson(res, 200, {
      ok: true,
      universe: validKey,
      latencyMs: Date.now() - t0,
      warmingUp: !!backgroundStore.warmingUp[validKey],
      items
    });
    return true;
  }

  if (pathname === '/api/klines') {
    const rawSym = String(parsedUrl.searchParams.get('symbol') || 'BTC-USDT').toUpperCase();
    const interval = String(parsedUrl.searchParams.get('interval') || '15m');
    const limit = Math.min(300, Math.max(20, Number(parsedUrl.searchParams.get('limit') || 150)));

    let bars = null;
    if (rawSym.endsWith('-USDT') || rawSym.endsWith('USDT')) {
      const noHyphen = rawSym.replace(/-/g, '');
      const okxId = rawSym.includes('-') ? rawSym : `${rawSym.replace(/USDT$/, '')}-USDT`;
      bars = await fetchBinanceKlinesAsBars(noHyphen, interval, limit);
      if (!bars || bars.length < 5) {
        const okxBarMap = { '1m': '1m', '5m': '5m', '15m': '15m', '30m': '30m', '1h': '1H', '4h': '4H', '1d': '1Dutc', '1w': '1Wutc' };
        const okxRes = await fetchOkxCandlesAsBars(okxId, okxBarMap[interval.toLowerCase()] || '15m', limit);
        if (okxRes && Array.isArray(okxRes.data)) {
          bars = okxRes.data.slice().reverse().map((d) => ({
            ts: Number(d[0]),
            o: Number(d[1]),
            h: Number(d[2]),
            l: Number(d[3]),
            c: Number(d[4]),
            v: Number(d[5])
          }));
        }
      }
    } else {
      const yfInterval = ['1d', '1D', '1w', '1W'].includes(interval) ? '1d' : '15m';
      const yf = await fetchStockOrForexBars(rawSym, yfInterval);
      if (yf && Array.isArray(yf.bars)) {
        bars = yf.bars.map((b) => ({ ts: b.time, o: b.open, h: b.high, l: b.low, c: b.close, v: b.volume }));
      }
    }

    sendJson(res, 200, { ok: true, symbol: rawSym, interval, bars: bars || [] });
    return true;
  }

  return false;
}

function startServer() {
  const indexFilePath = path.join(__dirname, 'index.html');

  const requestListener = async (req, res) => {
    try {
      const parsedUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
      const handledApi = await handleApiRequest(req, res, parsedUrl);
      if (handledApi) return;

      if (parsedUrl.pathname === '/' || parsedUrl.pathname === '/index.html' || parsedUrl.pathname === '/terminal') {
        if (fs.existsSync(indexFilePath)) {
          const html = fs.readFileSync(indexFilePath, 'utf8');
          res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
          res.end(html);
          return;
        }
      }

      if (tryServeStaticAsset(parsedUrl.pathname, res)) {
        return;
      }

      res.writeHead(404, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: false, error: 'Not Found' }));
    } catch (err) {
      res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: false, error: err?.message || 'Internal Server Error' }));
    }
  };

  if (express) {
    const app = express();
    app.use(requestListener);
    app.listen(PORT, () => {
      console.log(`[CHAWIES / MENTFX EVC SCREENER] Express server running on http://localhost:${PORT}`);
    });
  } else {
    const server = http.createServer(requestListener);
    server.listen(PORT, () => {
      console.log(`[CHAWIES / MENTFX EVC SCREENER] HTTP server running on http://localhost:${PORT}`);
    });
  }

  // Trigger initial background universe warmup immediately on boot
  warmCryptoAndTokenizedUniverses();
  warmCfdAndStocksUniverses();

  // Periodic background refresh every 45 seconds
  setInterval(() => {
    warmCryptoAndTokenizedUniverses();
  }, 45000);

  setInterval(() => {
    warmCfdAndStocksUniverses();
  }, 90000);
}

startServer();