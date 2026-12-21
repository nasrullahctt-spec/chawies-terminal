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
