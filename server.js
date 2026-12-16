const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const path = require('path');

const app = express();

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

