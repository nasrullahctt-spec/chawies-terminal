const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const path = require('path');

const app = express();

app.use('/chart', createProxyMiddleware({
  target: 'https://dmcharts.com',
  changeOrigin: true,
  cookieDomainRewrite: "",
  followRedirects: true,
  pathRewrite: { '^/chart': '' },
  onProxyRes: function (proxyRes) {
    delete proxyRes.headers['x-frame-options'];
    delete proxyRes.headers['content-security-policy'];
    if (proxyRes.headers['location']) {
      delete proxyRes.headers['location'];
    }
  }
}));

app.use(express.static(__dirname));

app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log('Sunucu calisiyor'));
