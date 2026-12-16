const express = require('express');
const { createProxyMiddleware } = require('http-proxy-middleware');
const path = require('path');

const app = express();

app.use('/chart', createProxyMiddleware({
  target: 'https://dmcharts.com',
  changeOrigin: true,
  cookieDomainRewrite: "",
  secure: false,
  pathRewrite: { '^/chart': '' },
  onProxyReq: function (proxyReq) {
    proxyReq.setHeader('Origin', 'https://dmcharts.com');
    proxyReq.setHeader('Referer', 'https://dmcharts.com');
  },
  onProxyRes: function (proxyRes) {
    delete proxyRes.headers['x-frame-options'];
    delete proxyRes.headers['content-security-policy'];
    if (proxyRes.headers['location']) {
      proxyRes.headers['location'] = proxyRes.headers['location'].replace('https://dmcharts.com', '/chart');
    }
  }
}));

app.use(express.static(__dirname));

app.get('*', (req, res) => {
  res.sendFile(path.join(__dirname, 'index.html'));
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log('Sunucu calisiyor'));
