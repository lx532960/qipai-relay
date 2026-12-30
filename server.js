'use strict';
const http = require('http');
const https = require('https');
const { WebSocketServer, WebSocket } = require('ws');
let proxyAgent = null;
if (process.env.https_proxy || process.env.HTTPS_PROXY) {
  try { const { HttpsProxyAgent } = require('https-proxy-agent');
    proxyAgent = new HttpsProxyAgent(process.env.https_proxy || process.env.HTTPS_PROXY); } catch {}
}
const PORT = Number(process.env.PORT) || 3000;
const UPSTREAM = process.env.UPSTREAM || 'pengyouqipai.ccwu.cc';
const server = http.createServer((req, res) => {
  if (req.url === '/relay-health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, relay: true, upstream: UPSTREAM }));
  }
  const chunks = [];
  req.on('data', c => chunks.push(c));
  req.on('end', () => {
    const body = Buffer.concat(chunks);
    const up = https.request({
      host: UPSTREAM, path: req.url, method: req.method,
      headers: { ...req.headers, host: UPSTREAM, 'content-length': body.length },
    }, upRes => {
      const h = { ...upRes.headers };
      delete h['content-encoding']; delete h['transfer-encoding'];
      res.writeHead(upRes.statusCode, h);
      upRes.pipe(res);
    });
    up.on('error', () => { if (!res.headersSent) res.writeHead(502); res.end('upstream error'); });
    up.end(body);
  });
});
const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, socket, head) => {
  if (!/^\/room\/\d{6}\/ws$/.test(req.url.split('?')[0])) { socket.destroy(); return; }
  wss.handleUpgrade(req, socket, head, client => {
    const upstream = new WebSocket(`wss://${UPSTREAM}${req.url}`, proxyAgent ? { agent: proxyAgent } : undefined);
    const queue = [];
    let upOpen = false;
    upstream.on('open', () => {
      upOpen = true;
      for (const m of queue) upstream.send(m);
      queue.length = 0;
    });
    client.on('message', m => {
      const text = m.toString();
      if (upOpen && upstream.readyState === 1) upstream.send(text);
      else queue.push(text);
    });
    upstream.on('message', m => { if (client.readyState === 1) client.send(m.toString()); });
    const closeBoth = () => {
      try { client.close(); } catch {}
      try { upstream.close(); } catch {}
    };
    client.on('close', closeBoth);
    client.on('error', closeBoth);
    upstream.on('close', (code) => {
      try { client.close(code >= 4000 && code < 5000 ? code : 1011); } catch {}
    });
    upstream.on('error', closeBoth);
    const ping = setInterval(() => {
      if (client.readyState === 1) { try { client.ping(); } catch {} }
      else clearInterval(ping);
    }, 25000);
    client.on('close', () => clearInterval(ping));
  });
});
server.listen(PORT, () => console.log(`qipai relay on :${PORT} -> ${UPSTREAM}`));
