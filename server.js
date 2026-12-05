#!/usr/bin/env node
/**
 * 「后来」最小后端代理
 * ----------------------------------------------------------
 * 作用：持有 Access Secret，代前端调用知乎直答并转发 SSE 流。
 * 前端永远拿不到密钥 —— 对应赛事提交前检查第 6 项。
 *
 * 启动：
 *   export ZHIHU_ACCESS_SECRET='你的密钥'
 *   node server.js
 *   然后打开 http://127.0.0.1:8787/demo-houlai.html
 *
 * 部署前把 demo-houlai.html 里的
 *   const GROW_ENDPOINT = "";
 * 改成
 *   const GROW_ENDPOINT = "/api/grow";
 *
 * 零依赖，只用 Node 内置模块。
 */
'use strict';

const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');

const PORT = process.env.PORT || 8787;
const SECRET = process.env.ZHIHU_ACCESS_SECRET || '';
const ZHIDA_HOST = 'developer.zhihu.com';
const ZHIDA_PATH = '/v1/chat/completions';

/* ---------- 简易额度熔断：每天最多 25 次 ---------- */
const LIMIT_PER_DAY = Number(process.env.GROW_DAILY_LIMIT || 25);
let quotaDay = '';
let quotaUsed = 0;
function takeQuota() {
  const today = new Date().toISOString().slice(0, 10);
  if (today !== quotaDay) { quotaDay = today; quotaUsed = 0; }
  if (quotaUsed >= LIMIT_PER_DAY) return false;
  quotaUsed++;
  return true;
}

/* ---------- 静态文件 ---------- */
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js':   'text/javascript; charset=utf-8',
  '.css':  'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png':  'image/png',
  '.jpg':  'image/jpeg',
  '.gif':  'image/gif',
  '.svg':  'image/svg+xml'
};

function serveStatic(req, res) {
  let rel = decodeURIComponent(req.url.split('?')[0]);
  if (rel === '/') rel = '/demo-houlai.html';
  // 防目录穿越
  const safe = path.normalize(rel).replace(/^(\.\.[\/\\])+/, '');
  const file = path.join(__dirname, safe);
  if (!file.startsWith(__dirname)) { res.writeHead(403).end('Forbidden'); return; }

  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Not Found'); return; }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(buf);
  });
}

/* ---------- 流式代理 ---------- */
function handleGrow(req, res) {
  if (!SECRET) {
    res.writeHead(500, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'ZHIHU_ACCESS_SECRET 未设置' }));
    return;
  }
  if (!takeQuota()) {
    res.writeHead(429, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: `今日续写额度已用完（${LIMIT_PER_DAY} 次）` }));
    return;
  }

  let body = '';
  req.on('data', c => {
    body += c;
    if (body.length > 20000) { req.destroy(); }
  });

  req.on('end', () => {
    let payload;
    try { payload = JSON.parse(body || '{}'); }
    catch { res.writeHead(400).end('Bad JSON'); return; }

    const query = String(payload.query || '').slice(0, 4000);
    if (!query) { res.writeHead(400).end('query required'); return; }

    const upstream = JSON.stringify({
      model: payload.model || 'zhida-fast-1p5',
      stream: true,
      messages: [{ role: 'user', content: query }]
    });

    const opts = {
      host: ZHIDA_HOST,
      path: ZHIDA_PATH,
      method: 'POST',
      headers: {
        'Authorization': 'Bearer ' + SECRET,
        'X-Request-Timestamp': String(Math.floor(Date.now() / 1000)),
        'Content-Type': 'application/json',
        'Accept': 'text/event-stream',
        'Content-Length': Buffer.byteLength(upstream)
      }
    };

    const up = https.request(opts, upRes => {
      if (upRes.statusCode !== 200) {
        let errBuf = '';
        upRes.on('data', d => { errBuf += d; });
        upRes.on('end', () => {
          console.error('[grow] upstream %d: %s', upRes.statusCode, errBuf.slice(0, 300));
          res.writeHead(upRes.statusCode, { 'Content-Type': 'application/json; charset=utf-8' });
          res.end(JSON.stringify({ error: 'upstream ' + upRes.statusCode }));
        });
        return;
      }
      res.writeHead(200, {
        'Content-Type': 'text/event-stream; charset=utf-8',
        'Cache-Control': 'no-cache, no-transform',
        'Connection': 'keep-alive',
        'X-Accel-Buffering': 'no'
      });
      upRes.pipe(res);
    });

    up.on('error', err => {
      console.error('[grow] error:', err.message);
      if (!res.headersSent) {
        res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: err.message }));
      } else {
        res.end();
      }
    });

    req.on('aborted', () => up.destroy());
    up.end(upstream);
  });
}

/* ---------- 路由 ---------- */
http.createServer((req, res) => {
  if (req.url.split('?')[0] === '/api/grow') {
    if (req.method !== 'POST') { res.writeHead(405).end('Use POST'); return; }
    handleGrow(req, res);
    return;
  }
  if (req.method === 'GET') { serveStatic(req, res); return; }
  res.writeHead(404).end('Not Found');
}).listen(PORT, () => {
  console.log('「后来」已启动： http://127.0.0.1:' + PORT + '/demo-houlai.html');
  console.log('密钥状态：' + (SECRET ? '已加载（不会下发前端）' : '未设置 —— /api/grow 将返回 500'));
  console.log('每日续写上限：' + LIMIT_PER_DAY + ' 次');
});
