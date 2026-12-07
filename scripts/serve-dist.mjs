#!/usr/bin/env node
// 无 Nginx 时用：静态托管前端 dist + 反向代理 /api 到后端（Node 内置模块，零依赖）。
//   node serve-dist.mjs [dist目录] [后端地址] [端口]
//   DIST=./dist BACKEND=http://127.0.0.1:8080 PORT=8088 node serve-dist.mjs
// 前端用相对路径 fetch('/api/...')，所以必须由本进程把 /api 转发到后端；只起纯静态服务器会 404。
import http from 'node:http';
import https from 'node:https';
import { createReadStream, statSync } from 'node:fs';
import path from 'node:path';

const DIST = path.resolve(process.env.DIST || process.argv[2] || './dist');
const BACKEND = new URL(process.env.BACKEND || process.argv[3] || 'http://127.0.0.1:8080');
const PORT = Number(process.env.PORT || process.argv[4] || 8088);
const PROXY_TIMEOUT = Number(process.env.PROXY_TIMEOUT_MS || 180000);

const TYPES = {
  '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8', '.map': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml', '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.gif': 'image/gif', '.ico': 'image/x-icon', '.txt': 'text/plain; charset=utf-8',
  '.woff': 'font/woff', '.woff2': 'font/woff2', '.ttf': 'font/ttf',
};

function sendFile(req, res, file) {
  if (file !== DIST && !file.startsWith(DIST + path.sep)) { res.writeHead(403).end('forbidden'); return true; }
  let stat;
  try { stat = statSync(file); } catch { return false; }
  if (stat.isDirectory()) return false;
  const ext = path.extname(file).toLowerCase();
  res.writeHead(200, {
    'Content-Type': TYPES[ext] || 'application/octet-stream',
    'Content-Length': stat.size,
    'Cache-Control': ext === '.html' ? 'no-store' : 'public, max-age=31536000, immutable',
  });
  if (req.method === 'HEAD') { res.end(); return true; }
  createReadStream(file).pipe(res);
  return true;
}

function proxy(req, res, url) {
  const lib = BACKEND.protocol === 'https:' ? https : http;
  const upstream = Object.assign({}, { path: url.pathname + url.search });
  const headers = Object.assign({}, req.headers, { host: BACKEND.host });
  const preq = lib.request({
    hostname: BACKEND.hostname, port: BACKEND.port || (BACKEND.protocol === 'https:' ? 443 : 80),
    method: req.method, path: upstream.path, headers,
  }, (pres) => {
    res.writeHead(pres.statusCode || 502, pres.headers);
    pres.pipe(res);
  });
  preq.setTimeout(PROXY_TIMEOUT, () => preq.destroy(new Error(`后端 ${PROXY_TIMEOUT}ms 未响应`)));
  preq.on('error', (err) => {
    if (!res.headersSent) res.writeHead(502, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ error: 'backend unreachable', backend: BACKEND.origin, detail: err.message }));
  });
  req.pipe(preq);
}

const server = http.createServer((req, res) => {
  let url;
  try { url = new URL(req.url, 'http://localhost'); } catch { res.writeHead(400).end('bad request'); return; }
  if (url.pathname === '/api' || url.pathname.startsWith('/api/')) { proxy(req, res, url); return; }
  const rel = decodeURIComponent(url.pathname);
  if (sendFile(req, res, path.join(DIST, rel === '/' ? 'index.html' : rel))) return;
  if (rel.startsWith('/assets/')) { res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end('not found'); return; }
  if (sendFile(req, res, path.join(DIST, 'index.html'))) return;   // SPA 路由回退
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end(`dist 不存在：${DIST}`);
});

try { statSync(path.join(DIST, 'index.html')); }
catch { console.error(`启动失败：${DIST} 下没有 index.html（先解包 cdc-platform-frontend.tar.gz）`); process.exit(1); }

server.listen(PORT, () => {
  console.log(`前端已启动: http://0.0.0.0:${PORT}  (静态根 ${DIST})`);
  console.log(`/api 代理到: ${BACKEND.origin}`);
});
