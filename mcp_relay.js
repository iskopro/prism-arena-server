'use strict';

const crypto = require('crypto');

const MAX_BODY = 8 * 1024 * 1024;
const MAX_WAIT_MS = 45000;
const MAX_PENDING = 64;
const MAX_PENDING_BYTES = 32 * 1024 * 1024;

function json(res, status, value, extra = {}) {
  const body = value === '' ? '' : JSON.stringify(value);
  const headers = {
    'Cache-Control': 'no-store',
    'Content-Type': 'application/json; charset=utf-8',
    ...extra,
  };
  if (body === '') delete headers['Content-Type'];
  res.writeHead(status, { ...headers, 'Content-Length': Buffer.byteLength(body) });
  res.end(body);
}

function safeEqual(a, b) {
  const supplied = crypto.createHash('sha256').update(String(a || '')).digest();
  return Buffer.isBuffer(b) && b.length === supplied.length && crypto.timingSafeEqual(supplied, b);
}

function createMcpRelay() {
  const studios = new Map();
  const pending = new Map();
  let pendingBytes = 0;

  function failStudio(studioId, session) {
    if (studios.get(studioId) === session) studios.delete(studioId);
    for (const [requestId, item] of pending) {
      if (item.studioId !== studioId || item.session !== session) continue;
      clearTimeout(item.timer);
      pending.delete(requestId);
      pendingBytes -= item.size;
      if (!item.res.destroyed && !item.res.writableEnded) {
        json(item.res, 503, { error: 'Studio connection closed' });
      }
    }
  }

  function attachStudio(studioId, key, ownerId, link) {
    if (!/^[0-9a-f]{32}$/i.test(studioId) || !link || link.destroyed) {
      if (link && typeof link.destroy === 'function') link.destroy();
      return false;
    }
    const previous = studios.get(studioId);
    if (previous && previous.link !== link) previous.link.destroy();
    const session = {
      id: studioId,
      keyHash: crypto.createHash('sha256').update(String(key)).digest(),
      ownerId: String(ownerId || ''),
      link,
      connectedAt: Date.now(),
      requests: 0,
    };
    studios.set(studioId, session);
    link.on('data', (raw) => {
      const text = String(raw || '').trim();
      if (!text) return;
      let msg;
      try { msg = JSON.parse(text); } catch (_) { return; }
      if (!msg || msg.type !== 'response' || typeof msg.id !== 'string') return;
      const item = pending.get(msg.id);
      if (!item || item.studioId !== studioId || item.session !== session) return;
      pending.delete(msg.id);
      pendingBytes -= item.size;
      clearTimeout(item.timer);
      const wanted = Number(msg.status);
      const status = [200, 202, 400, 401, 404, 405, 413].includes(wanted) ? wanted : 200;
      const body = typeof msg.body === 'string' ? msg.body : '';
      item.res.writeHead(status, {
        'Cache-Control': 'no-store',
        'Content-Type': 'application/json; charset=utf-8',
        'Content-Length': Buffer.byteLength(body),
      });
      item.res.end(body);
    });
    link.on('close', () => failStudio(studioId, session));
    link.write(JSON.stringify({ type: 'ready', studio_id: studioId }));
    return true;
  }

  function handleHttp(req, res) {
    let url;
    try { url = new URL(req.url, 'http://' + (req.headers.host || 'localhost')); }
    catch (_) { json(res, 400, { error: 'Bad URL' }); return true; }
    if (url.pathname === '/mcp/health') {
      json(res, 200, { ok: true, service: 'isk-studio-mcp-relay', connected_studios: studios.size });
      return true;
    }
    const match = url.pathname.match(/^\/mcp\/([0-9a-f]{32})$/i);
    if (!match) return false;
    const studioId = match[1].toLowerCase();
    const origin = String(req.headers.origin || '');
    if (req.method === 'OPTIONS') {
      const headers = {
        'Access-Control-Allow-Methods': 'POST, DELETE, OPTIONS',
        'Access-Control-Allow-Headers': 'Authorization, Content-Type, MCP-Protocol-Version',
        'Access-Control-Max-Age': '600',
      };
      if (origin) {
        headers['Access-Control-Allow-Origin'] = '*';
        headers.Vary = 'Origin';
      }
      json(res, 204, '', headers);
      return true;
    }
    if (req.method === 'DELETE') {
      const session = studios.get(studioId);
      if (!session) { json(res, 404, { error: 'Studio is offline' }); return true; }
      if (!authorized(req, session)) { json(res, 401, { error: 'Unauthorized' }, { 'WWW-Authenticate': 'Bearer' }); return true; }
      json(res, 204, '');
      return true;
    }
    if (req.method !== 'POST') {
      json(res, 405, { error: 'Use POST for MCP requests' }, { Allow: 'POST, DELETE, OPTIONS' });
      return true;
    }
    const session = studios.get(studioId);
    if (!session || session.link.destroyed) {
      json(res, 503, { error: 'Studio is offline. Start its Internet MCP connection first.' });
      return true;
    }
    if (!authorized(req, session)) {
      json(res, 401, { error: 'Unauthorized' }, { 'WWW-Authenticate': 'Bearer' });
      return true;
    }
    const declared = Number(req.headers['content-length'] || 0);
    if (declared > MAX_BODY) {
      req.resume();
      json(res, 413, { error: 'MCP request too large' });
      return true;
    }
    if (pending.size >= MAX_PENDING) {
      req.resume();
      json(res, 503, { error: 'MCP relay is busy; retry shortly' });
      return true;
    }
    const chunks = [];
    let total = 0;
    let finished = false;
    req.on('data', (chunk) => {
      if (finished) return;
      total += chunk.length;
      if (total > MAX_BODY) {
        finished = true;
        json(res, 413, { error: 'MCP request too large' });
        req.resume();
        return;
      }
      chunks.push(chunk);
    });
    req.on('end', () => {
      if (finished || res.destroyed) return;
      const body = Buffer.concat(chunks).toString('utf8');
      if (!body) { json(res, 400, { error: 'Empty MCP request' }); return; }
      const bodySize = Buffer.byteLength(body);
      if (pendingBytes + bodySize > MAX_PENDING_BYTES) {
        json(res, 503, { error: 'MCP relay is busy; retry shortly' });
        return;
      }
      const requestId = crypto.randomBytes(16).toString('hex');
      const item = { studioId, session, res, timer: null, size: bodySize };
      item.timer = setTimeout(() => {
        if (pending.get(requestId) !== item) return;
        pending.delete(requestId);
        pendingBytes -= item.size;
        if (!res.destroyed && !res.writableEnded) json(res, 504, { error: 'Studio MCP request timed out' });
      }, MAX_WAIT_MS);
      pending.set(requestId, item);
      pendingBytes += item.size;
      session.requests += 1;
      res.on('close', () => {
        if (pending.get(requestId) === item) {
          pending.delete(requestId);
          pendingBytes -= item.size;
          clearTimeout(item.timer);
        }
      });
      try {
        session.link.write(JSON.stringify({ type: 'request', id: requestId, body }));
      } catch (_) {
        pending.delete(requestId);
        pendingBytes -= item.size;
        clearTimeout(item.timer);
        json(res, 503, { error: 'Studio connection failed' });
      }
    });
    req.on('error', () => {
      if (!res.destroyed && !res.writableEnded) json(res, 400, { error: 'Request read failed' });
    });
    return true;
  }

  // The key is accepted as `Authorization: Bearer <key>` or as `?key=<key>` in the URL.
  // The URL form is for AI clients that cannot send custom headers (web connectors);
  // it is safe on HTTPS, but the full URL must then be kept as private as the key.
  function authorized(req, session) {
    const auth = String(req.headers.authorization || '');
    let supplied = '';
    if (auth.startsWith('Bearer ')) {
      supplied = auth.slice(7).trim();
    } else {
      try { supplied = String(new URL(req.url, 'http://localhost').searchParams.get('key') || '').trim(); }
      catch (_) { supplied = ''; }
    }
    if (supplied.length < 24 || supplied.length > 512) return false;
    return safeEqual(supplied, session.keyHash);
  }

  return {
    attachStudio,
    handleHttp,
    close() {
      for (const [id, session] of studios) {
        try { session.link.destroy(); } catch (_) {}
        failStudio(id, session);
      }
      studios.clear();
    },
    heartbeat() {
      for (const session of studios.values()) {
        if (session.link.destroyed) failStudio(session.id, session);
        else if (typeof session.link.ping === 'function') session.link.ping();
      }
    },
    stats() { return { studios: studios.size, pending: pending.size, pending_bytes: pendingBytes }; },
  };
}

module.exports = { createMcpRelay };
