// Prism Arena - online server (no dependencies, Node 16+).
// One text line per message, fields separated by TAB. The SAME port speaks two transports:
//   - raw TCP (host:port in the game's Server field) - for a VPS or a PC;
//   - WebSocket (ws://host:port or wss://name.onrender.com) - for free web hosts such as Render, which only
//     forward HTTP / WebSocket. One WebSocket text message = one line. A plain HTTP GET answers
//     "running" so health checks pass.
//
//   node server.js
//
// Env:
//   PORT=7777               listening port (web hosts set it themselves)
//   GOOGLE_CLIENT_ID=...    only accept Google tokens issued for this client id
//   ALLOW_DEV=1             accept "dev:<name>" tokens, for local testing only (a public server leaves it OFF:
//                           then only real signed-in accounts can join, like Roblox)
//   SUPABASE_URL / SUPABASE_KEY   the project that holds the players' accounts (defaults: the game's own project;
//                           the publishable key is public, never put a secret key here). A token "sb:<access_token>"
//                           is the Supabase session of a player who signed in with Google in the game.
//   DATA_DIR=./data         where account profiles and friend lists are stored
//
// Friends can see and join each other's games (like Roblox):
//   FRIEND fid name online status mode map room players joinable   (mode = map = -1 when not in a game)
//   FJOIN fid cls color trim trail name look   -> ROOM ... (same room as the friend) or FJFAIL text
//
// Avatar look (colours, size and worn items, see scripts/look.gd): the last field of JOIN / FJOIN, and the
// last field of the PL line the other players receive. It is only checked here (format and length); an
// invalid or missing look becomes an empty field and the clients show the default look.
//
// Chat (Roblox style, inside a match):
//   client -> server   CHAT ch text            ch = A (everybody) or T (my team; only in team deathmatch)
//   server -> room     CHAT slot ch text       also sent back to the sender (the text may have been filtered)
//   server -> sender   CHATERR text            "slow down", "message not sent" ...
//   Text is cleaned (control characters, long runs of spaces), cut to CHAT_MAX characters, bad words are
//   replaced by "####" (built-in list + optional server/badwords.txt, one word per line) and each player
//   is limited to CHAT_BURST messages per CHAT_WINDOW_MS.
//
// Voice chat (the audio is only relayed, never decoded or stored here):
//   client -> server   VOICE seq base64            one ~40 ms frame (IMA ADPCM, 16 kHz mono)
//   server -> room     VOICE slot seq base64       everybody in the room except the speaker
//   Voice has its own rate bucket so it can never starve (or be starved by) the game traffic.

'use strict';
const net = require('net');
const http = require('http');
const https = require('https');
const { EventEmitter } = require('events');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { createMcpRelay } = require('./mcp_relay');
const mcpRelay = createMcpRelay();

const PORT = parseInt(process.env.PORT || '7777', 10);
const HOST = process.env.HOST || '';
const CLIENT_ID = process.env.GOOGLE_CLIENT_ID || '';
const ALLOW_DEV = process.env.ALLOW_DEV === '1';
const SUPABASE_URL = (process.env.SUPABASE_URL || 'https://ozhfbekcdascepmognhq.supabase.co').replace(/\/+$/, '');
const SUPABASE_KEY = process.env.SUPABASE_KEY || 'sb_publishable_j9zjQWDwn-yuGpDIxRk_Pw_wp82PtRO';
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const ROOM_SIZE = 5;
const MODES = 4;
// Only one map is played online (map 0, HEXFALL): a JOIN for any other map is moved to map 0.
// MAPS=4 (environment variable) opens all four maps again, the tests use that to keep rooms apart.
const MAPS = Math.max(1, Math.min(4, parseInt(process.env.MAPS || '1', 10) || 1));
const MAX_CLIENTS = parseInt(process.env.MAX_CLIENTS || '300', 10);
const AUTH_TIMEOUT_MS = 15000;     // a connection that never signs in is dropped
const RATE_PER_SEC = 120;          // sustained messages per second per client
const RATE_BURST = 240;            // short bursts are fine (a 20 Hz state stream is ~20/s)
const RATE_KICK_DROPS = 1500;      // a client that keeps flooding gets disconnected
const CHAT_MAX = 120;              // characters per chat message
const SGAME_CHUNK_MAX = 3700;      // shared Studio game: base64 characters in one chunk (a line stays under 4000)
const SGAME_PARTS_MAX = 600;       // chunks in one shared-game message
const CHAT_WINDOW_MS = 8000;       // chat flood window ...
const CHAT_BURST = 5;              // ... at most this many messages inside it
const CHAT_MIN_GAP_MS = 350;       // and never faster than this
const VOICE_RATE_PER_SEC = 70;     // voice frames per second per client (25 are normal)
const VOICE_RATE_BURST = 140;
const VOICE_MAX_B64 = 900;         // a 40 ms frame is ~430 characters; anything much bigger is not voice

// A crash in one handler must never take the whole server down.
process.on('uncaughtException', (e) => console.error('uncaught exception:', e));
process.on('unhandledRejection', (e) => console.error('unhandled rejection:', e));

fs.mkdirSync(DATA_DIR, { recursive: true });
const PROFILE_FILE = path.join(DATA_DIR, 'profiles.json');
let profiles = {};
try { profiles = JSON.parse(fs.readFileSync(PROFILE_FILE, 'utf8')); } catch (_) { profiles = {}; }
let saveTimer = null;
function saveProfilesSoon() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    const tmp = PROFILE_FILE + '.tmp';
    fs.writeFile(tmp, JSON.stringify(profiles), (err) => {
      if (!err) fs.rename(tmp, PROFILE_FILE, () => {});
    });
  }, 1500);
}

// ---------------------------------------------------------------- social
// Friends are stored per account id ("fid", a short hash of the account, never the raw id):
//   social[fid] = { name, friends: [fid], inc: [fid] (requests to me), out: [fid] (requests I sent) }
const SOCIAL_FILE = path.join(DATA_DIR, 'social.json');
const MAX_FRIENDS = 100;
const MAX_PENDING = 50;
let social = {};
try { social = JSON.parse(fs.readFileSync(SOCIAL_FILE, 'utf8')); } catch (_) { social = {}; }
let socialTimer = null;
function saveSocialSoon() {
  if (socialTimer) return;
  socialTimer = setTimeout(() => {
    socialTimer = null;
    const tmp = SOCIAL_FILE + '.tmp';
    fs.writeFile(tmp, JSON.stringify(social), (err) => {
      if (!err) fs.rename(tmp, SOCIAL_FILE, () => {});
    });
  }, 1500);
}
const fidOf = (sub) => crypto.createHash('sha1').update('prism:' + sub).digest('hex').slice(0, 12);
const fidArg = (s) => (/^[0-9a-f]{12}$/.test(String(s || '')) ? String(s) : '');
const online = new Map(); // fid -> client currently signed in

const clean = (s, max) => String(s || '').replace(/[\t\r\n]/g, ' ').slice(0, max);
const num = (s, lo, hi, d) => {
  const v = Number(s);
  if (!Number.isFinite(v)) return d;
  return Math.min(hi, Math.max(lo, v));
};
const int = (s, lo, hi, d) => Math.round(num(s, lo, hi, d));
const fix = (s, lo, hi, d, digits) => num(s, lo, hi, d).toFixed(digits);

// ---------------------------------------------------------------- chat text
// Cut to `max` characters without splitting an emoji / surrogate pair in half.
const cutChars = (s, max) => Array.from(String(s)).slice(0, max).join('');
// Control characters, zero-width / bidi tricks and runs of spaces are removed; the rest is kept as typed
// (Arabic and any other language is fine).
function cleanChat(s) {
  return cutChars(String(s || '')
    .replace(/[\u0000-\u001f\u007f-\u009f​-‏‪-‮⁦-⁩﻿]/g, ' ')
    .replace(/\s+/g, ' ')
    .trim(), CHAT_MAX);
}
// Bad-word filter: whole words are replaced by "####" like Roblox. Built-in English list plus an optional
// badwords.txt next to server.js (one word or phrase per line, any language; lines starting with # are ignored).
const BAD_WORDS = new Set(['fuck', 'fucking', 'shit', 'bitch', 'asshole', 'cunt', 'dick', 'bastard']);
try {
  for (const w of fs.readFileSync(path.join(__dirname, 'badwords.txt'), 'utf8').split(/\r?\n/)) {
    const t = w.trim().toLowerCase();
    if (t && !t.startsWith('#')) BAD_WORDS.add(t);
  }
} catch (_) { /* no extra list */ }
const escapeRe = (s) => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
let badRe = null;
function filterChat(text) {
  if (!badRe) {
    const words = Array.from(BAD_WORDS).sort((a, b) => b.length - a.length).map(escapeRe);
    badRe = words.length ? new RegExp('(^|[^\\p{L}\\p{N}])(' + words.join('|') + ')(?=$|[^\\p{L}\\p{N}])', 'giu') : /$^/;
  }
  return text.replace(badRe, (m, pre, word) => pre + '#'.repeat(Array.from(word).length));
}
// Per-client chat flood control. Returns '' when the message may go out, else the reason to tell the player.
function chatBlocked(client, text) {
  const now = Date.now();
  const h = client.chatTimes || (client.chatTimes = []);
  while (h.length && now - h[0] > CHAT_WINDOW_MS) h.shift();
  if (h.length && now - h[h.length - 1] < CHAT_MIN_GAP_MS) return 'You are chatting too fast.';
  if (h.length >= CHAT_BURST) return 'Slow down, you are sending too many messages.';
  const key = text.toLowerCase();
  if (client.lastChat === key && now - client.lastChatTime < 6000) return 'Please do not repeat the same message.';
  h.push(now);
  client.lastChat = key;
  client.lastChatTime = now;
  return '';
}

// Every number a client relays to the others is parsed and clamped here, so a
// modified client cannot push NaN / huge values into the other players' games.
function cleanState(f, wide) { // x y z yaw ax ay az vx vz alive hp shield   (wide: Studio maps are bigger)
  const h = wide ? 20000 : 400, lo = wide ? -5000 : -60, hi = wide ? 20000 : 160;
  return [
    fix(f[1], -h, h, 0, 3), fix(f[2], lo, hi, 0, 3), fix(f[3], -h, h, 0, 3),
    fix(f[4], -1000, 1000, 0, 3),
    fix(f[5], -1.5, 1.5, 0, 3), fix(f[6], -1.5, 1.5, 0, 3), fix(f[7], -1.5, 1.5, 0, 3),
    fix(f[8], -200, 200, 0, 2), fix(f[9], -200, 200, 0, 2),
    int(f[10], 0, 1, 1), fix(f[11], 0, 500, 100, 1), fix(f[12], 0, 500, 0, 1),
  ].join('\t');
}
function cleanDir(f) { // x y z of an aim direction
  return [fix(f[1], -1.5, 1.5, 0, 3), fix(f[2], -1.5, 1.5, 0, 3), fix(f[3], -1.5, 1.5, 0, 3)].join('\t');
}

// ---------------------------------------------------------------- google
function verifyGoogle(idToken) {
  return new Promise((resolve, reject) => {
    const url = 'https://oauth2.googleapis.com/tokeninfo?id_token=' + encodeURIComponent(idToken);
    const req = https.get(url, (res) => {
      let body = '';
      res.on('data', (c) => { body += c; if (body.length > 20000) res.destroy(); });
      res.on('end', () => {
        try {
          const j = JSON.parse(body);
          if (res.statusCode !== 200 || !j.sub) return reject(new Error('invalid token'));
          if (CLIENT_ID && j.aud !== CLIENT_ID) return reject(new Error('wrong client id'));
          if (j.exp && Number(j.exp) * 1000 < Date.now()) return reject(new Error('token expired'));
          resolve({ sub: String(j.sub), name: j.name || j.given_name || 'Player', email: j.email || '' });
        } catch (e) { reject(new Error('bad response')); }
      });
    });
    req.on('error', () => reject(new Error('google unreachable')));
    req.setTimeout(8000, () => req.destroy());
  });
}

// A player signed in with Google inside the game: the game holds a Supabase session and sends its access token as
// "sb:<token>". Supabase itself says who the token belongs to (GET /auth/v1/user), so no secret is needed here.
// Good answers are kept for a minute so a reconnecting player does not hit Supabase every time.
const sbCache = new Map(); // sha1(token) -> { acc, until }
function verifySupabase(accessToken) {
  const key = crypto.createHash('sha1').update(accessToken).digest('hex');
  const hit = sbCache.get(key);
  if (hit && hit.until > Date.now()) return Promise.resolve(hit.acc);
  return new Promise((resolve, reject) => {
    let u;
    try { u = new URL(SUPABASE_URL + '/auth/v1/user'); } catch (e) { return reject(new Error('bad SUPABASE_URL')); }
    const lib = u.protocol === 'http:' ? http : https;
    const req = lib.get(u, { headers: { apikey: SUPABASE_KEY, Authorization: 'Bearer ' + accessToken } }, (res) => {
      let body = '';
      res.on('data', (c) => { body += c; if (body.length > 20000) res.destroy(); });
      res.on('end', () => {
        try {
          if (res.statusCode === 401 || res.statusCode === 403) return reject(new Error('session expired, sign in again'));
          const j = JSON.parse(body);
          if (res.statusCode !== 200 || !j.id) return reject(new Error('invalid session'));
          const m = j.user_metadata || {};
          const acc = { sub: 'sb_' + String(j.id), name: m.full_name || m.name || (j.email || '').split('@')[0] || 'Player',
                        email: j.email || '' };
          if (sbCache.size > 2000) sbCache.clear();
          sbCache.set(key, { acc, until: Date.now() + 60000 });
          resolve(acc);
        } catch (e) { reject(new Error('bad response')); }
      });
    });
    req.on('error', () => reject(new Error('accounts service unreachable')));
    req.setTimeout(8000, () => req.destroy());
  });
}

// ----------------------------------------------------------------- rooms
const rooms = new Map();
let nextRoomId = 1;

// `ver` = the version of a published Studio game that the room plays (0 for the built-in game and for old clients).
// Players keep a copy of the game on their device, so two players with different versions must never share a room.
function newRoom(mode, map, place = '', ver = 0) {
  const r = { id: nextRoomId++, mode, map, place, ver, players: new Array(ROOM_SIZE).fill(null),
              active: 0, last: Date.now(), closed: false, host: -1 };
  rooms.set(r.id, r);
  return r;
}
function count(room) { return room.players.reduce((n, p) => n + (p ? 1 : 0), 0); }
function tickRoom(room) {
  const now = Date.now();
  if (count(room) >= 2) room.active += (now - room.last) / 1000;
  room.last = now;
}
function send(client, line) {
  if (client.socket.destroyed) return;
  client.socket.write(line + '\n');
}
function broadcast(room, line, exceptSlot) {
  for (let s = 0; s < ROOM_SIZE; s++) {
    const p = room.players[s];
    if (p && s !== exceptSlot) send(p.client, line);
  }
}
function pickHost(room) {
  room.host = room.players.findIndex((p) => p);
  return room.host;
}
function plLine(slot, p) {
  return ['PL', slot, p.team, p.cls, p.color, p.trim, p.trail, p.kills, p.deaths, p.crystals, p.name, p.look].join('\t');
}

// Look code: L1~head,torso,larm,rarm,lleg,rleg~height,width,head~id:colour;id:colour (at most 8 items).
const LOOK_RE = /^L1~[0-9a-f]{6}(,[0-9a-f]{6}){5}~\d{2,3},\d{2,3},\d{2,3}~([a-z0-9_]{1,16}:[0-9a-f]{6}(;[a-z0-9_]{1,16}:[0-9a-f]{6}){0,7})?$/;
function cleanLook(v) {
  const s = String(v == null ? '' : v).trim();
  return s.length <= 280 && LOOK_RE.test(s) ? s : '';
}

// Player look sent with JOIN / FJOIN, clamped.
function joinInfo(cls, color, trim, trail, name, look) {
  return {
    look: cleanLook(look),
    cls: int(cls, 0, 3, 0),
    color: int(color, 0, 0xffffff, 0xffffff),
    trim: int(trim, 0, 0xffffff, 0xffffff),
    trail: int(trail, -1, 20, -1),
    name: clean(name, 14).replace(/[^A-Za-z0-9 ]/g, '') || 'PRISM',
  };
}

// `target` = a room to enter on purpose (joining a friend); the caller has already checked it.
// The room a friend is in, when it is the same map and has a free slot.
function preferred(id, mode, map, place, ver = 0) {
  const r = rooms.get(parseInt(id, 10));
  return r && r.mode === mode && r.map === map && r.place === place && r.ver === ver && !r.closed && count(r) < ROOM_SIZE ? r : null;
}

function joinRoom(client, mode, map, info, target, place = '', ver = 0) {
  leaveRoom(client);
  let room = target || null;
  if (!room) {
    for (const r of rooms.values()) {
      if (r.mode === mode && r.map === map && r.place === place && r.ver === ver && !r.closed && count(r) < ROOM_SIZE) {
        if (!room || count(r) > count(room)) room = r; // fill the fullest room first
      }
    }
  }
  if (!room) room = newRoom(mode, map, place, ver);
  tickRoom(room);

  const slot = room.players.findIndex((p) => !p);
  let team = slot;
  if (mode === 0) {
    const t = [0, 0];
    for (const p of room.players) if (p) t[p.team & 1]++;
    team = t[0] <= t[1] ? 0 : 1;
  }
  const p = { client, ...info, team, kills: 0, deaths: 0, crystals: 0 };
  room.players[slot] = p;
  client.room = room;
  client.slot = slot;
  if (room.host < 0 || !room.players[room.host]) pickHost(room);

  send(client, ['ROOM', room.id, slot, team, (room.place ? 0 : room.active).toFixed(2), mode, map, room.host, ...(room.place ? [room.place, room.ver] : [])].join('\t'));
  for (let s = 0; s < ROOM_SIZE; s++) {
    const o = room.players[s];
    if (o && s !== slot) {
      send(client, plLine(s, o));
      send(client, 'FID\t' + s + '\t' + o.client.fid); // account id of that player (for "add friend")
    }
  }
  broadcast(room, plLine(slot, p), slot);
  broadcast(room, 'FID\t' + slot + '\t' + client.fid, slot);
  pushRoomPresence(room, client.fid);
  console.log(`[room ${room.id}] ${p.name} joined slot ${slot} (${count(room)}/${ROOM_SIZE}) mode=${mode} map=${map}`);
}

function leaveRoom(client) {
  const room = client.room;
  if (!room) return;
  const slot = client.slot;
  tickRoom(room);
  room.players[slot] = null;
  client.room = null;
  client.slot = -1;
  broadcast(room, 'LEFT\t' + slot, -1);
  if (room.host === slot) {
    const h = pickHost(room);
    if (h >= 0) broadcast(room, 'HOST\t' + h, -1);
  }
  console.log(`[room ${room.id}] slot ${slot} left (${count(room)}/${ROOM_SIZE})`);
  pushRoomPresence(room, client.fid);
  if (count(room) === 0) rooms.delete(room.id);
}

// ----------------------------------------------------------------- friends
function acct(fid) {
  if (!social[fid]) social[fid] = { name: 'Player', friends: [], inc: [], out: [] };
  const a = social[fid];
  if (!Array.isArray(a.friends)) a.friends = [];
  if (!Array.isArray(a.inc)) a.inc = [];
  if (!Array.isArray(a.out)) a.out = [];
  return a;
}
const without = (arr, v) => arr.filter((x) => x !== v);
function findByName(name) {
  const want = String(name || '').trim().toLowerCase();
  if (!want) return null;
  for (const fid of online.keys()) if (social[fid] && String(social[fid].name).toLowerCase() === want) return fid;
  for (const fid of Object.keys(social)) if (String(social[fid].name).toLowerCase() === want) return fid;
  return null;
}
function statusOf(fid) {
  const c = online.get(fid);
  if (!c) return 'Offline';
  return c.room ? 'In a match' : 'Online';
}
// The whole social state of one client: FRIEND / FREQ (incoming) / FOUT (sent) lines, then FEND.
// The game a player is in right now: [mode, map, room id, players, joinable]; mode = map = -1 when in no game.
function gameOf(fid) {
  const c = online.get(fid);
  const r = c && c.room;
  if (!r) return [-1, -1, 0, 0, 0];
  const n = count(r);
  return [r.mode, r.map, r.id, n, (!r.closed && n < ROOM_SIZE) ? 1 : 0];
}
function sendSocial(client) {
  if (!client.fid) return;
  const me = acct(client.fid);
  for (const f of me.friends) send(client, ['FRIEND', f, acct(f).name, online.has(f) ? 1 : 0, statusOf(f), ...gameOf(f)].join('\t'));
  for (const f of me.inc) send(client, ['FREQ', f, acct(f).name].join('\t'));
  for (const f of me.out) send(client, ['FOUT', f, acct(f).name].join('\t'));
  send(client, 'FEND');
}
function pushSocial(fid) { const c = online.get(fid); if (c) sendSocial(c); }
function note(client, kind, text) { if (client) send(client, ['FNOTE', kind, clean(text, 120)].join('\t')); }
// My status changed (signed in / out, joined or left a match): refresh my online friends.
function pushPresence(fid) {
  if (!fid) return;
  for (const f of acct(fid).friends) pushSocial(f);
}
// A room changed (somebody came or left, the match ended): refresh the friends lists of everybody
// who can see it - the friends of the player who moved and the friends of the players inside.
function pushRoomPresence(room, fid) {
  const targets = new Set();
  const add = (f) => { if (f) for (const x of acct(f).friends) targets.add(x); };
  add(fid);
  if (room) for (const p of room.players) if (p) add(p.client.fid);
  for (const t of targets) pushSocial(t);
}
function failJoin(client, text) { send(client, 'FJFAIL\t' + clean(text, 100)); }
// Enter the room a friend is playing in: FJOIN fid cls color trim trail name look
function joinFriend(client, f) {
  const t = fidArg(f[1]);
  if (!t || !acct(client.fid).friends.includes(t)) return failJoin(client, 'That player is not your friend.');
  const name = acct(t).name;
  const fc = online.get(t);
  if (!fc) return failJoin(client, name + ' is offline.');
  const room = fc.room;
  if (!room) return failJoin(client, name + ' is not in a game right now.');
  if (client.room === room) return failJoin(client, 'You are already in the same game as ' + name + '.');
  if (room.closed) return failJoin(client, name + '\'s match has just ended.');
  if (count(room) >= ROOM_SIZE) return failJoin(client, name + '\'s game is full.');
  joinRoom(client, room.mode, room.map, joinInfo(f[2], f[3], f[4], f[5], f[6], f[7]), room);
}
function makeFriends(a, b) {
  const A = acct(a);
  const B = acct(b);
  A.inc = without(A.inc, b); A.out = without(A.out, b);
  B.inc = without(B.inc, a); B.out = without(B.out, a);
  if (!A.friends.includes(b)) A.friends.push(b);
  if (!B.friends.includes(a)) B.friends.push(a);
}
function requestFriend(client, tfid) {
  const me = client.fid;
  if (!tfid || !social[tfid] || tfid === me) return note(client, 'bad', 'Player not found.');
  const A = acct(me);
  const B = acct(tfid);
  if (A.friends.includes(tfid)) return note(client, 'info', B.name + ' is already your friend.');
  if (A.out.includes(tfid)) return note(client, 'info', 'Your request to ' + B.name + ' is already waiting.');
  if (A.inc.includes(tfid)) { // they asked first: this is an acceptance
    makeFriends(me, tfid);
    saveSocialSoon(); pushSocial(me); pushSocial(tfid);
    note(client, 'ok', 'You and ' + B.name + ' are now friends.');
    note(online.get(tfid), 'ok', A.name + ' accepted your friend request.');
    return;
  }
  if (A.friends.length >= MAX_FRIENDS) return note(client, 'bad', 'Your friends list is full.');
  if (A.out.length >= MAX_PENDING || B.inc.length >= MAX_PENDING) return note(client, 'bad', 'Too many pending requests.');
  A.out.push(tfid);
  B.inc.push(me);
  saveSocialSoon(); pushSocial(me); pushSocial(tfid);
  note(client, 'ok', 'Friend request sent to ' + B.name + '.');
  note(online.get(tfid), 'info', A.name + ' sent you a friend request.');
}
function handleSocial(client, cmd, f) {
  const me = client.fid;
  const A = acct(me);
  const t = fidArg(f[1]);
  switch (cmd) {
    case 'FGET':
      return sendSocial(client);
    case 'FADD': // by account name
      return requestFriend(client, findByName(clean(f.slice(1).join(' '), 24)));
    case 'FADDS': { // the player in a slot of my current room
      const room = client.room;
      const p = room && room.players[int(f[1], 0, ROOM_SIZE - 1, -1)];
      return requestFriend(client, p ? p.client.fid : null);
    }
    case 'FACC':
      if (!t || !A.inc.includes(t)) return note(client, 'bad', 'That request is no longer there.');
      makeFriends(me, t);
      saveSocialSoon(); pushSocial(me); pushSocial(t);
      note(client, 'ok', 'You and ' + acct(t).name + ' are now friends.');
      note(online.get(t), 'ok', A.name + ' accepted your friend request.');
      return;
    case 'FREJ': // decline a request that was sent to me (the sender is not told)
      if (!t || !A.inc.includes(t)) return sendSocial(client);
      A.inc = without(A.inc, t);
      acct(t).out = without(acct(t).out, me);
      saveSocialSoon(); pushSocial(me); pushSocial(t);
      return;
    case 'FCAN': // take back a request I sent
      if (!t || !A.out.includes(t)) return sendSocial(client);
      A.out = without(A.out, t);
      acct(t).inc = without(acct(t).inc, me);
      saveSocialSoon(); pushSocial(me); pushSocial(t);
      return;
    case 'FREM': // unfriend
      if (!t || !A.friends.includes(t)) return sendSocial(client);
      A.friends = without(A.friends, t);
      acct(t).friends = without(acct(t).friends, me);
      saveSocialSoon(); pushSocial(me); pushSocial(t);
      return;
  }
}

// ---------------------------------------------------------------- clients
const clients = new Set();

function handle(client, line) {
  const f = line.split('\t');
  const cmd = f[0];
  client.lastSeen = Date.now();

  if (cmd === 'PING') return send(client, 'PONG');

  if (cmd === 'AUTH') {
    if (client.auth || client.authing) return;
    const token = f[1] || '';
    client.authing = true;
    const done = (acc) => {
      client.authing = false;
      client.auth = acc;
      send(client, ['AUTHOK', acc.sub, clean(acc.name, 40), clean(acc.email, 80)].join('\t'));
      client.fid = fidOf(acc.sub);
      acct(client.fid).name = clean(acc.name, 24).trim() || 'Player';
      online.set(client.fid, client);
      saveSocialSoon();
      send(client, ['FME', client.fid, acct(client.fid).name].join('\t'));
      sendSocial(client);
      pushPresence(client.fid);
      console.log(`[auth] ${acc.name} (${acc.sub})`);
    };
    const fail = (why) => {
      client.authing = false;
      send(client, 'AUTHFAIL\t' + why);
      setTimeout(() => client.socket.destroy(), 200);
    };
    if (token.startsWith('dev:')) {
      if (!ALLOW_DEV) return fail('guest login is off, sign in with Google');
      const nm = clean(token.slice(4), 24);
      return done({ sub: 'dev_' + nm.replace(/\W/g, '_'), name: nm, email: '' });
    }
    if (token.startsWith('sb:')) return verifySupabase(token.slice(3)).then(done).catch((e) => fail(e.message));
    return verifyGoogle(token).then(done).catch((e) => fail(e.message));
  }

  if (!client.auth) return; // everything below needs a verified account

  switch (cmd) {
    case 'PGET':
      return send(client, 'PROFILE\t' + (profiles[client.auth.sub] || ''));
    case 'PSET':
      profiles[client.auth.sub] = clean(f.slice(1).join(' '), 6000);
      saveProfilesSoon();
      return;
    case 'JOIN': {
      const info = joinInfo(f[3], f[4], f[5], f[6], f[7], f[8]);
      const mode = int(f[1], 0, MODES - 1, 0), map = int(f[2], 0, MAPS - 1, 0);
      return joinRoom(client, mode, map, info, preferred(f[9], mode, map, ''));
    }
    case 'SJOIN': { // place cls color trim trail name look room version: one room set per published Studio game AND version
      const place = clean(f[1] || '', 64);
      if (!place) return;
      const ver = int(f[9], 0, 2000000000, 0); // an old client sends no version: it only meets other old clients
      return joinRoom(client, 3, 0, joinInfo(f[2], f[3], f[4], f[5], f[6], f[7]), preferred(f[8], 3, 0, place, ver), place, ver); // 3 = parkour
    }
    case 'LEAVE':
      return leaveRoom(client);
    case 'FJOIN':
      return joinFriend(client, f);
    case 'FGET': case 'FADD': case 'FADDS': case 'FACC': case 'FREJ': case 'FCAN': case 'FREM':
      return handleSocial(client, cmd, f);
  }

  const room = client.room;
  if (!room) return;
  const slot = client.slot;

  switch (cmd) {
    case 'SGAME': { // shared Studio game: to seq part total data (-> SGAME from seq part total data)
      if (!room.place) return;
      const data = f[5] || '';
      if (data.length === 0 || data.length > SGAME_CHUNK_MAX || !/^[A-Za-z0-9+/=]+$/.test(data)) return;
      const total = int(f[4], 1, SGAME_PARTS_MAX, 1);
      const out = ['SGAME', slot, int(f[2], 0, 1e9, 0), int(f[3], 0, total - 1, 0), total, data].join('\t');
      // The host owns the game state: only it may reach the other players. Everybody else can only talk to the host.
      if (room.host !== slot) {
        const h = room.players[room.host];
        if (h) send(h.client, out);
        return;
      }
      const to = int(f[1], -1, ROOM_SIZE - 1, -1);
      if (to < 0) return broadcast(room, out, slot);
      const p = room.players[to];
      if (p && to !== slot) send(p.client, out);
      return;
    }
    case 'ST': // x y z yaw ax ay az vx vz alive hp shield  (12 fields)
      return broadcast(room, 'ST\t' + slot + '\t' + cleanState(f, !!room.place), slot);
    case 'FIRE': case 'ABIL': case 'ULT':
      return broadcast(room, cmd + '\t' + slot + '\t' + cleanDir(f), slot);
    case 'ATK': // dx dy dz moveId  (melee move started)
      return broadcast(room, 'ATK\t' + slot + '\t' + cleanDir(f) + '\t' + int(f[4], 0, 15, 0), slot);
    case 'EMO':
      return broadcast(room, 'EMO\t' + slot + '\t' + int(f[1], 0, 9, 0), slot);
    case 'CHAT': { // ch text   (an old client that sends only the text is treated as channel A)
      let ch = 'A';
      let raw = f.slice(1);
      if (raw.length > 1 && (raw[0] === 'A' || raw[0] === 'T')) { ch = raw[0]; raw = raw.slice(1); }
      const text = cleanChat(raw.join(' '));
      if (!text) return;
      const why = chatBlocked(client, text);
      if (why) return send(client, 'CHATERR\t' + why);
      const shown = filterChat(text);
      const me = room.players[slot];
      // Team chat only exists in team deathmatch; elsewhere everybody is "the other team", so it goes to all.
      if (ch === 'T' && room.mode !== 0) ch = 'A';
      const line = 'CHAT\t' + slot + '\t' + ch + '\t' + shown;
      for (let s = 0; s < ROOM_SIZE; s++) {
        const p = room.players[s];
        if (!p) continue;
        if (ch === 'T' && me && p.team !== me.team) continue;
        send(p.client, line);
      }
      return;
    }
    case 'VOICE': // seq base64   (voice frames are normally handled before the general rate limit, see below)
      return relayVoice(client, room, slot, f);
    case 'HIT': { // attackerSlot dmg -> only the attacker hears it
      const a = int(f[1], 0, ROOM_SIZE - 1, -1);
      const target = room.players[a];
      if (target && a !== slot) send(target.client, 'HIT\t' + slot + '\t' + num(f[2], 0, 500, 0).toFixed(1));
      return;
    }
    case 'DEAD': { // killerSlot
      const k = int(f[1], 0, ROOM_SIZE - 1, -1);
      const me = room.players[slot];
      if (me) me.deaths++;
      const killer = room.players[k];
      if (killer && k !== slot) killer.kills++;
      return broadcast(room, 'DEAD\t' + slot + '\t' + k, slot);
    }
    case 'CRY': // host announces a crystal: id x z
      if (room.host !== slot) return;
      return broadcast(room, 'CRY\t' + int(f[1], 0, 1e9, 0) + '\t' + fix(f[2], -60, 60, 0, 2) + '\t' + fix(f[3], -60, 60, 0, 2), slot);
    case 'GET': { // a player wants crystal id -> ask the host
      const h = room.players[room.host];
      if (h && room.host !== slot) send(h.client, 'GET\t' + slot + '\t' + int(f[1], 0, 1e9, 0));
      return;
    }
    case 'TAKEN': { // host decided: id slot
      if (room.host !== slot) return;
      const ws = int(f[2], 0, ROOM_SIZE - 1, -1);
      const who = room.players[ws];
      if (who) who.crystals++;
      return broadcast(room, 'TAKEN\t' + int(f[1], 0, 1e9, 0) + '\t' + ws, slot);
    }
    case 'OVER':
      if (!room.closed && !room.place) { room.closed = true; pushRoomPresence(room, null); } // friends can no longer join it
      return;
  }
}

// Voice frames: validated (it must look like base64 of a sensible size, nothing is decoded) and passed on to
// everybody else in the room.
function relayVoice(client, room, slot, f) {
  const seq = int(f[1], 0, 65535, 0);
  const data = String(f[2] || '');
  if (data.length < 8 || data.length > VOICE_MAX_B64 || !/^[A-Za-z0-9+/]+={0,2}$/.test(data)) return;
  broadcast(room, 'VOICE\t' + slot + '\t' + seq + '\t' + data, slot);
}

// Separate token bucket for voice frames (about 25 per second are normal).
function allowVoice(client) {
  const now = Date.now();
  client.vTokens = Math.min(VOICE_RATE_BURST, (client.vTokens === undefined ? VOICE_RATE_BURST : client.vTokens) +
    (now - (client.vTime || now)) * VOICE_RATE_PER_SEC / 1000);
  client.vTime = now;
  if (client.vTokens < 1) return false;   // too much voice: just drop the frame
  client.vTokens -= 1;
  return true;
}

// Token bucket per client: returns false when the client is sending too fast.
function allowMessage(client) {
  const now = Date.now();
  client.tokens = Math.min(RATE_BURST, client.tokens + (now - client.tokenTime) * RATE_PER_SEC / 1000);
  client.tokenTime = now;
  if (client.tokens < 1) {
    client.drops++;
    if (client.drops > RATE_KICK_DROPS) {
      console.log('[rate] disconnecting a flooding client');
      client.socket.destroy();
    }
    return false;
  }
  client.tokens -= 1;
  return true;
}

// ------------------------------------------------------------ transports
// WebSocket (RFC 6455) without any dependency: just text messages. A "link" is anything with
// write(str) / destroy() / destroyed and 'data' (string) + 'close' events, so the game logic below does not
// care whether a player came in over raw TCP or over a WebSocket.
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const WS_MAX_PAYLOAD = 16384;
const MCP_WS_MAX_PAYLOAD = 8 * 1024 * 1024 + 65536;

function wsFrame(opcode, payload) {
  const n = payload.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | opcode, n]);
  else if (n < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(n, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(n), 2); }
  return Buffer.concat([head, payload]);
}

class WsLink extends EventEmitter {
  constructor(sock, maxPayload = WS_MAX_PAYLOAD) {
    super();
    this.sock = sock;
    this.maxPayload = maxPayload;
    this.destroyed = false;
    this.buf = Buffer.alloc(0);
    this.frag = [];
    this.fragBytes = 0;
    sock.on('data', (d) => this.onBytes(d));
    sock.on('close', () => this.destroy());
    sock.on('error', () => this.destroy());
  }
  write(str) {                                   // one line -> one text message (the newline is dropped)
    if (this.destroyed) return;
    const text = str.endsWith('\n') ? str.slice(0, -1) : str;
    try { this.sock.write(wsFrame(0x1, Buffer.from(text, 'utf8'))); } catch (_) { this.destroy(); }
  }
  ping() {
    if (this.destroyed) return;
    try { this.sock.write(wsFrame(0x9, Buffer.from('isk-mcp-heartbeat'))); } catch (_) { this.destroy(); }
  }
  destroy() {
    if (this.destroyed) return;
    this.destroyed = true;
    try { this.sock.destroy(); } catch (_) { /* already gone */ }
    this.emit('close');
  }
  onBytes(d) {
    if (this.destroyed) return;
    this.buf = this.buf.length ? Buffer.concat([this.buf, d]) : d;
    for (;;) {
      const b = this.buf;
      if (b.length < 2) return;
      const fin = (b[0] & 0x80) !== 0;
      const op = b[0] & 0x0f;
      const masked = (b[1] & 0x80) !== 0;
      let len = b[1] & 0x7f;
      let off = 2;
      if (len === 126) {
        if (b.length < 4) return;
        len = b.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (b.length < 10) return;
        const big = b.readBigUInt64BE(2);
        if (big > BigInt(this.maxPayload)) { this.destroy(); return; }
        len = Number(big); off = 10;
      }
      if (!masked || len > this.maxPayload) { this.destroy(); return; }   // clients must mask their frames
      if (b.length < off + 4 + len) return;                               // wait for the rest
      const mask = b.subarray(off, off + 4);
      const payload = Buffer.alloc(len);
      for (let i = 0; i < len; i++) payload[i] = b[off + 4 + i] ^ mask[i & 3];
      this.buf = b.subarray(off + 4 + len);
      this.onFrame(fin, op, payload);
      if (this.destroyed) return;
    }
  }
  onFrame(fin, op, payload) {
    if (op === 0x8) {                                                     // close
      try { this.sock.write(wsFrame(0x8, payload.subarray(0, 2))); } catch (_) { /* gone */ }
      this.destroy();
      return;
    }
    if (op === 0x9) {                                                     // ping -> pong
      try { this.sock.write(wsFrame(0xA, payload)); } catch (_) { /* gone */ }
      return;
    }
    if (op === 0xA) return;                                               // pong
    if (op === 0x0 || op === 0x1 || op === 0x2) {                         // continuation / text / binary
      this.frag.push(payload);
      this.fragBytes += payload.length;
      if (this.fragBytes > this.maxPayload) { this.destroy(); return; }
      if (fin) {
        const msg = Buffer.concat(this.frag).toString('utf8');
        this.frag = [];
        this.fragBytes = 0;
        this.emit('data', msg + '\n');
      }
    }
  }
}

// Everything about one connected player, whatever the transport. `first` = text already read from the socket.
function attach(socket, first) {
  if (clients.size >= MAX_CLIENTS) { socket.destroy(); return; }
  const client = { socket, auth: null, authing: false, room: null, slot: -1, lastSeen: Date.now(),
                   tokens: RATE_BURST, tokenTime: Date.now(), drops: 0 };
  clients.add(client);
  let buf = '';
  const authTimer = setTimeout(() => { if (!client.auth) socket.destroy(); }, AUTH_TIMEOUT_MS);
  const onData = (d) => {
    buf += d;
    let i;
    while ((i = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, i).replace(/\r$/, '');
      buf = buf.slice(i + 1);
      if (line.length > 4000) continue;                 // no legitimate message is this long
      if (!line) continue;
      // Voice frames use their own bucket; every other message uses the general one.
      const ok = line.startsWith('VOICE\t') ? (client.auth && allowVoice(client)) : allowMessage(client);
      if (ok) { try { handle(client, line); } catch (e) { console.error('handler error', e); } }
    }
    if (buf.length > 4000) socket.destroy();            // a "line" that never ends
  };
  socket.on('data', onData);
  const cleanup = () => {
    clearTimeout(authTimer);
    if (!clients.has(client)) return;
    clients.delete(client);
    leaveRoom(client);
    if (client.fid && online.get(client.fid) === client) {
      online.delete(client.fid);
      pushPresence(client.fid);
    }
  };
  socket.on('close', cleanup);
  socket.on('error', () => socket.destroy());
  if (first) onData(first);
  return client;
}

// HTTP side of the port: health checks, public MCP relay requests and WebSocket upgrades.
const httpServer = http.createServer((req, res) => {
  if (mcpRelay.handleHttp(req, res)) return;
  // No OAuth here: answer discovery probes from MCP web connectors with a clear 404.
  if (String(req.url || '').startsWith('/.well-known/')) { res.writeHead(404); res.end(); return; }
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end('Prism Arena server is running (' + clients.size + ' connected)\n');
});
httpServer.on('clientError', (e, socket) => { try { socket.destroy(); } catch (_) { /* gone */ } });
httpServer.on('upgrade', (req, socket, head) => {
  const key = req.headers['sec-websocket-key'];
  if (String(req.headers.upgrade || '').toLowerCase() !== 'websocket' || !key) { socket.destroy(); return; }
  let requestUrl;
  try { requestUrl = new URL(req.url, 'http://' + (req.headers.host || 'localhost')); }
  catch (_) { socket.destroy(); return; }
  const relayMatch = requestUrl.pathname.match(/^\/mcp\/relay\/([0-9a-f]{32})$/i);
  const bearer = String(req.headers.authorization || '');
  if (requestUrl.pathname.startsWith('/mcp/relay/')) {
    if (!relayMatch || !bearer.startsWith('Bearer ')) {
      socket.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\n\r\n');
      return;
    }
    const relayKey = bearer.slice(7).trim();
    if (relayKey.length < 24 || relayKey.length > 512) {
      socket.end('HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nWWW-Authenticate: Bearer\r\nContent-Length: 0\r\n\r\n');
      return;
    }
    const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
    socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
                 'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
    socket.setNoDelay(true);
    const link = new WsLink(socket, MCP_WS_MAX_PAYLOAD);
    if (!mcpRelay.attachStudio(relayMatch[1].toLowerCase(), relayKey, '', link)) link.destroy();
    if (head && head.length && !link.destroyed) link.onBytes(head);
    return;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
               'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const link = new WsLink(socket);
  attach(link);
  if (head && head.length) link.onBytes(head);
});

// One listening port, two protocols: the first bytes tell them apart ("GET ..." is HTTP / WebSocket,
// anything else is the raw line protocol that starts with AUTH or PING).
const server = net.createServer((socket) => {
  const sniffTimer = setTimeout(() => socket.destroy(), AUTH_TIMEOUT_MS);   // never sent anything
  socket.once('error', () => socket.destroy());
  socket.once('data', (first) => {
    clearTimeout(sniffTimer);
    if (/^(GET|HEAD|POST|PUT|OPTIONS) /.test(first.toString('latin1', 0, 8))) {
      socket.pause();
      socket.unshift(first);
      httpServer.emit('connection', socket);
      process.nextTick(() => socket.resume());
      return;
    }
    socket.setNoDelay(true);
    socket.setEncoding('utf8');
    attach(socket, first.toString('utf8'));
  });
});

setInterval(() => {
  const now = Date.now();
  for (const c of clients) if (now - c.lastSeen > 30000) c.socket.destroy();
}, 5000);
setInterval(() => mcpRelay.heartbeat(), 25000);

server.on('error', (e) => { console.error('server error:', e.message); process.exit(1); });

const onListening = () => {
  console.log(`Prism Arena server listening on :${PORT} (raw TCP + WebSocket)` +
    (CLIENT_ID ? '' : '  (warning: GOOGLE_CLIENT_ID not set, any Google token is accepted)') +
    (ALLOW_DEV ? '  (DEV tokens enabled)' : ''));
};
if (HOST) server.listen(PORT, HOST, onListening);
else server.listen(PORT, onListening);
