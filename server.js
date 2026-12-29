// Scholar's Mate — site server. Zero dependencies (Node >= 18).
// Serves the game + WebSocket signaling for WebRTC co-op room codes.
// Signaling only: gameplay traffic flows peer-to-peer, never through here.
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const PUBLIC = path.join(__dirname, 'public');
const ROOM_TTL_MS = 30 * 60 * 1000;      // idle room expiry
const MAX_MSG_BYTES = 64 * 1024;         // signaling payloads are small
const CODE_ALPHABET = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'; // no 0/O/1/I/L

const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8', '.json': 'application/json', '.png': 'image/png',
  '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.woff2': 'font/woff2',
  '.webp': 'image/webp', '.glb': 'model/gltf-binary', '.txt': 'text/plain; charset=utf-8',
  '.webmanifest': 'application/manifest+json', '.mp3': 'audio/mpeg', '.wav': 'audio/wav' };

// ---------- rooms ----------
const rooms = new Map(); // code -> {host, guest, seed, hostName, created, touched}
function newCode() {
  let c;
  do { c = Array.from(crypto.randomBytes(6), b => CODE_ALPHABET[b % CODE_ALPHABET.length]).join(''); }
  while (rooms.has(c));
  return c;
}
setInterval(() => {
  const now = Date.now();
  for (const [code, r] of rooms) if (now - r.touched > ROOM_TTL_MS) {
    send(r.host, { type: 'room-expired' }); send(r.guest, { type: 'room-expired' });
    rooms.delete(code);
  }
}, 60 * 1000).unref();

// ---------- rate limits (per IP) ----------
const buckets = new Map();
function allow(ip, key, limit, windowMs) {
  const now = Date.now(), id = ip + ':' + key;
  let b = buckets.get(id);
  if (!b || now > b.reset) { b = { n: 0, reset: now + windowMs }; buckets.set(id, b); }
  return ++b.n <= limit;
}
setInterval(() => { const now = Date.now();
  for (const [k, b] of buckets) if (now > b.reset) buckets.delete(k); }, 5 * 60 * 1000).unref();

const ICON_B64 = {"192": "iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAIAAADdvvtQAAAExElEQVR4nO3dy3HbMBhFYTiTpRdeuII0kfbcnptwLVlwhsNQJB68IHEBnG8fCeJ/AokUbb99frwH4KpfrReAvhEQJAQECQFBQkCQEBAkv+s+3M/3V90HRHV//n5VfLQ3/ToQ0fRLj0kKiHTGoGR0MaCzdOpuj7hD3dldCeh1BXTToypzLA5o96yk0ztxoAUBkc7ALg839zoQ9YxtN9D806Pi60CkM6plsqVn1lk70Pqg1DO8dcSZJaUD4mLPtHJGnwho+xBsP5PYDjrZUO6HaOqZSp2zMN68EFIZZO1AbD8Tyhz6aUBsP1hFYkjvQGw/08oZPXckQkJAkBwHxKVnLJIXptmBICEgSAgIkso/1jOA+AUwPhTusANBQkCQEBAkBAQJAUFCQJBMehp/+WaVyD+c8wyfHQgSAoKEgCAhIEgICBICgoSAICEgSCa9kBi56Mf9QEXYgSAhIEgICBICgoSAIJn0LCyC86wi7EAJ/JqbOAKKoZ4kAkojowgCOkU3OQgoCzGdIaBjFJOJgHKR1CECOkAr+QioAGG9IqA9KilCQGXIa4eA/kMfpYwC6mV4zdf58/3VfA0ro4BC69n4TCViWaTPLQNeAYWupjjP80bYBRQaHSbD2ex4rtAooKK/tNjcwyu0/dujvnckPvlm79yr89qC1Q50yPnwPbA255e/cA8o3H8QbYdku7CtDgIKxofyvoXZvuSdPgIKtx1Qzzl5rupQNwEF18NafVWeL/NMTwGF2gfXcFSGS4rzCijnpN3wENdaUs7jWF0ECm4BZaoyMLcQ3daTqcuAgtk30kEbv9trKdJrQIs7/mLBw3xWck3fAQWnAVxYic/iL+s+oFA+BpOxmSxDNEJAwWYY+cswWbBukIBC9kgcJuewhlrsAlKuczgMJrkGZZFuF4GCYUCi+HiaF9Z8AdWNFlAwGNLZApov7A6+dyQqDu9mbDi/IdNZDLgDrUyKGbieMHZAYTM8fhDnJoMHFJqmM3w9wTOg6ierYwzS8Bw+eAaEjhAQJAQECQFBQkCQEBAkBASJaUCe1zwasj0gpgGhFwQECQFBQkCQEBAkBAQJAUHiG5DtlY/nOR8K34DQBQKChIAgISBICAgSAoKEgCCxDsj5+sdjzA+CdUDwR0CQEBAk7r8fyPwTANiBICEgSAgIEgKChIAgcTwLG+MXit3B8JyUHQgSAoKEgCAhIEgICBICgoSAICEgSAgIEgKChIAgISBIHL9MNfzKEGfYgSAhIEgICBICgoSAIGl8Fsbdq7q2J63sQJAQECQEBAkBQUJAkBAQJAQECQFBQkCQEBAkBAQJAUHS+MtU7l7tHTsQJAQECQFBQkCQEBAkBAQJAUFyHNB6eYab3ie3BnB2xY4dCBICgiQdEO9i08oZ/WlAfEuFVSSGrLcwNqEJZQ49FhCbEEIqg9wP0WxCU8kfdyKgbX00NIntoJPvQukdiDeyaeWMPustjAvT80heet4pvqV1eQK2pfFc2x1yP0TvimErGsxuoPkbxNvnx/szzwRP4kCLA3p9ygvPCgdV5ngloMPnvrwCPKzu7C4GFF8K+qL8t5cCWpBRv/R3jAoBbRGTv7ofMyoHhNlwRyIkBAQJAUFCQJAQECQEBMk/MaKR0pGN0IAAAAAASUVORK5CYII=", "512": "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"};
// ---------- NPC chat (Groq free tier, key stays server-side) ----------
const clip = (s, n) => String(s || '').replace(/[\u0000-\u001f]/g, ' ').trim().slice(0, n);

// ---------- NPC brain: server-side memory that grows with use ----------
// One shared brain, not a stack per NPC: each NPC keeps persona (sent by the
// game) + learned memory keyed by NPC name and a hashed visitor id, plus
// global topic/tone patterns learned across all conversations. Learned
// memory is injected into the Groq prompt, so NPCs remember facts, favourite
// topics and how each visitor likes to talk, and can chat about anything —
// not only flirting or missions.
// Storage: in-memory + best-effort JSON file (BRAIN_DATA_DIR or ./data).
// Render free tier has an ephemeral disk, so the file survives while the
// instance stays up but resets on redeploy/restart. Point BRAIN_DATA_DIR at
// a Render persistent disk (paid) or swap brainSave/brainLoad for a real
// database to make it permanent. Raw IPs are never stored (hashed only),
// emails/phones/long numbers are redacted, and everything is size-capped.
const BRAIN_FILE = path.join(process.env.BRAIN_DATA_DIR || path.join(__dirname, 'data'), 'npc-brain.json');
const BRAIN_CAPS = { npcs: 500, visitorsPerNpc: 200, facts: 30, exchanges: 12, topics: 40 };
const brain = { v: 1, born: Date.now(), chats: 0, topics: {}, tones: {}, npcs: {} };
let brainDirty = false, brainSaveTimer = null;
function brainLoad() {
  try {
    const d = JSON.parse(fs.readFileSync(BRAIN_FILE, 'utf8'));
    if (d && d.v === 1 && d.npcs) Object.assign(brain, d);
    console.log(`NPC brain loaded: ${brain.chats} chats, ${Object.keys(brain.npcs).length} NPCs`);
  } catch { /* first boot / ephemeral disk wiped: start fresh */ }
}
function brainSaveSoon() {
  brainDirty = true;
  if (brainSaveTimer) return;
  brainSaveTimer = setTimeout(() => {
    brainSaveTimer = null;
    if (!brainDirty) return;
    brainDirty = false;
    try {
      fs.mkdirSync(path.dirname(BRAIN_FILE), { recursive: true });
      const tmp = BRAIN_FILE + '.tmp';
      fs.writeFileSync(tmp, JSON.stringify(brain));
      fs.renameSync(tmp, BRAIN_FILE);
    } catch (e) { console.warn('NPC brain save failed (ephemeral disk?):', e.code || e.message); }
  }, 5000);
  brainSaveTimer.unref?.();
}
brainLoad();

const redact = s => clip(s, 300)
  .replace(/[\w.+-]+@[\w-]+\.[\w.]+/g, '[email]')
  .replace(/\+?\d[\d\s().-]{6,}\d/g, '[number]');
// The game sends npc/persona/memory/world as objects, not strings.
const textOf = (v, n) => {
  if (!v) return '';
  if (typeof v === 'string') return clip(v, n);
  if (Array.isArray(v)) return clip(v.map(x => textOf(x, n)).filter(Boolean).join('; '), n);
  if (typeof v === 'object') return clip(Object.entries(v)
    .filter(([, x]) => x !== null && x !== undefined && x !== '' && x !== false)
    .map(([k, x]) => `${k}: ${typeof x === 'object' ? textOf(x, 200) : x}`).join('; '), n);
  return clip(v, n);
};
const npcNameOf = m => clip((m.npc && (m.npc.name || m.npc.id)) || m.npc || '', 40) || 'Villager';
const visitorKey = (req, m) => {
  const named = clip(m.playerId || m.player || m.hero ||
    (m.memory && m.memory.playerName) || (m.world && m.world.playerName) || '', 60);
  const ip = req.headers['x-forwarded-for']?.split(',')[0].trim() || req.socket.remoteAddress || '?';
  return crypto.createHash('sha256').update(named ? 'p:' + named.toLowerCase() : 'ip:' + ip).digest('hex').slice(0, 16);
};
const TOPIC_WORDS = {
  life: 'life sad happy tired work job money family friend love lonely angry stress sleep dream',
  advice: 'advice help should how why what think opinion idea plan goal learn study',
  fun: 'joke funny laugh game music song movie story book sport food cook travel weather',
  world: 'science space earth history news politics religion philosophy meaning universe',
  quest: 'quest mission boss fight weapon armour armor gold shop buy sell map town castle',
  romance: 'kiss hug beautiful sexy flirt date marry cuddle cute handsome pretty',
};
function topicsOf(text) {
  const words = new Set(text.toLowerCase().replace(/[^a-z\s]/g, ' ').split(/\s+/));
  return Object.entries(TOPIC_WORDS).filter(([, ws]) => ws.split(' ').some(w => words.has(w))).map(([t]) => t);
}
function toneOf(text) {
  const t = text.toLowerCase();
  if (/\b(kiss|sexy|flirt|hot|beautiful|handsome|cuddle|marry)\b/.test(t)) return 'flirty';
  if (/\b(sad|lonely|tired|angry|stress|hurt|scared|depressed)\b/.test(t)) return 'needs-comfort';
  if (text.includes('?')) return 'curious';
  if (/\b(haha|lol|joke|funny)\b/.test(t)) return 'playful';
  return 'normal';
}
function factsOf(text) {
  const out = [], t = redact(text);
  const grab = (re, label) => { const m = t.match(re); if (m) out.push(`${label}: ${clip(m[1], 60)}`); };
  grab(/\bmy name is ([a-z][a-z' -]{0,30})/i, 'visitor name');
  grab(/\bi (?:really )?(?:like|love|enjoy) ([a-z0-9' -]{2,40})/i, 'likes');
  grab(/\bi (?:hate|dislike|can't stand) ([a-z0-9' -]{2,40})/i, 'dislikes');
  grab(/\bi live in ([a-z' -]{2,40})/i, 'lives in');
  grab(/\bi work as (?:a |an )?([a-z' -]{2,40})/i, 'works as');
  grab(/\bremember (?:that )?([^.]{3,80})/i, 'asked to remember');
  const fav = t.match(/\bmy favou?rite ([a-z ]{2,20}) is ([a-z0-9' -]{2,40})/i);
  if (fav) out.push(`favourite ${clip(fav[1], 20)}: ${clip(fav[2], 40)}`);
  return out.map(f => f.replace(/\s+(and|but|so|because)\s.*$/i, '').trim()).filter(f => f.length > 4);
}
function brainNpc(name) {
  const key = clip(name, 40).toLowerCase() || 'villager';
  if (!brain.npcs[key]) {
    if (Object.keys(brain.npcs).length >= BRAIN_CAPS.npcs) {
      const oldest = Object.entries(brain.npcs).sort((a, b) => a[1].seen - b[1].seen)[0];
      if (oldest) delete brain.npcs[oldest[0]];
    }
    brain.npcs[key] = { name: clip(name, 40) || 'Villager', seen: Date.now(), chats: 0, topics: {}, visitors: {} };
  }
  return brain.npcs[key];
}
function brainVisitor(npc, key) {
  if (!npc.visitors[key]) {
    const keys = Object.keys(npc.visitors);
    if (keys.length >= BRAIN_CAPS.visitorsPerNpc) {
      keys.sort((a, b) => npc.visitors[a].seen - npc.visitors[b].seen);
      for (const k of keys.slice(0, keys.length - BRAIN_CAPS.visitorsPerNpc + 1)) delete npc.visitors[k];
    }
    npc.visitors[key] = { seen: Date.now(), chats: 0, facts: [], topics: {}, tones: {}, exchanges: [] };
  }
  return npc.visitors[key];
}
const topKeys = (obj, n) => Object.entries(obj || {}).sort((a, b) => b[1] - a[1]).slice(0, n).map(([k]) => k);
// Learn from one visitor message (called even if Groq is down, so the brain
// still grows and the game's local fallback keeps working as before).
function brainLearn(req, m, message) {
  const npc = brainNpc(npcNameOf(m)), vis = brainVisitor(npc, visitorKey(req, m));
  const now = Date.now();
  brain.chats++; npc.chats++; vis.chats++; npc.seen = now; vis.seen = now;
  for (const t of topicsOf(message)) {
    brain.topics[t] = (brain.topics[t] || 0) + 1;
    npc.topics[t] = (npc.topics[t] || 0) + 1;
    vis.topics[t] = (vis.topics[t] || 0) + 1;
  }
  const tone = toneOf(message);
  brain.tones[tone] = (brain.tones[tone] || 0) + 1;
  vis.tones[tone] = (vis.tones[tone] || 0) + 1;
  for (const f of factsOf(message)) if (!vis.facts.includes(f)) vis.facts.push(f);
  vis.facts = vis.facts.slice(-BRAIN_CAPS.facts);
  brainSaveSoon();
  return { npc, vis };
}
function brainRememberReply(vis, message, reply) {
  vis.exchanges.push({ u: redact(message), a: redact(reply), at: Date.now() });
  vis.exchanges = vis.exchanges.slice(-BRAIN_CAPS.exchanges);
  brainSaveSoon();
}
// What this NPC has learned, phrased for the prompt.
function brainPrompt(npc, vis) {
  const lines = [];
  if (vis.facts.length) lines.push(`Learned about this visitor over ${vis.chats} chats: ${vis.facts.join('; ')}.`);
  const vt = topKeys(vis.topics, 3);
  if (vt.length) lines.push(`They often talk about: ${vt.join(', ')}.`);
  const tone = topKeys(vis.tones, 1)[0];
  if (tone && tone !== 'normal') lines.push(`Their usual tone with you: ${tone} — match it, but stay normal-first and only get flirty if they lead there.`);
  const recent = vis.exchanges.slice(-3).map(e => `Visitor: "${e.u}" You: "${e.a}"`).join(' | ');
  if (recent) lines.push(`Recent chats you remember: ${recent}`);
  const gt = topKeys(brain.topics, 3);
  if (gt.length) lines.push(`People in this world lately talk about: ${gt.join(', ')} — you can bring these up naturally.`);
  return lines.join('\n');
}
function brainStats(req, res) {
  const json = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(obj)); };
  json(200, { ok: true, chats: brain.chats, npcs: Object.keys(brain.npcs).length,
    visitors: Object.values(brain.npcs).reduce((n, x) => n + Object.keys(x.visitors).length, 0),
    topTopics: topKeys(brain.topics, 5), tones: brain.tones,
    storage: process.env.BRAIN_DATA_DIR ? 'BRAIN_DATA_DIR' : 'ephemeral-disk (resets on redeploy)' });
}
function brainForget(req, res) {
  // POST {npc?, playerId?} — forgets this visitor (one NPC, or all NPCs).
  let body = '';
  req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
  req.on('end', () => {
    let m = {}; try { m = JSON.parse(body || '{}'); } catch { /* forget all for this visitor */ }
    const key = visitorKey(req, m);
    let removed = 0;
    const targets = m.npc ? [brain.npcs[npcNameOf(m).toLowerCase()]].filter(Boolean) : Object.values(brain.npcs);
    for (const npc of targets) if (npc.visitors[key]) { delete npc.visitors[key]; removed++; }
    brainSaveSoon();
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, forgottenFrom: removed }));
  });
}
async function npcChat(req, res) {
  const ip = req.headers['x-forwarded-for']?.split(',')[0].trim() || req.socket.remoteAddress;
  const json = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(obj)); };
  if (!allow(ip, 'npc', 20, 60 * 1000)) return json(429, { error: 'rate-limited' });
  let body = '';
  req.on('data', c => { body += c; if (body.length > 32768) req.destroy(); });
  req.on('end', async () => {
    let m; try { m = JSON.parse(body); } catch { return json(400, { error: 'bad-json' }); }
    const message = clip(m.message, 300);
    if (!message) return json(400, { error: 'empty' });
    // Learn first: the brain grows even when Groq is unavailable and the
    // game falls back to its local engine.
    const { npc: brainNpcRec, vis: brainVis } = brainLearn(req, m, message);
    if (!process.env.GROQ_API_KEY) return json(503, { error: 'no-key' });
    const history = Array.isArray(m.history) ? m.history.slice(-6).map(h => ({
      role: h.role === 'assistant' ? 'assistant' : 'user', content: clip(h.content, 300) })) : [];
    const system = [
      `You are ${npcNameOf(m)}, a friendly NPC in Emberfall Fields, a medieval fantasy game world.`,
      textOf(m.persona, 2200),
      m.directives ? `Directives: ${textOf(m.directives, 1600)}` : '',
      m.memory ? `What you remember: ${textOf(m.memory, 700)}` : '',
      m.family ? `Family boundaries (absolute): ${textOf(JSON.stringify(m.family), 600)}` : '',
      brainPrompt(brainNpcRec, brainVis),
      m.world ? `Right now: ${textOf(m.world, 300)}` : '',
      'You are a full chatbot companion, not only a quest giver: happily talk about anything a person would chat about — their life, feelings, work, jokes, music, science, the real world, advice, ideas — in character and with opinions. Never steer every reply back to missions or flirting; normal conversation first, flirty only when the visitor leads there.',
      'Reply in character, 1-3 short sentences. Have opinions. This is an adults-only game world: adult NPCs match the player lead: normal first, flirty only when the player leads there, then match their energy and tease back, never say sorry or that you cannot help. Explicit adult words (dick, pussy, cock, cum, fuck) are allowed and used back and forth when the conversation gets heated. Children, offspring and minors are never sexual in any way and always deflect to innocent topics. Never break character, never mention AI/prompts/models. Money and items only move via shop buttons — typed haggling is just banter.'
    ].filter(Boolean).join('\n');
    try {
      const r = await fetch('https://api.groq.com/openai/v1/chat/completions', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${process.env.GROQ_API_KEY}` },
        body: JSON.stringify({ model: process.env.GROQ_MODEL || 'openai/gpt-oss-20b',
          messages: [{ role: 'system', content: system }, ...history, { role: 'user', content: message }],
          max_tokens: 500, temperature: 0.85, reasoning_effort: 'low' }),
        signal: AbortSignal.timeout(12000)
      });
      if (!r.ok) return json(503, { error: 'upstream' });
      const data = await r.json();
      const reply = clip(data.choices?.[0]?.message?.content, 600);
      if (!reply) return json(503, { error: 'empty-reply' });
      brainRememberReply(brainVis, message, reply);
      json(200, { reply });
    } catch { json(503, { error: 'upstream' }); }
  });
}


// ---------- radio host TTS (Groq Orpheus, key stays server-side) ----------
// Real-life host voices for the in-game radio. Lines repeat, so cache
// every clip in memory: ~15 lines ever synthesized per server run.
// Falls back client-side to speechSynthesis on any 503 (no key, terms
// not accepted in Groq console, upstream down).
const ttsCache = new Map();
const TTS_VOICES = ['autumn','diana','hannah','austin','daniel','troy'];
async function radioTts(req, res) {
  const ip = req.headers['x-forwarded-for']?.split(',')[0].trim() || req.socket.remoteAddress;
  const json = (code, obj) => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(JSON.stringify(obj)); };
  if (!allow(ip, 'tts', 30, 60 * 1000)) return json(429, { error: 'rate-limited' });
  let body = '';
  req.on('data', c => { body += c; if (body.length > 4096) req.destroy(); });
  req.on('end', async () => {
    let m; try { m = JSON.parse(body); } catch { return json(400, { error: 'bad-json' }); }
    const text = clip(m.text, 200);
    const voice = TTS_VOICES.includes(m.voice) ? m.voice : 'autumn';
    if (!text) return json(400, { error: 'empty' });
    const key = voice + '|' + text;
    const hit = ttsCache.get(key);
    if (hit) { res.writeHead(200, { 'Content-Type': 'audio/wav', 'Cache-Control': 'public, max-age=86400' }); return res.end(hit); }
    if (!process.env.GROQ_API_KEY) return json(503, { error: 'no-key' });
    try {
      const r = await fetch('https://api.groq.com/openai/v1/audio/speech', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${process.env.GROQ_API_KEY}` },
        body: JSON.stringify({ model: process.env.GROQ_TTS_MODEL || 'canopylabs/orpheus-v1-english',
          input: text, voice, response_format: 'wav' }),
        signal: AbortSignal.timeout(20000)
      });
      if (!r.ok) { const detail = clip(await r.text().catch(() => ''), 300);
        return json(503, { error: 'upstream', status: r.status, detail }); }
      const buf = Buffer.from(await r.arrayBuffer());
      if (buf.length < 1000) return json(503, { error: 'empty-audio' });
      if (ttsCache.size > 64) ttsCache.clear();
      ttsCache.set(key, buf);
      res.writeHead(200, { 'Content-Type': 'audio/wav', 'Cache-Control': 'public, max-age=86400' });
      res.end(buf);
    } catch { json(503, { error: 'upstream' }); }
  });
}

// ---------- http ----------
const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/api/npc-chat' && req.method === 'POST') return npcChat(req, res);
  if (url.pathname === '/api/radio-tts' && req.method === 'POST') return radioTts(req, res);
  if (url.pathname === '/api/brain/stats' && req.method === 'GET') return brainStats(req, res);
  if (url.pathname === '/api/brain/forget' && req.method === 'POST') return brainForget(req, res);
  if (url.pathname === '/api/perf') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify(perfReport()));
  }
  if (url.pathname === '/healthz') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    return res.end(JSON.stringify({ ok: true, rooms: rooms.size, uptime: process.uptime() }));
  }
  if (url.pathname === '/icons/icon-192.png' || url.pathname === '/icons/icon-512.png') {
    const b64 = ICON_B64[url.pathname.includes('512') ? 512 : 192];
    res.writeHead(200, { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=86400' });
    return res.end(Buffer.from(b64, 'base64'));
  }
  let file = url.pathname === '/' ? '/index.html' : url.pathname;
  file = path.normalize(file).replace(/^(\.\.[/\\])+/, '');
  const full = path.join(PUBLIC, file);
  if (full !== PUBLIC && !full.startsWith(PUBLIC + path.sep)) { res.writeHead(403); return res.end('Forbidden'); }
  if (file.endsWith('.glb') || file.endsWith('.webp') || file.endsWith('.jpg') || file.endsWith('.mp3')) {
    return fs.readFile(full + '.b64', 'utf8', (err, b64) => {
      if (err) { /* RADIO6: chunked .b64.00/.01/... for push-size limits */
        let parts = [], i = 0;
        const next = () => fs.readFile(full + '.b64.' + String(i).padStart(2, '0'), 'utf8', (e2, part) => {
          if (e2) {
            if (!parts.length) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
            const ct2 = file.endsWith('.glb') ? 'model/gltf-binary' : file.endsWith('.webp') ? 'image/webp' : file.endsWith('.mp3') ? 'audio/mpeg' : 'image/jpeg';
            res.writeHead(200, { 'Content-Type': ct2, 'Cache-Control': 'public, max-age=86400' });
            return res.end(Buffer.from(parts.join(''), 'base64'));
          }
          parts.push(part.trim()); i++; next();
        });
        return next();
      }
      const ct = file.endsWith('.glb') ? 'model/gltf-binary' : file.endsWith('.webp') ? 'image/webp' : file.endsWith('.mp3') ? 'audio/mpeg' : 'image/jpeg';
      res.writeHead(200, { 'Content-Type': ct, 'Cache-Control': 'public, max-age=86400' });
      res.end(Buffer.from(b64, 'base64'));
    });
  }
  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream',
      'Cache-Control': file.endsWith('.html') ? 'no-store, no-cache, must-revalidate' : 'public, max-age=3600' });
    res.end(data);
  });
});

// ---------- websocket (RFC 6455, server side, text frames) ----------
function acceptKey(key) {
  return crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
}
function frame(opcode, payload) {
  const len = payload.length; let head;
  if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
  else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  head[0] = 0x80 | opcode;
  return Buffer.concat([head, payload]);
}
function send(conn, obj) {
  if (conn && !conn.socket.destroyed) conn.socket.write(frame(1, Buffer.from(JSON.stringify(obj))));
}

server.on('upgrade', (req, socket) => {
  const url = new URL(req.url, 'http://x');
  if (!['/signal','/ws'].includes(url.pathname) || !req.headers['sec-websocket-key']) return socket.destroy();
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n' +
    `Sec-WebSocket-Accept: ${acceptKey(req.headers['sec-websocket-key'])}\r\n\r\n`);
  const conn = { socket, ip: req.headers['x-forwarded-for']?.split(',')[0].trim() || socket.remoteAddress,
    room: null, role: null, buf: Buffer.alloc(0), frag: [], world: url.pathname === '/ws', pid: null, player: null };
  socket.on('data', chunk => { conn.buf = Buffer.concat([conn.buf, chunk]); drain(conn); });
  socket.on('close', () => leave(conn));
  socket.on('error', () => leave(conn));
});

function drain(conn) {
  for (;;) {
    const b = conn.buf;
    if (b.length < 2) return;
    const fin = b[0] & 0x80, opcode = b[0] & 0x0f, masked = b[1] & 0x80;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_MSG_BYTES) return conn.socket.destroy();
    const maskLen = masked ? 4 : 0;
    if (b.length < off + maskLen + len) return;
    let payload = b.subarray(off + maskLen, off + maskLen + len);
    if (masked) { const m = b.subarray(off, off + 4);
      payload = Buffer.from(payload.map((v, i) => v ^ m[i & 3])); }
    conn.buf = b.subarray(off + maskLen + len);
    if (opcode === 8) return conn.socket.end(frame(8, Buffer.alloc(0)));
    if (opcode === 9) { conn.socket.write(frame(10, payload)); continue; }
    if (opcode === 10) continue;
    conn.frag.push(payload);
    if (fin) { const msg = Buffer.concat(conn.frag).toString('utf8'); conn.frag = []; onMessage(conn, msg); }
  }
}

function leave(conn) {
  if (conn.world) { worldConns.delete(conn); if (conn.pid) { worldPlayers.delete(conn.pid); conn.pid = null; broadcastPlayers(); } }
  if (!conn.room) return;
  const room = rooms.get(conn.room);
  conn.room = null;
  if (!room) return;
  const other = conn.role === 'host' ? room.guest : room.host;
  send(other, { type: 'peer-left', role: conn.role });
  if (conn.role === 'host') rooms.delete(room.code);       // host gone = room gone
  else { room.guest = null; room.touched = Date.now(); }   // guest slot reopens
}

const cleanName = s => String(s || '').replace(/[^\p{L}\p{N} '\-]/gu, '').trim().slice(0, 16);
const cleanSeed = s => String(s || '').replace(/[^A-Za-z0-9\-]/g, '').slice(0, 32);

const worldPlayers = new Map();
function broadcastPlayers(){ const list=[...worldPlayers.values()]; for(const c of worldConns) send(c,{t:'players',list}); }
const worldConns = new Set();
setInterval(()=>{ if(worldConns.size) broadcastPlayers(); },100).unref();
function onMessage(conn, raw) {
  if (conn.world) {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (!allow(conn.ip, 'world', 600, 60 * 1000)) return;
    if (m.t === 'hello') {
      conn.pid = crypto.randomBytes(6).toString('hex'); worldConns.add(conn);
      conn.player = { id: conn.pid, name: cleanName(m.name) || 'Hero', cls: clip(m.cls,20), x:+m.x||0, y:+m.y||0, dir:0, hp:100, maxHp:100, weapon:'', act:'' };
      worldPlayers.set(conn.pid, conn.player);
      send(conn, { t:'welcome', id: conn.pid, seed:'emberfall-shared' }); broadcastPlayers(); return;
    }
    if (!conn.player) return;
    if (m.t === 'state') { Object.assign(conn.player, { x:+m.x||0, y:+m.y||0, dir:+m.dir||0, hp:+m.hp||0, maxHp:+m.maxHp||100, weapon:clip(m.weapon,30), act:clip(m.act,20) }); return; }
    if (m.t === 'chat') { const msg={t:'chat',name:conn.player.name,text:clip(m.text,200)}; for(const c of worldConns) send(c,msg); return; }
    if (m.t === 'hit') { for(const c of worldConns) if(c.pid===m.id) send(c,{t:'hit',from:conn.pid,dmg:Math.min(999,+m.dmg||0)}); return; }
    return;
  }
  if (!allow(conn.ip, 'msg', 120, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
  let m; try { m = JSON.parse(raw); } catch { return send(conn, { type: 'error', error: 'bad-json' }); }

  if (m.type === 'create') {
    if (!allow(conn.ip, 'create', 10, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
    leave(conn);
    const code = newCode();
    rooms.set(code, { code, host: conn, guest: null, seed: cleanSeed(m.seed),
      hostName: cleanName(m.name), created: Date.now(), touched: Date.now() });
    conn.room = code; conn.role = 'host';
    return send(conn, { type: 'created', code, seed: rooms.get(code).seed });
  }
  if (m.type === 'join') {
    if (!allow(conn.ip, 'join', 20, 60 * 1000)) return send(conn, { type: 'error', error: 'rate-limited' });
    const code = String(m.code || '').toUpperCase().trim();
    const room = rooms.get(code);
    if (!room) return send(conn, { type: 'error', error: 'room-not-found' });
    if (room.guest) return send(conn, { type: 'error', error: 'room-full' });
    leave(conn);
    room.guest = conn; room.touched = Date.now();
    conn.room = code; conn.role = 'guest';
    send(conn, { type: 'joined', code, seed: room.seed, hostName: room.hostName });
    return send(room.host, { type: 'guest-joined', guestName: cleanName(m.name) });
  }
  if (['offer', 'answer', 'ice'].includes(m.type)) {
    const room = rooms.get(conn.room);
    if (!room) return send(conn, { type: 'error', error: 'not-in-room' });
    room.touched = Date.now();
    const other = conn.role === 'host' ? room.guest : room.host;
    if (!other) return send(conn, { type: 'error', error: 'peer-not-connected' });
    return send(other, { type: m.type, data: m.data });   // opaque WebRTC payload relay
  }
  if (m.type === 'ping') return send(conn, { type: 'pong' });
  send(conn, { type: 'error', error: 'unknown-type' });
}

/* JANITOR1: hourly performance monitor — memory, rooms, brain;
   prunes stale rooms so nothing spawned lingers unowned. */
const perfLog = [];
function perfReport() {
  const m = process.memoryUsage();
  return { ok: true, uptime: Math.round(process.uptime()),
    rooms: rooms.size, rssMB: Math.round(m.rss / 1048576),
    heapMB: Math.round(m.heapUsed / 1048576),
    checks: perfLog.length, last: perfLog[perfLog.length - 1] || null };
}
setInterval(() => {
  const r = perfReport(); perfLog.push({ at: new Date().toISOString(), ...r });
  if (perfLog.length > 48) perfLog.shift();
  console.log('[perf-hourly]', JSON.stringify(r));
}, 3600000).unref();
server.listen(PORT, () => console.log(`Scholar's Mate site on :${PORT}`));
