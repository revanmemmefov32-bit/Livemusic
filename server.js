try { process.loadEnvFile(".env"); } catch {}

const express = require('express'), session = require('express-session');
const http = require('http'), { WebSocketServer } = require('ws');
const { google } = require('googleapis'); const Database = require('better-sqlite3');
const { Streamer } = require('./streamer');
const E = process.env, db = new Database(process.env.DB_PATH || 'data.db');
db.exec(`CREATE TABLE IF NOT EXISTS kv(k TEXT PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS sessions(sid TEXT PRIMARY KEY, data TEXT, exp INTEGER);
CREATE TABLE IF NOT EXISTS queue(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, artist TEXT, cover TEXT, url TEXT, duration INTEGER, requester TEXT, src_id TEXT, pos INTEGER);`);
const kv = { get: k => { const r = db.prepare('SELECT v FROM kv WHERE k=?').get(k); return r ? JSON.parse(r.v) : null; },
  set: (k, v) => db.prepare('INSERT OR REPLACE INTO kv VALUES(?,?)').run(k, JSON.stringify(v)) };

// ---- Durum ----
const fs = require('fs'), path = require('path'), { execFile } = require('child_process');
const MUSIC_DIR = path.join(path.dirname(process.env.DB_PATH || 'data.db'), 'music'); fs.mkdirSync(MUSIC_DIR, { recursive: true });
const PERSIST = (() => { try { return fs.statSync(path.dirname(MUSIC_DIR)).dev !== fs.statSync('/').dev; } catch { return false; } })();
db.exec(`CREATE TABLE IF NOT EXISTS library(id INTEGER PRIMARY KEY AUTOINCREMENT, title TEXT, artist TEXT, file TEXT UNIQUE, duration INTEGER, search TEXT)`);
try { db.exec('ALTER TABLE queue ADD COLUMN avatar TEXT'); } catch {} // sifariş verənin profil şəkli
class SqlStore extends session.Store {
  get(sid, cb) { const r = db.prepare('SELECT data FROM sessions WHERE sid=? AND exp>?').get(sid, Date.now()); cb(null, r ? JSON.parse(r.data) : null); }
  set(sid, d, cb) { db.prepare('INSERT OR REPLACE INTO sessions VALUES(?,?,?)').run(sid, JSON.stringify(d), Date.now() + 30 * 864e5); cb && cb(); }
  destroy(sid, cb) { db.prepare('DELETE FROM sessions WHERE sid=?').run(sid); cb && cb(); }
}
const S = { video: null, live: false, broadcastId: null, chatId: null, viewers: 0, botOn: kv.get('botOn') ?? true,
  command: kv.get('command') || '!sr', volume: kv.get('volume') ?? 80, paused: false,
  now: null, startedAt: 0, pausedAt: 0, pausedMs: 0, ytConnected: false, botStatus: 'kapali' };
const ptDay = () => new Date().toLocaleDateString('en-CA', { timeZone: 'America/Los_Angeles' });
const Q = Object.assign({ day: ptDay(), used: 0 }, kv.get('quota'));
if (Q.day !== ptDay()) { Q.day = ptDay(); Q.used = 0; }
S.quota = Q.used;
const MODES = { normal: { active: [10000, 20000], quietV: 60000, quietN: 300000, view: 120e3 }, saver: { active: [30000, 60000], quietV: 120000, quietN: 600000, view: 180e3 }, ultra: { active: [60000, 60000], quietV: 180000, quietN: 900000, view: 300e3 } };
const SR_LIMIT = Math.max(1, +E.SR_LIMIT || 1); // hər izləyici eyni anda sırada ən çox neçə mahnı saxlaya bilər
// YT_RTMP_KEYS: vergüllə ayrılmış axın açarları (və ya tam rtmp:// ünvanları). Doludursa yayın API-siz, açarlar sıra ilə dövr edir
const RTMP_KEYS = String(E.YT_RTMP_KEYS || '').split(/[\s,;]+/).filter(Boolean).map(k => /^rtmps?:\/\//i.test(k) ? k : 'rtmp://a.rtmp.youtube.com/live2/' + k);
// RTMP_ONLY: yayını açmaq/bitirmək yalnız RTMP açarları ilə olur (API xərci yoxdur), chat botu (!sr) isə API ilə işləməyə davam edir
// API_OFF (YT_API_OFF=1): YouTube API ümumiyyətlə istifadə olunmur (bot da işləmir)
// Varsayılan: kvota varsa yayın API ilə açılır (özü canlıya keçir), açarlar yalnız kvota bitəndə ehtiyatdır. RTMP_FIRST=1 olarsa həmişə açarlarla açılır
// API_ONLY=1: yayın yalnız YouTube API ilə açılır (RTMP açarları, YT_API_OFF, RTMP_FIRST, kvota ehtiyatı tamamilə söndürülür)
const API_ONLY = E.API_ONLY === '1';
const RTMP_ONLY = !API_ONLY && (E.RTMP_FIRST === '1' || E.YT_RTMP_ONLY === '1');
// SR_ENABLED=1 olmasa chat botu (!sr) işləmir, mahnılar kitabxanadan sıra ilə avtomatik çalır
// CHAT_SCRAPE=1: çat YouTube API-siz (youtube-chat kitabxanası ilə) oxunur, kvota xərclənmir. YT_CHANNEL_ID (UC...) və ya YT_LIVE_ID lazımdır
const SCRAPE = E.CHAT_SCRAPE === '1';
const SR_ENABLED = E.SR_ENABLED === '1' || SCRAPE;
const rtmpMode = () => !API_ONLY && (API_OFF || RTMP_ONLY || Q.used >= START_API_MAX);
const API_OFF = !API_ONLY && E.YT_API_OFF === '1';
const keyIdx = () => (kv.get('keyIdx') || 0) % Math.max(1, RTMP_KEYS.length);
const SR_CLOSE = 9000, START_API_MAX = 9850; // 1000 vahid qalanda !sr bağlanır və avtomatik musiqiyə keçilir
S.apiOff = API_OFF; S.qmode = kv.get('qmode') || 'normal'; S.autoplay = kv.get('autoplay') !== false; S.quotaOut = Q.used >= SR_CLOSE;
function spend(n) { if (Q.day !== ptDay()) { Q.day = ptDay(); Q.used = 0; } Q.used += n; S.quota = Q.used; const was = S.quotaOut; S.quotaOut = Q.used >= SR_CLOSE; kv.set('quota', Q); if (S.quotaOut && !was) onQuotaOut(); }
const recent = new Map(); // spam korumasi

const app = express(); app.set('trust proxy', 1); app.use(express.json());
const sess = session({ store: new SqlStore(), secret: E.SESSION_SECRET, resave: false, saveUninitialized: false,
  cookie: { httpOnly: true, secure: E.BASE_URL?.startsWith('https'), sameSite: 'lax', maxAge: 30 * 864e5 } });
app.use(sess);
const oauth = () => new google.auth.OAuth2(E.GOOGLE_CLIENT_ID, E.GOOGLE_CLIENT_SECRET, E.BASE_URL + '/auth/callback');
const auth = (q, r, n) => q.session.admin ? n() : r.status(401).json({ error: 'Giris gerekli' });

app.get('/auth/login', (q, r) => r.redirect(oauth().generateAuthUrl({ access_type: 'offline', prompt: 'consent',
  scope: ['https://www.googleapis.com/auth/youtube', 'https://www.googleapis.com/auth/userinfo.email'] })));
app.get('/auth/callback', async (q, r) => {
  try { const c = oauth(); const { tokens } = await c.getToken(q.query.code); c.setCredentials(tokens);
    const me = await google.oauth2({ version: 'v2', auth: c }).userinfo.get();
    if (me.data.email !== E.ADMIN_EMAIL) return r.status(403).send('Yetkisiz hesap');
    const old = kv.get('tokens') || {}; kv.set('tokens', { ...old, ...tokens }); // refresh_token korunur
    q.session.admin = true; S.ytConnected = true; r.redirect('/');
  } catch (e) { r.status(500).send('OAuth hatasi: ' + e.message); }
});
app.post('/auth/logout', (q, r) => q.session.destroy(() => r.json({ ok: true })));
function yt() { const t = kv.get('tokens'); if (!t) throw new Error('YouTube bagli degil'); const c = oauth(); c.setCredentials(t);
  c.on('tokens', n => kv.set('tokens', { ...kv.get('tokens'), ...n })); return google.youtube({ version: 'v3', auth: c }); }
S.ytConnected = !!kv.get('tokens');

// ---- Lisansli muzik kaynagi (Jamendo) ----
const norm = x => String(x || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').replace(/ə/g, 'e').replace(/ı/g, 'i').replace(/[^a-z0-9 ]/g, ' ').replace(/\s+/g, ' ').trim();
const mapTrack = t => ({ title: t.name, artist: t.artist_name, cover: t.album_image || t.image, url: t.audio, duration: t.duration, src_id: String(t.id) });
async function jam(p) {
  const u = `https://api.jamendo.com/v3.0/tracks/?client_id=${E.JAMENDO_CLIENT_ID}&format=json&audioformat=mp32&limit=10&${p}`;
  return (await (await fetch(u)).json()).results || [];
}
async function searchTrack(q) {
  const m = q.match(/jamendo\.com\/track\/(\d+)/);
  if (m) { const r = await jam('id=' + m[1]); return r[0]?.audio ? mapTrack(r[0]) : null; }
  if (/^https?:\/\//i.test(q)) return 'LINK';
  const toks = norm(q).split(' ').filter(Boolean); if (!toks.length) return null;
  const loc = db.prepare('SELECT * FROM library').all().filter(x => toks.every(w => x.search.includes(w))).sort((a, b) => a.search.length - b.search.length)[0];
  if (loc) return { title: loc.title, artist: loc.artist, cover: '/cover.svg', url: path.join(MUSIC_DIR, loc.file), duration: loc.duration, src_id: 'L' + loc.id };
  for (const p of ['namesearch', 'search']) {
    const r = await jam(`${p}=${encodeURIComponent(q)}&order=popularity_total`);
    const best = r.filter(t => t.audio).map(t => { const h = norm(t.name + ' ' + t.artist_name); return { t, k: toks.filter(w => h.includes(w)).length / toks.length }; }).sort((x, y) => y.k - x.k)[0];
    if (best && best.k >= 0.99) return mapTrack(best.t);
  }
  return null;
}

// ---- Kuyruk ----
const list = () => db.prepare('SELECT * FROM queue ORDER BY pos').all();
function enqueue(t, requester, avatar) {
  const pos = (db.prepare('SELECT MAX(pos) m FROM queue').get().m || 0) + 1;
  db.prepare('INSERT INTO queue(title,artist,cover,url,duration,requester,src_id,pos,avatar) VALUES(?,?,?,?,?,?,?,?,?)')
    .run(t.title, t.artist, t.cover, t.url, t.duration, requester, t.src_id, pos, avatar || null);
}
function nowMs() { return S.now ? (S.paused ? S.pausedAt : Date.now()) - S.startedAt - S.pausedMs : 0; }
const recentAuto = [];
function autoPick() {
  const all = db.prepare('SELECT * FROM library ORDER BY id').all(); if (!all.length) return null;
  let x;
  if (S.quotaOut || API_OFF || !SR_ENABLED) { // kvota bitib / API söndürülüb / !sr yoxdur: kitabxanadakı mahnılar sıra ilə bir-bir oxunur
    const last = kv.get('seqId') ?? 0; x = all.find(r => r.id > last) || all[0]; kv.set('seqId', x.id);
  } else {
    const pool = all.filter(y => !recentAuto.includes(y.id)); x = (pool.length ? pool : all)[Math.floor(Math.random() * (pool.length || all.length))];
    recentAuto.push(x.id); while (recentAuto.length > Math.min(10, all.length - 1)) recentAuto.shift();
  }
  return { title: x.title, artist: x.artist, cover: '/cover.svg', url: path.join(MUSIC_DIR, x.file), duration: x.duration, src_id: 'L' + x.id };
}
// Yayın axını hazır olmamış çalmağa başlayan mahnı itir: yayın qalxandan sonra cari mahnını bir dəfə yenidən göndəririk
function afterStart() {
  S.liveSince = Date.now();
  if (SCRAPE) startBot();
  if (!S.now) playNext();
  const cur = S.now;
  setTimeout(() => { if (S.live && cur && S.now === cur && !S.paused) { S.startedAt = Date.now(); S.pausedMs = 0; streamer.setVolume(S.volume); streamer.playTrack(cur.url); push(); } }, 8000);
}
function onQuotaOut() { S.notice = { id: ++noticeId, text: 'Kvota azdır: !sr bağlandı, avtomatik musiqi rejimi' }; if (S.live && !S.now) setTimeout(playNext, 0); }
function playNext() {
  let n = db.prepare('SELECT * FROM queue ORDER BY pos LIMIT 1').get();
  if (n) db.prepare('DELETE FROM queue WHERE id=?').run(n.id);
  else if (S.autoplay || S.quotaOut || API_OFF || !SR_ENABLED) { const a = autoPick(); if (a) n = { ...a, requester: 'Avtomatik', auto: true }; }
  if (!n) { S.now = null; streamer.stopTrack(); return push(); }
  S.now = n; S.paused = false; S.startedAt = Date.now(); S.pausedMs = 0;
  streamer.setVolume(S.volume); streamer.playTrack(n.url); push();
}
setInterval(() => { if (S.now && !S.paused && nowMs() >= S.now.duration * 1000 + 1500) playNext(); }, 1000);

// ---- WebSocket ----
const server = http.createServer(app);
const wss = new WebSocketServer({ noServer: true });
server.on('upgrade', (req, sock, head) => {
  const isOverlay = req.url.startsWith('/ws/overlay');
  const go = () => wss.handleUpgrade(req, sock, head, ws => { ws.overlay = isOverlay; ws.on('message', m => { if (!isOverlay) return; try { const o = JSON.parse(m); if (o.videoStatus !== undefined) S.videoStatus = o.videoStatus; if (o.videoEnded) { S.video = null; clearTimeout(vidTimer); } push(); } catch {} }); ws.send(JSON.stringify(state())); });
  if (isOverlay) { if (req.headers['x-overlay-key'] === E.SESSION_SECRET || req.url.includes('k=' + encodeURIComponent(E.SESSION_SECRET))) return go(); return sock.destroy(); }
  sess(req, {}, () => req.session?.admin ? go() : sock.destroy());
});
const restartHours = () => (E.RESTART_HOURS === undefined ? 115 / 60 : +E.RESTART_HOURS);
// Paneldə "canlı" yalnız YouTube-da yayın həqiqətən açılandan sonra göstərilir (axın göndərilir, amma YouTube hələ canlı deyilsə: ytWaiting)
const state = () => ({ ...S, live: S.live && S.ytLive !== false, ytWaiting: S.live && S.ytLive === false, queue: list(), elapsed: nowMs() / 1000,
  restartIn: restartHours() > 0 && S.live && S.liveSince ? Math.max(0, restartHours() * 3600 - (Date.now() - S.liveSince) / 1000) : null });
const push = () => { const m = JSON.stringify(state()); wss.clients.forEach(c => c.readyState === 1 && c.send(m)); };
setInterval(push, 1000);

// ---- API ----
const A = (f) => [auth, async (q, r) => { try { await f(q, r); push(); if (!r.headersSent) r.json({ ok: true }); } catch (e) { console.error(e); const m = String(e.message).replace(/<[^>]+>/g, ''); r.status(500).json({ error: /quota/i.test(m) ? 'YouTube günlük limiti (kvota) bitib. Pasifik vaxtı ilə gecə yarısı yenilənir (Bakı vaxtı ilə təxminən 12:00).' : m }); } }];
app.get('/api/state', auth, (q, r) => r.json(state()));
app.get('/api/me', (q, r) => r.json({ admin: !!q.session.admin }));
// ---- Kapak şəkli (repo kökündə cover.jpg) ----
const COVER_DEF = path.resolve('cover.jpg'), COVER_UP = path.join(path.dirname(MUSIC_DIR), 'cover-upload.jpg'); // paneldən yüklənən şəkil repo-dakı cover.jpg-dən üstündür
const coverFile = () => fs.existsSync(COVER_UP) ? COVER_UP : COVER_DEF;
let thumbInfo = { ok: null, msg: 'hələ cəhd olmayıb', at: 0 };
async function setCover(y, videoId) {
  if (!fs.existsSync(coverFile())) thumbInfo = { ok: false, msg: 'cover.jpg faylı tapılmadı: ' + coverFile(), at: Date.now() };
  else if (Q.used >= SR_CLOSE) thumbInfo = { ok: false, msg: 'kvota azdır, kapak yüklənmədi', at: Date.now() };
  else try {
    spend(50); await y.thumbnails.set({ videoId, media: { mimeType: 'image/jpeg', body: fs.createReadStream(coverFile()) } });
    thumbInfo = { ok: true, msg: 'yükləndi (video: ' + videoId + ')', at: Date.now() };
  } catch (e) { thumbInfo = { ok: false, msg: String(e.message).slice(0, 250), at: Date.now() }; console.error('thumbnail', e.message); }
  S.notice = { id: ++noticeId, text: thumbInfo.ok ? 'Kapak şəkli yükləndi' : 'Kapak yüklənmədi: ' + thumbInfo.msg.slice(0, 70) };
}
// Telefonda brauzerdə açın (panelə daxil olduğunuz brauzerdə): /api/thumb nəticəni göstərir, /api/thumb/set kapakı indi yenidən yükləyir (50 vahid)
app.get('/api/thumb', auth, (q, r) => r.json({ ...thumbInfo, vaxt: thumbInfo.at ? new Date(thumbInfo.at).toISOString() : null,
  fayl: fs.existsSync(coverFile()) ? fs.statSync(coverFile()).size + ' bayt' : 'YOXDUR', yol: coverFile(), yayinId: S.broadcastId, apiRejimi: !rtmpMode() }));
app.get('/api/cover', auth, (q, r) => { const f = coverFile(); if (!fs.existsSync(f)) return r.status(404).end(); r.set('Cache-Control', 'no-store'); r.type('jpg'); fs.createReadStream(f).pipe(r); });
// Paneldən şəkil yükləmə: istənilən şəkil 1280x720 JPEG-ə çevrilir (YouTube kapakı üçün, 2 MB-dan kiçik)
app.put('/api/cover/upload', auth, (q, r) => {
  if (+q.headers['content-length'] > 15e6) return r.status(413).json({ error: 'Fayl 15 MB-dan böyükdür' });
  const tmp = COVER_UP + '.up', out = COVER_UP + '.new.jpg', w = fs.createWriteStream(tmp); q.pipe(w);
  w.on('error', () => r.status(500).json({ error: 'Yazıla bilmədi' }));
  w.on('finish', async () => {
    const conv = qv => new Promise((ok, no) => execFile('ffmpeg', ['-nostdin', '-loglevel', 'error', '-y', '-i', tmp, '-vf', 'scale=1280:720:force_original_aspect_ratio=increase,crop=1280:720', '-frames:v', '1', '-q:v', String(qv), '-f', 'image2', out], { timeout: 60e3 }, e => e ? no(e) : ok()));
    try {
      await conv(3); if (fs.statSync(out).size > 1.9e6) await conv(10);
      fs.renameSync(out, COVER_UP); thumbInfo = { ok: null, msg: 'yeni şəkil yükləndi, YouTube-a hələ göndərilməyib', at: Date.now() }; r.json({ ok: true });
    } catch (e) { r.status(400).json({ error: 'Şəkil oxunmadı: ' + String(e.message).slice(-100) }); }
    finally { fs.rm(tmp, () => {}); fs.rm(out, () => {}); }
  });
});
app.get('/api/thumb/set', auth, async (q, r) => {
  try { if (!S.broadcastId) throw new Error('API ilə açılmış yayın yoxdur (yayın ID boşdur)'); await setCover(yt(), S.broadcastId); push(); }
  catch (e) { thumbInfo = { ok: false, msg: e.message, at: Date.now() }; }
  r.json(thumbInfo);
});
let starting = false;
const stage = t => { S.startStage = t; push(); };
function markQuotaOut() { Q.used = Math.max(Q.used, 10000); S.quota = Q.used; kv.set('quota', Q); S.quotaOut = true; }
// YouTube "quota" xətası qaytararsa (sayğac az göstərsə belə), ehtiyat RTMP açarı ilə yayın açılır
async function startLive() {
  try { return await startLiveApi(); }
  catch (e) { if (!API_OFF && !API_ONLY && /quota/i.test(e.message) && Q.used < START_API_MAX && !S.live) { markQuotaOut(); return startLiveApi(); } throw e; }
}
async function startLiveApi() {
  if (S.live) throw new Error('Yayin zaten acik'); if (starting) throw new Error('Yayın artıq başlayır, gözləyin');
  if (rtmpMode()) { // açar siyahısı varsa və ya kvota yoxdursa API-siz, ehtiyat RTMP ilə; kvota varsa tam avtomatik API yayını (özü canlıya keçir)
    thumbInfo = { ok: false, msg: 'RTMP rejimində API ilə kapak yüklənmir (YT_API_OFF, RTMP_FIRST, açarlar və ya kvota). Kapakı YouTube Studio-dan əl ilə qoyun.', at: Date.now() };
    const fb = RTMP_KEYS.length ? RTMP_KEYS[keyIdx()] : (E.YT_RTMP || kv.get('lastRtmp'));
    if (!fb) throw new Error('RTMP açarı yoxdur. Railway-də YT_RTMP_KEYS (və ya YT_RTMP=rtmp://a.rtmp.youtube.com/live2/AÇAR) əlavə edin.');
    starting = true;
    try { await streamer.start(fb, overlayUrl()); S.live = true; S.ytLive = !!(API_OFF || S.quotaOut); S.broadcastId = null; attachAt = Date.now() + 60e3; kv.set('live', { id: null, rtmp: fb }); afterStart(); }
    catch (e) { streamer.stop(); throw e; } finally { starting = false; }
    return;
  }
  starting = true; let b;
  try {
    const y = yt(); spend(50); stage('YouTube yayını yaradılır...');
    const old = kv.get('live'); if (old?.id) { try { spend(50); await y.liveBroadcasts.delete({ id: old.id }); } catch {} }
    b = (await y.liveBroadcasts.insert({ part: 'snippet,status,contentDetails', requestBody: {
      snippet: { title: 'LiveMusic Pro 7/24 Canli Muzik', scheduledStartTime: new Date().toISOString() },
      status: { privacyStatus: 'public', selfDeclaredMadeForKids: false }, contentDetails: { enableAutoStart: true, enableAutoStop: false, enableMonitorStream: false, latencyPreference: 'normal' } } })).data;
    await setCover(y, b.id); // kapak şəkli (cover.jpg), 50 vahid
    // axın (stream) bir dəfə yaradılır və təkrar istifadə olunur: hər başlatmada 50 vahid qənaət
    let sv = E.NEW_STREAM === '1' ? null : kv.get('stream'); // NEW_STREAM=1: hər yayında yeni axın (yeni RTMP açarı) yaradılır, +50 vahid
    if (sv) { spend(1); const ex = (await y.liveStreams.list({ part: 'id', id: sv.id })).data.items?.[0]; if (!ex) sv = null; }
    if (!sv) {
      spend(50);
      const s = (await y.liveStreams.insert({ part: 'snippet,cdn', requestBody: { snippet: { title: 'LiveMusic Pro' },
        cdn: { frameRate: 'variable', ingestionType: 'rtmp', resolution: 'variable' } } })).data;
      const ing = s.cdn.ingestionInfo; sv = { id: s.id, rtmp: `${ing.ingestionAddress}/${ing.streamName}` }; kv.set('stream', sv);
    }
    spend(50); await y.liveBroadcasts.bind({ id: b.id, part: 'id,contentDetails', streamId: sv.id });
    const rtmp = sv.rtmp; kv.set('lastRtmp', rtmp);
    stage('Görüntü YouTube-a göndərilir...'); await streamer.start(rtmp, overlayUrl());
    // enableAutoStart ilə YouTube axını görən kimi özü canlıya keçirir. 4 san-də bir vəziyyət yoxlanır (1 vahid);
    // YouTube ~8 san-də keçirməsə, özümüz "live" (alınmasa əvvəl "testing", sonra "live") cəhd edirik
    let ok = false, lastErr = '', ready = 0;
    for (let i = 0; i < 45 && !ok; i++) {
      await new Promise(r => setTimeout(r, 4000)); spend(1);
      const bc = (await y.liveBroadcasts.list({ part: 'status', id: b.id })).data.items?.[0];
      S.streamStatus = bc?.status.lifeCycleStatus;
      if (S.streamStatus === 'live') { ok = true; break; }
      stage('Canlıya keçilir... (' + (S.streamStatus || '-') + ')');
      if (['ready', 'testing'].includes(S.streamStatus)) ready++; else ready = 0;
      if (ready >= 2 && (ready - 2) % 3 === 0) {
        const tr = st => y.liveBroadcasts.transition({ broadcastStatus: st, id: b.id, part: 'status' });
        try { spend(50); await tr('live'); }
        catch (e) { lastErr = e.message; if (S.streamStatus === 'ready') { try { spend(50); await tr('testing'); } catch {} } }
      }
    }
    if (!ok) throw new Error('YouTube yayını canlıya keçmədi: ' + (lastErr || 'axın YouTube-a çatmır (vəziyyət: ' + S.streamStatus + ')'));
    S.live = true; S.broadcastId = b.id; kv.set('live', { id: b.id, rtmp }); startBot(); afterStart();
  } catch (e) {
    streamer.stop(); try { if (b) await yt().liveBroadcasts.delete({ id: b.id }); } catch {}
    throw e;
  } finally { starting = false; S.startStage = null; push(); }
}
app.post('/api/live/start', ...A(async () => {
  kv.set('wantLive', true);
  try { await startLive(); } catch (e) { if (!S.live && !starting && !/quota/i.test(e.message)) kv.set('wantLive', false); throw e; }
}));
app.post('/api/qmode', ...A(async q => { const m = q.body.mode; if (!MODES[m]) throw new Error('Yanlış rejim'); S.qmode = m; kv.set('qmode', m); if (S.live && S.broadcastId) startViewers(yt()); }));
app.post('/api/autoplay', ...A(async q => { S.autoplay = !!q.body.on; kv.set('autoplay', S.autoplay); if (S.live && !S.now && S.autoplay) playNext(); if (!S.autoplay && !S.quotaOut && S.now?.auto) playNext(); }));
app.post('/api/live/stop', ...A(async () => {
  kv.set('live', null); kv.set('wantLive', false); streamer.stop(); S.live = false; S.now = null; stopBot();
  if (RTMP_KEYS.length > 1 && rtmpMode()) kv.set('keyIdx', (keyIdx() + 1) % RTMP_KEYS.length); // yayın bağlananda növbəti açara keç: növbəti başlatma yeni açarla olur
  if (S.broadcastId && !API_OFF && !RTMP_ONLY) { try { spend(50); await yt().liveBroadcasts.transition({ broadcastStatus: 'complete', id: S.broadcastId, part: 'status' }); } catch {} }
  S.broadcastId = null; S.viewers = 0;
}));
app.post('/api/player/:a', ...A(async q => {
  const a = q.params.a;
  if (a === 'pause' && S.now && !S.paused) { S.paused = true; S.pausedAt = Date.now(); streamer.pause(); }
  if (a === 'resume' && S.paused) { S.pausedMs += Date.now() - S.pausedAt; S.paused = false; streamer.resume(); }
  if (a === 'skip') playNext();
  if (a === 'volume') { S.volume = Math.max(0, Math.min(100, +q.body.value)); kv.set('volume', S.volume); streamer.setVolume(S.volume); }
}));
app.delete('/api/queue/:id', ...A(q => db.prepare('DELETE FROM queue WHERE id=?').run(q.params.id)));
app.delete('/api/queue', ...A(() => db.prepare('DELETE FROM queue').run()));
app.post('/api/queue/add', ...A(async q => { const t = await searchTrack(q.body.query); if (!t || t === 'LINK') throw new Error('Sarki bulunamadi'); enqueue(t, 'Yonetici'); if (S.live && (!S.now || S.now.auto)) playNext(); }));
app.post('/api/bot', ...A(q => { if (q.body.on !== undefined) { S.botOn = !!q.body.on; kv.set('botOn', S.botOn); S.botOn && S.live ? startBot() : stopBot(); }
  if (q.body.command) { S.command = q.body.command.trim().slice(0, 20); kv.set('command', S.command); } }));
const VIDEO_DIR = path.join(path.dirname(MUSIC_DIR), 'video'); fs.mkdirSync(VIDEO_DIR, { recursive: true });
app.use('/media', express.static(VIDEO_DIR));
let vidTimer; const vidJobs = {};
const vids = () => fs.readdirSync(VIDEO_DIR).filter(n => /\.(webm|mp4|mov|m4v)$/i.test(n) && !n.startsWith('.'));
app.get('/api/video', auth, (q, r) => r.json({ items: vids(), jobs: vidJobs }));
app.delete('/api/video/:n', auth, (q, r) => { const n = path.basename(q.params.n); fs.rm(path.join(VIDEO_DIR, n), () => {}); if (S.video === n) S.video = null; push(); r.json({ ok: true }); });
app.put('/api/video/upload', auth, (q, r) => {
  const ext = (String(q.query.name || '').match(/\.(webm|mp4|mov|m4v)$/i) || [])[1];
  if (!ext) return r.status(400).json({ error: 'Yalnız mp4, mov, m4v, webm' });
  if (+q.headers['content-length'] > 300e6) return r.status(413).json({ error: 'Fayl 300 MB-dan böyükdür' });
  const base = path.basename(String(q.query.name)).replace(/\.[^.]+$/, '').replace(/[^\p{L}\p{N} _\-]/gu, '_').slice(0, 60) || 'video';
  const file = base + '.' + ext.toLowerCase(), fp = path.join(VIDEO_DIR, file), w = fs.createWriteStream(fp + '.up');
  q.pipe(w);
  w.on('error', () => r.status(500).json({ error: 'Yazıla bilmədi (yer doludur?)' }));
  w.on('finish', () => {
    fs.renameSync(fp + '.up', fp); r.json({ ok: true });
    if (ext.toLowerCase() === 'webm') return;
    vidJobs[file] = 'optimallaşdırılır';
    const part = path.join(VIDEO_DIR, '.' + Date.now() + '.part.webm');
    execFile('nice', ['-n', '19', 'ffmpeg', '-nostdin', '-loglevel', 'error', '-y', '-i', fp, '-an', '-vf', 'scale=-2:480,fps=24', '-c:v', 'libvpx', '-deadline', 'realtime', '-cpu-used', '6', '-crf', '15', '-b:v', '1500k', '-threads', '2', part],
      { timeout: 20 * 60e3, maxBuffer: 5e6 }, (err, so, se) => {
        if (err) { fs.rm(part, () => {}); vidJobs[file] = 'xəta: ' + String(se || err.message).slice(-150); return; }
        const out = base + '.webm';
        fs.rename(part, path.join(VIDEO_DIR, out), () => {
          fs.rm(fp, () => {}); delete vidJobs[file];
          if (S.video === file) { S.video = out; push(); }
        });
      });
  });
});
app.get('/cover.svg', (q, r) => r.type('image/svg+xml').send('<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 200 200"><defs><linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop offset="0" stop-color="#7c3aed"/><stop offset="1" stop-color="#0ea5e9"/></linearGradient></defs><rect width="200" height="200" fill="url(#g)"/><path d="M85 55v70a22 22 0 1 0 12 20V80h38V55z" fill="#fff" opacity=".9"/></svg>'));
app.get('/api/lib', auth, (q, r) => r.json({ persistent: PERSIST, count: db.prepare('SELECT COUNT(*) c FROM library').get().c, items: db.prepare('SELECT id,title,artist FROM library ORDER BY id DESC LIMIT 60').all() }));
app.delete('/api/lib/:id', auth, (q, r) => { const x = db.prepare('SELECT file FROM library WHERE id=?').get(q.params.id); if (x) { fs.rm(path.join(MUSIC_DIR, x.file), () => {}); db.prepare('DELETE FROM library WHERE id=?').run(q.params.id); } r.json({ ok: true }); });
app.put('/api/lib/upload', auth, (q, r) => {
  const name = path.basename(String(q.query.name || '')).replace(/[^\p{L}\p{N} .()\-_&,']/gu, '_');
  if (!/\.(mp3|m4a|wav|ogg|flac)$/i.test(name)) return r.status(400).json({ error: 'Yalnız mp3, m4a, wav, ogg, flac' });
  if (+q.headers['content-length'] > 80e6) return r.status(413).json({ error: 'Fayl 80 MB-dan böyükdür' });
  const fp = path.join(MUSIC_DIR, name), w = fs.createWriteStream(fp);
  q.pipe(w);
  w.on('error', () => r.status(500).json({ error: 'Yazıla bilmədi (yer doludur?)' }));
  w.on('finish', () => execFile('ffprobe', ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', fp], (e, out) => {
    const dur = Math.round(parseFloat(out));
    if (e || !dur) { fs.rm(fp, () => {}); return r.status(400).json({ error: 'Fayl oxunmadı: ' + name }); }
    const base = name.replace(/\.[^.]+$/, ''), i = base.indexOf(' - ');
    const artist = i > 0 ? base.slice(0, i).trim() : 'Naməlum', title = i > 0 ? base.slice(i + 3).trim() : base;
    db.prepare('INSERT OR REPLACE INTO library(title,artist,file,duration,search) VALUES(?,?,?,?,?)').run(title, artist, name, dur, norm(base));
    r.json({ ok: true });
  }));
});
// Panelə "Kapak şəkli" düyməsi əlavə olunur (yalnız admin görür): şəkil seç -> yüklə -> istəsən dərhal YouTube-a qoy
const CV_BADGE = `<button id="cvbtn" style="display:none;position:fixed;left:12px;bottom:12px;z-index:9999;background:#7c3aed;color:#fff;border:0;border-radius:12px;padding:12px 16px;font:700 15px system-ui;box-shadow:0 4px 18px #0008">Kapak şəkli</button>
<div id="cvbox" style="display:none;position:fixed;inset:0;z-index:10000;background:rgba(0,0,0,.75);align-items:center;justify-content:center;padding:16px">
<div style="background:#11111c;border:1px solid #333;border-radius:16px;padding:16px;max-width:440px;width:100%;color:#fff;font:15px system-ui">
<div style="font-weight:800;font-size:19px;margin-bottom:10px">Yayın kapak şəkli</div>
<img id="cvimg" alt="Kapak yoxdur" style="width:100%;aspect-ratio:16/9;object-fit:cover;border-radius:10px;background:#000;display:block">
<input id="cvfile" type="file" accept="image/*" style="margin:12px 0;width:100%;color:#fff">
<div id="cvmsg" style="min-height:20px;font-size:14px;color:#cbd5e1;margin-bottom:10px"></div>
<div style="display:flex;gap:8px;flex-wrap:wrap">
<button id="cvsend" style="flex:1;background:#7c3aed;color:#fff;border:0;border-radius:10px;padding:12px;font:700 14px system-ui">Yüklə</button>
<button id="cvyt" style="flex:1;background:#2563eb;color:#fff;border:0;border-radius:10px;padding:12px;font:700 14px system-ui">İndi YouTube-a qoy</button>
<button id="cvx" style="flex:0 0 100%;background:#26263a;color:#fff;border:0;border-radius:10px;padding:12px;font:600 14px system-ui">Bağla</button>
</div></div></div>
<script>(function(){var $=function(i){return document.getElementById(i)};
function pic(){$('cvimg').src='/api/cover?t='+Date.now()}
function say(t){$('cvmsg').textContent=t}
fetch('/api/me').then(function(r){return r.json()}).then(function(j){if(j.admin)$('cvbtn').style.display='block'}).catch(function(){});
$('cvbtn').onclick=function(){$('cvbox').style.display='flex';say('');pic()};
$('cvx').onclick=function(){$('cvbox').style.display='none'};
$('cvsend').onclick=function(){var f=$('cvfile').files[0];if(!f){say('Əvvəlcə şəkil seçin');return}
say('Yüklənir...');
fetch('/api/cover/upload',{method:'PUT',headers:{'Content-Type':'application/octet-stream'},body:f}).then(function(r){return r.json()}).then(function(j){if(j.error){say(j.error)}else{say('Yükləndi. Növbəti yayında avtomatik qoyulacaq, ya da indi YouTube-a qoyun.');pic()}}).catch(function(){say('Xəta baş verdi')})};
$('cvyt').onclick=function(){say('YouTube-a göndərilir...');
fetch('/api/thumb/set').then(function(r){return r.json()}).then(function(j){say((j.ok?'Hazırdır: ':'Alınmadı: ')+j.msg)}).catch(function(){say('Xəta baş verdi')})};
})()</script>`;
// Panelə "növbəti yenilənməyə qədər" sayğacı əlavə olunur
const RST_BADGE = `<div id="rst" style="position:fixed;right:10px;top:10px;z-index:9999;background:rgba(17,17,28,.85);color:#fff;padding:6px 10px;border-radius:10px;font:600 13px system-ui;border:1px solid #333;display:none"></div>
<script>(function(){var el=document.getElementById('rst'),t=null,at=0;
function load(){fetch('/api/state').then(function(r){return r.ok?r.json():null}).then(function(s){if(s){t=s.restartIn;at=Date.now()}}).catch(function(){})}
function tick(){if(t==null){el.style.display='none';return}var l=Math.max(0,Math.round(t-(Date.now()-at)/1000)),h=Math.floor(l/3600),m=Math.floor(l%3600/60),x=l%60;
el.textContent='Yenilənməyə: '+[h,m,x].map(function(v){return String(v).padStart(2,'0')}).join(':');el.style.display='block'}
load();setInterval(load,15000);setInterval(tick,1000)})()</script>`;
app.get(['/', '/index.html'], (q, r, next) => fs.readFile(path.resolve('public', 'index.html'), 'utf8', (e, h) => {
  if (e) return next(); const i = h.lastIndexOf('</body>'); r.type('html').send(i < 0 ? h + RST_BADGE + CV_BADGE : h.slice(0, i) + RST_BADGE + CV_BADGE + h.slice(i));
}));
// Overlay-ə (yayında görünən səhifə) sayğac əlavə olunur: öz WebSocket bağlantısı ilə serverdən restartIn alır
const OV_BADGE = `<div id="rstov" style="position:fixed;right:16px;top:12px;z-index:99999;background:rgba(0,0,0,.55);color:#fff;padding:6px 12px;border-radius:12px;font:700 20px system-ui;display:none"></div>
<script>(function(){var el=document.getElementById('rstov'),t=null,at=0;
function conn(){var w=new WebSocket((location.protocol==='https:'?'wss://':'ws://')+location.host+'/ws/overlay'+location.search);
w.onmessage=function(e){try{var s=JSON.parse(e.data);t=s.restartIn;at=Date.now()}catch(x){}};w.onclose=function(){setTimeout(conn,3000)}}
function tick(){if(t==null){el.style.display='none';return}var l=Math.max(0,Math.round(t-(Date.now()-at)/1000)),h=Math.floor(l/3600),m=Math.floor(l%3600/60),x=l%60;
el.textContent='Yenilənməyə: '+[h,m,x].map(function(v){return String(v).padStart(2,'0')}).join(':');el.style.display='block'}
conn();setInterval(tick,1000)})()</script>`;
app.get('/overlay.html', (q, r, next) => fs.readFile(path.resolve('public', 'overlay.html'), 'utf8', (e, h) => {
  if (e) return next(); const i = h.lastIndexOf('</body>'); r.type('html').send(i < 0 ? h + OV_BADGE : h.slice(0, i) + OV_BADGE + h.slice(i));
}));
app.use(express.static('public', { index: 'index.html' }));

// ---- Sohbet botu ----
let lastChatAt = Date.now(), lastViewers = 0, nextAt = 0, viewTimer = null, botTimer = null, pageToken;
function stopBot() { stopScrape(); clearTimeout(botTimer); clearInterval(viewTimer); botTimer = null; S.botStatus = 'kapali'; }
// Kvotanı günə bərabər bölmək: ilk 2500 vahid "partlayış" ehtiyatıdır, sonra gün boyu paylanır
function paceMs() {
  const p = new Date(new Date().toLocaleString('en-US', { timeZone: 'America/Los_Angeles' }));
  const into = p.getHours() * 3600 + p.getMinutes() * 60 + p.getSeconds(), left = Math.max(60, 86400 - into);
  if (Q.used <= 2500 + 7000 * (into / 86400)) return 0;
  return Math.min(900e3, 5 * left / Math.max(9600 - Q.used, 50) * 1000);
}
// İzləyici sayı (1 vahid / 2 dəq): boş yayında çat nadir yoxlanır, izləyici gələndə dərhal oyanır
function startViewers(y) {
  clearInterval(viewTimer);
  viewTimer = setInterval(async () => {
    if (!S.live || !S.broadcastId || Q.used >= SR_CLOSE) return;
    try {
      spend(1);
      const v = (await y.videos.list({ part: 'liveStreamingDetails', id: S.broadcastId })).data.items[0];
      const was = S.viewers; S.viewers = +(v?.liveStreamingDetails?.concurrentViewers || 0);
      if (!was && S.viewers && nextAt > Date.now() + 25e3) { clearTimeout(botTimer); nextAt = Date.now() + 1000; botTimer = setTimeout(() => loop(y), 1000); }
    } catch {}
  }, (MODES[S.qmode] || MODES.normal).view);
}
async function startBot() {
  if (SCRAPE) { if (S.botOn && S.live) startScrape(); else stopScrape(); return; }
  stopBot(); if (!SR_ENABLED) { S.botStatus = '!sr söndürülüb (avtomatik musiqi)'; return; } if (API_OFF) { S.botStatus = 'API söndürülüb'; return; } if (!S.botOn || !S.live) return; S.botStatus = 'baglaniyor';
  try { const y = yt(); spend(1); const b = (await y.liveBroadcasts.list({ part: 'snippet', id: S.broadcastId })).data.items?.[0];
    if (!b) { // bu ID ilə YouTube-da yayın yoxdur (bitib / silinib): ID təmizlənir, yeni aktiv yayın axtarılır
      S.broadcastId = null; kv.set('live', { ...(kv.get('live') || {}), id: null }); attachAt = Date.now() + 30e3; S.botStatus = 'yayın tapılmadı, axtarılır'; return; }
    if (!b.snippet?.liveChatId) { S.botStatus = 'hata: canlı çat bağlıdır'; botTimer = setTimeout(startBot, 60e3); return; }
    S.chatId = b.snippet.liveChatId; pageToken = undefined; lastChatAt = Date.now(); S.botStatus = 'bagli'; loop(y); startViewers(y); }
  catch (e) { S.botStatus = 'hata: ' + e.message; botTimer = setTimeout(startBot, 15000); }
}
async function loop(y) {
  if (!S.live || !S.botOn) return; let wait = 8000;
  if (Q.day !== ptDay()) { Q.day = ptDay(); Q.used = 0; S.quota = 0; S.quotaOut = false; }
  if (Q.used >= SR_CLOSE) { S.botStatus = 'kvota qoruması: !sr bağlıdır, yenilənməni gözləyir'; botTimer = setTimeout(() => loop(y), 5 * 60e3); return; }
  try {
    spend(5); const r = (await y.liveChatMessages.list({ liveChatId: S.chatId, part: 'snippet,authorDetails', pageToken })).data;
    const first = !pageToken; pageToken = r.nextPageToken; if (r.items.length) lastChatAt = Date.now(); const idle = Date.now() - lastChatAt;
    const M = MODES[S.qmode] || MODES.normal; wait = Math.max(r.pollingIntervalMillis || 8000, idle < 60e3 ? M.active[0] : idle < 600e3 ? M.active[1] : S.viewers > 0 ? M.quietV : M.quietN);
    wait = Math.max(wait, paceMs()); if (Q.used >= 8500) wait = Math.max(wait, 180e3);
    if (!first) for (const m of r.items) await handleMsg(y, (m.snippet.displayMessage || '').trim(), m.authorDetails.displayName,
      !!(m.authorDetails.isChatOwner || m.authorDetails.isChatModerator), m.authorDetails.profileImageUrl);
    S.botStatus = 'bagli';
  } catch (e) { const quota = /quota/i.test(e.message); if (quota) { Q.used = 10000; S.quota = 10000; kv.set('quota', Q); if (!S.quotaOut) { S.quotaOut = true; onQuotaOut(); } } S.botStatus = quota ? 'kvota bitib' : 'hata: ' + e.message.slice(0, 60); wait = quota ? 10 * 60e3 : 20000; }
  nextAt = Date.now() + wait; botTimer = setTimeout(() => loop(y), wait);
}
// Çat mesajının işlənməsi (həm API, həm API-siz oxuyucu üçün ortaq)
async function handleMsg(y, txt, who, boss, avatar) {
  const mm = txt.match(/^[!.](\S+)\s*(.*)$/); if (!mm) return;
  const c = mm[1].toLowerCase(), q = mm[2].trim();
    if (c === S.command.replace(/^[!.]/, '').toLowerCase()) {
      if (!q) { say(y, `@${who} istifadə: ${S.command} mahnı adı`); return; }
      if (list().filter(x => x.requester === who).length >= SR_LIMIT) { say(y, `@${who} sırada artıq ${SR_LIMIT} mahnın var.`); return; }
      const key = norm(q); if (recent.has(key) && Date.now() - recent.get(key) < 10 * 60e3) { say(y, `@${who} bu mahnı artıq istənib.`); return; }
      const t = await searchTrack(q);
      if (t === 'LINK') { say(y, `@${who} yalnız mahnı adı və ya jamendo.com/track linki qəbul olunur.`); return; }
      if (!t) { say(y, `@${who} "${q}" lisenziyalı kitabxanada tapılmadı.`); return; }
      if (list().some(x => x.src_id === t.src_id) || S.now?.src_id === t.src_id) { say(y, `@${who} bu mahnı artıq sıradadır.`); return; }
      recent.set(key, Date.now()); enqueue(t, who, avatar); if (!S.now || S.now.auto) playNext(); push();
      say(y, `@${who} sıraya əlavə olundu: ${t.title} - ${t.artist}`);
    } else if (c === 'wrongsong' || c === 'wsongrong') {
      const mine = list().filter(x => x.requester === who).pop();
      if (mine) { db.prepare('DELETE FROM queue WHERE id=?').run(mine.id); push(); say(y, `@${who} silindi: ${mine.title}`); }
      else say(y, `@${who} sırada silinəcək mahnın yoxdur.`);
    } else if (c === 'veto') {
      if (S.now && (boss || S.now.requester === who)) { const nm = S.now.title; playNext(); say(y, `@${who} veto: ${nm} keçildi.`); }
      else say(y, `@${who} veto yalnız mahnını istəyən və ya moderator üçündür.`);
    } else if (c === 'video' || c === 'vid') {
      if (!boss) { say(y, `@${who} video əmri yalnız yayın sahibi və moderatorlar üçündür.`); return; }
      if (/^(off|stop|dayan)$/i.test(q)) { S.video = null; clearTimeout(vidTimer); push(); return; }
      const all = vids();
      if (!q) { say(y, all.length ? `Videolar: ${all.slice(0, 10).map(n => n.replace(/\.[^.]+$/, '')).join(', ')}. İstifadə: .video ad` : 'Video yoxdur.'); return; }
      if (S.video) { say(y, `@${who} video artıq oynayır. Dayandırmaq üçün .video off`); return; }
      const toks = norm(q).split(' ').filter(Boolean);
      const hit = all.find(n => toks.every(w => norm(n.replace(/\.[^.]+$/, '')).includes(w)));
      if (!hit) { say(y, `@${who} "${q}" adlı video tapılmadı.`); return; }
      S.video = hit; S.videoStatus = 'yüklənir...'; clearTimeout(vidTimer); vidTimer = setTimeout(() => { S.video = null; push(); }, 5 * 60e3); push();
    }
}

// ---- API-siz çat oxuma (./ytchat.js) ----
let scraper = null, scrapeTimer = null, scrapeGen = 0, scrapeTry = 0, scrapeFails = 0;
// Qoşulma alınmayanda hər 1 san-də yenidən yoxlanır (SCRAPE_RETRY_MS ilə dəyişir); 60 uğursuz cəhddən sonra YouTube bloklamasın deyə 15 san-yə yavaşlayır
const retryMs = () => ++scrapeFails <= 60 ? (+E.SCRAPE_RETRY_MS || 1000) : 15e3;
function stopScrape() { clearTimeout(scrapeTimer); scrapeGen++; if (scraper) { try { scraper.removeAllListeners(); scraper.stop(); } catch {} scraper = null; } }
async function startScrape() {
  if (scraper) return;
  let LiveChat; try { ({ LiveChat } = require('./ytchat')); } catch (e) { S.botStatus = 'ytchat.js yüklənmədi: ' + e.message.slice(0, 60); return; }
  // API ilə açılan yayında yayın ID məlumdur (ən sürətli, axtarış lazım deyil); alınmasa kanal ID ilə cari canlı yayın axtarılır
  const cands = [S.broadcastId && { liveId: S.broadcastId }, E.YT_CHANNEL_ID && { channelId: E.YT_CHANNEL_ID.trim() }].filter(Boolean);
  const opts = cands.length ? cands[scrapeTry++ % cands.length] : null; let lastErr = '';
  if (!opts) { S.botStatus = 'YT_CHANNEL_ID (UC...) Railway Variables-da yoxdur'; return; }
  const gen = ++scrapeGen, lc = new LiveChat(opts), t0 = Date.now(); scraper = lc; S.botStatus = 'baglaniyor';
  const retry = ms => { if (gen !== scrapeGen) return; try { lc.removeAllListeners(); lc.stop(); } catch {} scraper = null; scrapeTimer = setTimeout(() => { if (S.live && S.botOn) startScrape(); }, ms); };
  lc.on('start', () => { if (gen === scrapeGen) { scrapeFails = 0; S.botStatus = 'bagli (API-siz)'; push(); } });
  lc.on('chat', c => {
    if (gen !== scrapeGen || !S.live || !S.botOn) return;
    if (c.timestamp && new Date(c.timestamp).getTime() < t0 - 5000) return; // köhnə mesajları keç
    const txt = (c.message || []).map(m => m.text ?? m.emojiText ?? '').join('').trim();
    handleMsg(null, txt, c.author?.name || 'Anonim', !!(c.isOwner || c.isModerator), c.author?.thumbnail?.url).catch(e => console.error('chat', e.message));
  });
  lc.on('error', e => { lastErr = String(e?.message || e); console.error('youtube-chat', lastErr); if (gen === scrapeGen) S.botStatus = 'hata: ' + lastErr.slice(0, 70); });
  lc.on('end', () => { if (gen === scrapeGen) { S.botStatus = 'çat bağlandı, yenidən cəhd'; retry(retryMs()); } });
  const ok = await lc.start().catch(() => false);
  if (!ok && gen === scrapeGen) { S.botStatus = 'qoşulmadı (' + (opts.channelId ? 'kanal' : 'yayın ID') + '): ' + (lastErr || 'səbəb bilinmir').slice(0, 70); console.error('scrape start false', JSON.stringify(opts), lastErr); retry(retryMs()); }
}
let sayDay = '', sayN = 0;
let noticeId = 0; const CHAT_REPLY = E.CHAT_REPLIES === '1' && !SCRAPE;
const say = (y, text) => { S.notice = { id: ++noticeId, text }; push(); if (!CHAT_REPLY) return Promise.resolve(); const d = new Date().toISOString().slice(0, 10); if (sayDay !== d) { sayDay = d; sayN = 0; } if (sayN++ >= 80 || Q.used >= 8500) return Promise.resolve();
  spend(20); return y.liveChatMessages.insert({ part: 'snippet', requestBody: { snippet: { liveChatId: S.chatId, type: 'textMessageEvent', textMessageDetails: { messageText: text } } } }).catch(() => {}); };

const streamer = new Streamer();
const overlayUrl = () => `http://localhost:${E.PORT || 3000}/overlay.html?k=${encodeURIComponent(E.SESSION_SECRET)}`;
let restarting = false;
streamer.onExit = () => { if (!S.live || restarting) return; restarting = true; setTimeout(async () => { try { const L = kv.get('live'); if (!L) return; streamer.stop(); await streamer.start(L.rtmp, overlayUrl()); } catch (e) { console.error('restart', e.message); } finally { restarting = false; } }, 5000); };
async function resume() {
  const L = kv.get('live'); if (!L || !kv.get('tokens')) return;
  if (!L.id || API_OFF) { try { await streamer.start(L.rtmp, overlayUrl()); S.live = true; S.ytLive = !!(API_OFF || S.quotaOut); S.broadcastId = null; afterStart(); } catch (e) { console.error('resume', e.message); } return; }
  try {
    const b = (await yt().liveBroadcasts.list({ part: 'status', id: L.id })).data.items?.[0];
    if (!b || b.status.lifeCycleStatus === 'complete') return kv.set('live', null);
    await streamer.start(L.rtmp, overlayUrl());
    S.live = true; S.broadcastId = L.id; startBot(); afterStart();
  } catch (e) {
    console.error('resume', e.message);
    if (/quota/i.test(e.message)) { // kvota bitibsə də yayın axını davam etsin, mahnılar ardıcıl oxunsun
      Q.used = Math.max(Q.used, 10000); S.quota = Q.used; kv.set('quota', Q); S.quotaOut = true;
      try { await streamer.start(L.rtmp, overlayUrl()); S.live = true; S.broadcastId = L.id; afterStart(); } catch (e2) { console.error('resume2', e2.message); }
    }
  }
}
setTimeout(resume, 4000);
// Başlanğıcda 1 vahidlik yoxlama: kvota əslində bitibsə (sayğac sıfırlansa belə) bunu dərhal bilirik
setTimeout(async () => {
  if (!kv.get('tokens') || API_OFF) return;
  try { spend(1); await yt().channels.list({ part: 'id', mine: true }); }
  catch (e) { if (/quota/i.test(e.message)) { markQuotaOut(); onQuotaOut(); } }
}, 8000);

// ---- Axın nəzarəti: YouTube axını almırsa (aktiv deyil / xəta) yayın söndürülüb yenidən yandırılır ----
let badCount = 0, restartLog = [];
async function restartStream() {
  const L = kv.get('live'); if (!L || restarting) return;
  restarting = true;
  try { streamer.stop(); await new Promise(r => setTimeout(r, 4000)); await streamer.start(L.rtmp, overlayUrl()); afterStart(); console.log('axın yenidən başladıldı'); }
  catch (e) { console.error('restartStream', e.message); }
  finally { restarting = false; }
}
// Planlı dövr: cari yayın YouTube-da bitirilir və tam yeni yayın (yeni canlı) açılır
async function cycleBroadcast() {
  if (starting || restarting) return;
  const useKeys = rtmpMode() && RTMP_KEYS.length > 0;
  if (!useKeys && (API_OFF || RTMP_ONLY || Q.used > START_API_MAX - 200 || !kv.get('tokens'))) return restartStream(); // kvota azdırsa yalnız axın yenilənir
  restarting = true;
  try {
    let id = S.broadcastId;
    S.live = false; streamer.stop(); stopBot(); S.now = null; kv.set('live', null);
    if (useKeys) { kv.set('keyIdx', (keyIdx() + 1) % RTMP_KEYS.length); console.log('növbəti açar:', keyIdx() + 1, '/', RTMP_KEYS.length); }
    else try {
      const y = yt();
      if (!id) { spend(1); id = (await y.liveBroadcasts.list({ part: 'id', broadcastStatus: 'active' })).data.items?.[0]?.id; }
      if (id) { spend(50); await y.liveBroadcasts.transition({ broadcastStatus: 'complete', id, part: 'status' }); }
    } catch (e) { console.error('cycle complete', e.message); }
    S.broadcastId = null; S.viewers = 0;
    await new Promise(r => setTimeout(r, 5000));
    restarting = false;
    await startLive(); console.log('yeni yayın açıldı');
  } catch (e) { console.error('cycleBroadcast', e.message); retryAt = Date.now() + 60e3; }
  finally { restarting = false; }
}
setInterval(async () => {
  if (API_OFF || (RTMP_ONLY && E.HEALTH_CHECK !== '1') || !S.live || starting || restarting || S.quotaOut || Q.used >= 9000 || !kv.get('tokens') || Date.now() - (S.liveSince || 0) < 120e3) { badCount = 0; return; }
  try {
    spend(1);
    const st = ((await yt().liveStreams.list({ part: 'status', mine: true, maxResults: 50 })).data.items || []).map(i => i.status.streamStatus);
    S.streamStatus = st.includes('active') ? 'active' : (st.includes('error') ? 'error' : 'inactive');
    badCount = S.streamStatus === 'active' ? 0 : badCount + 1;
  } catch { return; }
  if (badCount >= 2) {
    badCount = 0; const now = Date.now(); restartLog = restartLog.filter(t => now - t < 3600e3);
    if (restartLog.length >= 3) { S.notice = { id: ++noticeId, text: 'Axın dəfələrlə bərpa olundu, saatda 3 limitə çatıldı. YouTube Studio-da yayın xəbərdarlığına baxın.' }; return push(); }
    restartLog.push(now); await restartStream();
  }
}, 120e3);

// ---- Kvota yenilənməsi: bot bərpa olunur, yayın bağlıdırsa avtomatik açılır ----
let retryAt = 0, attachAt = 0;
setInterval(async () => {
  if (Q.day !== ptDay()) {
    Q.day = ptDay(); Q.used = 0; S.quota = 0; S.quotaOut = false; kv.set('quota', Q);
    if (S.live && S.broadcastId && S.botOn) startBot();
  }
  // API-siz açılmış yayın: kvota qayıdanda YouTube-dakı aktiv yayını tapıb botu qoşur
  // Planlı yenidən başlatma: hər 1 saat 55 dəqiqədən bir axın söndürülüb yenidən yandırılır (RESTART_HOURS ilə dəyişir, 0 = söndür)
  const RH = restartHours();
  if (RH > 0 && S.live && !starting && !restarting && S.liveSince && Date.now() - S.liveSince >= RH * 3600e3) await cycleBroadcast();
  if (S.live && !S.now && !starting && (S.autoplay || S.quotaOut || API_OFF || !SR_ENABLED)) playNext(); // yayın açıqdır amma mahnı yoxdursa, yenidən cəhd
  if (!API_OFF && S.live && !S.broadcastId && !S.quotaOut && Date.now() >= attachAt) {
    attachAt = Date.now() + 90e3;
    try {
      const y = yt(); spend(1); let r = (await y.liveBroadcasts.list({ part: 'id,status', broadcastStatus: 'active' })).data.items?.[0];
      if (r && r.id === S.lastAttached) r = null; // köhnə (bitməkdə olan) yayına yenidən qoşulma
      if (!r && !RTMP_ONLY) { // aktiv yayın yoxdur: YouTube-da hazır gözləyən yayını avtomatik "Go live" et
        spend(1); const up = (await y.liveBroadcasts.list({ part: 'id,status', broadcastStatus: 'upcoming', maxResults: 10 })).data.items || [];
        console.log('attach: gözləyən yayınlar:', up.map(b => b.id + ':' + b.status.lifeCycleStatus).join(', ') || 'yoxdur');
        const rd = up.find(b => ['ready', 'testing'].includes(b.status.lifeCycleStatus));
        if (rd) {
          const tr = st => y.liveBroadcasts.transition({ broadcastStatus: st, id: rd.id, part: 'status' });
          spend(50);
          try { await tr('live'); }
          catch (e1) { // bəzi yayınlar əvvəl "testing" mərhələsindən keçməlidir
            console.log('attach: live olmadı (' + e1.message + '), testing sınanır');
            if (rd.status.lifeCycleStatus === 'ready') { spend(50); await tr('testing'); await new Promise(z => setTimeout(z, 20000)); }
            spend(50); await tr('live');
          }
          r = rd;
        }
      }
      if (r) { S.ytLive = true; S.broadcastId = r.id; S.lastAttached = r.id; kv.set('live', { ...(kv.get('live') || {}), id: r.id }); if (S.botOn) startBot(); }
    } catch (e) { console.error('attach', e.message); if (/bagli degil/i.test(e.message)) { S.botStatus = 'YouTube girişi lazımdır: /auth/login'; S.notice = { id: ++noticeId, text: 'YouTube girişi yoxdur: /auth/login səhifəsindən daxil olun, yoxsa yayın YouTube-da yoxlanmır' }; push(); } }
  }
  if (kv.get('wantLive') && !S.live && !starting && Date.now() >= retryAt) {
    try { await startLive(); } catch (e) { console.error('autostart', e.message); retryAt = Date.now() + 5 * 60e3; }
  }
}, 30000);
// ---- Repo-dakı music/ qovluğunu başlanğıcda kitabxanaya əlavə et (Volume olmayan hostinqlər üçün) ----
function scanMusic() {
  try {
    for (const r of db.prepare('SELECT id,file FROM library').all()) if (!fs.existsSync(path.join(MUSIC_DIR, r.file))) db.prepare('DELETE FROM library WHERE id=?').run(r.id);
    for (const name of fs.readdirSync(MUSIC_DIR)) {
      if (name.startsWith('.') || !/\.(mp3|m4a|wav|ogg|flac)$/i.test(name) || db.prepare('SELECT 1 FROM library WHERE file=?').get(name)) continue;
      execFile('ffprobe', ['-v', 'error', '-show_entries', 'format=duration', '-of', 'csv=p=0', path.join(MUSIC_DIR, name)], (e, out) => {
        const dur = Math.round(parseFloat(out)); if (e || !dur) return;
        const base = name.replace(/\.[^.]+$/, ''), i = base.indexOf(' - ');
        const artist = i > 0 ? base.slice(0, i).trim() : 'Naməlum', title = i > 0 ? base.slice(i + 3).trim() : base;
        db.prepare('INSERT OR REPLACE INTO library(title,artist,file,duration,search) VALUES(?,?,?,?,?)').run(title, artist, name, dur, norm(base));
      });
    }
  } catch (e) { console.error('scanMusic', e.message); }
}
scanMusic();
server.listen(E.PORT || 3000, () => console.log('LiveMusic Pro :' + (E.PORT || 3000)));
