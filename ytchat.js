// API-siz YouTube canlı çat oxuyucu (youtube-chat əvəzinə). Consent kukisi göndərir, xətanın dəqiq səbəbini deyir.
// İstifadə: new LiveChat({ liveId } | { channelId }); events: start, chat, end, error; await lc.start() -> true/false; lc.stop()
const { EventEmitter } = require('events');
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36';
const H = { 'User-Agent': UA, 'Accept-Language': 'en-US,en;q=0.9', Cookie: 'SOCS=CAI; CONSENT=YES+cb.20210328-17-p0.en+FX+917' };

async function getPage(url) {
  const r = await fetch(url, { headers: H, redirect: 'follow', signal: AbortSignal.timeout(15000) });
  return { status: r.status, url: r.url, text: await r.text() };
}
function why(p) {
  if (/consent\.(youtube|google)\.com/.test(p.url)) return 'YouTube consent səhifəsi göstərdi';
  if (p.status === 429) return 'YouTube 429 (çox sorğu) qaytardı';
  if (/not a bot|unusual traffic/i.test(p.text)) return 'YouTube bot yoxlaması tələb edir (server IP-si məhdudlaşdırılıb)';
  if (p.status >= 400) return 'HTTP ' + p.status;
  return null;
}
async function findLiveId(channelId) {
  const p = await getPage(`https://www.youtube.com/channel/${channelId}/live`);
  const bad = why(p); if (bad) throw new Error(bad);
  const m = p.text.match(/<link rel="canonical" href="https:\/\/www\.youtube\.com\/watch\?v=([\w-]{11})"/);
  if (!m) throw new Error('kanalda canlı yayın görünmür (HTTP ' + p.status + ')');
  return m[1];
}
async function fetchInitial(id) {
  const p = await getPage(`https://www.youtube.com/live_chat?is_popout=1&v=${id}`);
  const bad = why(p); if (bad) throw new Error(bad);
  const key = (p.text.match(/"INNERTUBE_API_KEY":\s*"([^"]+)"/) || [])[1];
  const ver = (p.text.match(/"INNERTUBE_CONTEXT_CLIENT_VERSION":\s*"([^"]+)"/) || [])[1] || '2.20240101.00.00';
  const cont = (p.text.match(/"continuation":\s*"([^"]+)"/) || [])[1];
  if (!key || !cont) throw new Error('çat səhifəsində məlumat yoxdur (HTTP ' + p.status + ', ' + p.text.length + ' bayt)');
  return { key, ver, cont };
}
async function poll(st) {
  const r = await fetch(`https://www.youtube.com/youtubei/v1/live_chat/get_live_chat?key=${st.key}&prettyPrint=false`, {
    method: 'POST', headers: { ...H, 'Content-Type': 'application/json' }, signal: AbortSignal.timeout(15000),
    body: JSON.stringify({ context: { client: { clientName: 'WEB', clientVersion: st.ver, hl: 'en' } }, continuation: st.cont }) });
  if (!r.ok) throw new Error('get_live_chat HTTP ' + r.status);
  return r.json();
}
function toItem(r) {
  const badges = (r.authorBadges || []).map(b => b.liveChatAuthorBadgeRenderer?.icon?.iconType);
  const th = r.authorPhoto?.thumbnails || [];
  return { id: r.id, timestamp: new Date(Number(r.timestampUsec || 0) / 1000),
    author: { name: r.authorName?.simpleText || 'Anonim', thumbnail: { url: th.length ? th[th.length - 1].url : undefined } },
    message: (r.message?.runs || []).map(x => x.text !== undefined ? { text: x.text } : { emojiText: x.emoji?.shortcuts?.[0] || '' }),
    isOwner: badges.includes('OWNER'), isModerator: badges.includes('MODERATOR') };
}

class LiveChat extends EventEmitter {
  constructor(o) { super(); this.liveId = o.liveId; this.channelId = o.channelId; this.stopped = true; this.seen = new Set(); }
  async start() {
    try {
      const id = this.liveId || await findLiveId(this.channelId);
      this.st = await fetchInitial(id); this.id = id; this.stopped = false;
      this.emit('start', id); this._loop(); return true;
    } catch (e) { this.emit('error', e); return false; }
  }
  stop(reason) { if (this.stopped) return; this.stopped = true; clearTimeout(this.t); this.emit('end', reason); }
  async _loop() {
    let wait = 1500;
    try {
      const j = await poll(this.st); this._f = 0;
      const lc = j.continuationContents?.liveChatContinuation;
      if (!lc) throw new Error('çat cavabı boşdur (yayın bitmiş ola bilər)');
      for (const a of lc.actions || []) {
        const r = a.addChatItemAction?.item?.liveChatTextMessageRenderer; if (!r || this.seen.has(r.id)) continue;
        this.seen.add(r.id); if (this.seen.size > 500) this.seen.delete(this.seen.values().next().value);
        this.emit('chat', toItem(r));
      }
      const c = (lc.continuations || [])[0] || {}, k = c.invalidationContinuationData || c.timedContinuationData || c.reloadContinuationData;
      if (!k?.continuation) { this.stop('çat bağlandı'); return; }
      this.st.cont = k.continuation; wait = Math.min(Math.max(k.timeoutMs || 1500, 1000), 4000);
    } catch (e) {
      if (this.stopped) return; this.emit('error', e); if (++this._f > 5) { this.stop(String(e.message)); return; } wait = 3000;
    }
    if (!this.stopped) this.t = setTimeout(() => this._loop(), wait);
  }
}
LiveChat.prototype._f = 0;
module.exports = { LiveChat };
