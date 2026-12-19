// Overlay sayfasini headless Chromium ile goruntuler, sesi ffmpeg ile cozer, YouTube RTMP'ye gonderir.
const { spawn } = require('child_process'); const puppeteer = require('puppeteer');
const SR = 44100, BPS = SR * 4; // s16le stereo
class Streamer {
  constructor() { this.vol = 0.8; this.dec = null; this.paused = false; this.buf = Buffer.alloc(0); }
  async start(rtmp, overlayUrl) {
    this.stopping = false; this.buf = Buffer.alloc(0); this.frames = 0; this.dropped = 0;
    const ff = this.ff = spawn('ffmpeg', ['-loglevel', 'warning',
      '-thread_queue_size', '64', '-use_wallclock_as_timestamps', '1', '-f', 'image2pipe', '-c:v', 'mjpeg', '-i', 'pipe:0',
      '-thread_queue_size', '512', '-f', 's16le', '-ar', String(SR), '-ac', '2', '-i', 'pipe:3',
      '-vf', 'fps=15,scale=960:540', '-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency', '-b:v', '1500k', '-maxrate', '1500k', '-bufsize', '3000k', '-g', '30', '-pix_fmt', 'yuv420p',
      '-c:a', 'aac', '-b:a', '128k', '-f', 'flv', rtmp], { stdio: ['pipe', 'inherit', 'inherit', 'pipe'] });
    ff.stdin.on('error', () => {}); ff.stdio[3].on('error', () => {});
    ff.on('exit', () => { if (ff === this.ff) { this.ff = null; if (!this.stopping && this.onExit) this.onExit(); } });
    this.audioOut = ff.stdio[3];
    this.t0 = Date.now(); this.sent = 0;
    this.timer = setInterval(() => this.tick(), 50);
    this.statTimer = setInterval(() => { console.log(`[yayin] kadr ${this.frames}, atilan ${this.dropped}, rss ${Math.round(process.memoryUsage().rss / 1e6)}MB`); this.frames = this.dropped = 0; }, 30000);
    const br = this.browser = await puppeteer.launch({ headless: 'new', executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || undefined,
      args: ['--no-sandbox', '--disable-dev-shm-usage', '--disable-gpu', '--disable-extensions', '--mute-audio', '--autoplay-policy=no-user-gesture-required', '--window-size=1280,720'] });
    br.on('disconnected', () => { if (br === this.browser && !this.stopping && this.onExit) this.onExit(); });
    const pg = this.page = await br.newPage(); await pg.setViewport({ width: 1280, height: 720, deviceScaleFactor: 0.75 });
    pg.on('error', () => { if (pg === this.page && !this.stopping && this.onExit) this.onExit(); });
    await pg.goto(overlayUrl);
    const cdp = this.cdp = await pg.createCDPSession();
    this.last = null; this.lastAt = 0;
    const put = b => { const w = ff.stdin; if (!w.writable) return; if (w.writableLength > 400000) { this.dropped++; return; } w.write(b); this.frames++; this.lastAt = Date.now(); };
    cdp.on('Page.screencastFrame', f => {
      cdp.send('Page.screencastFrameAck', { sessionId: f.sessionId }).catch(() => {});
      this.last = Buffer.from(f.data, 'base64'); put(this.last);
    });
    await cdp.send('Page.startScreencast', { format: 'jpeg', quality: 60, maxWidth: 960, maxHeight: 540, everyNthFrame: 4 });
    this.last = await pg.screenshot({ type: 'jpeg', quality: 60 }); put(this.last);
    this.beat = setInterval(() => { if (this.last && Date.now() - this.lastAt > 60) put(this.last); }, 66); // sabit ekran olsa da kadr gondər
  }
  tick() { // ses divar saatina gore uretilir: taymer gecikse de geri qalmir
    let n = (Math.floor((Date.now() - this.t0) / 1000 * SR) * 4) - this.sent;
    if (n < 4) return; if (n > BPS) n = BPS;
    let chunk;
    if (this.paused) chunk = Buffer.alloc(n);
    else { chunk = this.buf.subarray(0, n); this.buf = this.buf.subarray(chunk.length); if (chunk.length < n) chunk = Buffer.concat([chunk, Buffer.alloc(n - chunk.length)]); }
    this.sent += n;
    if (this.audioOut?.writable && this.audioOut.writableLength < BPS * 2) this.audioOut.write(this.applyVol(chunk));
  }
  applyVol(b) { if (this.vol >= 0.999) return b; const o = Buffer.from(b); for (let i = 0; i + 1 < o.length; i += 2) o.writeInt16LE((o.readInt16LE(i) * this.vol) | 0, i); return o; }
  playTrack(url) {
    this.stopTrack(); this.buf = Buffer.alloc(0);
    const d = this.dec = spawn('ffmpeg', ['-loglevel', 'error', '-i', url, '-f', 's16le', '-ar', String(SR), '-ac', '2', 'pipe:1']);
    d.stdout.on('data', x => { this.buf = Buffer.concat([this.buf, x]); if (this.buf.length > BPS * 8) d.stdout.pause(); });
    this._drain = setInterval(() => { if (this.buf.length < BPS * 4) d.stdout.resume(); }, 500);
    d.on('error', () => {});
  }
  stopTrack() { clearInterval(this._drain); this.dec?.kill('SIGKILL'); this.dec = null; this.buf = Buffer.alloc(0); }
  pause() { this.paused = true; } resume() { this.paused = false; }
  setVolume(v) { this.vol = v / 100; }
  stop() {
    this.stopping = true; clearInterval(this.timer); clearInterval(this.statTimer); clearInterval(this.beat); this.stopTrack();
    const br = this.browser, ff = this.ff; this.browser = this.page = this.cdp = this.ff = null;
    br?.close().catch(() => {}); try { ff?.stdin.end(); ff?.kill('SIGTERM'); } catch {}
  }
}
module.exports = { Streamer };
