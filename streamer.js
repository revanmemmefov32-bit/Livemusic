// Overlay sayfasini headless Chromium ile goruntuler, sesi ffmpeg ile cozer, YouTube RTMP'ye gonderir.
const { spawn } = require('child_process'); const puppeteer = require('puppeteer');
const SR = 44100, BPS = SR * 2 * 2; // s16le stereo
class Streamer {
  constructor() { this.vol = 0.8; this.dec = null; this.paused = false; }
  async start(rtmp, overlayUrl) {
    this.stopping = false;
    this.ff = spawn('ffmpeg', ['-loglevel', 'warning', '-use_wallclock_as_timestamps', '1', '-f', 'image2pipe', '-c:v', 'mjpeg', '-i', 'pipe:0',
      '-f', 's16le', '-ar', SR, '-ac', 2, '-i', 'pipe:3',
      '-vf', 'fps=24,scale=1280:720', '-c:v', 'libx264', '-preset', 'ultrafast', '-tune', 'zerolatency', '-b:v', '2200k', '-maxrate', '2200k', '-bufsize', '4400k', '-g', '48', '-pix_fmt', 'yuv420p',
      '-c:a', 'aac', '-b:a', '128k', '-f', 'flv', rtmp], { stdio: ['pipe', 'inherit', 'inherit', 'pipe'] });
    this.ff.on('exit', () => { this.ff = null; if (!this.stopping && this.onExit) this.onExit(); });
    this.audioOut = this.ff.stdio[3];
    this.timer = setInterval(() => this.tick(), 100); // sabit hizda ses uret (bosta sessizlik)
    this.buf = Buffer.alloc(0);
    this.browser = await puppeteer.launch({ headless: 'new', executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || undefined, args: ['--no-sandbox', '--disable-dev-shm-usage', '--window-size=1280,720'] });
    this.page = await this.browser.newPage(); await this.page.setViewport({ width: 1280, height: 720 });
    await this.page.goto(overlayUrl); 
    this.cdp = await this.page.createCDPSession();
    this.cdp.on('Page.screencastFrame', async f => { this.ff?.stdin.writable && this.ff.stdin.write(Buffer.from(f.data, 'base64')); this.cdp.send('Page.screencastFrameAck', { sessionId: f.sessionId }).catch(() => {}); });
    await this.cdp.send('Page.startScreencast', { format: 'jpeg', quality: 70, everyNthFrame: 2 });
  }
  tick() { // 100ms = BPS/10 bayt
    const need = BPS / 10; let chunk;
    if (this.paused) chunk = Buffer.alloc(need); // duraklatinca tampon tuketilmez
    else { chunk = this.buf.subarray(0, need); this.buf = this.buf.subarray(chunk.length);
      if (chunk.length < need) chunk = Buffer.concat([chunk, Buffer.alloc(need - chunk.length)]); }
    this.audioOut?.writable && this.audioOut.write(this.applyVol(chunk));
  }
  applyVol(b) { if (this.vol >= 0.999) return b; const o = Buffer.from(b); for (let i = 0; i + 1 < o.length; i += 2) o.writeInt16LE((o.readInt16LE(i) * this.vol) | 0, i); return o; }
  playTrack(url) {
    this.stopTrack(); this.buf = Buffer.alloc(0);
    this.dec = spawn('ffmpeg', ['-loglevel', 'error', '-i', url, '-f', 's16le', '-ar', SR, '-ac', 2, 'pipe:1']);
    this.dec.stdout.on('data', d => { this.buf = Buffer.concat([this.buf, d]); if (this.buf.length > BPS * 8) this.dec.stdout.pause(); });
    this._drain = setInterval(() => { if (this.buf.length < BPS * 4) this.dec?.stdout.resume(); }, 500);
    this.dec.on('error', () => {});
  }
  stopTrack() { clearInterval(this._drain); this.dec?.kill('SIGKILL'); this.dec = null; this.buf = Buffer.alloc(0); }
  pause() { this.paused = true; } resume() { this.paused = false; }
  setVolume(v) { this.vol = v / 100; }
  stop() { this.stopping = true; clearInterval(this.timer); this.stopTrack(); this.cdp?.send('Page.stopScreencast').catch(() => {});
    this.browser?.close().catch(() => {}); this.ff?.stdin.end(); this.ff?.kill('SIGTERM'); this.ff = null; }
}
module.exports = { Streamer };
