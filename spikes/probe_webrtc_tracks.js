// Пробник входящих аудиотреков. Ничего не пишет в звонок и не снимает звук: только считает треки и статистику.
// Запуск на вашем компьютере (нужен Node 18+ и Playwright):
//   npm i playwright && npx playwright install chromium
//   node probe_webrtc_tracks.js https://telemost.yandex.ru/j/XXXX        # или ссылка МТС Линк
//   PROBE_CHANNEL=chrome node probe_webrtc_tracks.js <ссылка>   # если сервис не пускает встроенный Chromium: используем установленный Chrome
//   node probe_webrtc_tracks.js --selftest                              # проверка самого скрипта на локальном стенде
// Откроется окно Chromium. Войдите во встречу вручную (как гость или со своей учёткой).
// Раз в 2 секунды в консоль и в файл probe_<время>.jsonl пишется сводка по входящим аудиопотокам.
const { chromium } = require('playwright');
const fs = require('fs');

const SELFTEST = process.argv.includes('--selftest');
const url = process.argv.find(a => /^https?:/.test(a));
if (!SELFTEST && !url) { console.error('Укажите ссылку на встречу или --selftest'); process.exit(1); }

const logFile = `probe_${new Date().toISOString().replace(/[:.]/g, '-')}.jsonl`;

const initScript = () => {
  const Orig = window.RTCPeerConnection;
  window.__pcs = [];
  window.__events = [];
  window.RTCPeerConnection = function (...a) {
    const pc = new Orig(...a);
    window.__pcs.push(pc);
    pc.addEventListener('track', ev => {
      window.__events.push({ t: Date.now(), kind: ev.track.kind, id: ev.track.id, mid: ev.transceiver && ev.transceiver.mid,
        streams: ev.streams.map(s => s.id) });
    });
    return pc;
  };
  window.RTCPeerConnection.prototype = Orig.prototype;
};

async function snapshot(page) {
  return page.evaluate(async () => {
    const out = { pcs: window.__pcs.length, events: window.__events.splice(0), audio: [] };
    for (const pc of window.__pcs) {
      if (pc.connectionState === 'closed') continue;
      let stats; try { stats = await pc.getStats(); } catch { continue; }
      stats.forEach(r => {
        if (r.type === 'inbound-rtp' && (r.kind === 'audio' || r.mediaType === 'audio')) {
          out.audio.push({ ssrc: r.ssrc, mid: r.mid, packets: r.packetsReceived, level: r.audioLevel,
            energy: r.totalAudioEnergy, concealed: r.concealedSamples, jb: r.jitterBufferEmittedCount });
        }
      });
    }
    return out;
  });
}

(async () => {
  const browser = await chromium.launch({ headless: SELFTEST, channel: process.env.PROBE_CHANNEL || undefined, args: ['--autoplay-policy=no-user-gesture-required'] });
  // Разрешение на микрофон автоматически НЕ выдаётся: на запрос браузера нажимайте «Блокировать», микрофон в звонке держите выключенным.
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  await page.addInitScript(initScript);

  if (SELFTEST) {
    // Локальный стенд: два тона как два аудиотрека одного соединения.
    const html = `<!doctype html><body><script>
      window.start = async () => {
        const ac = new AudioContext(); const A = new RTCPeerConnection(), B = new RTCPeerConnection();
        A.onicecandidate = e => e.candidate && B.addIceCandidate(e.candidate);
        B.onicecandidate = e => e.candidate && A.addIceCandidate(e.candidate);
        for (const f of [440, 1000]) { const o = ac.createOscillator(); o.frequency.value = f;
          const d = ac.createMediaStreamDestination(); o.connect(d); o.start(); d.stream.getTracks().forEach(t => A.addTrack(t, d.stream)); }
        await A.setLocalDescription(await A.createOffer()); await B.setRemoteDescription(A.localDescription);
        await B.setLocalDescription(await B.createAnswer()); await A.setRemoteDescription(B.localDescription);
      };</script></body>`;
    await page.route('http://localhost:8123/', r => r.fulfill({ contentType: 'text/html', body: html }));
    await page.goto('http://localhost:8123/');
    await page.evaluate(() => window.start());
  } else {
    await page.goto(url);
    console.log('Войдите во встречу в открытом окне. Ctrl+C завершает пробник.\n');
  }

  const rounds = SELFTEST ? 4 : Infinity;
  let maxTracks = 0;
  for (let i = 0; i < rounds; i++) {
    await page.waitForTimeout(2000);
    let s; try { s = await snapshot(page); } catch (e) { console.log('страница недоступна:', e.message); continue; }
    maxTracks = Math.max(maxTracks, s.audio.length);
    const ssrcs = s.audio.map(a => `${a.ssrc}:${(a.level ?? 0).toFixed(2)}`).join(', ');
    console.log(`${new Date().toLocaleTimeString()} соединений=${s.pcs} входящих аудиопотоков=${s.audio.length} (макс. ${maxTracks}) ssrc:громкость=[${ssrcs}]`);
    for (const e of s.events) console.log('   новый трек:', JSON.stringify(e));
    fs.appendFileSync(logFile, JSON.stringify({ t: Date.now(), ...s }) + '\n');
  }
  if (SELFTEST) { console.log(maxTracks === 2 ? 'SELFTEST OK: найдено 2 раздельных аудиопотока' : 'SELFTEST FAIL'); await browser.close(); process.exit(maxTracks === 2 ? 0 : 1); }
})();
