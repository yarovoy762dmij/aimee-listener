// Отдельный Chromium заходит на страницу встречи. Вы входите руками (гость / учётка).
// Скрипт перехватывает входящие WebRTC-аудиодорожки и шлёт каждую в хаб как отдельного участника.
// Имя человека платформа гостю часто не отдаёт: id_source=track_index, имя = короткий id трека.
// Если сервер микширует всех в один трек, в хабе будет один «участник» — это ограничение площадки.
//
//   cd connectors/browser && npm install && npx playwright install chromium
//   хаб уже запущен
//   node connect.js --platform telemost --url https://telemost.yandex.ru/j/...
//   node connect.js --platform mtslink --url https://...
//   PROBE_CHANNEL=chrome node connect.js ...   # если встроенный Chromium площадка не пускает
const { chromium } = require("playwright");
const { HubClient } = require("../common/hub_client");
const mtsLinkConnector = require("./mtslink/init");

function arg(name, def) {
  const i = process.argv.indexOf(`--${name}`);
  if (i >= 0 && process.argv[i + 1]) return process.argv[i + 1];
  return def;
}

const platform = arg("platform");
const url = arg("url");
const hubUrl = arg("hub", process.env.HUB_URL || "ws://127.0.0.1:8765");
if (!["telemost", "mtslink"].includes(platform) || !url) {
  console.error("Нужны --platform telemost|mtslink и --url <ссылка на встречу>");
  process.exit(1);
}
const roomId = arg("room", url.replace(/^https?:\/\//, "").slice(0, 120));

const INIT = () => {
  const Orig = window.RTCPeerConnection;
  window.__pcs = [];
  window.RTCPeerConnection = function (...a) {
    const pc = new Orig(...a);
    window.__pcs.push(pc);
    pc.__statsIntervals = new Map();
    pc.addEventListener("track", async (ev) => {
      if (ev.track.kind !== "audio") return;
      const id = ev.track.id;
      const receiver = ev.receiver;
      const transceiver = ev.transceiver;

      // --- диагностика трека ---
      console.log("трек:", {
        id: id,
        kind: ev.track.kind,
        readyState: ev.track.readyState,
        muted: ev.track.muted,
        enabled: ev.track.enabled,
        mid: transceiver ? transceiver.mid : null,
      });

      // опрос статистики приёмника раз в ~1 секунду
      if (receiver && typeof receiver.getStats === "function") {
        const intervalId = setInterval(async () => {
          try {
            const stats = await receiver.getStats();
            stats.forEach((r) => {
              if (r.type === "inbound-rtp") {
                const record = {
                  trackId: id,
                  trackIdentifier: r.trackIdentifier,
                  mid: r.mid,
                  ssrc: r.ssrc,
                  bytesReceived: r.bytesReceived,
                  packetsReceived: r.packetsReceived,
                  totalAudioEnergy: r.totalAudioEnergy,
                  totalSamplesDuration: r.totalSamplesDuration,
                };
                if (typeof window.__onStats === "function") {
                  window.__onStats(record);
                }
              }
            });
          } catch (e) {
            console.log("getStats ошибка для трека", id, String(e));
          }
        }, 1000);
        pc.__statsIntervals.set(id, intervalId);
      }
      // --- конец диагностики ---

      const ac = new AudioContext({ sampleRate: 48000 });
      const code =
        "class P extends AudioWorkletProcessor{constructor(){super();this.acc=[]}process(i){const c=i[0]&&i[0][0];if(!c)return true;for(let k=0;k+2<c.length;k+=3){const v=(c[k]+c[k+1]+c[k+2])/3;this.acc.push(Math.max(-1,Math.min(1,v)));if(this.acc.length>=320){const f=this.acc.splice(0,320);const i16=new Int16Array(320);for(let j=0;j<320;j++)i16[j]=f[j]*32767;this.port.postMessage(i16)}}return true}}registerProcessor('cap',P);";
      await ac.audioWorklet.addModule(URL.createObjectURL(new Blob([code], { type: "application/javascript" })));
      const ms = new MediaStream([ev.track]);
      const el = new Audio();
      el.srcObject = ms;
      el.muted = true;
      el.play().catch(() => {});
      const src = ac.createMediaStreamSource(ms);
      const n = new AudioWorkletNode(ac, "cap");
      n.port.onmessage = (e) => {
        if (typeof window.__onPcm === "function") window.__onPcm(id, Array.from(e.data));
      };
      src.connect(n);
      await ac.resume();
      if (typeof window.__onTrack === "function") window.__onTrack(id);
    });

    // очистка таймеров статистики при закрытии PeerConnection
    pc.addEventListener("connectionstatechange", () => {
      if (pc.connectionState === "closed" || pc.connectionState === "failed") {
        pc.__statsIntervals.forEach((intervalId) => clearInterval(intervalId));
        pc.__statsIntervals.clear();
      }
    });

    return pc;
  };
  window.RTCPeerConnection.prototype = Orig.prototype;
};

async function main() {
  const pageInit = platform === "mtslink" ? mtsLinkConnector.init : INIT;
  const hub = new HubClient({ url: hubUrl, platform, roomId });
  await hub.connect();
  hub.status("bot_connecting");
  console.log("хаб:", hubUrl, "платформа:", platform);

  const browser = await chromium.launch({
    headless: false,
    channel: process.env.PROBE_CHANNEL || undefined,
    args: ["--autoplay-policy=no-user-gesture-required"],
  });
  const ctx = await browser.newContext();
  const page = await ctx.newPage();
  const known = new Set();

  await page.exposeFunction("__onTrack", (trackId) => {
    if (known.has(trackId)) return;
    known.add(trackId);
    const participant = {
      id: `track:${trackId}`,
      name: `дорожка ${trackId.slice(0, 8)}`,
      id_source: "track_index",
    };
    hub.participantJoined(participant);
    console.log("входящий аудиотрек:", trackId);
  });

  await page.exposeFunction("__onPcm", (trackId, samples, tCaptureMs) => {
    const pcm = Buffer.alloc(samples.length * 2);
    for (let i = 0; i < samples.length; i++) pcm.writeInt16LE(samples[i], i * 2);
    const participant = {
      id: `track:${trackId}`,
      name: `дорожка ${trackId.slice(0, 8)}`,
      id_source: "track_index",
    };
    if (Number.isFinite(tCaptureMs)) {
      hub.sendPcm(participant, pcm, tCaptureMs);
    } else {
      hub.sendPcm(participant, pcm);
    }
  });

  await page.exposeFunction("__onStats", (record) => {
    console.log("статистика трека:", JSON.stringify(record));
  });

  await page.addInitScript(pageInit);
  await page.goto(url);
  console.log("Войдите во встречу в открытом окне. Микрофон бота: «Блокировать». Ctrl+C — выход.\n");

  const shutdown = async () => {
    hub.roomEnded();
    hub.close();
    await browser.close();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
