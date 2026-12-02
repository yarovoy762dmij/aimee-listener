// Проверка схемы захвата: два "удалённых" участника шлют разные тоны через RTCPeerConnection (loopback),
// "бот" перехватывает RTCPeerConnection через addInitScript, берёт каждый входящий аудиотрек отдельно
// и считает частоту через AudioWorklet -> exposeFunction.
const { chromium } = require('playwright');
const html = `<!doctype html><html><body><script>
async function run() {
  const ac = new AudioContext({sampleRate:48000});
  function tone(f){ const o=ac.createOscillator(); o.frequency.value=f; const d=ac.createMediaStreamDestination(); o.connect(d); o.start(); return d.stream; }
  // "SFU": один клиентский PC шлёт два аудиотрека на PC бота
  const pcA = new RTCPeerConnection(), pcB = new RTCPeerConnection();
  window.__pcs = [pcA, pcB];
  pcA.onicecandidate=e=>e.candidate&&pcB.addIceCandidate(e.candidate);
  pcB.onicecandidate=e=>e.candidate&&pcA.addIceCandidate(e.candidate);
  for (const f of [440, 1000]) { const s=tone(f); s.getTracks().forEach(t=>pcA.addTrack(t,s)); }
  await pcA.setLocalDescription(await pcA.createOffer());
  await pcB.setRemoteDescription(pcA.localDescription);
  await pcB.setLocalDescription(await pcB.createAnswer());
  await pcA.setRemoteDescription(pcB.localDescription);
}
window.start = run;
</script></body></html>`;
(async()=>{
  const b = await chromium.launch({args:['--autoplay-policy=no-user-gesture-required']});
  const ctx = await b.newContext(); const page = await ctx.newPage();
  const stats = {};
  page.on('console',m=>console.log('[page]',m.text())); page.on('pageerror',e=>console.log('[err]',e.message));
  await page.exposeFunction('__onChunk', (id, samples)=>{ // samples: массив float
    const s = stats[id] ||= {n:0, zc:0, prev:0, rms:0};
    for (const v of samples){ if ((s.prev<0)!==(v<0)) s.zc++; s.prev=v; s.rms+=v*v; s.n++; }
  });
  await page.addInitScript(()=>{
    const Orig = window.RTCPeerConnection;
    window.RTCPeerConnection = function(...a){
      const pc = new Orig(...a);
      pc.addEventListener('track', async (ev)=>{
        console.log('track event', ev.track.kind, ev.track.id.slice(0,6)); if (ev.track.kind!=='audio') return;
        if (!window.__recv) window.__recv = true; // только "принимающий" PC шлёт данные; передающий не получает треков
        const id = ev.track.id;
        const ac = new AudioContext({sampleRate:48000});
        const code = "class P extends AudioWorkletProcessor{ process(i){ const c=i[0][0]; if(c) this.port.postMessage(c.slice()); return true; } } registerProcessor('cap',P);";
        await ac.audioWorklet.addModule(URL.createObjectURL(new Blob([code],{type:'application/javascript'})));
        // Chromium-особенность: подключаем тот же поток к <audio> (проверяем, нужно ли)
        const ms = new MediaStream([ev.track]);
        if (window.__useAudioEl) { const a=new Audio(); a.srcObject=ms; a.muted=true; a.play().catch(()=>{}); }
        const src = ac.createMediaStreamSource(ms);
        const n = new AudioWorkletNode(ac,'cap'); n.port.onmessage=e=>window.__onChunk(id,Array.from(e.data));
        src.connect(n); // не подключаем к destination — бот молчит
        await ac.resume(); console.log('worklet up', ac.state);
      });
      return pc;
    };
    window.RTCPeerConnection.prototype = Orig.prototype;
  });
  for (const useEl of [false, true]) {
    for (const k in stats) delete stats[k];
    await page.route('http://localhost:8123/', r=>r.fulfill({contentType:'text/html', body: html}));
    await page.goto('http://localhost:8123/');
    await page.evaluate(u=>{window.__useAudioEl=u;}, useEl);
    await page.evaluate(()=>window.start());
    await page.waitForTimeout(3000);
    const res = Object.entries(stats).map(([id,s])=>({id:id.slice(0,8), samples:s.n, approxHz: +(s.zc/2/(s.n/48000)).toFixed(0), rms:+Math.sqrt(s.rms/Math.max(s.n,1)).toFixed(4)}));
    console.log('audio-element attached =', useEl, JSON.stringify(res));
  }
  await b.close();
})();
