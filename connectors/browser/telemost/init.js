function init() {
  const OriginalRTCPeerConnection = window.RTCPeerConnection;
  const pipelines = new Map();

  async function stopPipeline(pipeline) {
    if (!pipeline.active) return;
    pipeline.active = false;
    pipelines.delete(pipeline.trackId);
    pipeline.peerConnection.__trackPipelines.delete(pipeline);
    if (pipeline.peerConnection.__statsIntervals.has(pipeline.trackId)) {
      clearInterval(pipeline.peerConnection.__statsIntervals.get(pipeline.trackId));
      pipeline.peerConnection.__statsIntervals.delete(pipeline.trackId);
    }

    if (pipeline.node) {
      try {
        pipeline.node.port.onmessage = null;
      } catch (error) {
        console.error("Telemost audio worklet handler cleanup failed", error);
      }
      try {
        pipeline.node.disconnect();
      } catch (error) {
        console.error("Telemost audio worklet disconnect failed", error);
      }
      try {
        pipeline.node.port.close();
      } catch (error) {
        console.error("Telemost audio worklet port cleanup failed", error);
      }
    }
    if (pipeline.source) {
      try {
        pipeline.source.disconnect();
      } catch (error) {
        console.error("Telemost audio source cleanup failed", error);
      }
    }
    if (pipeline.audioElement) {
      pipeline.audioElement.pause();
      pipeline.audioElement.srcObject = null;
    }
    if (pipeline.audioContext && pipeline.audioContext.state !== "closed") {
      try {
        await pipeline.audioContext.close();
      } catch (error) {
        console.error("Telemost AudioContext cleanup failed", error);
      }
    }
    if (pipeline.joined) {
      pipeline.joined = false;
      try {
        await window.__onTrackEnded(pipeline.trackId);
      } catch (error) {
        console.error("Telemost participant leave notification failed", error);
      }
    }
  }

  async function handleTrack(peerConnection, event) {
    const track = event.track;
    if (!track || track.kind !== "audio" || pipelines.has(track.id)) return;
    const transceiver = event.transceiver;
    console.log("трек:", {
      id: track.id,
      kind: track.kind,
      readyState: track.readyState,
      muted: track.muted,
      enabled: track.enabled,
      mid: transceiver ? transceiver.mid : null,
    });

    const pipeline = {
      trackId: track.id,
      peerConnection,
      active: true,
      joined: false,
      audioContext: null,
      audioElement: null,
      source: null,
      node: null,
    };
    pipelines.set(track.id, pipeline);
    peerConnection.__trackPipelines.add(pipeline);
    if (typeof track.addEventListener === "function") {
      track.addEventListener("ended", () => {
        void stopPipeline(pipeline).catch((error) => {
          console.error("Telemost audio capture cleanup failed", error);
        });
      }, { once: true });
    }

    try {
      const receiver = event.receiver;
      if (receiver && typeof receiver.getStats === "function") {
        const intervalId = setInterval(async () => {
          try {
            const stats = await receiver.getStats();
            stats.forEach((record) => {
              if (record.type !== "inbound-rtp") return;
              const detail = {
                trackId: track.id,
                trackIdentifier: record.trackIdentifier,
                mid: record.mid,
                ssrc: record.ssrc,
                bytesReceived: record.bytesReceived,
                packetsReceived: record.packetsReceived,
                totalAudioEnergy: record.totalAudioEnergy,
                totalSamplesDuration: record.totalSamplesDuration,
              };
              if (typeof window.__onStats === "function") {
                window.__onStats(detail);
              }
            });
          } catch (error) {
            console.log("getStats ошибка для трека", track.id, String(error));
          }
        }, 1000);
        peerConnection.__statsIntervals.set(track.id, intervalId);
      }

      pipeline.audioContext = new AudioContext({ sampleRate: 48000 });
      const code =
        "class P extends AudioWorkletProcessor{constructor(){super();this.acc=[]}process(i){const c=i[0]&&i[0][0];if(!c)return true;for(let k=0;k+2<c.length;k+=3){const v=(c[k]+c[k+1]+c[k+2])/3;this.acc.push(Math.max(-1,Math.min(1,v)));if(this.acc.length>=320){const f=this.acc.splice(0,320);const i16=new Int16Array(320);for(let j=0;j<320;j++)i16[j]=f[j]*32767;this.port.postMessage(i16)}}return true}}registerProcessor('cap',P);";
      await pipeline.audioContext.audioWorklet.addModule(
        URL.createObjectURL(new Blob([code], { type: "application/javascript" })),
      );
      if (!pipeline.active) return;

      const mediaStream = new MediaStream([track]);
      pipeline.audioElement = new Audio();
      pipeline.audioElement.srcObject = mediaStream;
      pipeline.audioElement.muted = true;
      pipeline.audioElement.play().catch(() => {});
      pipeline.source = pipeline.audioContext.createMediaStreamSource(mediaStream);
      pipeline.node = new AudioWorkletNode(pipeline.audioContext, "cap");
      pipeline.node.port.onmessage = (message) => {
        if (pipeline.active && typeof window.__onPcm === "function") {
          window.__onPcm(track.id, Array.from(message.data));
        }
      };
      pipeline.source.connect(pipeline.node);
      await pipeline.audioContext.resume();
      if (!pipeline.active) return;

      pipeline.joined = true;
      window.__onTrack(track.id);
    } catch (error) {
      console.error("Telemost audio capture initialization failed", error);
      await stopPipeline(pipeline);
    }
  }

  window.RTCPeerConnection = class extends OriginalRTCPeerConnection {
    constructor(...args) {
      super(...args);
      this.__statsIntervals = new Map();
      this.__trackPipelines = new Set();
      this.addEventListener("track", (event) => {
        void handleTrack(this, event);
      });
      this.addEventListener("connectionstatechange", () => {
        if (this.connectionState !== "closed" && this.connectionState !== "failed") return;
        this.__statsIntervals.forEach((intervalId) => clearInterval(intervalId));
        this.__statsIntervals.clear();
        for (const pipeline of this.__trackPipelines) {
          void stopPipeline(pipeline).catch((error) => {
            console.error("Telemost peer connection cleanup failed", error);
          });
        }
      });
    }
  };
}

module.exports = { init };
