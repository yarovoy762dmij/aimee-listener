function init() {
  const OriginalRTCPeerConnection = window.RTCPeerConnection;
  const pipelines = new Map();

  async function stopPipeline(pipeline) {
    if (!pipeline.active) return;
    pipeline.active = false;
    if (pipelines.get(pipeline.trackId) === pipeline) {
      pipelines.delete(pipeline.trackId);
    }

    if (pipeline.processor) {
      pipeline.processor.onaudioprocess = null;
      if (typeof pipeline.processor.disconnect === "function") {
        try {
          pipeline.processor.disconnect();
        } catch (error) {
          console.error("MTS audio processor cleanup failed", error);
        }
      }
    }
    if (pipeline.source && typeof pipeline.source.disconnect === "function") {
      try {
        pipeline.source.disconnect();
      } catch (error) {
        console.error("MTS audio source cleanup failed", error);
      }
    }
    if (pipeline.silentGain && typeof pipeline.silentGain.disconnect === "function") {
      try {
        pipeline.silentGain.disconnect();
      } catch (error) {
        console.error("MTS audio gain cleanup failed", error);
      }
    }
    if (pipeline.audioContext && pipeline.audioContext.state !== "closed") {
      try {
        await pipeline.audioContext.close();
      } catch (error) {
        console.error("MTS AudioContext cleanup failed", error);
      }
    }
    if (pipeline.joined) {
      pipeline.joined = false;
      try {
        await window.__onTrackEnded(pipeline.trackId);
      } catch (error) {
        console.error("MTS participant leave notification failed", error);
      }
    }
  }

  async function handleTrack(track) {
    if (!track || track.kind !== "audio" || pipelines.has(track.id)) return;

    const pipeline = {
      trackId: track.id,
      active: true,
      joined: false,
      audioContext: null,
      source: null,
      processor: null,
      silentGain: null,
      forwardingErrorLogged: false,
      captureStartTimestampMs: 0,
      processedPcmSamples: 0,
      pcmChunk: new Int16Array(320),
      pcmChunkLength: 0,
      sampleGroupSum: 0,
      sampleGroupCount: 0,
    };
    pipelines.set(track.id, pipeline);
    if (typeof track.addEventListener === "function") {
      track.addEventListener("ended", () => {
        void stopPipeline(pipeline).catch((error) => {
          console.error("MTS audio capture cleanup failed", error);
        });
      }, { once: true });
    }

    try {
      pipeline.audioContext = new AudioContext({ sampleRate: 48000 });
      if (pipeline.audioContext.sampleRate !== 48000) {
        throw new Error(
          `AudioContext sample rate is ${pipeline.audioContext.sampleRate}, expected 48000`,
        );
      }

      const mediaStream = new MediaStream([track]);
      pipeline.source = pipeline.audioContext.createMediaStreamSource(mediaStream);

      // Temporary MVP capture path for MTS; Telemost keeps its AudioWorklet path.
      pipeline.processor = pipeline.audioContext.createScriptProcessor(4096, 1, 1);
      pipeline.silentGain = pipeline.audioContext.createGain();
      pipeline.silentGain.gain.value = 0;

      pipeline.processor.onaudioprocess = (event) => {
        for (let channel = 0; channel < event.outputBuffer.numberOfChannels; channel++) {
          event.outputBuffer.getChannelData(channel).fill(0);
        }
        if (!pipeline.active) return;

        try {
          const input = event.inputBuffer.getChannelData(0);
          for (let index = 0; index < input.length; index++) {
            pipeline.sampleGroupSum += input[index];
            pipeline.sampleGroupCount++;
            if (pipeline.sampleGroupCount !== 3) continue;

            const averaged = Math.max(-1, Math.min(1, pipeline.sampleGroupSum / 3));
            pipeline.pcmChunk[pipeline.pcmChunkLength++] = averaged < 0
              ? averaged * 0x8000
              : averaged * 0x7fff;
            pipeline.sampleGroupSum = 0;
            pipeline.sampleGroupCount = 0;

            if (pipeline.pcmChunkLength === pipeline.pcmChunk.length) {
              const tCaptureMs =
                pipeline.captureStartTimestampMs +
                (pipeline.processedPcmSamples * 1000) / 16000;
              pipeline.processedPcmSamples += pipeline.pcmChunk.length;
              pipeline.pcmChunkLength = 0;
              window.__onPcm(track.id, Array.from(pipeline.pcmChunk), tCaptureMs);
            }
          }
        } catch (error) {
          if (!pipeline.forwardingErrorLogged) {
            pipeline.forwardingErrorLogged = true;
            console.error("MTS PCM forwarding failed", error);
          }
        }
      };

      pipeline.source.connect(pipeline.processor);
      pipeline.processor.connect(pipeline.silentGain);
      pipeline.silentGain.connect(pipeline.audioContext.destination);
      pipeline.captureStartTimestampMs = Date.now();
      await pipeline.audioContext.resume();

      if (!pipeline.active || pipelines.get(track.id) !== pipeline) {
        await stopPipeline(pipeline);
        return;
      }
      if (pipeline.audioContext.state !== "running") {
        throw new Error(`AudioContext state is ${pipeline.audioContext.state}, expected running`);
      }

      pipeline.joined = true;
      window.__onTrack(track.id);
    } catch (error) {
      console.error("MTS audio capture initialization failed", error);
      await stopPipeline(pipeline);
    }
  }

  window.RTCPeerConnection = class extends OriginalRTCPeerConnection {
    constructor(...args) {
      super(...args);
      this.addEventListener("track", (event) => {
        void handleTrack(event.track);
      });
    }
  };
}

module.exports = { init };
