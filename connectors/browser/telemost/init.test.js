const assert = require("node:assert/strict");
const test = require("node:test");
const vm = require("node:vm");
const { init } = require("./init");

function createHarness() {
  const joined = [];
  const left = [];
  const pcm = [];
  const contexts = [];
  const workletNodes = [];
  const intervals = [];
  const clearedIntervals = [];

  class FakeTrack {
    constructor(id) {
      this.id = id;
      this.kind = "audio";
      this.readyState = "live";
      this.muted = false;
      this.enabled = true;
      this.listeners = new Map();
    }

    addEventListener(name, callback) {
      this.listeners.set(name, callback);
    }

    end() {
      this.readyState = "ended";
      this.listeners.get("ended")?.();
    }
  }

  class FakePeerConnection {
    constructor() {
      this.listeners = new Map();
      this.connectionState = "connected";
    }

    addEventListener(name, callback) {
      this.listeners.set(name, callback);
    }

    dispatchTrack(track) {
      this.listeners.get("track")({
        track,
        receiver: { getStats: async () => new Map() },
        transceiver: { mid: "0" },
      });
    }
  }

  class FakeAudioContext {
    constructor({ sampleRate }) {
      this.sampleRate = sampleRate;
      this.state = "suspended";
      this.closeCalls = 0;
      this.audioWorklet = { addModule: async () => {} };
      contexts.push(this);
    }

    createMediaStreamSource() {
      return {
        connect() {},
        disconnect() {
          this.disconnected = true;
        },
      };
    }

    async resume() {
      this.state = "running";
    }

    async close() {
      this.closeCalls++;
      this.state = "closed";
    }
  }

  class FakeAudio {
    constructor() {
      this.paused = false;
      this.srcObject = null;
    }

    play() {
      return Promise.resolve();
    }

    pause() {
      this.paused = true;
    }
  }

  class FakeAudioWorkletNode {
    constructor() {
      this.port = { onmessage: null, close: () => { this.port.closed = true; } };
      this.disconnect = () => { this.disconnected = true; };
      workletNodes.push(this);
    }
  }

  const window = {
    RTCPeerConnection: FakePeerConnection,
    __onTrack: (trackId) => joined.push(trackId),
    __onTrackEnded: (trackId) => left.push(trackId),
    __onPcm: (trackId, samples) => pcm.push({ trackId, samples }),
  };
  const sandbox = {
    window,
    AudioContext: FakeAudioContext,
    Audio: FakeAudio,
    AudioWorkletNode: FakeAudioWorkletNode,
    MediaStream: class {
      constructor(tracks) {
        this.tracks = tracks;
      }
    },
    Blob: class {},
    URL: { createObjectURL: () => "blob:worklet" },
    console: { log() {}, warn() {}, error() {} },
    setInterval(callback) {
      const interval = { callback };
      intervals.push(interval);
      return interval;
    },
    clearInterval(interval) {
      clearedIntervals.push(interval);
    },
  };

  vm.runInNewContext(`(${init.toString()})()`, sandbox);

  async function addTrack(id) {
    const pc = new window.RTCPeerConnection();
    const track = new FakeTrack(id);
    pc.dispatchTrack(track);
    for (let attempt = 0; attempt < 20 && joined.length === 0; attempt++) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    assert.deepEqual(joined, [id]);
    return { pc, track };
  }

  return { addTrack, joined, left, pcm, contexts, workletNodes, intervals, clearedIntervals };
}

test("Telemost track end closes capture resources and sends participant_left once", async () => {
  const harness = createHarness();
  const { track } = await harness.addTrack("telemost-track");
  const worklet = harness.workletNodes[0];
  const onMessage = worklet.port.onmessage;
  onMessage({ data: new Int16Array([1, 2, 3]) });
  assert.equal(harness.pcm.length, 1);

  track.end();
  track.end();
  for (let attempt = 0; attempt < 20 && harness.left.length === 0; attempt++) {
    await new Promise((resolve) => setImmediate(resolve));
  }
  onMessage({ data: new Int16Array([4, 5, 6]) });

  assert.deepEqual(harness.left, ["telemost-track"]);
  assert.equal(harness.contexts[0].closeCalls, 1);
  assert.equal(harness.contexts[0].state, "closed");
  assert.equal(worklet.port.onmessage, null);
  assert.equal(worklet.port.closed, true);
  assert.equal(worklet.disconnected, true);
  assert.equal(harness.clearedIntervals.length, 1);
  assert.equal(harness.pcm.length, 1, "PCM forwarding stops before participant_left");
});

test("Telemost closes the worklet port even when disconnect throws", async () => {
  const harness = createHarness();
  const { track } = await harness.addTrack("telemost-disconnect-error");
  const worklet = harness.workletNodes[0];
  let disconnectCalls = 0;
  worklet.disconnect = () => {
    disconnectCalls++;
    throw new Error("disconnect failed");
  };

  track.end();
  track.end();
  for (let attempt = 0; attempt < 20 && harness.left.length === 0; attempt++) {
    await new Promise((resolve) => setImmediate(resolve));
  }

  assert.equal(disconnectCalls, 1);
  assert.equal(worklet.port.closed, true);
  assert.equal(harness.contexts[0].closeCalls, 1);
  assert.deepEqual(harness.left, ["telemost-disconnect-error"]);
});
