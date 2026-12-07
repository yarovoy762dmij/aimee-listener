const assert = require("node:assert/strict");
const test = require("node:test");
const vm = require("node:vm");
const { HubClient } = require("../../common/hub_client");
const { init } = require("./init");

function makeAudioEvent(size = 4096) {
  const input = new Float32Array(size).fill(0.125);
  const output = new Float32Array(size);
  return {
    inputBuffer: { getChannelData: () => input },
    outputBuffer: {
      numberOfChannels: 1,
      getChannelData: () => output,
    },
  };
}

function createHarness() {
  let nowMs = 0;
  const processors = [];
  const blocks = [];
  const joinedTracks = [];
  const leftTracks = [];
  const tracks = new Map();
  const audioContexts = [];

  class FakePeerConnection {
    constructor() {
      this.listeners = new Map();
    }

    addEventListener(name, callback) {
      this.listeners.set(name, callback);
    }

    dispatchTrack(trackId) {
      let track = tracks.get(trackId);
      if (!track) {
        const listeners = new Map();
        track = {
          id: trackId,
          kind: "audio",
          readyState: "live",
          muted: false,
          enabled: true,
          addEventListener(name, callback) {
            listeners.set(name, callback);
          },
          end() {
            this.readyState = "ended";
            listeners.get("ended")?.();
          },
        };
        tracks.set(trackId, track);
      }
      this.listeners.get("track")({
        track,
        receiver: null,
        transceiver: null,
      });
    }
  }

  class FakeAudioContext {
    constructor({ sampleRate }) {
      this.sampleRate = sampleRate;
      this.state = "suspended";
      this.destination = {};
      this.closeCalls = 0;
      audioContexts.push(this);
    }

    createMediaStreamSource() {
      return { connect() {}, disconnect() { this.disconnected = true; } };
    }

    createScriptProcessor() {
      const processor = { connect() {}, disconnect() { this.disconnected = true; }, onaudioprocess: null };
      processors.push(processor);
      return processor;
    }

    createGain() {
      return { gain: { value: 1 }, connect() {}, disconnect() { this.disconnected = true; } };
    }

    async resume() {
      this.state = "running";
    }

    async close() {
      this.closeCalls++;
      this.state = "closed";
    }
  }

  const window = {
    RTCPeerConnection: FakePeerConnection,
    __onTrack: (trackId) => joinedTracks.push(trackId),
    __onTrackEnded: (trackId) => leftTracks.push(trackId),
    __onPcm: (trackId, samples, tCaptureMs) =>
      blocks.push({ trackId, samples, tCaptureMs }),
  };
  const sandbox = {
    window,
    AudioContext: FakeAudioContext,
    MediaStream: class {
      constructor(tracks) {
        this.tracks = tracks;
      }
    },
    Date: { now: () => nowMs },
    console: { log() {}, warn() {}, error() {} },
    setInterval: () => 1,
    clearInterval() {},
  };

  vm.runInNewContext(`(${init.toString()})()`, sandbox);

  async function addTrack(trackId) {
    const pc = new window.RTCPeerConnection();
    pc.dispatchTrack(trackId);
    for (
      let attempt = 0;
      attempt < 20 &&
      (!processors.at(-1)?.onaudioprocess || !joinedTracks.includes(trackId));
      attempt++
    ) {
      await new Promise((resolve) => setImmediate(resolve));
    }
    const processor = processors.at(-1);
    assert.equal(typeof processor?.onaudioprocess, "function");
    assert.ok(joinedTracks.includes(trackId));
    return processor;
  }

  return {
    addTrack,
    blocks,
    joinedTracks,
    leftTracks,
    tracks,
    audioContexts,
    window,
    setNow(value) {
      nowMs = value;
    },
  };
}

function decodeHeader(frame) {
  const headerLength = frame.readUInt32BE(0);
  return JSON.parse(frame.subarray(4, 4 + headerLength).toString("utf8"));
}

test("MTS timestamps remain continuous across ScriptProcessor callbacks and tracks", async () => {
  const harness = createHarness();
  harness.setNow(10000);
  const firstProcessor = await harness.addTrack("track-a");

  firstProcessor.onaudioprocess(makeAudioEvent(4096));
  const firstCallbackBlocks = harness.blocks.filter((block) => block.trackId === "track-a");
  assert.equal(firstCallbackBlocks.length, 4);
  assert.ok(firstCallbackBlocks.every((block) => block.samples.length === 320));
  assert.deepEqual(
    firstCallbackBlocks.map((block) => block.tCaptureMs),
    [10000, 10020, 10040, 10060],
  );

  harness.setNow(90000);
  firstProcessor.onaudioprocess(makeAudioEvent(4096));
  const secondCallbackBlocks = harness.blocks.filter((block) => block.trackId === "track-a");
  assert.equal(secondCallbackBlocks.length, 8);
  assert.deepEqual(
    secondCallbackBlocks.slice(4).map((block) => block.tCaptureMs),
    [10080, 10100, 10120, 10140],
  );

  harness.setNow(50000);
  const secondProcessor = await harness.addTrack("track-b");
  secondProcessor.onaudioprocess(makeAudioEvent(4096));
  firstProcessor.onaudioprocess(makeAudioEvent(4096));
  firstProcessor.onaudioprocess(makeAudioEvent(4096));
  secondProcessor.onaudioprocess(makeAudioEvent(4096));

  const firstTrackBlocks = harness.blocks.filter((block) => block.trackId === "track-a");
  const secondTrackBlocks = harness.blocks.filter((block) => block.trackId === "track-b");
  assert.equal(firstTrackBlocks.length, 17, "PCM remainders carry across all four callbacks");
  assert.equal(secondTrackBlocks.length, 8);
  assert.ok(
    firstTrackBlocks.every(
      (block, index) => block.tCaptureMs === 10000 + index * 20,
    ),
  );
  assert.ok(
    secondTrackBlocks.every(
      (block, index) => block.tCaptureMs === 50000 + index * 20,
    ),
  );
});

test("HubClient keeps Date.now timestamps by default and accepts an explicit timestamp", () => {
  const client = new HubClient({ url: "ws://unused", platform: "telemost", roomId: "room" });
  const frames = [];
  client.ws = { send: (frame) => frames.push(frame) };
  const participant = { id: "track:telemost", name: "track", id_source: "track_index" };
  const pcm = Buffer.alloc(640);
  const before = Date.now();
  client.sendPcm(participant, pcm);
  const after = Date.now();
  client.sendPcm(participant, pcm, 123456);

  assert.equal(decodeHeader(frames[0]).audio.samples, 320);
  assert.ok(decodeHeader(frames[0]).t_capture_ms >= before);
  assert.ok(decodeHeader(frames[0]).t_capture_ms <= after);
  assert.equal(decodeHeader(frames[1]).t_capture_ms, 123456);
});

test("MTS track end releases its pipeline and notifies the Hub once", async () => {
  const harness = createHarness();
  const processor = await harness.addTrack("track-ended");
  const track = harness.tracks.get("track-ended");
  const onAudioProcess = processor.onaudioprocess;

  track.end();
  track.end();
  onAudioProcess(makeAudioEvent());
  for (let attempt = 0; attempt < 20 && harness.leftTracks.length === 0; attempt++) {
    await new Promise((resolve) => setImmediate(resolve));
  }

  assert.deepEqual(harness.leftTracks, ["track-ended"]);
  assert.equal(harness.audioContexts[0].closeCalls, 1);
  assert.equal(harness.audioContexts[0].state, "closed");
  assert.equal(processor.onaudioprocess, null);
  assert.equal(harness.blocks.length, 0, "PCM forwarding stops as soon as the track ends");
});

test("MTS ignores a repeated track event while the pipeline is active", async () => {
  const harness = createHarness();
  const processor = await harness.addTrack("track-repeat");
  const pc = new harness.window.RTCPeerConnection();
  pc.dispatchTrack("track-repeat");

  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(harness.audioContexts.length, 1);
  assert.deepEqual(harness.joinedTracks, ["track-repeat"]);
  assert.equal(typeof processor.onaudioprocess, "function");
});
