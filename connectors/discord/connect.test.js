const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const { PassThrough } = require("node:stream");
const test = require("node:test");

const { attachReceiver } = require("./connect");

const prism = require("prism-media");
const OriginalDecoder = prism.opus.Decoder;

class FakeDecoder extends PassThrough {}

class FakeReceiver {
  constructor() {
    this.speaking = new EventEmitter();
    this.streams = new Map();
    this.subscriptions = this.streams;
    this.subscribeCount = 0;
  }

  subscribe(userId) {
    const existing = this.streams.get(userId);
    if (existing) return existing;
    this.subscribeCount += 1;
    const stream = new PassThrough();
    stream.once("close", () => {
      if (this.streams.get(userId) === stream) this.streams.delete(userId);
    });
    this.streams.set(userId, stream);
    return stream;
  }
}

function createContext({ fetchMember } = {}) {
  const receiver = new FakeReceiver();
  const voiceCache = new Map([["speaker", { channelId: "voice" }]]);
  const participantCache = new Map();
  const guild = {
    voiceStates: { cache: voiceCache },
    members: {
      fetch: fetchMember || (async (id) => ({ displayName: "Speaker", user: { username: id } })),
    },
  };
  const hub = {
    joined: [],
    left: [],
    frames: [],
    events: [],
    participantJoined(participant) {
      this.joined.push(participant);
      this.events.push({ type: "joined", participant });
    },
    participantLeft(participant) {
      this.left.push(participant);
      this.events.push({ type: "left", participant });
    },
    sendPcm(participant, pcm) {
      this.frames.push({ participant, pcm });
      this.events.push({ type: "pcm", participant, pcm });
    },
  };
  const conn = { joinConfig: { channelId: "voice" }, receiver };
  const client = { user: { id: "bot" } };
  const state = attachReceiver(conn, hub, client, guild, participantCache);
  return { receiver, voiceCache, guild, hub, state, participantCache };
}

function startSpeaking(receiver, userId = "speaker") {
  receiver.speaking.emit("start", userId);
}

function flushEvents() {
  return new Promise((resolve) => setImmediate(resolve));
}

function pcmChunk() {
  return Buffer.alloc(3854);
}

test.beforeEach(() => {
  prism.opus.Decoder = FakeDecoder;
});

test.after(() => {
  prism.opus.Decoder = OriginalDecoder;
});

test("leaving during participant resolution invalidates the pending pipeline", async () => {
  let resolveMember;
  const context = createContext({
    fetchMember: () => new Promise((resolve) => {
      resolveMember = resolve;
    }),
  });

  startSpeaking(context.receiver);
  assert.equal(context.state.activePipelines.has("speaker"), true);
  assert.equal(context.receiver.subscribeCount, 1);
  assert.ok(context.state.activePipelines.get("speaker").dec);

  context.voiceCache.delete("speaker");
  context.state.leaveParticipant("speaker");
  resolveMember({ displayName: "Speaker", user: { username: "speaker" } });
  await flushEvents();

  assert.equal(context.receiver.subscribeCount, 1);
  assert.equal(context.state.activePipelines.has("speaker"), false);
  assert.equal(context.hub.joined.length, 0);
  assert.equal(context.hub.left.length, 0);
  assert.equal(context.participantCache.has("speaker"), false);
});

test("initial PCM is buffered until participant resolution and joined event", async () => {
  let resolveMember;
  const context = createContext({
    fetchMember: () => new Promise((resolve) => {
      resolveMember = resolve;
    }),
  });

  startSpeaking(context.receiver);
  const pipeline = context.state.activePipelines.get("speaker");
  assert.equal(context.receiver.subscribeCount, 1);
  assert.ok(pipeline.dec);

  pipeline.dec.write(pcmChunk());
  assert.equal(context.hub.frames.length, 0);
  assert.equal(pipeline.pendingFrames.length, 1);

  resolveMember({ displayName: "Speaker", user: { username: "speaker" } });
  await flushEvents();

  assert.equal(context.hub.events[0].type, "joined");
  assert.equal(context.hub.events[1].type, "pcm");
  assert.equal(context.hub.frames.length, 1);
  assert.equal(pipeline.pendingFrames.length, 0);
});

test("repeated speaking start reuses the active pipeline", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const pipeline = context.state.activePipelines.get("speaker");
  startSpeaking(context.receiver);
  await flushEvents();

  assert.equal(context.receiver.subscribeCount, 1);
  assert.equal(context.state.activePipelines.get("speaker"), pipeline);

  pipeline.dec.write(pcmChunk());
  await flushEvents();
  assert.equal(context.hub.frames.length, 1);
});

test("closing a stream cleans its pipeline and allows a new pipeline", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const oldPipeline = context.state.activePipelines.get("speaker");
  oldPipeline.dec.write(pcmChunk());
  await flushEvents();
  assert.equal(context.state.leftover48.has("speaker"), true);
  assert.equal(context.state.leftover16.has("speaker"), true);

  oldPipeline.opus.destroy();
  await flushEvents();

  assert.equal(context.state.activePipelines.has("speaker"), false);
  assert.equal(context.state.leftover48.has("speaker"), false);
  assert.equal(context.state.leftover16.has("speaker"), false);
  assert.equal(oldPipeline.dec.destroyed, true);

  startSpeaking(context.receiver);
  await flushEvents();
  const newPipeline = context.state.activePipelines.get("speaker");
  assert.ok(newPipeline);
  assert.notEqual(newPipeline, oldPipeline);
  assert.notEqual(newPipeline.opus, oldPipeline.opus);
  assert.equal(context.receiver.subscribeCount, 2);
});

test("late cleanup from a departed pipeline does not remove a rejoining pipeline", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const oldPipeline = context.state.activePipelines.get("speaker");
  oldPipeline.dec.destroy = () => {};

  context.voiceCache.delete("speaker");
  context.state.leaveParticipant("speaker");
  assert.equal(context.state.activePipelines.has("speaker"), false, "leave must remove old pipeline");
  context.voiceCache.set("speaker", { channelId: "voice" });
  startSpeaking(context.receiver);
  assert.equal(context.state.activePipelines.has("speaker"), true, "new start must reserve a pipeline");
  await flushEvents();

  const newPipeline = context.state.activePipelines.get("speaker");
  assert.ok(newPipeline);
  assert.notEqual(newPipeline, oldPipeline);
  assert.notEqual(newPipeline.opus, oldPipeline.opus);
  assert.equal(context.receiver.subscribeCount, 2);
  assert.equal(newPipeline.closed, false);

  oldPipeline.dec.emit("close");
  assert.equal(context.state.activePipelines.get("speaker"), newPipeline);
});

test("an error before close does not reuse the old subscription", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const oldPipeline = context.state.activePipelines.get("speaker");
  oldPipeline.opus.destroy = () => {};
  oldPipeline.opus.destroyed = true;
  oldPipeline.opus.emit("error", new Error("test error"));

  startSpeaking(context.receiver);
  const pendingPipeline = context.state.activePipelines.get("speaker");
  assert.ok(pendingPipeline);
  assert.equal(pendingPipeline.opus, null);
  assert.equal(context.receiver.subscribeCount, 1);

  oldPipeline.opus.emit("error", new Error("still not closed"));
  await flushEvents();
  assert.equal(context.state.activePipelines.get("speaker"), pendingPipeline);
  assert.equal(pendingPipeline.opus, null);
  assert.equal(context.receiver.subscribeCount, 1);

  context.receiver.streams.delete("speaker");
  oldPipeline.opus.closed = true;
  oldPipeline.opus.emit("close");
  await flushEvents();

  const newPipeline = context.state.activePipelines.get("speaker");
  assert.equal(newPipeline, pendingPipeline);
  assert.ok(newPipeline.opus);
  assert.notEqual(newPipeline.opus, oldPipeline.opus);
  assert.equal(context.receiver.subscribeCount, 2);
});

test("waiting for a stuck old subscription is bounded", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const oldPipeline = context.state.activePipelines.get("speaker");
  oldPipeline.opus.destroy = () => {};
  oldPipeline.opus.destroyed = true;

  context.state.leaveParticipant("speaker");
  startSpeaking(context.receiver);
  const pendingPipeline = context.state.activePipelines.get("speaker");
  assert.ok(pendingPipeline);
  assert.equal(pendingPipeline.opus, null);

  await new Promise((resolve) => setTimeout(resolve, 2200));

  assert.equal(context.state.activePipelines.has("speaker"), false);
  assert.equal(context.receiver.subscribeCount, 1);
});

test("decoder data emitted after participantLeft is not forwarded", async () => {
  const context = createContext();

  startSpeaking(context.receiver);
  await flushEvents();
  const pipeline = context.state.activePipelines.get("speaker");
  pipeline.dec.write(pcmChunk());
  await flushEvents();
  const sentBeforeLeave = context.hub.frames.length;

  context.state.leaveParticipant("speaker");
  pipeline.dec.emit("data", pcmChunk());

  assert.equal(context.hub.left.length, 1);
  assert.equal(context.hub.frames.length, sentBeforeLeave);
  assert.equal(pipeline.opus.destroyed, true);
  assert.equal(pipeline.dec.destroyed, true);
});

test("participant display-name caches are isolated between guild sessions", async () => {
  const guildA = createContext({
    fetchMember: async () => ({ displayName: "Alice A", user: { username: "alice" } }),
  });
  const guildB = createContext({
    fetchMember: async () => ({ displayName: "Alice B", user: { username: "alice" } }),
  });

  startSpeaking(guildA.receiver);
  startSpeaking(guildB.receiver);
  await flushEvents();

  assert.equal(guildA.hub.joined[0].id, "speaker");
  assert.equal(guildB.hub.joined[0].id, "speaker");
  assert.equal(guildA.hub.joined[0].name, "Alice A");
  assert.equal(guildB.hub.joined[0].name, "Alice B");
  assert.notStrictEqual(guildA.participantCache, guildB.participantCache);
  guildA.state.close();
  guildB.state.close();
});

test("receiver close cleans every participant pipeline and permanently stops audio", async () => {
  const context = createContext();
  context.voiceCache.set("speaker-2", { channelId: "voice" });

  startSpeaking(context.receiver, "speaker");
  startSpeaking(context.receiver, "speaker-2");
  await flushEvents();

  assert.equal(context.state.activePipelines.size, 2);
  assert.equal(context.hub.joined.length, 2);
  assert.deepEqual(
    context.hub.joined.map((participant) => participant.id).sort(),
    ["speaker", "speaker-2"],
  );
  assert.equal(context.receiver.subscribeCount, 2);

  const pipelines = [...context.state.activePipelines.values()];
  for (const pipeline of pipelines) pipeline.dec.write(pcmChunk());
  await flushEvents();
  assert.equal(context.hub.frames.length, 2);
  assert.equal(context.state.leftover48.size, 2);
  assert.equal(context.state.leftover16.size, 2);
  assert.equal(context.participantCache.size, 2);

  context.state.close();
  await flushEvents();

  assert.equal(context.hub.left.length, 2);
  assert.deepEqual(
    context.hub.left.map((participant) => participant.id).sort(),
    ["speaker", "speaker-2"],
  );
  assert.equal(context.state.activePipelines.size, 0);
  assert.equal(context.state.joined.size, 0);
  assert.equal(context.state.leftover48.size, 0);
  assert.equal(context.state.leftover16.size, 0);
  assert.equal(context.participantCache.size, 0);
  for (const pipeline of pipelines) {
    assert.equal(pipeline.opus.destroyed, true);
    assert.equal(pipeline.dec.destroyed, true);
  }

  const framesAfterClose = context.hub.frames.length;
  for (const pipeline of pipelines) pipeline.dec.emit("data", pcmChunk());
  startSpeaking(context.receiver, "speaker");
  startSpeaking(context.receiver, "speaker-2");
  context.state.close();
  await flushEvents();

  assert.equal(context.hub.frames.length, framesAfterClose);
  assert.equal(context.hub.left.length, 2);
  assert.equal(context.state.activePipelines.size, 0);
  assert.equal(context.receiver.subscribeCount, 2);
});
