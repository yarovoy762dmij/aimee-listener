const assert = require("node:assert/strict");
const { EventEmitter, once } = require("node:events");
const { Readable } = require("node:stream");
const test = require("node:test");
const { createDiscordBot, listenForShutdownCommand } = require("./bot");
const { buildCommands } = require("./deploy-commands");

class FakeClient extends EventEmitter {
  constructor(options) {
    super();
    this.options = options;
    this.user = { id: "bot-user" };
    this.loginCalls = [];
    this.destroyCalls = 0;
  }

  async login(token) {
    this.loginCalls.push(token);
  }

  async destroy() {
    this.destroyCalls++;
  }
}

function deferred() {
  let resolve;
  let reject;
  const promise = new Promise((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

test("Discord shutdown command runs once and EOF does not trigger shutdown", async () => {
  let shutdownCalls = 0;
  let resolveShutdown;
  const shutdownRequested = new Promise((resolve) => { resolveShutdown = resolve; });
  const commands = listenForShutdownCommand(
    Readable.from(["ignored\n", "shutdown\n", "shutdown\n"]),
    () => {
      shutdownCalls++;
      resolveShutdown();
    },
  );
  await once(commands, "close");
  await shutdownRequested;
  assert.equal(shutdownCalls, 1);

  const eofCommands = listenForShutdownCommand(Readable.from([]), () => { shutdownCalls++; });
  await once(eofCommands, "close");
  assert.equal(shutdownCalls, 1);
});

function makeHarness(overrides = {}) {
  const hubs = [];
  const connections = [];
  const receivers = [];
  const calls = { joins: [], logs: [], errors: [] };
  class FakeHub {
    constructor(options) {
      this.options = options;
      this.statuses = [];
      this.connectCalls = 0;
      this.roomEndedCalls = 0;
      this.closeCalls = 0;
      hubs.push(this);
    }

    async connect() {
      this.connectCalls++;
      if (overrides.connectHub) await overrides.connectHub(this);
    }

    status(event) {
      this.statuses.push(event);
    }

    async roomEndedAndWait() {
      this.roomEndedCalls++;
    }

    async closeAndWait() {
      this.closeCalls++;
    }
  }

  const voice = {
    joinVoiceChannel(configuration) {
      calls.joins.push(configuration);
      const connection = new EventEmitter();
      connection.destroyCalls = 0;
      connection.destroy = () => {
        connection.destroyCalls++;
      };
      connections.push(connection);
      return connection;
    },
    EndBehaviorType: { AfterSilence: "after-silence" },
    VoiceConnectionStatus: { Ready: "ready" },
    entersState: overrides.entersState || (async () => {}),
  };
  const logger = {
    log: (...args) => calls.logs.push(args),
    error: (...args) => calls.errors.push(args),
  };
  const bot = createDiscordBot({
    env: {
      DISCORD_TOKEN: "test-token",
      DISCORD_CLIENT_ID: "application-id",
      HUB_URL: "ws://hub.test",
      ...overrides.env,
    },
    Client: overrides.Client || FakeClient,
    intents: { Guilds: "guilds", GuildVoiceStates: "voice-states" },
    channelTypes: { GuildVoice: "guild-voice" },
    permissions: { ManageChannels: "manage", ViewChannel: "view", Connect: "connect" },
    voice,
    HubClient: FakeHub,
    attachReceiver: (connection, hub, client, guild, participantCache) => {
      const receiver = {
        guildId: guild.id,
        participantCache,
        leaveCalls: [],
        closeCalls: 0,
        leaveParticipant(id) {
          this.leaveCalls.push(id);
        },
        close() {
          this.closeCalls++;
        },
      };
      receivers.push(receiver);
      return receiver;
    },
    logger,
    readyTimeoutMs: 100,
  });

  function guild(id) {
    return {
      id,
      voiceAdapterCreator: `adapter:${id}`,
    };
  }

  function channel(guildId, id, name = id) {
    return {
      id,
      guildId,
      name,
      type: "guild-voice",
      permissionsFor() {
        return { has: (permission) => permission === "view" || permission === "connect" };
      },
    };
  }

  function interaction(commandName, guildId, selectedChannel) {
    return {
      id: `interaction-${commandName}-${guildId || "dm"}`,
      createdTimestamp: Date.now(),
      commandName,
      guildId,
      guild: guildId ? guild(guildId) : null,
      replies: [],
      edited: [],
      deferred: false,
      replied: false,
      deferCalls: 0,
      memberPermissions: { has: (permission) => permission === "manage" },
      options: { getChannel: () => selectedChannel },
      isChatInputCommand: () => true,
      async reply(payload) {
        this.replies.push(payload);
        this.replied = true;
      },
      async deferReply(payload) {
        this.deferCalls++;
        this.deferPayload = payload;
        if (overrides.deferReply) await overrides.deferReply(this, payload);
        this.deferred = true;
      },
      async editReply(payload) {
        this.edited.push(payload);
        if (overrides.editReply) await overrides.editReply(this, payload);
      },
    };
  }

  return { bot, hubs, connections, receivers, calls, guild, channel, interaction };
}

test("startup logs in without opening Hub or joining a voice channel", async () => {
  const harness = makeHarness();

  await harness.bot.start();

  assert.deepEqual(harness.bot.client.loginCalls, ["test-token"]);
  assert.equal(harness.hubs.length, 0);
  assert.equal(harness.connections.length, 0);
  assert.equal(harness.bot.client.listenerCount("interactionCreate"), 1);
  assert.equal(harness.bot.client.listenerCount("voiceStateUpdate"), 1);
});

test("HUB_URL accepts the default but rejects non-WebSocket URLs", async () => {
  const defaultHub = makeHarness({ env: { HUB_URL: undefined } });
  await defaultHub.bot.joinGuild(defaultHub.guild("guild-a"), defaultHub.channel("guild-a", "voice-a"));
  assert.equal(defaultHub.hubs[0].options.url, "ws://127.0.0.1:8765");

  assert.throws(
    () => makeHarness({ env: { HUB_URL: "https://hub.test" } }),
    /ws:\/\/ or wss:\/\//,
  );
});

test("global commands include only guild voice join, protected leave, and public status", () => {
  const commands = buildCommands().map((command) => command.toJSON());

  assert.deepEqual(commands.map((command) => command.name), ["join", "leave", "status"]);
  assert.deepEqual(commands[0].options[0].channel_types, [2]);
  assert.equal(commands[0].default_member_permissions, "16");
  assert.equal(commands[1].default_member_permissions, "16");
  assert.equal(commands[2].default_member_permissions, undefined);
});

test("/join starts the selected guild session and preserves voice options", async () => {
  const harness = makeHarness();
  await harness.bot.start();
  const channel = harness.channel("guild-a", "voice-a", "Voice A");
  const interaction = harness.interaction("join", "guild-a", channel);

  await harness.bot.handleInteraction(interaction);

  const session = harness.bot.sessions.get("guild-a");
  assert.equal(session.channelId, "voice-a");
  assert.equal(session.roomId, "discord:guild-a:voice-a");
  assert.equal(session.state, "connected");
  assert.equal(harness.hubs[0].options.url, "ws://hub.test");
  assert.deepEqual(harness.hubs[0].statuses, ["bot_connecting", "bot_in_call"]);
  assert.deepEqual(harness.calls.joins[0], {
    channelId: "voice-a",
    guildId: "guild-a",
    adapterCreator: "adapter:guild-a",
    selfDeaf: false,
    selfMute: true,
    daveEncryption: true,
  });
  assert.equal(interaction.deferred, true);
  assert.equal(interaction.deferCalls, 1);
  assert.deepEqual(interaction.deferPayload, { ephemeral: true });
  assert.equal(interaction.replies.length, 0);
  assert.match(interaction.edited[0].content, /Voice A/);
});

test("interaction is deferred before command validation or handler work", async () => {
  const harness = makeHarness();
  const channel = harness.channel("guild-a", "voice-a");
  const interaction = harness.interaction("join", "guild-a", channel);
  const order = [];
  interaction.deferReply = async function deferReply(payload) {
    this.deferCalls++;
    this.deferPayload = payload;
    this.deferred = true;
    order.push("defer");
  };
  interaction.options.getChannel = () => {
    order.push("handler");
    return channel;
  };

  await harness.bot.handleInteraction(interaction);

  assert.deepEqual(order, ["defer", "handler"]);
  assert.equal(interaction.deferCalls, 1);
});

test("/join on the current channel reuses its session", async () => {
  const harness = makeHarness();
  await harness.bot.start();
  const channel = harness.channel("guild-a", "voice-a", "Voice A");
  await harness.bot.handleInteraction(harness.interaction("join", "guild-a", channel));
  const repeated = harness.interaction("join", "guild-a", channel);

  await harness.bot.handleInteraction(repeated);

  assert.equal(harness.hubs.length, 1);
  assert.equal(harness.connections.length, 1);
  assert.equal(harness.connections[0].destroyCalls, 0);
  assert.match(repeated.edited[0].content, /уже подключён/);
});

test("two guilds retain independent voice sessions", async () => {
  const harness = makeHarness();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));

  assert.equal(harness.bot.sessions.size, 2);
  assert.equal(harness.bot.sessions.get("guild-a").roomId, "discord:guild-a:voice-a");
  assert.equal(harness.bot.sessions.get("guild-b").roomId, "discord:guild-b:voice-b");
  assert.notStrictEqual(
    harness.bot.sessions.get("guild-a").participantCache,
    harness.bot.sessions.get("guild-b").participantCache,
  );
});

test("participant voice-state changes are routed only to their guild receiver", async () => {
  const harness = makeHarness();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));

  await harness.bot.handleVoiceStateUpdate(
    { channelId: "voice-a" },
    { id: "participant-a", guild: { id: "guild-a" }, channelId: null },
  );

  assert.deepEqual(harness.receivers[0].leaveCalls, ["participant-a"]);
  assert.deepEqual(harness.receivers[1].leaveCalls, []);
});

test("switching channels closes only the old session in that guild", async () => {
  const harness = makeHarness();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));
  const oldConnection = harness.connections[0];
  const otherConnection = harness.connections[1];
  const oldHub = harness.hubs[0];

  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a2"));

  assert.equal(oldConnection.destroyCalls, 1);
  assert.equal(oldHub.roomEndedCalls, 1);
  assert.equal(harness.bot.sessions.get("guild-a").channelId, "voice-a2");
  assert.equal(harness.bot.sessions.get("guild-b").channelId, "voice-b");
  assert.equal(otherConnection.destroyCalls, 0);
});

test("/leave only removes the session for the invoking guild", async () => {
  const harness = makeHarness();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));
  const interaction = harness.interaction("leave", "guild-a");

  await harness.bot.handleInteraction(interaction);

  assert.equal(harness.bot.sessions.has("guild-a"), false);
  assert.equal(harness.bot.sessions.has("guild-b"), true);
  assert.equal(harness.connections[0].destroyCalls, 1);
  assert.equal(harness.connections[1].destroyCalls, 0);
  assert.equal(interaction.deferCalls, 1);
  assert.deepEqual(interaction.deferPayload, { ephemeral: true });
  assert.equal(interaction.replies.length, 0);
  assert.match(interaction.edited[0].content, /отключён/);
});

test("/status reports the state and channel for its own guild", async () => {
  const harness = makeHarness();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a", "Voice A"));
  const interaction = harness.interaction("status", "guild-a");

  await harness.bot.handleInteraction(interaction);

  assert.equal(interaction.deferCalls, 1);
  assert.equal(interaction.replies.length, 0);
  assert.match(interaction.edited[0].content, /connected/);
  assert.match(interaction.edited[0].content, /Voice A/);
});

test("failed deferReply logs diagnostics and does not send another response", async () => {
  const harness = makeHarness();
  const interaction = harness.interaction("join", "guild-a", harness.channel("guild-a", "voice-a"));
  interaction.createdTimestamp = Date.now() - 5000;
  interaction.deferReply = async function deferReply() {
    this.deferCalls++;
    throw Object.assign(new Error("Unknown interaction"), { code: 10062 });
  };

  await harness.bot.handleInteraction(interaction);

  assert.equal(interaction.deferCalls, 1);
  assert.equal(interaction.deferred, false);
  assert.equal(interaction.replies.length, 0);
  assert.equal(interaction.edited.length, 0);
  const diagnostic = harness.calls.errors.find(
    ([message]) => message === "Discord interaction deferReply failed",
  )[1];
  assert.equal(diagnostic.interactionId, interaction.id);
  assert.equal(diagnostic.commandName, "join");
  assert.equal(diagnostic.createdTimestamp, interaction.createdTimestamp);
  assert.ok(diagnostic.ageMsAtReceipt >= 5000);
  assert.equal(diagnostic.code, 10062);
});

test("command execution failure after deferReply is reported through editReply", async () => {
  const harness = makeHarness();
  const interaction = harness.interaction("join", "guild-a", harness.channel("guild-a", "voice-a"));
  interaction.options.getChannel = () => {
    throw new Error("invalid command options");
  };

  await harness.bot.handleInteraction(interaction);

  assert.equal(interaction.deferCalls, 1);
  assert.equal(interaction.replies.length, 0);
  assert.match(interaction.edited[0].content, /внутренней ошибки/);
});

test("editReply API errors are caught instead of escaping the interaction handler", async () => {
  const harness = makeHarness();
  const interaction = harness.interaction("status", "guild-a");
  interaction.editReply = async function editReply() {
    this.edited.push({ content: "attempted" });
    throw Object.assign(new Error("Unknown interaction"), { code: 10062 });
  };

  await assert.doesNotReject(harness.bot.handleInteraction(interaction));

  assert.equal(interaction.deferCalls, 1);
  assert.equal(interaction.replies.length, 0);
  assert.ok(harness.calls.errors.some(
    ([message, details]) => message === "Discord interaction response failed" && details.code === 10062,
  ));
});

test("bot handles the next command after an interaction defer failure", async () => {
  const harness = makeHarness();
  const failed = harness.interaction("join", "guild-a", harness.channel("guild-a", "voice-a"));
  failed.deferReply = async function deferReply() {
    this.deferCalls++;
    throw Object.assign(new Error("Unknown interaction"), { code: 10062 });
  };
  await harness.bot.handleInteraction(failed);

  const next = harness.interaction("status", "guild-a");
  await harness.bot.handleInteraction(next);

  assert.equal(failed.replies.length, 0);
  assert.equal(failed.edited.length, 0);
  assert.equal(next.deferCalls, 1);
  assert.match(next.edited[0].content, /Состояние: disconnected/);
});

test("Hub connection failure removes the partial session without joining voice", async () => {
  const harness = makeHarness({
    connectHub: async () => { throw new Error("Hub unavailable"); },
  });

  await assert.rejects(
    harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a")),
    /Hub unavailable/,
  );

  assert.equal(harness.bot.sessions.has("guild-a"), false);
  assert.equal(harness.connections.length, 0);
  assert.equal(harness.hubs[0].closeCalls, 1);
});

test("voice readiness timeout cleans up the Hub and partial voice connection", async () => {
  const harness = makeHarness({
    entersState: async () => { throw new Error("ready timeout"); },
  });

  await assert.rejects(
    harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a")),
    /ready timeout/,
  );

  assert.equal(harness.bot.sessions.has("guild-a"), false);
  assert.equal(harness.connections[0].destroyCalls, 1);
  assert.equal(harness.hubs[0].roomEndedCalls, 1);
  assert.equal(harness.hubs[0].closeCalls, 1);
});

test("external bot disconnect cleans up only the matching guild session", async () => {
  const harness = makeHarness();
  await harness.bot.start();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));
  const botId = harness.bot.client.user.id;

  await harness.bot.handleVoiceStateUpdate(
    { channelId: "voice-a" },
    { id: botId, guild: { id: "guild-a" }, channelId: null },
  );

  assert.equal(harness.bot.sessions.has("guild-a"), false);
  assert.equal(harness.bot.sessions.has("guild-b"), true);
  assert.equal(harness.connections[0].destroyCalls, 1);
  assert.equal(harness.connections[1].destroyCalls, 0);
});

test("concurrent join then leave in one guild is serialized without orphaning resources", async () => {
  const ready = deferred();
  const harness = makeHarness({ entersState: () => ready.promise });
  const joining = harness.bot.joinGuild(
    harness.guild("guild-a"),
    harness.channel("guild-a", "voice-a"),
  );
  await new Promise((resolve) => setImmediate(resolve));
  const leaving = harness.bot.leaveGuild("guild-a");

  ready.resolve();
  await Promise.all([joining, leaving]);

  assert.equal(harness.bot.sessions.has("guild-a"), false);
  assert.equal(harness.connections.length, 1);
  assert.equal(harness.connections[0].destroyCalls, 1);
  assert.equal(harness.hubs[0].roomEndedCalls, 1);
  assert.equal(harness.hubs[0].closeCalls, 1);
});

test("concurrent joins in one guild create only one session", async () => {
  const harness = makeHarness();
  const guild = harness.guild("guild-a");
  const channel = harness.channel("guild-a", "voice-a");

  await Promise.all([
    harness.bot.joinGuild(guild, channel),
    harness.bot.joinGuild(guild, channel),
  ]);

  assert.equal(harness.hubs.length, 1);
  assert.equal(harness.connections.length, 1);
  assert.equal(harness.bot.sessions.size, 1);
});

test("shutdown closes all active guild sessions and the Discord client", async () => {
  const harness = makeHarness();
  await harness.bot.start();
  await harness.bot.joinGuild(harness.guild("guild-a"), harness.channel("guild-a", "voice-a"));
  await harness.bot.joinGuild(harness.guild("guild-b"), harness.channel("guild-b", "voice-b"));

  const firstShutdown = harness.bot.shutdown();
  await Promise.all([firstShutdown, harness.bot.shutdown()]);

  assert.equal(harness.bot.sessions.size, 0);
  assert.deepEqual(harness.connections.map((connection) => connection.destroyCalls), [1, 1]);
  assert.deepEqual(harness.hubs.map((hub) => hub.roomEndedCalls), [1, 1]);
  assert.equal(harness.bot.client.destroyCalls, 1);
});

test("shutdown during Discord login waits for login completion before destroying the client", async () => {
  const login = deferred();
  class DelayedLoginClient extends FakeClient {
    login(token) {
      this.loginCalls.push(token);
      return login.promise;
    }
  }
  const harness = makeHarness({ Client: DelayedLoginClient });

  const starting = harness.bot.start();
  const stopping = harness.bot.shutdown();
  assert.equal(harness.bot.client.destroyCalls, 0);
  login.resolve();
  await Promise.all([starting, stopping]);

  assert.equal(harness.bot.client.destroyCalls, 1);
  assert.equal(harness.bot.client.listenerCount("interactionCreate"), 0);
  assert.equal(harness.bot.client.listenerCount("voiceStateUpdate"), 0);
});

test("DM commands and channels without ManageChannels are rejected ephemerally", async () => {
  const harness = makeHarness();
  const dm = harness.interaction("status", null);
  await harness.bot.handleInteraction(dm);
  assert.equal(dm.deferCalls, 1);
  assert.deepEqual(dm.deferPayload, { ephemeral: true });
  assert.match(dm.edited[0].content, /только на сервере/);

  const denied = harness.interaction("join", "guild-a", harness.channel("guild-a", "voice-a"));
  denied.memberPermissions = { has: () => false };
  await harness.bot.handleInteraction(denied);
  assert.equal(denied.deferCalls, 1);
  assert.match(denied.edited[0].content, /Manage Channels/);
  assert.equal(harness.hubs.length, 0);
});
