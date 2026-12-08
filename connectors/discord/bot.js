const {
  Client: DiscordClient,
  GatewayIntentBits,
  ChannelType,
  PermissionFlagsBits,
} = require("discord.js");
const { createInterface } = require("node:readline");
const {
  joinVoiceChannel,
  EndBehaviorType,
  VoiceConnectionStatus,
  entersState,
  generateDependencyReport,
} = require("@discordjs/voice");
const { HubClient } = require("../common/hub_client");
const { attachReceiver } = require("./connect");

const VOICE_READY_TIMEOUT_MS = 30_000;

function createDiscordBot(options = {}) {
  const env = options.env || process.env;
  const logger = options.logger || console;
  const Client = options.Client || DiscordClient;
  const intents = options.intents || GatewayIntentBits;
  const channelTypes = options.channelTypes || ChannelType;
  const permissions = options.permissions || PermissionFlagsBits;
  const voice = options.voice || {
    joinVoiceChannel,
    EndBehaviorType,
    VoiceConnectionStatus,
    entersState,
  };
  const HubClientType = options.HubClient || HubClient;
  const attachAudioReceiver = options.attachReceiver || attachReceiver;
  const readyTimeoutMs = options.readyTimeoutMs || VOICE_READY_TIMEOUT_MS;

  const missing = ["DISCORD_TOKEN", "DISCORD_CLIENT_ID"]
    .filter((name) => !env[name]);
  if (missing.length > 0) {
    throw new Error(`Missing required Discord configuration: ${missing.join(", ")}`);
  }
  const hubUrl = env.HUB_URL || "ws://127.0.0.1:8765";
  let parsedHubUrl;
  try {
    parsedHubUrl = new URL(hubUrl);
  } catch {
    throw new Error("HUB_URL must be a valid ws:// or wss:// URL");
  }
  if (!["ws:", "wss:"].includes(parsedHubUrl.protocol)) {
    throw new Error("HUB_URL must be a valid ws:// or wss:// URL");
  }

  const client = new Client({
    intents: [intents.Guilds, intents.GuildVoiceStates],
  });
  const sessions = new Map();
  const states = new Map();
  const guildQueues = new Map();
  let shutdownPromise = null;
  let loginPromise = null;
  let clientDestroyPromise = null;
  let shuttingDown = false;
  let started = false;

  function destroyDiscordClient() {
    if (!clientDestroyPromise) {
      clientDestroyPromise = Promise.resolve().then(() => client.destroy());
    }
    return clientDestroyPromise;
  }

  function serializeGuild(guildId, operation) {
    const previous = guildQueues.get(guildId) || Promise.resolve();
    const current = previous.catch(() => {}).then(operation);
    guildQueues.set(guildId, current);
    return current.finally(() => {
      if (guildQueues.get(guildId) === current) guildQueues.delete(guildId);
    });
  }

  function interactionErrorCode(error) {
    return (error && (error.code ?? (error.rawError && error.rawError.code))) ?? null;
  }

  async function sendReply(interaction, content) {
    try {
      if (interaction.deferred || interaction.replied) {
        await interaction.editReply({ content });
      } else {
        await interaction.reply({ content, ephemeral: true });
      }
    } catch (error) {
      logger.error("Discord interaction response failed", {
        interactionId: interaction.id,
        commandName: interaction.commandName,
        code: interactionErrorCode(error),
      });
    }
  }

  function hasPermission(memberPermissions, permission) {
    return Boolean(memberPermissions && memberPermissions.has(permission));
  }

  function validGuildInteraction(interaction) {
    return Boolean(interaction.guildId && interaction.guild);
  }

  async function stopSession(session) {
    if (!session || session.closing) return;
    session.closing = true;
    session.state = "stopping";
    states.set(session.guildId, { state: "stopping", channelName: session.channelName });

    if (session.receiver) {
      try {
        session.receiver.close();
      } catch (error) {
        logger.error("Discord receiver cleanup failed", session.guildId, error);
      }
    }
    if (session.voiceConnection) {
      try {
        session.voiceConnection.destroy();
      } catch (error) {
        logger.error("Discord voice cleanup failed", session.guildId, error);
      }
    }
    if (session.hub) {
      try {
        await session.hub.roomEndedAndWait();
      } catch (error) {
        logger.error("Hub room_ended failed", session.guildId, error);
      }
      try {
        await session.hub.closeAndWait();
      } catch (error) {
        logger.error("Hub WebSocket cleanup failed", session.guildId, error);
      }
    }
    if (sessions.get(session.guildId) === session) sessions.delete(session.guildId);
    states.set(session.guildId, { state: "disconnected" });
  }

  async function joinGuild(guild, channel) {
    if (shuttingDown) throw new Error("Discord bot is shutting down");
    return serializeGuild(guild.id, async () => {
      if (shuttingDown) throw new Error("Discord bot is shutting down");
      const current = sessions.get(guild.id);
      if (
        current &&
        current.channelId === channel.id &&
        current.state === "connected" &&
        !current.closing
      ) {
        return { alreadyConnected: true, session: current };
      }
      if (current) await stopSession(current);

      const session = {
        guildId: guild.id,
        channelId: channel.id,
        channelName: channel.name,
        roomId: `discord:${guild.id}:${channel.id}`,
        state: "connecting",
        hub: null,
        voiceConnection: null,
        receiver: null,
        participantCache: new Map(),
        closing: false,
      };
      sessions.set(guild.id, session);
      states.set(guild.id, { state: "connecting", channelName: channel.name });

      try {
        session.hub = new HubClientType({
          url: hubUrl,
          platform: "discord",
          roomId: session.roomId,
        });
        await session.hub.connect();
        session.hub.status("bot_connecting");

        const connection = voice.joinVoiceChannel({
          channelId: channel.id,
          guildId: guild.id,
          adapterCreator: guild.voiceAdapterCreator,
          selfDeaf: false,
          selfMute: true,
          daveEncryption: true,
        });
        session.voiceConnection = connection;
        connection.on("stateChange", (previous, next) => {
          logger.log("voice", guild.id, previous.status, "->", next.status);
          if (next.closeCode === 4017) {
            logger.error("Discord closed the voice connection: DAVE encryption is unavailable", guild.id);
          }
        });
        connection.on("error", (error) => logger.error("Voice connection error", guild.id, error));

        await voice.entersState(connection, voice.VoiceConnectionStatus.Ready, readyTimeoutMs);
        if (session.closing) throw new Error("Voice session was stopped while connecting");

        session.receiver = attachAudioReceiver(
          connection,
          session.hub,
          client,
          guild,
          session.participantCache,
        );
        session.hub.status("bot_in_call");
        session.state = "connected";
        states.set(guild.id, { state: "connected", channelName: channel.name });
        return { alreadyConnected: false, session };
      } catch (error) {
        await stopSession(session);
        throw error;
      }
    });
  }

  async function leaveGuild(guildId) {
    return serializeGuild(guildId, async () => {
      const session = sessions.get(guildId);
      if (!session) return false;
      await stopSession(session);
      return true;
    });
  }

  async function handleJoin(interaction) {
    if (!validGuildInteraction(interaction)) {
      await sendReply(interaction, "Эта команда доступна только на сервере.");
      return;
    }
    if (!hasPermission(interaction.memberPermissions, permissions.ManageChannels)) {
      await sendReply(interaction, "Для этой команды требуется право Manage Channels.");
      return;
    }

    const channel = interaction.options.getChannel("channel", true);
    if (channel.type !== channelTypes.GuildVoice || channel.guildId !== interaction.guildId) {
      await sendReply(interaction, "Выберите обычный голосовой канал этого сервера.");
      return;
    }
    const botPermissions = channel.permissionsFor(client.user);
    if (
      !hasPermission(botPermissions, permissions.ViewChannel) ||
      !hasPermission(botPermissions, permissions.Connect)
    ) {
      await sendReply(interaction, "Боту нужны права View Channel и Connect в выбранном канале.");
      return;
    }

    try {
      const result = await joinGuild(interaction.guild, channel);
      if (result.alreadyConnected) {
        await sendReply(interaction, `Бот уже подключён к каналу «${channel.name}».`);
      } else {
        await sendReply(interaction, `Бот подключён к каналу «${channel.name}».`);
      }
    } catch (error) {
      logger.error("Discord join failed", interaction.guildId, error);
      await sendReply(interaction, `Не удалось подключиться к каналу «${channel.name}»: ${error.message}`);
    }
  }

  async function handleLeave(interaction) {
    if (!validGuildInteraction(interaction)) {
      await sendReply(interaction, "Эта команда доступна только на сервере.");
      return;
    }
    if (!hasPermission(interaction.memberPermissions, permissions.ManageChannels)) {
      await sendReply(interaction, "Для этой команды требуется право Manage Channels.");
      return;
    }

    try {
      const left = await leaveGuild(interaction.guildId);
      await sendReply(
        interaction,
        left ? "Бот отключён от голосового канала." : "В этом сервере нет активной голосовой сессии.",
      );
    } catch (error) {
      logger.error("Discord leave failed", interaction.guildId, error);
      await sendReply(interaction, `Не удалось завершить голосовую сессию: ${error.message}`);
    }
  }

  async function handleStatus(interaction) {
    if (!validGuildInteraction(interaction)) {
      await sendReply(interaction, "Эта команда доступна только на сервере.");
      return;
    }
    const status = states.get(interaction.guildId) || { state: "disconnected" };
    const message = status.state === "connected"
      ? `Состояние: connected. Канал: «${status.channelName}».`
      : `Состояние: ${status.state}.`;
    await sendReply(interaction, message);
  }

  async function onInteraction(interaction) {
    if (!interaction.isChatInputCommand || !interaction.isChatInputCommand()) return;

    const receivedAt = Date.now();
    try {
      await interaction.deferReply({ ephemeral: true });
    } catch (error) {
      const createdTimestamp = interaction.createdTimestamp ?? null;
      logger.error("Discord interaction deferReply failed", {
        interactionId: interaction.id,
        commandName: interaction.commandName,
        createdTimestamp,
        ageMsAtReceipt: Number.isFinite(createdTimestamp)
          ? receivedAt - createdTimestamp
          : null,
        code: interactionErrorCode(error),
      });
      return;
    }

    try {
      if (interaction.commandName === "join") await handleJoin(interaction);
      else if (interaction.commandName === "leave") await handleLeave(interaction);
      else if (interaction.commandName === "status") await handleStatus(interaction);
    } catch (error) {
      logger.error("Discord interaction failed", error);
      await sendReply(interaction, "Не удалось выполнить команду из-за внутренней ошибки.");
    }
  }

  async function onVoiceStateUpdate(previous, next) {
    const session = sessions.get(next.guild.id);
    if (!session || session.closing) return;
    if (next.id === client.user.id) {
      if (previous.channelId === session.channelId && next.channelId !== session.channelId) {
        await leaveGuild(session.guildId);
      }
      return;
    }
    if (
      previous.channelId === session.channelId &&
      next.channelId !== session.channelId &&
      session.receiver
    ) {
      session.receiver.leaveParticipant(next.id);
    }
  }

  async function shutdown() {
    if (shutdownPromise) return shutdownPromise;
    shuttingDown = true;
    shutdownPromise = (async () => {
      if (loginPromise) {
        try {
          await loginPromise;
        } catch {
          // start() logs and reports the login failure; shutdown still releases the client.
        }
      }
      const guildIds = [...sessions.keys()];
      await Promise.all(guildIds.map((guildId) => leaveGuild(guildId)));
      client.off("interactionCreate", onInteraction);
      client.off("voiceStateUpdate", onVoiceStateUpdate);
      await destroyDiscordClient();
    })();
    return shutdownPromise;
  }

  function start() {
    if (started) return Promise.resolve();
    if (shuttingDown) return Promise.reject(new Error("Discord bot is shutting down"));
    if (loginPromise) return loginPromise;
    client.on("interactionCreate", onInteraction);
    client.on("voiceStateUpdate", onVoiceStateUpdate);
    loginPromise = client.login(env.DISCORD_TOKEN).then(() => {
      started = true;
    }).catch(async (error) => {
      client.off("interactionCreate", onInteraction);
      client.off("voiceStateUpdate", onVoiceStateUpdate);
      try {
        await destroyDiscordClient();
      } catch (cleanupError) {
        logger.error("Discord client cleanup after login failure", cleanupError);
      }
      throw error;
    });
    return loginPromise;
  }

  return {
    client,
    sessions,
    states,
    start,
    shutdown,
    handleInteraction: onInteraction,
    handleVoiceStateUpdate: onVoiceStateUpdate,
    joinGuild,
    leaveGuild,
  };
}

function listenForShutdownCommand(input, shutdown, logger = console) {
  const commands = createInterface({ input, crlfDelay: Infinity });
  let requested = false;
  commands.on("line", (line) => {
    if (line.trim() !== "shutdown" || requested) return;
    requested = true;
    Promise.resolve().then(shutdown).catch((error) => {
      logger.error("Discord shutdown command failed", error);
      process.exitCode = 1;
    });
  });
  return commands;
}

async function main() {
  const bot = createDiscordBot();
  let shuttingDown = false;
  let resolveShutdown;
  const stopped = new Promise((resolve) => {
    resolveShutdown = resolve;
  });
  const handleSignal = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    bot.shutdown().catch((error) => {
      console.error("Discord shutdown failed", error);
      process.exitCode = 1;
    }).finally(resolveShutdown);
  };
  const shutdownCommands = listenForShutdownCommand(process.stdin, handleSignal);
  process.on("SIGINT", handleSignal);
  process.on("SIGTERM", handleSignal);
  try {
    console.log(generateDependencyReport());
    await bot.start();
    console.log("Discord bot is online; use /join to start a voice session.");
    await stopped;
  } catch (error) {
    await bot.shutdown().catch((cleanupError) => console.error("Discord startup cleanup failed", cleanupError));
    throw error;
  } finally {
    shutdownCommands.close();
    process.off("SIGINT", handleSignal);
    process.off("SIGTERM", handleSignal);
  }
}

module.exports = { createDiscordBot, listenForShutdownCommand, main };
