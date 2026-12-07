// Бот входит в голосовой канал Discord (DAVE обязателен) и шлёт PCM 16 кГц моно в хаб.
// Приём с DAVE в @discordjs/voice не подтверждён на живом сервере: это первый рабочий коннектор, не гарантия.
//
//   cd connectors/discord && npm install
//   скопируйте .env.example → .env (токен не в чат и не в git)
//   хаб уже запущен: python -m hub ...
//   node --env-file=.env connect.js
const { Client, GatewayIntentBits } = require("discord.js");
const {
  joinVoiceChannel,
  EndBehaviorType,
  VoiceConnectionStatus,
  entersState,
  generateDependencyReport,
} = require("@discordjs/voice");
const prism = require("prism-media");
const { HubClient } = require("../common/hub_client");
const { stereo48kToMono16k, splitFrames } = require("../common/resample");

const { DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID } = process.env;
const HUB_URL = process.env.HUB_URL || "ws://127.0.0.1:8765";
const ROOM_ID = process.env.ROOM_ID || VOICE_CHANNEL_ID;
const MAX_PENDING_PCM_FRAMES = 100;
const SUBSCRIPTION_CLOSE_TIMEOUT_MS = 2000;
const SUBSCRIPTION_CLOSE_POLL_MS = 25;

if (require.main === module) {
  if (!DISCORD_TOKEN || !GUILD_ID || !VOICE_CHANNEL_ID) {
    console.error("Нужны DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID в окружении или .env");
    process.exit(1);
  }
  main().catch((e) => {
    console.error(e);
    process.exit(1);
  });
}

const participants = new Map(); // userId -> { id, name, id_source }

async function resolveParticipant(client, guild, userId, shouldCache = () => true) {
  let p = participants.get(userId);
  if (p) return p;
  let name = userId;
  try {
    const member = await guild.members.fetch(userId);
    name = member.displayName || member.user.username;
  } catch {
    try {
      const user = await client.users.fetch(userId);
      name = user.username;
    } catch {
      /* оставляем id */
    }
  }
  p = { id: userId, name, id_source: "platform_user_id" };
  if (shouldCache()) participants.set(userId, p);
  return p;
}

function attachReceiver(conn, hub, client, guild) {
  const leftover48 = new Map();
  const leftover16 = new Map();
  const joined = new Set();
  const activePipelines = new Map();

  const isCurrentPipeline = (userId, pipeline) =>
    !pipeline.closed && activePipelines.get(userId) === pipeline;
  const isInVoiceChannel = (userId) =>
    guild.voiceStates?.cache?.get(userId)?.channelId === conn.joinConfig?.channelId;
  const waitForStreamClose = (userId, stream, pipeline, requireRemoval = false) =>
    new Promise((resolve) => {
      const isClosedOrRemoved = () =>
        !isCurrentPipeline(userId, pipeline) ||
        !isInVoiceChannel(userId) ||
        (requireRemoval
          ? conn.receiver.subscriptions?.get(userId) !== stream
          : stream.closed === true || conn.receiver.subscriptions?.get(userId) !== stream);
      if (isClosedOrRemoved()) return resolve(true);

      let timeout;
      let poll;
      const finish = () => {
        clearTimeout(timeout);
        clearInterval(poll);
        stream.removeListener("close", check);
        stream.removeListener("error", check);
        resolve(isClosedOrRemoved());
      };
      const check = () => {
        if (isClosedOrRemoved()) finish();
      };

      stream.on("close", check);
      stream.on("error", check);
      poll = setInterval(check, SUBSCRIPTION_CLOSE_POLL_MS);
      timeout = setTimeout(finish, SUBSCRIPTION_CLOSE_TIMEOUT_MS);
      check();
    });

  const cleanupPipeline = (userId, pipeline, destroyStreams = false) => {
    const isCurrent = activePipelines.get(userId) === pipeline;
    if (!pipeline.closed) {
      pipeline.closed = true;
      if (isCurrent) {
        activePipelines.delete(userId);
        leftover48.delete(userId);
        leftover16.delete(userId);
      }
      pipeline.pendingFrames.length = 0;
    }

    if (destroyStreams) {
      if (pipeline.opus && pipeline.dec && typeof pipeline.opus.unpipe === "function") {
        pipeline.opus.unpipe(pipeline.dec);
      }
      if (pipeline.opus && !pipeline.opus.destroyed && typeof pipeline.opus.destroy === "function") {
        pipeline.opus.destroy();
      }
      if (pipeline.dec && !pipeline.dec.destroyed && typeof pipeline.dec.destroy === "function") {
        pipeline.dec.destroy();
      }
    }
  };

  const leaveParticipant = (userId) => {
    const pipeline = activePipelines.get(userId);
    const wasJoined = joined.delete(userId);
    const participant = pipeline?.participant || participants.get(userId);

    if (pipeline) cleanupPipeline(userId, pipeline, true);
    else {
      leftover48.delete(userId);
      leftover16.delete(userId);
    }

    if (wasJoined && participant) hub.participantLeft(participant);
    if (participant && participants.get(userId) === participant) participants.delete(userId);
    return wasJoined;
  };

  conn.receiver.speaking.on("start", (userId) => {
    if (userId === client.user.id) return;
    if (activePipelines.has(userId)) return;

    const pipeline = {
      closed: false,
      participant: null,
      opus: null,
      dec: null,
      sourceEnded: false,
      subscriptionReady: false,
      pendingFrames: [],
      droppedPendingFrames: 0,
    };
    activePipelines.set(userId, pipeline);

    const activatePipeline = () => {
      if (!isCurrentPipeline(userId, pipeline) || !pipeline.participant || !pipeline.subscriptionReady) return;

      if (!joined.has(userId)) {
        hub.participantJoined(pipeline.participant);
        joined.add(userId);
        console.log("говорит:", pipeline.participant.name, pipeline.participant.id);
      }

      if (pipeline.droppedPendingFrames > 0) {
        console.warn(
          "буфер PCM переполнен, отброшено кадров:",
          pipeline.droppedPendingFrames,
          pipeline.participant.id,
        );
        pipeline.droppedPendingFrames = 0;
      }
      for (const queued of pipeline.pendingFrames.splice(0)) {
        if (isCurrentPipeline(userId, pipeline)) {
          hub.sendPcm(pipeline.participant, queued.frame, queued.tCaptureMs);
        }
      }
    };

    const processPcm = (chunk) => {
      if (!isCurrentPipeline(userId, pipeline)) return;
      const a = stereo48kToMono16k(chunk, leftover48.get(userId));
      leftover48.set(userId, a.leftover);
      const b = splitFrames(a.pcm16, leftover16.get(userId));
      leftover16.set(userId, b.leftover);
      const t0 = Date.now() - b.frames.length * 20;

      b.frames.forEach((frame, i) => {
        if (!isCurrentPipeline(userId, pipeline)) return;
        const tCaptureMs = t0 + i * 20;
        if (!pipeline.participant || !pipeline.subscriptionReady) {
          if (pipeline.pendingFrames.length === MAX_PENDING_PCM_FRAMES) {
            pipeline.pendingFrames.shift();
            pipeline.droppedPendingFrames += 1;
          }
          pipeline.pendingFrames.push({ frame, tCaptureMs });
          return;
        }
        hub.sendPcm(pipeline.participant, frame, tCaptureMs);
      });
    };

    const attachStream = (opus) => {
      if (!isCurrentPipeline(userId, pipeline) || !isInVoiceChannel(userId)) {
        cleanupPipeline(userId, pipeline, true);
        return;
      }

      const dec = new prism.opus.Decoder({ rate: 48000, channels: 2, frameSize: 960 });
      pipeline.opus = opus;
      pipeline.dec = dec;

      opus.on("error", (e) => {
        console.error("opus", userId, e.message);
        cleanupPipeline(userId, pipeline, true);
      });
      dec.on("error", (e) => {
        console.error("decode", userId, e.message);
        cleanupPipeline(userId, pipeline, true);
      });
      opus.once("end", () => {
        pipeline.sourceEnded = true;
      });
      opus.once("close", () => {
        if (!pipeline.sourceEnded) cleanupPipeline(userId, pipeline, true);
      });
      dec.once("end", () => cleanupPipeline(userId, pipeline));
      dec.once("close", () => cleanupPipeline(userId, pipeline, true));
      dec.on("data", processPcm);

      pipeline.subscriptionReady = true;
      activatePipeline();
      opus.pipe(dec);
    };

    const subscribe = () =>
      conn.receiver.subscribe(userId, {
        end: { behavior: EndBehaviorType.AfterSilence, duration: 1000 },
      });
    const isUsableStream = (stream) => !stream.destroyed && !stream.closed && !stream.readableEnded;
    const waitForOldStream = (stream, requireRemoval = false) => {
      waitForStreamClose(userId, stream, pipeline, requireRemoval)
        .then((closed) => {
          if (!isCurrentPipeline(userId, pipeline) || !isInVoiceChannel(userId)) {
            cleanupPipeline(userId, pipeline, true);
            return;
          }
          if (!closed) {
            console.error("не дождался закрытия предыдущей аудиоподписки:", userId);
            cleanupPipeline(userId, pipeline);
            return;
          }

          const replacement = subscribe();
          if (isUsableStream(replacement)) {
            attachStream(replacement);
          } else if (conn.receiver.subscriptions?.get(userId) === replacement && !requireRemoval) {
            waitForOldStream(replacement, true);
          } else {
            console.error("не удалось создать новую аудиоподписку:", userId);
            cleanupPipeline(userId, pipeline, true);
          }
        })
        .catch((e) => {
          console.error("ошибка ожидания закрытия аудиоподписки:", userId, e.message);
          cleanupPipeline(userId, pipeline);
        });
    };

    try {
      const opus = subscribe();
      if (isUsableStream(opus)) {
        attachStream(opus);
      } else if (conn.receiver.subscriptions?.get(userId) === opus) {
        waitForOldStream(opus);
      } else {
        const replacement = subscribe();
        if (isUsableStream(replacement)) attachStream(replacement);
        else {
          console.error("не удалось создать аудиоподписку:", userId);
          cleanupPipeline(userId, pipeline, true);
          return;
        }
      }
    } catch (e) {
      cleanupPipeline(userId, pipeline, true);
      console.error("ошибка создания аудиоподписки:", userId, e.message);
      return;
    }

    resolveParticipant(
      client,
      guild,
      userId,
      () => isCurrentPipeline(userId, pipeline) && isInVoiceChannel(userId),
    )
      .then((participant) => {
        if (!isCurrentPipeline(userId, pipeline) || !isInVoiceChannel(userId)) {
          cleanupPipeline(userId, pipeline, true);
          return;
        }
        pipeline.participant = participant;
        activatePipeline();
      })
      .catch((e) => {
        cleanupPipeline(userId, pipeline, true);
        console.error("ошибка получения данных участника:", userId, e.message);
      });
  });

  return { joined, activePipelines, leftover48, leftover16, leaveParticipant };
}

async function main() {
  console.log(generateDependencyReport());
  const hub = new HubClient({ url: HUB_URL, platform: "discord", roomId: ROOM_ID });
  await hub.connect();
  hub.status("bot_connecting");
  console.log("хаб:", HUB_URL);

  const client = new Client({
    intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildVoiceStates],
  });

  client.once("clientReady", async () => {
    const guild = await client.guilds.fetch(GUILD_ID);
    const conn = joinVoiceChannel({
      channelId: VOICE_CHANNEL_ID,
      guildId: GUILD_ID,
      adapterCreator: guild.voiceAdapterCreator,
      selfDeaf: false,
      selfMute: true,
      daveEncryption: true,
    });
    conn.on("stateChange", (a, b) => {
      console.log("голос:", a.status, "->", b.status, b.closeCode ? `код ${b.closeCode}` : "");
      if (b.closeCode === 4017) console.error("4017: клиент без DAVE, Discord закрыл соединение");
    });
    conn.on("error", (e) => console.error("ошибка голоса:", e.message));
    try {
      await entersState(conn, VoiceConnectionStatus.Ready, 30_000);
    } catch {
      console.error("Не удалось войти в Ready за 30 с (сеть, VPN, код 4017?)");
      process.exit(2);
    }
    hub.status("bot_in_call");
    const receiver = attachReceiver(conn, hub, client, guild);
    console.log("бот в канале, микрофон выключен, слушаем");

    client.on("voiceStateUpdate", (prev, next) => {
      if (next.guild.id !== GUILD_ID) return;
      const id = next.id;
      if (id === client.user.id) return;
      const wasHere = prev.channelId === VOICE_CHANNEL_ID;
      const isHere = next.channelId === VOICE_CHANNEL_ID;
      if (wasHere && !isHere) {
        receiver.leaveParticipant(id);
        console.log("вышел:", id);
      }
    });

    const shutdown = async () => {
      hub.roomEnded();
      conn.destroy();
      hub.close();
      await client.destroy();
      process.exit(0);
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
  });

  await client.login(DISCORD_TOKEN);
}

module.exports = {
  attachReceiver,
  resolveParticipant,
  participants,
};
