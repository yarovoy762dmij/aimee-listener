// Бот входит в голосовой канал Discord (DAVE обязателен) и шлёт PCM 16 кГц моно в хаб.
// Приём с DAVE в @discordjs/voice не подтверждён на живом сервере: это первый рабочий коннектор, не гарантия.
//
//   cd connectors/discord && npm install
//   скопируйте .env.example → .env (токен не в чат и не в git)
//   хаб уже запущен: python -m hub ...
//   npm run deploy-commands (один раз), затем npm start
const { EndBehaviorType } = require("@discordjs/voice");
const prism = require("prism-media");
const { stereo48kToMono16k, splitFrames } = require("../common/resample");

const MAX_PENDING_PCM_FRAMES = 100;
const SUBSCRIPTION_CLOSE_TIMEOUT_MS = 2000;
const SUBSCRIPTION_CLOSE_POLL_MS = 25;

async function resolveParticipant(client, guild, userId, participantCache = new Map(), shouldCache = () => true) {
  let p = participantCache.get(userId);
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
  if (shouldCache()) participantCache.set(userId, p);
  return p;
}

function attachReceiver(conn, hub, client, guild, participantCache = new Map()) {
  const leftover48 = new Map();
  const leftover16 = new Map();
  const joined = new Set();
  const activePipelines = new Map();
  let closed = false;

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
    const participant = pipeline?.participant || participantCache.get(userId);

    if (pipeline) cleanupPipeline(userId, pipeline, true);
    else {
      leftover48.delete(userId);
      leftover16.delete(userId);
    }

    if (wasJoined && participant) hub.participantLeft(participant);
    if (participant && participantCache.get(userId) === participant) participantCache.delete(userId);
    return wasJoined;
  };

  conn.receiver.speaking.on("start", (userId) => {
    if (closed || userId === client.user.id) return;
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
      participantCache,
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

  const close = () => {
    if (closed) return;
    closed = true;
    for (const userId of new Set([...joined, ...activePipelines.keys()])) {
      leaveParticipant(userId);
    }
    participantCache.clear();
  };

  return { joined, activePipelines, leftover48, leftover16, leaveParticipant, close };
}

module.exports = {
  attachReceiver,
  resolveParticipant,
};

// bot.js imports attachReceiver from this module, so exports must exist before startup loads bot.js.
if (require.main === module) {
  require("./bot").main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}
