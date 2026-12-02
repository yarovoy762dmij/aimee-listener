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

if (!DISCORD_TOKEN || !GUILD_ID || !VOICE_CHANNEL_ID) {
  console.error("Нужны DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID в окружении или .env");
  process.exit(1);
}

const participants = new Map(); // userId -> { id, name, id_source }

async function resolveParticipant(client, guild, userId) {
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
  participants.set(userId, p);
  return p;
}

function attachReceiver(conn, hub, client, guild) {
  const leftover48 = new Map();
  const leftover16 = new Map();
  const joined = new Set();

  conn.receiver.speaking.on("start", async (userId) => {
    if (userId === client.user.id) return;
    const participant = await resolveParticipant(client, guild, userId);
    if (!joined.has(userId)) {
      hub.participantJoined(participant);
      joined.add(userId);
      console.log("говорит:", participant.name, participant.id);
    }
    const opus = conn.receiver.subscribe(userId, {
      end: { behavior: EndBehaviorType.AfterSilence, duration: 1000 },
    });
    const dec = new prism.opus.Decoder({ rate: 48000, channels: 2, frameSize: 960 });
    opus.on("error", (e) => console.error("opus", userId, e.message));
    dec.on("error", (e) => console.error("decode", userId, e.message));
    opus.pipe(dec);
    dec.on("data", (chunk) => {
      const a = stereo48kToMono16k(chunk, leftover48.get(userId));
      leftover48.set(userId, a.leftover);
      const b = splitFrames(a.pcm16, leftover16.get(userId));
      leftover16.set(userId, b.leftover);
      const t0 = Date.now() - b.frames.length * 20;
      b.frames.forEach((frame, i) => hub.sendPcm(participant, frame, t0 + i * 20));
    });
  });

  return joined;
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
    const joined = attachReceiver(conn, hub, client, guild);
    console.log("бот в канале, микрофон выключен, слушаем");

    client.on("voiceStateUpdate", (prev, next) => {
      if (next.guild.id !== GUILD_ID) return;
      const id = next.id;
      if (id === client.user.id) return;
      const wasHere = prev.channelId === VOICE_CHANNEL_ID;
      const isHere = next.channelId === VOICE_CHANNEL_ID;
      if (wasHere && !isHere && joined.has(id)) {
        const p = participants.get(id);
        if (p) hub.participantLeft(p);
        joined.delete(id);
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

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
