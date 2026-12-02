// Discord spike (этап 0б): бот заходит в голосовой канал и пишет звук каждого говорящего в отдельный файл.
// НЕ ЗАПУСКАЛСЯ против настоящего Discord (из моей среды доступа к Discord нет): это заготовка для вашей проверки.
// Запуск:
//   cd spikes/discord_recv && npm install
//   cp .env.example .env   # впишите DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID. Токен не в чат и не в git.
//   node --env-file=.env recv.js
// Результат: папка out/ с файлами <userId>.pcm (48 кГц, стерео, s16le) и сводкой в консоли каждые 10 с.
// Прослушать:  ffmpeg -f s16le -ar 48000 -ac 2 -i out/<userId>.pcm out/<userId>.wav
const { Client, GatewayIntentBits } = require('discord.js');
const { joinVoiceChannel, EndBehaviorType, VoiceConnectionStatus, entersState, generateDependencyReport } = require('@discordjs/voice');
const prism = require('prism-media');
const fs = require('fs');

const { DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID } = process.env;
if (!DISCORD_TOKEN || !GUILD_ID || !VOICE_CHANNEL_ID) { console.error('Нужны DISCORD_TOKEN, GUILD_ID, VOICE_CHANNEL_ID'); process.exit(1); }
console.log(generateDependencyReport());
fs.mkdirSync('out', { recursive: true });

const stats = new Map();        // userId -> { packets, bytes, decodeErrors, started }
const bump = (id, k, n = 1) => { const s = stats.get(id) || { packets: 0, bytes: 0, decodeErrors: 0, started: 0 }; s[k] += n; stats.set(id, s); };

const client = new Client({ intents: [GatewayIntentBits.Guilds, GatewayIntentBits.GuildVoiceStates] });
client.once('clientReady', async () => {
  const guild = await client.guilds.fetch(GUILD_ID);
  const conn = joinVoiceChannel({ channelId: VOICE_CHANNEL_ID, guildId: GUILD_ID, adapterCreator: guild.voiceAdapterCreator,
    selfDeaf: false, selfMute: true, daveEncryption: true });          // слушаем, не говорим; DAVE включён
  conn.on('stateChange', (a, b) => console.log('состояние:', a.status, '->', b.status, b.closeCode ? `код ${b.closeCode}` : ''));
  conn.on('error', e => console.log('ошибка соединения:', e.message));
  try { await entersState(conn, VoiceConnectionStatus.Ready, 30_000); } catch { console.error('Не удалось войти в Ready за 30 с (сеть, блокировка, код 4017?)'); process.exit(2); }
  console.log('Бот в канале. Говорите.');

  conn.receiver.speaking.on('start', userId => {
    bump(userId, 'started');
    const opus = conn.receiver.subscribe(userId, { end: { behavior: EndBehaviorType.AfterSilence, duration: 1000 } });
    const dec = new prism.opus.Decoder({ rate: 48000, channels: 2, frameSize: 960 });
    const file = fs.createWriteStream(`out/${userId}.pcm`, { flags: 'a' });
    opus.on('data', c => bump(userId, 'packets'));
    dec.on('data', c => bump(userId, 'bytes', c.length));
    dec.on('error', () => bump(userId, 'decodeErrors'));
    opus.on('error', () => bump(userId, 'decodeErrors'));
    opus.pipe(dec).pipe(file);
  });

  setInterval(() => {
    for (const [id, s] of stats) console.log(`${id}: фраз=${s.started} пакетов=${s.packets} секунд_звука=${(s.bytes / 192000).toFixed(1)} ошибок=${s.decodeErrors}`);
  }, 10_000);
});
client.login(DISCORD_TOKEN);
