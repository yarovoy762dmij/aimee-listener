const {
  ChannelType,
  PermissionFlagsBits,
  REST,
  Routes,
  SlashCommandBuilder,
} = require("discord.js");

function buildCommands() {
  return [
    new SlashCommandBuilder()
      .setName("join")
      .setDescription("Подключить бота к голосовому каналу")
      .setDefaultMemberPermissions(PermissionFlagsBits.ManageChannels)
      .addChannelOption((option) => option
        .setName("channel")
        .setDescription("Голосовой канал этого сервера")
        .addChannelTypes(ChannelType.GuildVoice)
        .setRequired(true)),
    new SlashCommandBuilder()
      .setName("leave")
      .setDescription("Отключить бота от голосового канала")
      .setDefaultMemberPermissions(PermissionFlagsBits.ManageChannels),
    new SlashCommandBuilder()
      .setName("status")
      .setDescription("Показать состояние голосовой сессии бота"),
  ];
}

async function deployCommands(env = process.env) {
  const missing = ["DISCORD_TOKEN", "DISCORD_CLIENT_ID"].filter((name) => !env[name]);
  if (missing.length > 0) {
    throw new Error(`Missing required Discord configuration: ${missing.join(", ")}`);
  }
  const rest = new REST({ version: "10" }).setToken(env.DISCORD_TOKEN);
  return rest.put(Routes.applicationCommands(env.DISCORD_CLIENT_ID), {
    body: buildCommands().map((command) => command.toJSON()),
  });
}

if (require.main === module) {
  deployCommands().then(
    () => console.log("Global Discord slash commands registered."),
    (error) => {
      console.error("Failed to register Discord slash commands:", error);
      process.exitCode = 1;
    },
  );
}

module.exports = { buildCommands, deployCommands };
