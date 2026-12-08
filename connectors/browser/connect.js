// Отдельный Chromium заходит на страницу встречи. Вы входите руками (гость / учётка).
// Скрипт перехватывает входящие WebRTC-аудиодорожки и шлёт каждую в хаб как отдельного участника.
// Имя человека платформа гостю часто не отдаёт: id_source=track_index, имя = короткий id трека.
// Если сервер микширует всех в один трек, в хабе будет один «участник» — это ограничение площадки.
//
//   cd connectors/browser && npm install && npx playwright install chromium
//   хаб уже запущен
//   node connect.js --platform telemost --url https://telemost.yandex.ru/j/...
//   node connect.js --platform mtslink --url https://...
//   PROBE_CHANNEL=chrome node connect.js ...   # если встроенный Chromium площадка не пускает
const { chromium } = require("playwright");
const { HubClient } = require("../common/hub_client");
const mtsLinkConnector = require("./mtslink/init");
const telemostConnector = require("./telemost/init");
const {
  createShutdown,
  listenForShutdownCommand,
  registerUnexpectedExitHandlers,
} = require("./shutdown");

function arg(name, def) {
  const i = process.argv.indexOf(`--${name}`);
  if (i >= 0 && process.argv[i + 1]) return process.argv[i + 1];
  return def;
}

const platform = arg("platform");
const url = arg("url");
const hubUrl = arg("hub", process.env.HUB_URL || "ws://127.0.0.1:8765");
const roomId = url ? arg("room", url.replace(/^https?:\/\//, "").slice(0, 120)) : undefined;
if (!["telemost", "mtslink"].includes(platform) || !url) {
  console.error("Нужны --platform telemost|mtslink и --url <ссылка на встречу>");
  process.exitCode = 1;
} else {
  void main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
  });
}

async function main() {
  const resources = { hub: null, browser: null, context: null, page: null, pending: new Set() };
  const known = new Set();
  const lifecycleHandlerCleanups = [];
  let shuttingDown = false;
  let shutdownComplete = false;
  let shutdownPromise = null;
  let resolveShutdownWait;
  const shutdownResources = createShutdown(resources, {
    onEmergencyTimeout: () => {
      console.error("Browser connector cleanup timed out; forcing process exit");
      process.exit(1);
    },
  });

  const shutdown = () => {
    shuttingDown = true;
    if (!shutdownPromise) {
      shutdownPromise = shutdownResources().finally(() => {
        shutdownComplete = true;
      });
      shutdownPromise.then(
        () => resolveShutdownWait && resolveShutdownWait(),
        () => resolveShutdownWait && resolveShutdownWait(),
      );
    }
    return shutdownPromise;
  };
  const handleSignal = () => {
    void shutdown().catch((error) => {
      console.error("Browser connector shutdown failed", error);
      process.exitCode = 1;
    });
  };
  const shutdownCommands = listenForShutdownCommand(process.stdin, handleSignal);
  const trackResource = (key, creation) => {
    const pending = Promise.resolve(creation).then(async (resource) => {
      resources[key] = resource;
      if (shuttingDown && shutdownComplete && resource && typeof resource.close === "function") {
        const lateCleanupTimer = setTimeout(() => {
          console.error("Late browser resource cleanup timed out; forcing process exit");
          process.exit(1);
        }, 10000);
        try {
          await resource.close();
        } finally {
          clearTimeout(lateCleanupTimer);
        }
      }
      return resource;
    });
    resources.pending.add(pending);
    pending.then(
      () => resources.pending.delete(pending),
      () => resources.pending.delete(pending),
    );
    return pending;
  };
  const watchUnexpectedExit = ({ browser, page }) => {
    lifecycleHandlerCleanups.push(registerUnexpectedExitHandlers({
      browser,
      page,
      shutdown,
      isShuttingDown: () => shuttingDown,
      onUnexpectedClose: (source) => {
        console.error(`Unexpected ${source}; starting graceful shutdown`);
        process.exitCode = 1;
      },
      onError: (source, error) => {
        console.error(`${source} shutdown failed`, error);
        process.exitCode = 1;
      },
    }));
  };

  process.on("SIGINT", handleSignal);
  process.on("SIGTERM", handleSignal);

  try {
    resources.hub = new HubClient({ url: hubUrl, platform, roomId });
    const hubConnection = resources.hub.connect();
    resources.pending.add(hubConnection);
    try {
      await hubConnection;
    } finally {
      resources.pending.delete(hubConnection);
    }
    if (shuttingDown) return;
    resources.hub.status("bot_connecting");
    console.log("хаб:", hubUrl, "платформа:", platform);

    await trackResource("browser", chromium.launch({
      headless: false,
      channel: process.env.PROBE_CHANNEL || undefined,
      handleSIGINT: false,
      handleSIGTERM: false,
      args: ["--autoplay-policy=no-user-gesture-required"],
    }));
    watchUnexpectedExit({ browser: resources.browser });
    if (shuttingDown) return;
    await trackResource("context", resources.browser.newContext());
    if (shuttingDown) return;
    const page = await trackResource("page", resources.context.newPage());
    if (shuttingDown) return;
    watchUnexpectedExit({ page });

    const pageInit = platform === "mtslink" ? mtsLinkConnector.init : telemostConnector.init;
    await page.exposeFunction("__onTrack", (trackId) => {
      if (shuttingDown || known.has(trackId)) return;
      known.add(trackId);
      const participant = {
        id: `track:${trackId}`,
        name: `дорожка ${trackId.slice(0, 8)}`,
        id_source: "track_index",
      };
      resources.hub.participantJoined(participant);
      console.log("входящий аудиотрек:", trackId);
    });

    await page.exposeFunction("__onTrackEnded", async (trackId) => {
      if (shuttingDown || !known.delete(trackId)) return;
      const participant = {
        id: `track:${trackId}`,
        name: `дорожка ${trackId.slice(0, 8)}`,
        id_source: "track_index",
      };
      await resources.hub.participantLeftAndWait(participant);
      console.log("аудиотрек завершён:", trackId);
    });

    await page.exposeFunction("__onPcm", (trackId, samples, tCaptureMs) => {
      if (shuttingDown || !known.has(trackId)) return;
      const pcm = Buffer.alloc(samples.length * 2);
      for (let i = 0; i < samples.length; i++) pcm.writeInt16LE(samples[i], i * 2);
      const participant = {
        id: `track:${trackId}`,
        name: `дорожка ${trackId.slice(0, 8)}`,
        id_source: "track_index",
      };
      if (Number.isFinite(tCaptureMs)) {
        resources.hub.sendPcm(participant, pcm, tCaptureMs);
      } else {
        resources.hub.sendPcm(participant, pcm);
      }
    });

    await page.exposeFunction("__onStats", (record) => {
      console.log("статистика трека:", JSON.stringify(record));
    });

    await page.addInitScript(pageInit);
    await page.goto(url);
    if (shuttingDown) return;
    console.log("Войдите во встречу в открытом окне. Микрофон бота: «Блокировать». Команда shutdown или Ctrl+C — выход.\n");

    await new Promise((resolve) => {
      resolveShutdownWait = resolve;
      if (shuttingDown) resolve();
    });
  } catch (error) {
    if (!shuttingDown) {
      console.error(error);
      process.exitCode = 1;
    }
  } finally {
    lifecycleHandlerCleanups.forEach((cleanup) => cleanup());
    try {
      await shutdown();
    } catch (error) {
      console.error("Browser connector cleanup failed", error);
      process.exitCode = 1;
    } finally {
      process.off("SIGINT", handleSignal);
      process.off("SIGTERM", handleSignal);
      shutdownCommands.close();
    }
  }
}
