const { createInterface } = require("node:readline");

const DEFAULT_TIMEOUTS = Object.freeze({
  initialization: 5000,
  roomEnded: 5000,
  socketClose: 2500,
  contextClose: 3000,
  browserClose: 5000,
  emergency: 30000,
});
const SOCKET_CLOSE_OUTER_MARGIN_MS = 250;

function withTimeout(operation, timeoutMs, label) {
  let timer;
  const task = Promise.resolve().then(operation);
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${label} timed out after ${timeoutMs} ms`)), timeoutMs);
  });
  return Promise.race([task, timeout]).finally(() => clearTimeout(timer));
}

function createShutdown(resources, options = {}) {
  const limits = {
    initialization: options.initializationTimeoutMs || DEFAULT_TIMEOUTS.initialization,
    roomEnded: options.roomEndedTimeoutMs || DEFAULT_TIMEOUTS.roomEnded,
    socketClose: options.socketCloseTimeoutMs || DEFAULT_TIMEOUTS.socketClose,
    contextClose: options.contextCloseTimeoutMs || DEFAULT_TIMEOUTS.contextClose,
    browserClose: options.browserCloseTimeoutMs || DEFAULT_TIMEOUTS.browserClose,
    emergency: options.emergencyTimeoutMs || DEFAULT_TIMEOUTS.emergency,
  };
  limits.emergency = Math.max(limits.emergency, maximumGracefulShutdownMs(limits) + 5000);
  const onError = options.onError || ((label, error) => console.error(`${label} failed`, error));
  const onEmergencyTimeout = options.onEmergencyTimeout || (() => {});
  let shutdownPromise;

  return function shutdown() {
    if (shutdownPromise) return shutdownPromise;

    shutdownPromise = Promise.resolve().then(async () => {
      const errors = [];
      const emergencyTimer = setTimeout(onEmergencyTimeout, limits.emergency);
      const attempt = async (label, operation, timeoutMs) => {
        try {
          await withTimeout(operation, timeoutMs, label);
        } catch (error) {
          errors.push(error);
          onError(label, error);
        }
      };

      try {
        if (resources.pending && resources.pending.size > 0) {
          await attempt(
            "Browser initialization",
            () => Promise.allSettled([...resources.pending]),
            limits.initialization,
          );
        }
        if (resources.hub) {
          await attempt("Hub room_ended acknowledgement", () => resources.hub.roomEndedAndWait(), limits.roomEnded);
          await attempt(
            "Hub WebSocket close",
            () => resources.hub.closeAndWait(limits.socketClose),
            limits.socketClose + SOCKET_CLOSE_OUTER_MARGIN_MS,
          );
        }
        if (resources.page) {
          await attempt("Browser page close", () => resources.page.close(), limits.contextClose);
        }
        if (resources.context) {
          await attempt("Browser context close", () => resources.context.close(), limits.contextClose);
        }
        if (resources.browser) {
          await attempt("Browser close", () => resources.browser.close(), limits.browserClose);
        }
      } finally {
        clearTimeout(emergencyTimer);
      }

      if (errors.length > 0) {
        throw new AggregateError(errors, "Browser connector shutdown was incomplete");
      }
    });

    return shutdownPromise;
  };
}

function listenForShutdownCommand(input, shutdown, onError = (error) => console.error("Browser shutdown command failed", error)) {
  const commands = createInterface({ input, crlfDelay: Infinity });
  let requested = false;
  commands.on("line", (line) => {
    if (line.trim() !== "shutdown" || requested) return;
    requested = true;
    Promise.resolve().then(shutdown).catch(onError);
  });
  return commands;
}

function maximumGracefulShutdownMs(timeouts = DEFAULT_TIMEOUTS) {
  return timeouts.initialization +
    timeouts.roomEnded +
    timeouts.socketClose +
    SOCKET_CLOSE_OUTER_MARGIN_MS +
    timeouts.contextClose +
    timeouts.contextClose +
    timeouts.browserClose;
}

function registerUnexpectedExitHandlers({
  browser,
  page,
  shutdown,
  isShuttingDown,
  onUnexpectedClose = () => {},
  onError = (source, error) => console.error(`${source} shutdown failed`, error),
}) {
  const registrations = [];
  const register = (emitter, event, source) => {
    if (!emitter) return;
    const handler = () => {
      if (isShuttingDown()) return;
      onUnexpectedClose(source);
      try {
        Promise.resolve(shutdown()).catch((error) => onError(source, error));
      } catch (error) {
        onError(source, error);
      }
    };
    emitter.on(event, handler);
    registrations.push(() => emitter.off(event, handler));
  };

  register(browser, "disconnected", "browser disconnected");
  register(page, "close", "page closed");
  register(page, "crash", "page crashed");

  return () => registrations.forEach((remove) => remove());
}

module.exports = {
  createShutdown,
  DEFAULT_TIMEOUTS,
  listenForShutdownCommand,
  maximumGracefulShutdownMs,
  registerUnexpectedExitHandlers,
};
