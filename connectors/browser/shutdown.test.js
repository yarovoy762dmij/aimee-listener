const assert = require("node:assert/strict");
const { EventEmitter, once } = require("node:events");
const { Readable } = require("node:stream");
const test = require("node:test");
const {
  createShutdown,
  DEFAULT_TIMEOUTS,
  listenForShutdownCommand,
  maximumGracefulShutdownMs,
  registerUnexpectedExitHandlers,
} = require("./shutdown");

test("emergency timeout exceeds the maximum graceful shutdown budget by five seconds", () => {
  assert.ok(
    DEFAULT_TIMEOUTS.emergency >= maximumGracefulShutdownMs() + 5000,
    "emergency timeout must leave cleanup time after every stage timeout",
  );
});

test("browser shutdown command runs once and EOF does not trigger shutdown", async () => {
  let shutdownCalls = 0;
  let resolveShutdown;
  const shutdownRequested = new Promise((resolve) => { resolveShutdown = resolve; });
  const commands = listenForShutdownCommand(
    Readable.from(["shutdown\n", "shutdown\n"]),
    () => {
      shutdownCalls++;
      resolveShutdown();
    },
    (error) => { throw error; },
  );
  await once(commands, "close");
  await shutdownRequested;
  assert.equal(shutdownCalls, 1);

  const eofCommands = listenForShutdownCommand(Readable.from([]), () => { shutdownCalls++; });
  await once(eofCommands, "close");
  assert.equal(shutdownCalls, 1);
});

test("unexpected page and browser exits trigger shutdown only once", () => {
  for (const [target, event, expectedReason] of [
    ["page", "close", "page closed"],
    ["page", "crash", "page crashed"],
    ["browser", "disconnected", "browser disconnected"],
  ]) {
    const browser = new EventEmitter();
    const page = new EventEmitter();
    const reasons = [];
    let shuttingDown = false;
    let shutdownCalls = 0;
    const removeHandlers = registerUnexpectedExitHandlers({
      browser,
      page,
      isShuttingDown: () => shuttingDown,
      onUnexpectedClose: (reason) => reasons.push(reason),
      shutdown: () => {
        shutdownCalls++;
        shuttingDown = true;
        return Promise.resolve();
      },
    });

    (target === "page" ? page : browser).emit(event);
    assert.deepEqual(reasons, [expectedReason]);
    assert.equal(shutdownCalls, 1);
    removeHandlers();
    assert.equal(page.listenerCount("close"), 0);
    assert.equal(page.listenerCount("crash"), 0);
    assert.equal(browser.listenerCount("disconnected"), 0);
  }
});

test("page or browser closure during shutdown does not restart cleanup", () => {
  const browser = new EventEmitter();
  const page = new EventEmitter();
  let shutdownCalls = 0;
  const removeHandlers = registerUnexpectedExitHandlers({
    browser,
    page,
    isShuttingDown: () => true,
    shutdown: () => { shutdownCalls++; },
  });

  page.emit("close");
  page.emit("crash");
  browser.emit("disconnected");

  assert.equal(shutdownCalls, 0);
  removeHandlers();
});

test("browser shutdown is idempotent and waits for ACK before closing resources", async () => {
  const calls = [];
  const resources = {
    pending: new Set(),
    hub: {
      async roomEndedAndWait() {
        await new Promise((resolve) => setTimeout(resolve, 10));
        calls.push("room_ended");
      },
      async closeAndWait() {
        calls.push("websocket");
      },
    },
    page: { async close() { calls.push("page"); } },
    context: { async close() { calls.push("context"); } },
    browser: { async close() { calls.push("browser"); } },
  };
  const shutdown = createShutdown(resources, { emergencyTimeoutMs: 1000 });

  const first = shutdown();
  const second = shutdown();
  assert.strictEqual(second, first);
  await Promise.all([first, second]);

  assert.deepEqual(calls, ["room_ended", "websocket", "page", "context", "browser"]);
});

test("browser shutdown waits for startup operations before closing the Hub", async () => {
  const calls = [];
  let finishInitialization;
  const initialization = new Promise((resolve) => { finishInitialization = resolve; });
  const resources = {
    pending: new Set([initialization]),
    hub: {
      async roomEndedAndWait() { calls.push("room_ended"); },
      async closeAndWait() { calls.push("websocket"); },
    },
  };
  const shutdown = createShutdown(resources, { emergencyTimeoutMs: 1000 });

  const pendingShutdown = shutdown();
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual(calls, []);
  finishInitialization();
  await pendingShutdown;
  assert.deepEqual(calls, ["room_ended", "websocket"]);
});

test("browser shutdown continues cleanup when the Hub acknowledgement fails", async () => {
  const calls = [];
  const errors = [];
  const resources = {
    pending: new Set(),
    hub: {
      async roomEndedAndWait() {
        throw new Error("ack unavailable");
      },
      async closeAndWait() {
        calls.push("websocket");
      },
    },
    context: { async close() { calls.push("context"); } },
    browser: { async close() { calls.push("browser"); } },
  };
  const shutdown = createShutdown(resources, {
    roomEndedTimeoutMs: 100,
    socketCloseTimeoutMs: 100,
    contextCloseTimeoutMs: 100,
    browserCloseTimeoutMs: 100,
    emergencyTimeoutMs: 1000,
    onError: (label) => errors.push(label),
  });

  await assert.rejects(shutdown(), /shutdown was incomplete/);

  assert.deepEqual(errors, ["Hub room_ended acknowledgement"]);
  assert.deepEqual(calls, ["websocket", "context", "browser"]);
});
