const assert = require("node:assert/strict");
const { EventEmitter } = require("node:events");
const test = require("node:test");
const { HubClient } = require("./hub_client");

class FakeWebSocket extends EventEmitter {
  constructor() {
    super();
    this.readyState = 1;
    this.terminateCalls = 0;
  }

  send(frame) {
    const message = JSON.parse(frame);
    const acknowledgement = message.type === "participant_left"
      ? { type: "ack", for: "participant_left", participant: message.participant.id }
      : { type: "ack", for: "room_ended", room_id: message.room_id };
    queueMicrotask(() => this.emit("message", Buffer.from(JSON.stringify(acknowledgement))));
  }

  close() {
    this.readyState = 2;
    setImmediate(() => {
      this.readyState = 3;
      this.emit("close");
    });
  }

  terminate() {
    this.terminateCalls++;
    this.readyState = 3;
    setImmediate(() => this.emit("close"));
  }
}

test("HubClient waits for matching lifecycle acknowledgements and WebSocket close", async () => {
  const client = new HubClient({ url: "ws://unused", platform: "telemost", roomId: "room-1" });
  const ws = new FakeWebSocket();
  client.ws = ws;

  await client.participantLeftAndWait({ id: "track:1" });
  await client.roomEndedAndWait();
  await client.closeAndWait();

  assert.equal(ws.readyState, 3);
  assert.equal(ws.terminateCalls, 0);
});

test("HubClient rejects when a lifecycle acknowledgement is not received", async () => {
  const client = new HubClient({ url: "ws://unused", platform: "telemost", roomId: "room-1" });
  const ws = new FakeWebSocket();
  ws.send = () => {};
  client.ws = ws;

  await assert.rejects(client.roomEndedAndWait(10), /acknowledgement timed out/);
});
