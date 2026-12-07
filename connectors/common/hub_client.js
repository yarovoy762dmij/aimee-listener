const { WebSocket } = require("ws");
const { encodeFrame, audioHeader } = require("./wire");

class HubClient {
  constructor({ url, platform, roomId }) {
    this.url = url;
    this.platform = platform;
    this.roomId = roomId;
    this.ws = null;
    this._seq = new Map();
  }

  connect() {
    return new Promise((resolve, reject) => {
      const ws = new WebSocket(this.url);
      this.ws = ws;
      ws.once("open", resolve);
      ws.once("error", reject);
    });
  }

  _common() {
    return { v: 1, platform: this.platform, room_id: this.roomId };
  }

  sendJson(obj) {
    this.ws.send(JSON.stringify({ ...this._common(), ...obj }));
  }

  participantJoined(participant) {
    this.sendJson({ type: "participant_joined", participant });
  }

  participantLeft(participant) {
    this.sendJson({ type: "participant_left", participant });
  }

  participantLeftAndWait(participant, timeoutMs = 5000) {
    return this._sendAndWaitForAck(
      { type: "participant_left", participant },
      (message) => message.for === "participant_left" && message.participant === participant.id,
      timeoutMs,
    );
  }

  roomEnded() {
    this.sendJson({ type: "room_ended" });
  }

  roomEndedAndWait(timeoutMs = 5000) {
    return this._sendAndWaitForAck(
      { type: "room_ended" },
      (message) => message.for === "room_ended" && message.room_id === this.roomId,
      timeoutMs,
    );
  }

  status(event, detail) {
    this.sendJson({ type: "status", event, detail });
  }

  nextSeq(id) {
    const n = this._seq.get(id) || 0;
    this._seq.set(id, n + 1);
    return n;
  }

  sendPcm(participant, pcm, tCaptureMs = Date.now()) {
    const samples = pcm.length / 2;
    const seq = this.nextSeq(participant.id);
    const header = audioHeader({
      platform: this.platform,
      roomId: this.roomId,
      participant,
      tCaptureMs,
      seq,
      samples,
    });
    this.ws.send(encodeFrame(header, pcm));
  }

  close() {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) this.ws.close();
  }

  closeAndWait(timeoutMs = 2000) {
    const ws = this.ws;
    if (!ws || ws.readyState === WebSocket.CLOSED) return Promise.resolve();

    return new Promise((resolve, reject) => {
      let timer;
      const cleanup = () => {
        clearTimeout(timer);
        ws.off("close", onClose);
      };
      const onClose = () => {
        cleanup();
        resolve();
      };

      ws.once("close", onClose);
      timer = setTimeout(() => {
        cleanup();
        ws.terminate();
        reject(new Error(`Hub WebSocket did not close within ${timeoutMs} ms`));
      }, timeoutMs);

      if (ws.readyState === WebSocket.CONNECTING) {
        ws.terminate();
      } else if (ws.readyState === WebSocket.OPEN) {
        ws.close();
      }
    });
  }

  _sendAndWaitForAck(message, matches, timeoutMs) {
    const ws = this.ws;
    if (!ws || ws.readyState !== WebSocket.OPEN) {
      return Promise.reject(new Error("Hub WebSocket is not open"));
    }

    return new Promise((resolve, reject) => {
      let timer;
      const cleanup = () => {
        clearTimeout(timer);
        ws.off("message", onMessage);
        ws.off("close", onClose);
        ws.off("error", onError);
      };
      const onMessage = (data) => {
        let response;
        try {
          response = JSON.parse(data.toString());
        } catch {
          return;
        }
        if (response.type === "ack" && matches(response)) {
          cleanup();
          resolve(response);
        }
      };
      const onClose = () => {
        cleanup();
        reject(new Error("Hub WebSocket closed before acknowledgement"));
      };
      const onError = (error) => {
        cleanup();
        reject(error);
      };

      ws.on("message", onMessage);
      ws.once("close", onClose);
      ws.once("error", onError);
      timer = setTimeout(() => {
        cleanup();
        reject(new Error(`Hub acknowledgement timed out after ${timeoutMs} ms`));
      }, timeoutMs);

      try {
        this.sendJson(message);
      } catch (error) {
        cleanup();
        reject(error);
      }
    });
  }
}

module.exports = { HubClient };
