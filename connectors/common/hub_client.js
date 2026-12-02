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

  roomEnded() {
    this.sendJson({ type: "room_ended" });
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
}

module.exports = { HubClient };
