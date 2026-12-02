/** Кадр хаба: uint32 BE (длина JSON) + JSON UTF-8 + PCM s16le. Совпадает с hub/wire.py. */
function encodeFrame(header, pcm) {
  const h = Buffer.from(JSON.stringify(header), "utf8");
  const len = Buffer.alloc(4);
  len.writeUInt32BE(h.length);
  return Buffer.concat([len, h, pcm]);
}

function audioHeader({ platform, roomId, participant, tCaptureMs, seq, samples }) {
  return {
    v: 1,
    platform,
    room_id: roomId,
    participant,
    t_capture_ms: tCaptureMs,
    seq,
    audio: { encoding: "pcm_s16le", rate: 16000, channels: 1, samples },
  };
}

module.exports = { encodeFrame, audioHeader };
