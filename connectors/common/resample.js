/** Discord отдаёт Opus → PCM 48 кГц стерео. Хаб принимает только 16 кГц моно s16le, кадры по 20 мс (640 байт). */
const FRAME_SAMPLES = 320; // 20 мс при 16 кГц
const FRAME_BYTES = FRAME_SAMPLES * 2;

function stereo48kToMono16k(pcm48stereo, leftover = Buffer.alloc(0)) {
  const src = leftover.length ? Buffer.concat([leftover, pcm48stereo]) : pcm48stereo;
  // 1 моно-сэмпл 16 кГц = среднее 3 стерео-фреймов 48 кГц (L+R)/2
  const stereoFrames = Math.floor(src.length / 4);
  const groups = Math.floor(stereoFrames / 3);
  const used = groups * 3 * 4;
  const out = Buffer.alloc(groups * 2);
  for (let g = 0; g < groups; g++) {
    let acc = 0;
    for (let k = 0; k < 3; k++) {
      const o = (g * 3 + k) * 4;
      const l = src.readInt16LE(o);
      const r = src.readInt16LE(o + 2);
      acc += (l + r) / 2;
    }
    const v = Math.round(acc / 3);
    out.writeInt16LE(Math.max(-32768, Math.min(32767, v)), g * 2);
  }
  return { pcm16: out, leftover: src.subarray(used) };
}

function splitFrames(pcm16, leftover = Buffer.alloc(0)) {
  const src = leftover.length ? Buffer.concat([leftover, pcm16]) : pcm16;
  const n = Math.floor(src.length / FRAME_BYTES);
  const frames = [];
  for (let i = 0; i < n; i++) frames.push(src.subarray(i * FRAME_BYTES, (i + 1) * FRAME_BYTES));
  return { frames, leftover: src.subarray(n * FRAME_BYTES) };
}

module.exports = { FRAME_SAMPLES, FRAME_BYTES, stereo48kToMono16k, splitFrames };
