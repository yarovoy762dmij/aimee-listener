const assert = require("assert");
const { stereo48kToMono16k, splitFrames, FRAME_BYTES } = require("./resample");

function stereoFrame(l, r) {
  const b = Buffer.alloc(4);
  b.writeInt16LE(l, 0);
  b.writeInt16LE(r, 2);
  return b;
}

const three = Buffer.concat([stereoFrame(3000, 1000), stereoFrame(3000, 1000), stereoFrame(3000, 1000)]);
const { pcm16, leftover } = stereo48kToMono16k(three);
assert.equal(leftover.length, 0);
assert.equal(pcm16.length, 2);
assert.equal(pcm16.readInt16LE(0), 2000);

const padded = Buffer.alloc(FRAME_BYTES + 10);
padded.fill(1);
const s = splitFrames(padded);
assert.equal(s.frames.length, 1);
assert.equal(s.frames[0].length, FRAME_BYTES);
assert.equal(s.leftover.length, 10);
console.log("resample.test.js ok");
