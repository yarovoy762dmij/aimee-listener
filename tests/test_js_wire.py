"""Совместимость кадра Node-коннектора с hub.wire. Node не обязателен для остальных тестов."""
from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

from hub.wire import decode_frame

ROOT = Path(__file__).resolve().parents[1]
JS = r"""
const { encodeFrame, audioHeader } = require('./connectors/common/wire.js');
const pcm = Buffer.alloc(640);
const h = audioHeader({
  platform: 'discord', roomId: 'c1',
  participant: { id: 'u1', name: 'Аня', id_source: 'platform_user_id' },
  tCaptureMs: 1, seq: 0, samples: 320,
});
process.stdout.write(encodeFrame(h, pcm));
"""


@unittest.skipUnless(shutil.which("node"), "node не установлен")
class JsWireTest(unittest.TestCase):
    def test_python_hub_decodes_node_frame(self):
        p = subprocess.run(["node", "-e", JS], cwd=ROOT, capture_output=True, check=True)
        header, pcm = decode_frame(p.stdout)
        self.assertEqual(header["platform"], "discord")
        self.assertEqual(header["participant"]["id"], "u1")
        self.assertEqual(header["participant"]["name"], "Аня")
        self.assertEqual(len(pcm), 640)
        self.assertEqual(header["audio"]["samples"], 320)
