"""Тесты хаба на локальном моке Deepgram. Запуск: python -m unittest discover -s tests -v

Тесты не обращаются к интернету и ничего не говорят о качестве настоящего ASR; они проверяют логику хаба:
протокол, раздельные потоки участников, политику открытия соединений, KeepAlive, пропуски, обрывы.
"""
from __future__ import annotations

import asyncio
import io
import json
import math
import os
import sys
import tempfile
import threading
import time
import unittest
import wave
from array import array
from unittest.mock import patch

from jsonschema import Draft202012Validator

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from urllib.parse import parse_qs, urlparse

from websockets.asyncio.client import connect  # noqa: E402

from hub.asr.deepgram import DeepgramSession  # noqa: E402
from hub.config import Config  # noqa: E402
from hub import __main__ as hub_main  # noqa: E402
from hub.server import Hub  # noqa: E402
from hub.session import segment_words_by_speaker  # noqa: E402
from hub.sinks import JsonlSink, ListSink  # noqa: E402
from hub.vad import EnergyVad, rms_s16le  # noqa: E402
from hub.wire import ProtocolError, decode_frame, encode_frame  # noqa: E402
from tools.mock_deepgram import MockDeepgram  # noqa: E402
from connectors.file_replay import load_pcm  # noqa: E402

FRAME_MS = 20
FRAME_SAMPLES = 320


class StdinShutdownTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_command_stops_hub_and_closes_sink(self):
        class FakeHub:
            def __init__(self, cfg, sink):
                self.stopped = False
                self.port = getattr(cfg, "port", 0)

            async def start(self):
                pass

            async def stop(self):
                self.stopped = True

        class FakeSink:
            def __init__(self):
                self.closed = False

            def close(self):
                self.closed = True

        hub = FakeHub(None, None)
        sink = FakeSink()
        with patch.object(hub_main, "Hub", return_value=hub), patch.object(
            hub_main, "MultiSink", return_value=sink
        ):
            await hub_main.amain(
                Config(out_path=None, print_transcripts=False),
                stdin=io.StringIO("shutdown\n"),
            )

        self.assertTrue(hub.stopped)
        self.assertTrue(sink.closed)

    async def test_stdin_eof_does_not_stop_hub(self):
        class EofInput:
            def __init__(self):
                self.read = threading.Event()

            def readline(self):
                self.read.set()
                return ""

        class FakeHub:
            def __init__(self, cfg, sink):
                self.stopped = False
                self.port = getattr(cfg, "port", 0)

            async def start(self):
                pass

            async def stop(self):
                self.stopped = True

        sink = type("FakeSink", (), {"close": lambda self: None})()
        hub = FakeHub(None, sink)
        stdin = EofInput()
        with patch.object(hub_main, "Hub", return_value=hub), patch.object(
            hub_main, "MultiSink", return_value=sink
        ):
            task = asyncio.create_task(
                hub_main.amain(Config(out_path=None, print_transcripts=False), stdin=stdin)
            )
            eof_read = await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(None, stdin.read.wait, 1),
                timeout=2,
            )
            self.assertTrue(eof_read)
            self.assertFalse(task.done())
            self.assertFalse(hub.stopped)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task


def tone(ms: int, freq: float = 300.0, amp: int = 6000, phase0: int = 0) -> bytes:
    n = ms * 16
    a = array("h", (int(amp * math.sin(2 * math.pi * freq * (phase0 + i) / 16000)) for i in range(n)))
    return a.tobytes()


def silence(ms: int) -> bytes:
    return b"\x00" * (ms * 32)


def header(pid: str, name: str, t_ms: int, seq: int, room: str = "r1", platform: str = "file", id_source: str = "display_name") -> dict:
    return {
        "v": 1, "platform": platform, "room_id": room,
        "participant": {"id": pid, "name": name, "id_source": id_source},
        "t_capture_ms": t_ms, "seq": seq,
        "audio": {"encoding": "pcm_s16le", "rate": 16000, "channels": 1, "samples": FRAME_SAMPLES},
    }


class Client:
    """Минимальный коннектор для тестов."""

    def __init__(self, ws):
        self.ws = ws
        self.acks: dict[str, asyncio.Future] = {}
        self.errors: list[dict] = []
        self.task = asyncio.create_task(self._read())

    async def _read(self):
        try:
            async for msg in self.ws:
                m = json.loads(msg)
                if m.get("type") == "ack":
                    f = self.acks.get(m.get("participant") or m.get("room_id"))
                    if f and not f.done():
                        f.set_result(True)
                elif m.get("type") == "error":
                    self.errors.append(m)
        except Exception:
            pass

    async def feed(self, pid, name, parts, base_ms, speed=8.0, seq0=0, id_source="display_name"):
        """parts: список ("pcm", bytes) или ("pause", virtual_ms, wall_s). Возвращает (следующий t_ms, следующий seq)."""
        t, seq = base_ms, seq0
        for part in parts:
            if part[0] == "pause":
                t += part[1]
                await asyncio.sleep(part[2])
                continue
            pcm = part[1]
            for i in range(len(pcm) // 640):
                await self.ws.send(encode_frame(header(pid, name, t, seq, id_source=id_source), pcm[i * 640 : (i + 1) * 640]))
                t += FRAME_MS
                seq += 1
                await asyncio.sleep(FRAME_MS / 1000 / speed)
        return t, seq

    async def leave(self, pid, name="x", timeout=8.0):
        fut = asyncio.get_running_loop().create_future()
        self.acks[pid] = fut
        await self.ws.send(json.dumps({"v": 1, "type": "participant_left", "platform": "file", "room_id": "r1",
                                       "participant": {"id": pid, "name": name, "id_source": "display_name"}}))
        await asyncio.wait_for(fut, timeout)

    async def room_end(self, timeout=8.0):
        fut = asyncio.get_running_loop().create_future()
        self.acks["r1"] = fut
        await self.ws.send(json.dumps({"v": 1, "type": "room_ended", "platform": "file", "room_id": "r1"}))
        await asyncio.wait_for(fut, timeout)


class Base(unittest.IsolatedAsyncioTestCase):
    mock_kwargs: dict = {}
    cfg_kwargs: dict = {}
    key = "k"

    async def asyncSetUp(self):
        self.mock = MockDeepgram(**{"idle_timeout": 10.0, "segment_s": 1.0, **self.mock_kwargs})
        await self.mock.start()
        self.sink = ListSink()
        cfg = Config(
            host="127.0.0.1", port=0, asr_url=f"ws://127.0.0.1:{self.mock.port}/v1/listen", asr_key=self.key,
            out_path=None, print_transcripts=False, housekeeping_s=0.1, finalize_timeout_s=1.0, close_timeout_s=1.0,
            open_timeout_s=2.0, backoff_base_s=0.1, backoff_max_s=0.4, **self.cfg_kwargs,
        )
        self.hub = Hub(cfg, self.sink)
        await self.hub.start()
        self.clients: list[Client] = []

    async def asyncTearDown(self):
        for c in self.clients:
            try:
                await c.ws.close()
            except Exception:
                pass
            c.task.cancel()
        await self.hub.stop()
        await self.mock.stop()

    async def client(self) -> Client:
        c = Client(await connect(f"ws://127.0.0.1:{self.hub.port}", max_size=None))
        self.clients.append(c)
        return c

    def transcripts(self, pid=None):
        return [e for e in self.sink.events if e["type"] == "transcript" and (pid is None or e["participant"]["id"] == pid)]

    def lifecycle(self, event, pid=None):
        return [e for e in self.sink.events if e["type"] == "lifecycle" and e["event"] == event
                and (pid is None or (e.get("participant") or {}).get("id") == pid)]


class UnitTests(unittest.TestCase):
    def test_file_replay_reads_native_pcm_wav_without_ffmpeg(self):
        pcm = tone(20)
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "speaker.wav")
            with wave.open(path, "wb") as wav:
                wav.setnchannels(1)
                wav.setsampwidth(2)
                wav.setframerate(16000)
                wav.writeframes(pcm)
            self.assertEqual(load_pcm(path), pcm)

    def test_wire_roundtrip(self):
        h = header("a", "Аня", 1000, 0)
        pcm = tone(20)
        h2, pcm2 = decode_frame(encode_frame(h, pcm))
        self.assertEqual(h, h2)
        self.assertEqual(pcm, pcm2)

    def test_wire_rejects_bad_frames(self):
        good = header("a", "Аня", 1000, 0)
        pcm = tone(20)
        cases = {
            "короткий": b"\x00\x00",
            "версия": encode_frame({**good, "v": 2}, pcm),
            "платформа": encode_frame({**good, "platform": "zoom"}, pcm),
            "частота": encode_frame({**good, "audio": {**good["audio"], "rate": 48000}}, pcm),
            "длина pcm": encode_frame(good, pcm[:-2]),
            "нет participant.id": encode_frame({**good, "participant": {"id_source": "display_name"}}, pcm),
            "id_source": encode_frame({**good, "participant": {"id": "a", "id_source": "magic"}}, pcm),
        }
        for name, data in cases.items():
            with self.subTest(name), self.assertRaises(ProtocolError):
                decode_frame(data)

    def test_vad(self):
        vad = EnergyVad(250, 400, 40)
        self.assertGreater(rms_s16le(tone(20)), 3000)
        self.assertEqual(rms_s16le(silence(20)), 0)
        self.assertFalse(vad.update(silence(20)))
        self.assertFalse(vad.update(tone(20)))       # меньше min_speech_ms
        self.assertTrue(vad.update(tone(20)))        # накопилось 40 мс
        for _ in range(15):                          # 300 мс тишины: ещё в пределах hangover
            vad.update(silence(20))
        self.assertTrue(vad.speaking)
        for _ in range(10):
            vad.update(silence(20))
        self.assertFalse(vad.speaking)


class TwoParticipants(Base):
    async def test_attribution_and_protocol_with_asr(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await asyncio.gather(
            c.feed("file:a", "Аня", [("pcm", tone(3000, 300))], base),
            c.feed("file:b", "Борис", [("pcm", tone(3000, 500))], base + 500),
        )
        await asyncio.gather(c.leave("file:a"), c.leave("file:b"))

        self.assertEqual(len(self.mock.connections), 2, "по одному соединению на участника")
        for conn in self.mock.connections:
            self.assertEqual(conn.auth, "Token k")
            self.assertEqual(conn.query["model"], "nova-3")
            self.assertEqual(conn.query["language"], "ru")
            self.assertEqual(conn.query["encoding"], "linear16")
            self.assertEqual(conn.query["sample_rate"], "16000")
            self.assertEqual(conn.query["channels"], "1")
            self.assertTrue(conn.close_stream, "поток закрыт корректно через CloseStream")
            self.assertGreaterEqual(conn.finalizes, 1)
        for pid, off in (("file:a", 0), ("file:b", 500)):
            ts = self.transcripts(pid)
            self.assertGreaterEqual(len(ts), 2, pid)
            self.assertTrue(all(t["is_final"] for t in ts))
            self.assertTrue(all(t["participant"]["id"] == pid for t in ts))
            starts = [t["start_ms"] for t in ts]
            self.assertEqual(starts, sorted(starts))
            self.assertAlmostEqual(starts[0], base + off, delta=600)  # t0 = время первого кадра (с учётом preroll)
            self.assertTrue(all(t["end_ms"] > t["start_ms"] for t in ts))
        self.assertNotEqual({t["stream_id"] for t in self.transcripts("file:a")}, {t["stream_id"] for t in self.transcripts("file:b")})
        self.assertEqual(len(self.lifecycle("participant_left")), 2)

    async def test_names_not_in_asr_query(self):
        c = await self.client()
        await c.feed("file:a", "Секретное Имя", [("pcm", tone(1000))], int(time.time() * 1000))
        await c.leave("file:a")
        for conn in self.mock.connections:
            self.assertNotIn("Секретное", json.dumps(conn.query, ensure_ascii=False))


class OnSpeechPolicy(Base):
    cfg_kwargs = {"policy": "on_speech", "idle_close_s": 0.3}

    async def test_silent_participant_never_opens_asr(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await asyncio.gather(
            c.feed("file:quiet", "Тихий", [("pcm", silence(2000))], base),
            c.feed("file:loud", "Громкий", [("pcm", silence(300) + tone(1500))], base),
        )
        await asyncio.gather(c.leave("file:quiet"), c.leave("file:loud"))
        self.assertEqual(len(self.mock.connections), 1)
        self.assertEqual(len(self.lifecycle("asr_opened", "file:quiet")), 0)
        self.assertEqual(len(self.lifecycle("asr_opened", "file:loud")), 1)
        self.assertEqual(self.transcripts("file:quiet"), [])

    async def test_preroll_keeps_start_of_speech(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await c.feed("file:a", "А", [("pcm", silence(2000) + tone(1500))], base)
        await c.leave("file:a")
        first = self.transcripts("file:a")[0]
        # поток открыт на речи (t=2000 мс), но t0 отодвинут на preroll (<= 500 мс) назад
        self.assertLess(first["start_ms"], base + 2000)
        self.assertGreaterEqual(first["start_ms"], base + 2000 - 600)

    async def test_idle_close_after_silence_keeps_participant(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await c.feed("file:a", "А", [("pcm", tone(800) + silence(1500))], base, speed=1.0)
        self.assertEqual(len(self.lifecycle("asr_closed", "file:a")), 1, "поток закрыт по простою, пока участник ещё в звонке")
        self.assertEqual(len(self.lifecycle("participant_left", "file:a")), 0)
        await c.leave("file:a")


class KeepAliveAndGaps(Base):
    mock_kwargs = {"idle_timeout": 1.0}
    cfg_kwargs = {"policy": "always", "keepalive_s": 0.3}

    async def test_keepalive_prevents_idle_timeout_and_gap_is_filled(self):
        c = await self.client()
        base = int(time.time() * 1000)
        # Discord-подобная тишина: 2,5 с без пакетов; в потоке время захвата прыгает вперёд
        t, seq = await c.feed("file:a", "А", [("pcm", tone(500)), ("pause", 2500, 2.5)], base, speed=2.0)
        await c.feed("file:a", "А", [("pcm", tone(500))], t, speed=2.0, seq0=seq)
        await c.leave("file:a")
        self.assertEqual(len(self.mock.connections), 1, "соединение не пересоздавалось")
        conn = self.mock.connections[0]
        self.assertNotEqual(conn.ended_by, "idle_timeout")
        self.assertGreaterEqual(conn.keepalives, 4)
        # 0,5 + 2,5 (заполнено нулями) + 0,5 с звука
        self.assertGreaterEqual(conn.bytes_in, int(3.4 * 32000))
        self.assertLessEqual(conn.bytes_in, int(3.7 * 32000))
        ts = self.transcripts("file:a")
        self.assertTrue(ts)
        self.assertGreater(ts[-1]["end_ms"], base + 3000, "время после пропуска не уехало")

    async def test_long_gap_restarts_stream_with_new_t0(self):
        c = await self.client()
        base = int(time.time() * 1000)
        t, seq = await c.feed("file:a", "А", [("pcm", tone(1200)), ("pause", 6000, 0.2)], base)
        await c.feed("file:a", "А", [("pcm", tone(1200))], t, seq0=seq)
        await c.leave("file:a")
        self.assertEqual(len(self.mock.connections), 2)
        ts = self.transcripts("file:a")
        late = [x for x in ts if x["start_ms"] >= base + 7000]
        self.assertTrue(late, "реплики после длинного пропуска получили время после пропуска")
        self.assertEqual(len({x["stream_id"] for x in ts}), 2)


class Resilience(Base):
    cfg_kwargs = {"policy": "always"}
    mock_kwargs = {"drop_after_bytes": 32000}

    async def test_reconnect_after_asr_drop(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await c.feed("file:a", "А", [("pcm", tone(4000))], base, speed=2.0)
        await c.leave("file:a")
        self.assertGreaterEqual(len(self.mock.connections), 2)
        self.assertEqual(self.mock.connections[0].ended_by, "dropped")
        self.assertGreaterEqual(len(self.lifecycle("asr_reconnecting", "file:a")), 1)
        ts = self.transcripts("file:a")
        self.assertTrue(ts)
        self.assertGreaterEqual(len({x["stream_id"] for x in ts}), 1)
        self.assertTrue(self.mock.connections[-1].close_stream)

    async def test_connector_disconnect_cleans_up(self):
        c = await self.client()
        await c.feed("file:a", "А", [("pcm", tone(600))], int(time.time() * 1000))
        await c.ws.close()
        for _ in range(50):
            if self.lifecycle("participant_left", "file:a"):
                break
            await asyncio.sleep(0.1)
        self.assertEqual(len(self.lifecycle("participant_left", "file:a")), 1)
        self.assertEqual(self.hub.streams, {})


class LifecycleTests(Base):
    cfg_kwargs = {"policy": "always"}

    async def test_joined_without_audio_then_left_does_not_open_asr(self):
        c = await self.client()
        await c.ws.send(json.dumps({
            "v": 1, "type": "participant_joined", "platform": "file", "room_id": "r1",
            "participant": {"id": "file:empty", "name": "Пустой", "id_source": "display_name"},
        }))
        await asyncio.sleep(0.05)

        self.assertIn(("file", "r1", "file:empty"), self.hub.streams)
        self.assertEqual(self.mock.connections, [])
        await c.leave("file:empty", "Пустой")

        self.assertNotIn(("file", "r1", "file:empty"), self.hub.streams)
        self.assertEqual(self.mock.connections, [])
        self.assertEqual(len(self.lifecycle("participant_left", "file:empty")), 1)

    async def test_room_ended_closes_all_active_asr_sessions(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await asyncio.gather(
            c.feed("file:a", "А", [("pcm", tone(500))], base, speed=2.0),
            c.feed("file:b", "Б", [("pcm", tone(500, 500))], base + 500, speed=2.0),
        )
        self.assertEqual(len(self.mock.connections), 2)

        await c.room_end()

        self.assertEqual(self.hub.streams, {})
        self.assertTrue(all(connection.close_stream for connection in self.mock.connections))
        self.assertEqual(len(self.lifecycle("room_ended")), 1)

    async def test_hub_stop_closes_active_asr_session(self):
        c = await self.client()
        await c.feed("file:a", "А", [("pcm", tone(500))], int(time.time() * 1000), speed=2.0)
        self.assertEqual(len(self.mock.connections), 1)

        await self.hub.stop()

        self.assertEqual(self.hub.streams, {})
        self.assertTrue(self.mock.connections[0].close_stream)

    async def test_always_opens_and_closes_asr_for_silent_audio_track(self):
        c = await self.client()
        await c.feed("file:silent", "Тихий", [("pcm", silence(20))], int(time.time() * 1000))
        await c.leave("file:silent", "Тихий")

        self.assertEqual(len(self.mock.connections), 1)
        self.assertTrue(self.mock.connections[0].close_stream)
        self.assertEqual(len(self.lifecycle("asr_opened", "file:silent")), 1)


class FatalAuth(Base):
    key = "wrong"
    mock_kwargs = {"require_key": "right"}
    cfg_kwargs = {"policy": "always"}

    async def test_bad_key_is_fatal_and_not_retried(self):
        c = await self.client()
        await c.feed("file:a", "А", [("pcm", tone(1500))], int(time.time() * 1000), speed=2.0)
        await c.leave("file:a")
        self.assertEqual(len(self.lifecycle("asr_unavailable", "file:a")), 1)
        self.assertEqual(self.transcripts(), [])
        self.assertEqual(len(self.mock.connections), 0, "соединение не установлено, повторов нет")


class Protocol(Base):
    async def test_bad_messages_do_not_break_connection(self):
        c = await self.client()
        await c.ws.send(b"\x00\x00\x00")
        await c.ws.send("не json")
        await c.ws.send(json.dumps({"v": 1, "type": "weird", "platform": "file", "room_id": "r"}))
        await asyncio.sleep(0.3)
        self.assertEqual(len(c.errors), 3)
        await c.feed("file:a", "А", [("pcm", tone(200))], int(time.time() * 1000))
        await c.leave("file:a")
        self.assertEqual(len(self.lifecycle("participant_left", "file:a")), 1)

    async def test_status_events_are_forwarded(self):
        c = await self.client()
        await c.ws.send(json.dumps({"v": 1, "type": "status", "event": "bot_waiting_room", "platform": "telemost", "room_id": "r"}))
        await asyncio.sleep(0.2)
        ev = self.lifecycle("bot_waiting_room")
        self.assertEqual(len(ev), 1)
        self.assertEqual(ev[0]["platform"], "telemost")


class DiarizationUnitTests(unittest.TestCase):
    def test_from_env_accepts_supported_models(self):
        for model in ("latest", "v1"):
            with self.subTest(model=model), patch.dict(os.environ, {"DEEPGRAM_DIARIZE_MODEL": model}):
                self.assertEqual(Config.from_env().diarize_model, model)

    def test_from_env_disables_diarization_for_empty_value(self):
        with patch.dict(os.environ, {"DEEPGRAM_DIARIZE_MODEL": ""}):
            self.assertIsNone(Config.from_env().diarize_model)

    def test_supported_diarize_models_and_rejects_unsupported_model(self):
        for model in ("latest", "v1"):
            with self.subTest(model=model):
                cfg = Config(asr_url="ws://localhost/v1/listen", asr_key="k", diarize_model=model)
                cfg.validate()
                query = parse_qs(urlparse(DeepgramSession(cfg, lambda r: None)._url()).query)
                self.assertEqual(query["diarize_model"], [model])

        for cfg in (
            Config(asr_url="ws://localhost/v1/listen", asr_key="k", diarize_model="v2"),
            Config(asr_url="ws://localhost/v1/listen", asr_key="k", asr_extra={"diarize_model": "v2"}),
        ):
            with self.subTest(cfg=cfg):
                with self.assertRaisesRegex(ValueError, "diarize_model"):
                    cfg.validate()
                with self.assertRaisesRegex(ValueError, "diarize_model"):
                    DeepgramSession(cfg, lambda r: None)._url()

    def test_deepgram_url_with_and_without_diarize_model(self):
        cfg_off = Config(asr_key="k")
        url_off = DeepgramSession(cfg_off, lambda r: None)._url()
        q_off = parse_qs(urlparse(url_off).query)
        self.assertNotIn("diarize_model", q_off)
        self.assertNotIn("diarize", q_off)

        cfg_on = Config(asr_key="k", diarize_model="latest")
        url_on = DeepgramSession(cfg_on, lambda r: None)._url()
        q_on = parse_qs(urlparse(url_on).query)
        self.assertEqual(q_on["diarize_model"], ["latest"])
        self.assertNotIn("diarize", q_on)

    def test_query_validation_rejects_both_conflict_sources_and_model_override(self):
        conflicting_configs = (
            Config(
                asr_url="ws://localhost/v1/listen",
                asr_key="k",
                diarize_model="latest",
                asr_extra={"diarize": "true"},
            ),
            Config(
                asr_url="ws://localhost/v1/listen",
                asr_key="k",
                asr_extra={"diarize": "true", "diarize_model": "latest"},
            ),
            Config(
                asr_url="ws://localhost/v1/listen",
                asr_key="k",
                diarize_model="latest",
                asr_extra={"diarize_model": "v1"},
            ),
        )
        for cfg in conflicting_configs:
            with self.subTest(cfg=cfg):
                with self.assertRaisesRegex(ValueError, "diarize"):
                    cfg.validate()
                with self.assertRaisesRegex(ValueError, "diarize"):
                    DeepgramSession(cfg, lambda r: None)._url()

    def test_handle_results_with_multiple_speakers_and_without_speaker(self):
        results = []
        sess = DeepgramSession(Config(asr_key="k", diarize_model="latest"), results.append)

        sess._handle_results(
            {
                "type": "Results",
                "is_final": True,
                "speech_final": True,
                "start": 1.0,
                "duration": 2.0,
                "channel": {
                    "alternatives": [
                        {
                            "transcript": "привет всем здравствуйте как дела",
                            "confidence": 0.94,
                            "words": [
                                {"word": "привет", "start": 1.0, "end": 1.3, "confidence": 0.95, "speaker": 0},
                                {"word": "всем", "start": 1.35, "end": 1.6, "confidence": 0.93, "speaker": 0},
                                {"word": "здравствуйте", "start": 1.7, "end": 2.2, "confidence": 0.97, "speaker": 1},
                                {"word": "как", "start": 2.3, "end": 2.5, "confidence": 0.91, "speaker": 0},
                                {"word": "дела", "start": 2.55, "end": 2.9, "confidence": 0.92, "speaker": 0},
                            ],
                        }
                    ]
                },
            }
        )
        self.assertEqual(len(results), 1)
        self.assertEqual(len(results[0].words), 5)
        self.assertEqual([w["speaker"] for w in results[0].words], [0, 0, 1, 0, 0])

        sess._handle_results(
            {
                "type": "Results",
                "is_final": True,
                "speech_final": True,
                "start": 3.0,
                "duration": 0.8,
                "channel": {
                    "alternatives": [
                        {
                            "transcript": "тишина",
                            "confidence": 0.8,
                            "words": [{"word": "тишина", "start": 3.0, "end": 3.8, "confidence": 0.8}],
                        }
                    ]
                },
            }
        )
        self.assertEqual(len(results), 2)
        self.assertIsNone(results[1].words[0]["speaker"])

    def test_segment_words_by_speaker_does_not_merge_non_adjacent(self):
        words = [
            {"word": "привет", "start": 1.0, "end": 1.3, "confidence": 0.95, "speaker": 0},
            {"word": "всем", "start": 1.35, "end": 1.6, "confidence": 0.93, "speaker": 0},
            {"word": "здравствуйте", "start": 1.7, "end": 2.2, "confidence": 0.97, "speaker": 1},
            {"word": "как", "start": 2.3, "end": 2.5, "confidence": 0.91, "speaker": 0},
            {"word": "дела", "start": 2.55, "end": 2.9, "confidence": 0.92, "speaker": 0},
        ]
        segs = segment_words_by_speaker(words, t0_ms=10000)
        self.assertEqual(len(segs), 3)
        self.assertEqual(segs[0], {"speaker": 0, "text": "привет всем", "start_ms": 11000, "end_ms": 11600})
        self.assertEqual(segs[1], {"speaker": 1, "text": "здравствуйте", "start_ms": 11700, "end_ms": 12200})
        self.assertEqual(segs[2], {"speaker": 0, "text": "как дела", "start_ms": 12300, "end_ms": 12900})


class DiarizationIntegration(Base):
    cfg_kwargs = {"diarize_model": "latest", "interim": True}
    mock_kwargs = {"segment_s": 3.0}

    def validate_transcripts(self, events):
        schema_path = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "contract",
            "transcript.schema.json",
        )
        with open(schema_path, encoding="utf-8") as schema_file:
            schema = json.load(schema_file)
        Draft202012Validator.check_schema(schema)
        validator = Draft202012Validator(schema)
        for event in events:
            validator.validate(event)

    async def test_diarization_preserves_words_segments_and_participant_id_in_jsonl(self):
        c = await self.client()
        base = int(time.time() * 1000)
        with tempfile.TemporaryDirectory() as directory:
            jsonl_path = os.path.join(directory, "diarized.jsonl")
            jsink = JsonlSink(jsonl_path)
            orig_emit = self.sink.emit
            self.sink.emit = lambda ev: (orig_emit(ev), jsink.emit(ev))
            try:
                await c.feed("telemost:track_0", "дорожка 0", [("pcm", tone(2500, 350))], base, id_source="track_index")
                await c.leave("telemost:track_0", name="дорожка 0")
            finally:
                jsink.close()

            with open(jsonl_path, encoding="utf-8") as f:
                lines = [json.loads(line) for line in f if line.strip()]

        self.assertEqual(self.mock.connections[0].query.get("diarize_model"), "latest")
        ts = [e for e in lines if e["type"] == "transcript"]
        self.assertGreaterEqual(len(ts), 1)
        self.assertTrue(any(not ev["is_final"] for ev in ts), "есть interim результат")
        self.assertTrue(any(ev["is_final"] for ev in ts), "есть final результат")
        for ev in ts:
            self.assertEqual(ev["participant"]["id"], "telemost:track_0")
            self.assertIn("words", ev)
            self.assertIn("segments", ev)
            self.assertTrue(all(w["speaker"] in (0, 1) for w in ev["words"]))
            self.assertGreaterEqual(len(ev["segments"]), 2)
            self.assertNotEqual(ev["segments"][0]["speaker"], ev["segments"][1]["speaker"])
            self.assertEqual(ev.get("diarize_info"), {"model_uuid": "mock-diarizer-uuid-v1", "arch": "v1"})
            for w in ev["words"]:
                self.assertEqual({"word", "start", "end", "confidence", "speaker"} <= set(w), True)
        self.validate_transcripts(ts)

        closed = [e for e in lines if e["type"] == "lifecycle" and e["event"] == "asr_closed"]
        self.assertEqual(len(closed), 1)
        self.assertEqual(closed[0]["detail"].get("diarize_info"), {"model_uuid": "mock-diarizer-uuid-v1", "arch": "v1"})

    async def test_diarization_warning_when_diarize_info_missing(self):
        self.mock.simulate_missing_diarizer = True
        c = await self.client()
        base = int(time.time() * 1000)
        await c.feed("telemost:track_0", "дорожка 0", [("pcm", tone(1500, 350))], base, id_source="track_index")
        await c.leave("telemost:track_0", name="дорожка 0")

        ts = self.transcripts("telemost:track_0")
        self.assertGreaterEqual(len(ts), 1)
        for ev in ts:
            self.assertIsNone(ev.get("diarize_info"))
            self.assertEqual(ev.get("diarize_warning"), "diarize_info_missing: diarizer did not run")
        self.validate_transcripts(ts)

        closed = self.lifecycle("asr_closed", "telemost:track_0")
        self.assertEqual(len(closed), 1)
        self.assertIsNone(closed[0]["detail"].get("diarize_info"))
        self.assertEqual(closed[0]["detail"].get("diarize_warning"), "diarize_info_missing: diarizer did not run")


class DiarizationDisabledBackwardCompat(Base):
    async def test_disabled_diarization_keeps_legacy_event_shape(self):
        c = await self.client()
        base = int(time.time() * 1000)
        await c.feed("file:a", "Аня", [("pcm", tone(1500, 300))], base)
        await c.leave("file:a")
        self.assertNotIn("diarize_model", self.mock.connections[0].query)
        ts = self.transcripts("file:a")
        self.assertGreaterEqual(len(ts), 1)
        for ev in ts:
            self.assertNotIn("words", ev)
            self.assertNotIn("segments", ev)


if __name__ == "__main__":
    unittest.main()
