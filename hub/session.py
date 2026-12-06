"""Поток одного участника: очередь кадров, VAD, политика открытия соединения с ASR, KeepAlive, переподключение.

Время. Каждому потоку ASR сопоставляется t0 — время захвата первого отправленного в него кадра. Deepgram
считает время от начала принятого звука, поэтому абсолютное время фрагмента = t0 + start. Чтобы это
оставалось верным, короткие пропуски между кадрами (платформа не шлёт пакеты в тишине) заполняются нулями,
а длинные приводят к закрытию потока и открытию нового с новым t0.
"""
from __future__ import annotations

import asyncio
import itertools
import logging
import time
from collections import Counter
from functools import partial
from typing import Callable

from .asr.base import AsrError, AsrResult, FatalAsrError
from .config import Config
from .vad import EnergyVad
from .wire import BYTES_PER_MS

log = logging.getLogger("hub.session")
_stream_ids = itertools.count(1)


def segment_words_by_speaker(words: list[dict], t0_ms: int = 0) -> list[dict]:
    """Объединяет соседние слова с одинаковым speaker в последовательные сегменты.

    Несоседние реплики одного говорящего не объединяются.
    """
    segments: list[dict] = []
    for w in words:
        token = str(w.get("punctuated_word") or w.get("word") or "").strip()
        if not token:
            continue
        speaker = w.get("speaker")
        start_s = float(w.get("start") or 0.0)
        end_s = float(w.get("end") or 0.0)
        start_ms = t0_ms + int(round(start_s * 1000))
        end_ms = t0_ms + int(round(end_s * 1000))
        if segments and segments[-1]["speaker"] == speaker:
            seg = segments[-1]
            seg["text"] = f"{seg['text']} {token}"
            seg["end_ms"] = end_ms
        else:
            segments.append(
                {
                    "speaker": speaker,
                    "text": token,
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                }
            )
    return segments


class ParticipantStream:
    def __init__(self, platform: str, room_id: str, participant: dict, cfg: Config, sink, asr_factory: Callable):
        self.platform = platform
        self.room_id = room_id
        self.participant = participant
        self.cfg = cfg
        self.sink = sink
        self.asr_factory = asr_factory

        self.queue: asyncio.Queue = asyncio.Queue(maxsize=cfg.queue_max_frames)
        self.vad = EnergyVad(cfg.vad_rms_threshold, cfg.vad_hangover_ms, cfg.vad_min_speech_ms)
        self.stats = Counter()
        self.last_seq: int | None = None

        self.asr = None
        self.stream_id: str | None = None
        self.diarize_info: dict | None = None
        self.next_t_ms = 0
        self.preroll: list[tuple[int, bytes]] = []
        self.last_send = 0.0
        self.last_speech = 0.0
        self.retry_after = 0.0
        self.fail_count = 0
        self.disabled = False
        self._last_hk = 0.0
        self.task = asyncio.create_task(self._run())

    # ---------- вход ----------
    def push(self, t_ms: int, seq: int, pcm: bytes) -> None:
        if self.last_seq is not None and seq != self.last_seq + 1:
            self.stats["seq_gaps"] += 1
        self.last_seq = seq
        self.stats["frames_in"] += 1
        if self.queue.full():
            try:
                self.queue.get_nowait()
                self.stats["frames_dropped_queue"] += 1
            except asyncio.QueueEmpty:
                pass
        self.queue.put_nowait((t_ms, pcm))

    async def finish(self) -> None:
        """Корректное завершение: дообработать очередь, закрыть поток ASR."""
        if self.queue.full():
            try:
                self.queue.get_nowait()
                self.stats["frames_dropped_queue"] += 1
            except asyncio.QueueEmpty:
                pass
        self.queue.put_nowait(None)
        await self.task

    # ---------- основной цикл ----------
    async def _run(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            while True:
                try:
                    item = await asyncio.wait_for(self.queue.get(), self.cfg.housekeeping_s)
                except asyncio.TimeoutError:
                    await self._housekeeping(loop.time())
                    continue
                if item is None:
                    break
                await self._on_frame(*item, loop.time())
                if loop.time() - self._last_hk >= self.cfg.housekeeping_s:
                    await self._housekeeping(loop.time())
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("поток участника %s завершился с ошибкой", self.participant["id"])
        finally:
            await self._close_stream()

    async def _on_frame(self, t_ms: int, pcm: bytes, now: float) -> None:
        if self.disabled:
            return
        speaking = self.vad.update(pcm)
        if speaking:
            self.last_speech = now
        frame_ms = len(pcm) // BYTES_PER_MS

        if self.asr is None:
            self.preroll.append((t_ms, pcm))
            self._trim_preroll()
            if now < self.retry_after:
                return
            if self.cfg.policy == "always" or speaking:
                await self._open_stream(now)
            return

        gap = t_ms - self.next_t_ms
        if gap > frame_ms * 1.5:
            if gap <= self.cfg.gap_fill_max_ms:
                fill = int(gap) * BYTES_PER_MS
                await self._send(b"\x00" * fill, now)
                self.next_t_ms += int(gap)
                self.stats["gaps_filled"] += 1
            else:
                await self._close_stream()
                self.preroll = [(t_ms, pcm)]
                self.stats["gaps_restarted"] += 1
                if self.cfg.policy == "always" or speaking:
                    await self._open_stream(now)
                return
        elif gap < -frame_ms * 1.5:
            self.stats["frames_out_of_order"] += 1
            return
        await self._send(pcm, now)
        self.next_t_ms = t_ms + frame_ms

    def _trim_preroll(self) -> None:
        keep = max(1, self.cfg.preroll_ms // 20)
        if len(self.preroll) > keep:
            del self.preroll[: len(self.preroll) - keep]

    # ---------- соединение с ASR ----------
    async def _open_stream(self, now: float) -> None:
        t0 = self.preroll[0][0]
        sid = f"s{next(_stream_ids)}"
        self.diarize_info = None
        session = self.asr_factory(self.cfg, partial(self._on_result, t0=t0, stream_id=sid))
        try:
            await session.open()
        except FatalAsrError as e:
            self.disabled = True
            self.preroll.clear()
            log.error("ASR недоступен для участника %s: %s", self.participant["id"], e)
            self._lifecycle("asr_unavailable", detail=str(e))
            return
        except AsrError as e:
            self._schedule_retry(now, str(e))
            return
        self.asr = session
        self.stream_id = sid
        self.fail_count = 0
        self.stats["asr_opens"] += 1
        self._lifecycle("asr_opened", detail={"stream_id": sid})
        self.last_send = now
        buffered, self.preroll = self.preroll, []
        self.next_t_ms = t0
        for t, p in buffered:
            await self._send(p, now)
            self.next_t_ms = t + len(p) // BYTES_PER_MS
            if self.asr is None:  # поток упал при отправке
                return

    async def _send(self, pcm: bytes, now: float) -> None:
        try:
            await self.asr.send_audio(pcm)
            self.last_send = now
            self.stats["audio_ms_sent"] += len(pcm) // BYTES_PER_MS
        except AsrError as e:
            await self._asr_lost(now, str(e))

    async def _asr_lost(self, now: float, reason: str) -> None:
        dead, self.asr = self.asr, None
        self.stats["asr_reconnects"] += 1
        if dead is not None:
            await dead.close()
        self._lifecycle("asr_reconnecting", detail=reason)
        self._schedule_retry(now, reason)

    def _schedule_retry(self, now: float, reason: str) -> None:
        self.fail_count += 1
        delay = min(self.cfg.backoff_base_s * 2 ** (self.fail_count - 1), self.cfg.backoff_max_s)
        self.retry_after = now + delay
        log.warning("ASR недоступен (%s), повтор через %.1f с", reason, delay)

    async def _close_stream(self) -> None:
        s, self.asr = self.asr, None
        if s is not None:
            await s.close()
            d_info = self.diarize_info or getattr(s, "diarize_info", None)
            detail = {"stream_id": self.stream_id}
            if self.cfg.diarize_model:
                detail["diarize_info"] = d_info
                if not d_info:
                    detail["diarize_warning"] = "diarize_info_missing: diarizer did not run"
            self._lifecycle("asr_closed", detail=detail)
        self.preroll = []
        self.diarize_info = None

    async def _housekeeping(self, now: float) -> None:
        self._last_hk = now
        if self.asr is None or self.disabled:
            return
        if self.asr.closed.is_set():
            await self._asr_lost(now, "ASR закрыл соединение")
            return
        if now - self.last_send >= self.cfg.keepalive_s:
            try:
                await self.asr.send_keepalive()
                self.last_send = now
                self.stats["keepalives"] += 1
            except AsrError as e:
                await self._asr_lost(now, str(e))
                return
        if self.cfg.policy == "on_speech" and now - self.last_speech > self.cfg.idle_close_s:
            await self._close_stream()

    # ---------- выход ----------
    def _on_result(self, r: AsrResult, t0: int, stream_id: str) -> None:
        if not r.text:
            return
        if not r.is_final and not self.cfg.interim:
            return
        if r.diarize_info:
            self.diarize_info = r.diarize_info
        elif getattr(self.asr, "diarize_info", None):
            self.diarize_info = getattr(self.asr, "diarize_info", None)
        start_ms = t0 + int(round(r.start_s * 1000))
        event = {
            "v": 1,
            "type": "transcript",
            "platform": self.platform,
            "room_id": self.room_id,
            "participant": self.participant,
            "text": r.text,
            "is_final": r.is_final,
            "speech_final": r.speech_final,
            "start_ms": start_ms,
            "end_ms": start_ms + int(round(r.duration_s * 1000)),
            "confidence": r.confidence,
            "source": "deepgram",
            "stream_id": stream_id,
        }
        if r.words and (self.cfg.diarize_model is not None or any(w.get("speaker") is not None for w in r.words)):
            event["words"] = r.words
            segments = segment_words_by_speaker(r.words, t0_ms=t0)
            if segments:
                event["segments"] = segments
        if self.cfg.diarize_model:
            d_info = self.diarize_info or r.diarize_info or getattr(self.asr, "diarize_info", None)
            event["diarize_info"] = d_info
            if not d_info:
                event["diarize_warning"] = "diarize_info_missing: diarizer did not run"
        self.sink.emit(event)
        self.stats["transcripts" if r.is_final else "interims"] += 1

    def _lifecycle(self, event: str, detail=None) -> None:
        self.sink.emit(
            {
                "v": 1,
                "type": "lifecycle",
                "event": event,
                "platform": self.platform,
                "room_id": self.room_id,
                "participant": self.participant,
                "t_ms": int(time.time() * 1000),
                "detail": detail,
            }
        )
