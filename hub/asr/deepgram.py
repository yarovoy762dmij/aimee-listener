"""Клиент потокового Deepgram (/v1/listen): одно соединение на участника.

Поведение, на которое опирается код, взято из документации Deepgram (см. docs/research-NW-59.md, раздел 8):
- аудио идёт бинарными кадрами, управляющие сообщения (KeepAlive, Finalize, CloseStream) — текстовыми JSON;
- без аудио и без KeepAlive 10 секунд соединение закрывается с NET-0001;
- Finalize сбрасывает недораспознанное, ответ помечен from_finalize.
Против настоящего Deepgram этот клиент не запускался: проверен только на локальном моке.
"""
from __future__ import annotations

import asyncio
import json
import logging
from urllib.parse import urlencode

import websockets
from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus, WebSocketException

from ..config import Config
from .base import AsrError, AsrResult, FatalAsrError, OnResult

log = logging.getLogger("hub.asr.deepgram")


class DeepgramSession:
    def __init__(self, cfg: Config, on_result: OnResult):
        self.cfg = cfg
        self.on_result = on_result
        self.ws = None
        self.closed = asyncio.Event()
        self.close_code: int | None = None
        self.error: dict | None = None
        self.metadata: dict | None = None
        self.diarize_info: dict | None = None
        self._finalized = asyncio.Event()
        self._recv_task: asyncio.Task | None = None

    def _url(self) -> str:
        q = {
            "model": self.cfg.model,
            "language": self.cfg.language,
            "encoding": "linear16",
            "sample_rate": 16000,
            "channels": 1,
            "interim_results": str(self.cfg.interim).lower(),
            "punctuate": "true",
            "smart_format": "true",
            "endpointing": self.cfg.endpointing_ms,
        }
        if self.cfg.diarize_model:
            q["diarize_model"] = self.cfg.diarize_model
        q.update(self.cfg.asr_extra)
        sep = "&" if "?" in self.cfg.asr_url else "?"
        return f"{self.cfg.asr_url}{sep}{urlencode(q)}"

    async def open(self) -> None:
        headers = {"Authorization": f"Token {self.cfg.asr_key}"} if self.cfg.asr_key else {}
        try:
            self.ws = await connect(
                self._url(),
                additional_headers=headers,
                ping_interval=None,
                max_size=None,
                open_timeout=self.cfg.open_timeout_s,
            )
        except InvalidStatus as e:
            code = e.response.status_code
            if code in (401, 403):
                raise FatalAsrError(f"Deepgram отклонил доступ (HTTP {code}): проверьте ключ") from None
            raise AsrError(f"Deepgram ответил HTTP {code} при открытии") from None
        except (OSError, TimeoutError, WebSocketException) as e:
            raise AsrError(f"не удалось открыть соединение с ASR: {type(e).__name__}: {e}") from None
        self._recv_task = asyncio.create_task(self._recv_loop())

    async def _recv_loop(self) -> None:
        try:
            async for msg in self.ws:
                if isinstance(msg, bytes):
                    continue
                try:
                    data = json.loads(msg)
                except json.JSONDecodeError:
                    continue
                t = data.get("type")
                if t == "Results":
                    self._handle_results(data)
                elif t == "Metadata":
                    self._handle_metadata(data)
                elif t == "Error" or "err_code" in data:
                    self.error = data
                    log.warning("ASR прислал ошибку: %s", data.get("err_code") or data.get("description"))
        except ConnectionClosed as e:
            self.close_code = e.rcvd.code if e.rcvd else None
        except Exception:
            log.exception("сбой цикла приёма ASR")
        finally:
            self.closed.set()
            self._finalized.set()

    def _extract_diarize_info(self, data: dict) -> dict | None:
        info = data.get("diarize_info")
        if not info and isinstance(data.get("metadata"), dict):
            info = data["metadata"].get("diarize_info")
        if isinstance(info, dict) and "model_uuid" in info and "arch" in info:
            return {"model_uuid": str(info["model_uuid"]), "arch": str(info["arch"])}
        return None

    def _handle_metadata(self, data: dict) -> None:
        self.metadata = data
        di = self._extract_diarize_info(data)
        if di:
            self.diarize_info = di

    def _handle_results(self, data: dict) -> None:
        di = self._extract_diarize_info(data)
        if di:
            self.diarize_info = di
        alts = (data.get("channel") or {}).get("alternatives") or [{}]
        alt = alts[0]
        raw_words = alt.get("words")
        words: list[dict] | None = None
        if isinstance(raw_words, list) and raw_words:
            words = []
            for w in raw_words:
                if not isinstance(w, dict):
                    continue
                item = {
                    "word": w.get("word", ""),
                    "start": float(w.get("start") or 0.0),
                    "end": float(w.get("end") or 0.0),
                    "confidence": w.get("confidence"),
                    "speaker": w.get("speaker"),
                }
                if w.get("punctuated_word") is not None:
                    item["punctuated_word"] = w["punctuated_word"]
                words.append(item)
        res = AsrResult(
            text=(alt.get("transcript") or "").strip(),
            is_final=bool(data.get("is_final")),
            speech_final=bool(data.get("speech_final")),
            start_s=float(data.get("start") or 0.0),
            duration_s=float(data.get("duration") or 0.0),
            confidence=alt.get("confidence"),
            from_finalize=bool(data.get("from_finalize")),
            words=words,
            diarize_info=self.diarize_info,
        )
        try:
            self.on_result(res)
        except Exception:
            log.exception("обработчик результата упал")
        if res.from_finalize:
            self._finalized.set()

    async def _send_text(self, obj: dict) -> None:
        try:
            await self.ws.send(json.dumps(obj))
        except ConnectionClosed:
            raise AsrError("соединение с ASR закрыто") from None

    async def send_audio(self, pcm: bytes) -> None:
        if self.closed.is_set():
            raise AsrError("соединение с ASR закрыто")
        try:
            await self.ws.send(pcm)
        except ConnectionClosed:
            raise AsrError("соединение с ASR закрыто") from None

    async def send_keepalive(self) -> None:
        await self._send_text({"type": "KeepAlive"})

    async def close(self) -> None:
        """Корректное закрытие: Finalize, ожидание сброса, CloseStream. Никогда не бросает исключений."""
        if self.ws is None:
            return
        try:
            if not self.closed.is_set():
                self._finalized.clear()
                await self.ws.send(json.dumps({"type": "Finalize"}))
                try:
                    await asyncio.wait_for(self._finalized.wait(), self.cfg.finalize_timeout_s)
                except asyncio.TimeoutError:
                    pass
                await self.ws.send(json.dumps({"type": "CloseStream"}))
                try:
                    await asyncio.wait_for(asyncio.shield(self._recv_task), self.cfg.close_timeout_s)
                except asyncio.TimeoutError:
                    pass
        except (ConnectionClosed, WebSocketException, OSError):
            pass
        finally:
            try:
                await self.ws.close()
            except Exception:
                pass
            if self._recv_task and not self._recv_task.done():
                self._recv_task.cancel()
                try:
                    await self._recv_task
                except (asyncio.CancelledError, Exception):
                    pass


def make_session(cfg: Config, on_result: OnResult) -> DeepgramSession:
    return DeepgramSession(cfg, on_result)


__all__ = ["DeepgramSession", "make_session", "websockets"]
