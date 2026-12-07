"""Интерфейс ASR-провайдера. Хаб знает только его; Deepgram — одна из реализаций.

Запасной провайдер (например, локальный faster-whisper) реализует тот же набор методов.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Callable, Protocol


class AsrError(Exception):
    """Временная ошибка: можно повторить."""


class FatalAsrError(AsrError):
    """Повторять бессмысленно (неверный ключ, запрещённый доступ)."""


@dataclass
class AsrResult:
    text: str
    is_final: bool
    speech_final: bool
    start_s: float         # от начала потока, в секундах
    duration_s: float
    confidence: float | None
    from_finalize: bool = False
    words: list[dict] | None = None
    diarize_info: dict | None = None


OnResult = Callable[[AsrResult], None]


class AsrSession(Protocol):
    closed: asyncio.Event

    async def open(self) -> None: ...
    async def send_audio(self, pcm: bytes) -> None: ...
    async def send_keepalive(self) -> None: ...
    async def close(self) -> None: ...
