"""Простой энергетический VAD: решает, говорит ли участник, и не более того.

Это не детектор речи в строгом смысле: он реагирует на любой достаточно громкий звук. Для on_speech
этого хватает: ложное срабатывание стоит лишь лишних секунд потока, пропуск стоит потерянного начала слова,
поэтому порог занижен, а перед открытием потока хранится preroll.
"""
from __future__ import annotations

import math
import sys
from array import array


def rms_s16le(pcm: bytes) -> float:
    if len(pcm) < 2:
        return 0.0
    a = array("h")
    a.frombytes(pcm[: len(pcm) - (len(pcm) % 2)])
    if sys.byteorder == "big":
        a.byteswap()
    n = len(a)
    return math.sqrt(sum(x * x for x in a) / n)


class EnergyVad:
    def __init__(self, rms_threshold: float = 250.0, hangover_ms: int = 400, min_speech_ms: int = 40):
        self.threshold = rms_threshold
        self.hangover_ms = hangover_ms
        self.min_speech_ms = min_speech_ms
        self._loud_ms = 0
        self._since_loud_ms = 10**9
        self.speaking = False

    def update(self, pcm: bytes) -> bool:
        ms = len(pcm) / 32.0
        if rms_s16le(pcm) >= self.threshold:
            self._loud_ms += ms
            self._since_loud_ms = 0
            if self._loud_ms >= self.min_speech_ms:
                self.speaking = True
        else:
            self._loud_ms = 0
            self._since_loud_ms += ms
            if self._since_loud_ms > self.hangover_ms:
                self.speaking = False
        return self.speaking
