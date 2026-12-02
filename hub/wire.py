"""Бинарный кадр между коннектором и хабом: uint32 BE (длина заголовка) + JSON-заголовок + PCM."""
from __future__ import annotations

import json
import struct

PLATFORMS = ("discord", "telemost", "mtslink", "file")
ID_SOURCES = ("platform_user_id", "display_name", "track_index")
RATE = 16000
BYTES_PER_MS = RATE * 2 // 1000  # 32 байта на миллисекунду


class ProtocolError(ValueError):
    pass


def encode_frame(header: dict, pcm: bytes) -> bytes:
    h = json.dumps(header, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return struct.pack(">I", len(h)) + h + pcm


def decode_frame(data: bytes) -> tuple[dict, bytes]:
    if len(data) < 4:
        raise ProtocolError("кадр короче 4 байт")
    (n,) = struct.unpack_from(">I", data, 0)
    if n == 0 or 4 + n > len(data):
        raise ProtocolError("некорректная длина заголовка")
    try:
        header = json.loads(bytes(data[4 : 4 + n]).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as e:
        raise ProtocolError(f"заголовок не JSON: {e}") from None
    pcm = bytes(data[4 + n :])
    validate_header(header, pcm)
    return header, pcm


def validate_participant(p) -> None:
    if not isinstance(p, dict) or not isinstance(p.get("id"), str) or not p["id"]:
        raise ProtocolError("participant.id обязателен")
    if p.get("id_source") not in ID_SOURCES:
        raise ProtocolError(f"participant.id_source должен быть одним из {ID_SOURCES}")


def validate_common(h: dict) -> None:
    if not isinstance(h, dict) or h.get("v") != 1:
        raise ProtocolError("поддерживается только v=1")
    if h.get("platform") not in PLATFORMS:
        raise ProtocolError(f"platform должен быть одним из {PLATFORMS}")
    if not isinstance(h.get("room_id"), str) or not h["room_id"]:
        raise ProtocolError("room_id обязателен")


def validate_header(h: dict, pcm: bytes) -> None:
    validate_common(h)
    validate_participant(h.get("participant"))
    if not isinstance(h.get("t_capture_ms"), int) or isinstance(h["t_capture_ms"], bool):
        raise ProtocolError("t_capture_ms должен быть целым")
    if not isinstance(h.get("seq"), int) or h["seq"] < 0:
        raise ProtocolError("seq должен быть неотрицательным целым")
    a = h.get("audio")
    if not isinstance(a, dict):
        raise ProtocolError("audio обязателен")
    if (a.get("encoding"), a.get("rate"), a.get("channels")) != ("pcm_s16le", RATE, 1):
        raise ProtocolError("поддерживается только pcm_s16le, 16000 Гц, моно")
    samples = a.get("samples")
    if not isinstance(samples, int) or isinstance(samples, bool) or samples * 2 != len(pcm):
        raise ProtocolError("samples должен быть целым, а длина PCM равна samples * 2")
