"""WebSocket-сервер хаба: принимает кадры и события от коннекторов, ведёт потоки участников."""
from __future__ import annotations

import asyncio
import json
import logging
import time

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from .asr.deepgram import make_session
from .config import Config
from .session import ParticipantStream
from .wire import ProtocolError, decode_frame, validate_common, validate_participant

log = logging.getLogger("hub.server")

STATUS_EVENTS = {"bot_connecting", "bot_waiting_room", "bot_in_call", "bot_reconnecting", "bot_left", "bot_kicked"}


class Hub:
    def __init__(self, cfg: Config, sink, asr_factory=make_session):
        self.cfg = cfg
        self.sink = sink
        self.asr_factory = asr_factory
        self.streams: dict[tuple[str, str, str], ParticipantStream] = {}
        self._server = None
        self.port: int | None = None

    async def start(self) -> None:
        self._server = await serve(self._handler, self.cfg.host, self.cfg.port, max_size=1 << 20, ping_interval=20)
        self.port = next(iter(self._server.sockets)).getsockname()[1]
        log.info("хаб слушает %s:%s (политика ASR: %s)", self.cfg.host, self.port, self.cfg.policy)

    async def stop(self) -> None:
        if self._server:
            self._server.close()
        await asyncio.gather(*(self._leave(k) for k in list(self.streams)), return_exceptions=True)
        if self._server:
            await self._server.wait_closed()

    # ---------- соединение с коннектором ----------
    async def _handler(self, ws) -> None:
        owned: set[tuple[str, str, str]] = set()
        try:
            async for msg in ws:
                try:
                    if isinstance(msg, bytes):
                        self._on_audio(msg, owned)
                    else:
                        await self._on_control(ws, msg, owned)
                except ProtocolError as e:
                    await self._reply(ws, {"type": "error", "code": "protocol", "message": str(e)})
        except ConnectionClosed:
            pass
        finally:
            await asyncio.gather(*(self._leave(k) for k in list(owned)), return_exceptions=True)

    def _stream(self, key, participant, owned, auto: bool) -> ParticipantStream:
        s = self.streams.get(key)
        if s is None:
            s = ParticipantStream(key[0], key[1], participant, self.cfg, self.sink, self.asr_factory)
            self.streams[key] = s
            self._emit("participant_joined", key[0], key[1], participant, {"auto": True} if auto else None)
        elif participant.get("name") and participant.get("name") != s.participant.get("name"):
            s.participant = {**s.participant, "name": participant["name"]}
        owned.add(key)
        return s

    def _on_audio(self, data: bytes, owned: set) -> None:
        h, pcm = decode_frame(data)
        p = h["participant"]
        key = (h["platform"], h["room_id"], p["id"])
        self._stream(key, p, owned, auto=True).push(h["t_capture_ms"], h["seq"], pcm)

    async def _on_control(self, ws, text: str, owned: set) -> None:
        try:
            m = json.loads(text)
        except json.JSONDecodeError:
            raise ProtocolError("управляющее сообщение не JSON") from None
        validate_common(m)
        t = m.get("type")
        platform, room = m["platform"], m["room_id"]
        if t == "participant_joined":
            validate_participant(m.get("participant"))
            self._stream((platform, room, m["participant"]["id"]), m["participant"], owned, auto=False)
        elif t == "participant_left":
            validate_participant(m.get("participant"))
            key = (platform, room, m["participant"]["id"])
            await self._leave(key)
            owned.discard(key)
            await self._reply(ws, {"type": "ack", "for": "participant_left", "participant": m["participant"]["id"]})
        elif t == "room_ended":
            keys = [k for k in self.streams if k[0] == platform and k[1] == room]
            await asyncio.gather(*(self._leave(k) for k in keys))
            owned.difference_update(keys)
            self._emit("room_ended", platform, room)
            await self._reply(ws, {"type": "ack", "for": "room_ended", "room_id": room})
        elif t == "status" and m.get("event") in STATUS_EVENTS:
            self._emit(m["event"], platform, room, m.get("participant"), m.get("detail"))
        else:
            raise ProtocolError(f"неизвестный тип сообщения: {t!r}")

    async def _leave(self, key) -> None:
        s = self.streams.pop(key, None)
        if s is None:
            return
        await s.finish()
        log.info("участник %s вышел: %s", s.participant["id"], dict(s.stats))
        self._emit("participant_left", key[0], key[1], s.participant, dict(s.stats))

    async def _reply(self, ws, obj: dict) -> None:
        try:
            await ws.send(json.dumps(obj, ensure_ascii=False))
        except ConnectionClosed:
            pass

    def _emit(self, event: str, platform: str, room: str, participant=None, detail=None) -> None:
        ev = {"v": 1, "type": "lifecycle", "event": event, "platform": platform, "room_id": room, "t_ms": int(time.time() * 1000)}
        if participant:
            ev["participant"] = participant
        if detail is not None:
            ev["detail"] = detail
        self.sink.emit(ev)
