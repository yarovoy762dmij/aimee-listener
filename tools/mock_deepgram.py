"""Мок потокового Deepgram для проверки хаба без интернета и без ключа.

Воспроизводит то, на что опирается хаб:
- бинарные кадры = аудио, текстовые = управляющие (KeepAlive, Finalize, CloseStream);
- без данных и без KeepAlive дольше --idle-timeout секунд соединение закрывается ошибкой NET-0001;
- результаты Results с is_final, speech_final, start и duration, от начала принятого звука;
- Finalize даёт результат с from_finalize=true, CloseStream завершает соединение.
Текст в результатах условный ("[mock] сегмент N"): мок ничего не распознаёт.
Это не проверка качества Deepgram и не доказательство того, что настоящий сервис ведёт себя так же.

Запуск: python tools/mock_deepgram.py --port 8899
"""
from __future__ import annotations

import argparse
import asyncio
import json
import time
from dataclasses import dataclass, field
from urllib.parse import parse_qs, urlparse

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

BYTES_PER_S = 32000


@dataclass
class ConnStats:
    query: dict
    auth: str | None
    opened_at: float = field(default_factory=time.time)
    bytes_in: int = 0
    keepalives: int = 0
    finalizes: int = 0
    close_stream: bool = False
    ended_by: str = ""           # "close_stream", "idle_timeout", "dropped", "client_closed"
    finals_sent: int = 0


class MockDeepgram:
    def __init__(self, idle_timeout: float = 10.0, segment_s: float = 2.0, drop_after_bytes: int | None = None, require_key: str | None = None, simulate_missing_diarizer: bool = False):
        self.idle_timeout = idle_timeout
        self.segment_s = segment_s
        self.drop_after_bytes = drop_after_bytes   # один раз оборвать первое соединение, набравшее столько байт
        self._dropped_once = False
        self.require_key = require_key
        self.simulate_missing_diarizer = simulate_missing_diarizer
        self.connections: list[ConnStats] = []
        self._server = None
        self.port: int | None = None

    async def start(self, host: str = "127.0.0.1", port: int = 0) -> None:
        self._server = await serve(self._handle, host, port, process_request=self._auth, max_size=None)
        self.port = next(iter(self._server.sockets)).getsockname()[1]

    async def stop(self) -> None:
        self._server.close()
        await self._server.wait_closed()

    def _auth(self, conn, request):
        if self.require_key is not None and request.headers.get("Authorization") != f"Token {self.require_key}":
            return conn.respond(401, "unauthorized\n")
        return None

    async def _handle(self, ws) -> None:
        q = {k: v[0] for k, v in parse_qs(urlparse(ws.request.path).query).items()}
        st = ConnStats(query=q, auth=ws.request.headers.get("Authorization"))
        self.connections.append(st)
        interim = q.get("interim_results") == "true"
        diarize = bool(q.get("diarize_model") or q.get("diarize") == "true")

        received_s = 0.0      # сколько секунд звука принято
        seg_start = 0.0       # начало текущего сегмента
        seg_no = 0
        next_interim_at = 1.0

        async def send_result(start, dur, final, speech_final, from_finalize=False):
            nonlocal seg_no
            if final:
                seg_no += 1
                st.finals_sent += 1
            text = f"[mock] сегмент {seg_no if final else seg_no + 1}"
            words = []
            if diarize:
                half = round(dur / 2, 3)
                spk_a = (seg_no - 1) % 2 if final else seg_no % 2
                spk_b = (spk_a + 1) % 2
                words = [
                    {"word": "[mock]", "start": round(start, 3), "end": round(start + half * 0.5, 3), "confidence": 0.9, "speaker": spk_a},
                    {"word": "сегмент", "start": round(start + half * 0.5, 3), "end": round(start + half, 3), "confidence": 0.9, "speaker": spk_a},
                    {"word": str(seg_no if final else seg_no + 1), "start": round(start + half, 3), "end": round(start + dur, 3), "confidence": 0.9, "speaker": spk_b},
                ]
            res_obj = {
                "type": "Results",
                "channel_index": [0, 1],
                "duration": round(dur, 3),
                "start": round(start, 3),
                "is_final": final,
                "speech_final": speech_final,
                "from_finalize": from_finalize,
                "channel": {"alternatives": [{"transcript": text, "confidence": 0.9, "words": words}]},
            }
            if diarize and not self.simulate_missing_diarizer:
                res_obj["metadata"] = {
                    "diarize_info": {"model_uuid": "mock-diarizer-uuid-v1", "arch": "v1"}
                }
            await ws.send(json.dumps(res_obj))

        try:
            while True:
                try:
                    msg = await asyncio.wait_for(ws.recv(), self.idle_timeout)
                except asyncio.TimeoutError:
                    st.ended_by = "idle_timeout"
                    await ws.send(json.dumps({"type": "Error", "err_code": "NET-0001", "err_msg": "no audio or KeepAlive received within the timeout"}))
                    await ws.close(1011, "NET-0001")
                    return
                if isinstance(msg, bytes):
                    st.bytes_in += len(msg)
                    received_s += len(msg) / BYTES_PER_S
                    if self.drop_after_bytes and not self._dropped_once and st.bytes_in >= self.drop_after_bytes:
                        self._dropped_once = True
                        st.ended_by = "dropped"
                        await ws.close(1011, "mock: simulated drop")
                        return
                    if interim and received_s - seg_start >= next_interim_at and received_s - seg_start < self.segment_s:
                        await send_result(seg_start, received_s - seg_start, False, False)
                        next_interim_at += 1.0
                    if received_s - seg_start >= self.segment_s:
                        await send_result(seg_start, received_s - seg_start, True, True)
                        seg_start = received_s
                        next_interim_at = 1.0
                    continue
                try:
                    cmd = json.loads(msg).get("type")
                except json.JSONDecodeError:
                    continue
                if cmd == "KeepAlive":
                    st.keepalives += 1
                elif cmd == "Finalize":
                    st.finalizes += 1
                    if received_s - seg_start > 0.05:
                        await send_result(seg_start, received_s - seg_start, True, False, from_finalize=True)
                        seg_start = received_s
                    else:
                        await ws.send(
                            json.dumps(
                                {"type": "Results", "is_final": True, "speech_final": False, "from_finalize": True, "start": round(seg_start, 3), "duration": 0.0,
                                 "channel": {"alternatives": [{"transcript": "", "confidence": 0.0}]}}
                            )
                        )
                elif cmd == "CloseStream":
                    st.close_stream = True
                    st.ended_by = "close_stream"
                    meta_msg = {"type": "Metadata", "request_id": "mock"}
                    if diarize and not self.simulate_missing_diarizer:
                        meta_msg["diarize_info"] = {"model_uuid": "mock-diarizer-uuid-v1", "arch": "v1"}
                    await ws.send(json.dumps(meta_msg))
                    await ws.close(1000)
                    return
        except ConnectionClosed:
            st.ended_by = st.ended_by or "client_closed"


async def amain(a) -> None:
    m = MockDeepgram(idle_timeout=a.idle_timeout, segment_s=a.segment, drop_after_bytes=a.drop_after_bytes, require_key=a.require_key)
    await m.start(a.host, a.port)
    print(f"mock deepgram: ws://{a.host}:{m.port}/v1/listen (idle-timeout {a.idle_timeout} c)", flush=True)
    try:
        await asyncio.Event().wait()
    finally:
        await m.stop()
        for i, c in enumerate(m.connections, 1):
            print(f"#{i} bytes={c.bytes_in} keepalives={c.keepalives} finalizes={c.finalizes} finals={c.finals_sent} ended_by={c.ended_by}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=8899)
    ap.add_argument("--idle-timeout", type=float, default=10.0)
    ap.add_argument("--segment", type=float, default=2.0, help="длина «предложения» в секундах звука")
    ap.add_argument("--drop-after-bytes", type=int, default=None)
    ap.add_argument("--require-key", default=None, help="требовать заголовок Authorization: Token <значение>")
    a = ap.parse_args()
    try:
        asyncio.run(amain(a))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
