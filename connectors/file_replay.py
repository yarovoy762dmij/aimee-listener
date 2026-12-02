"""Файловый коннектор: проигрывает записанные дорожки участников в хаб так, как это сделал бы живой коннектор.

Пример:
  python -m connectors.file_replay --room demo --speaker "Аня=anna.wav" --speaker "Борис=boris.wav"

PCM WAV 16 кГц/mono/s16le читается без внешних зависимостей; другой формат ffmpeg приведёт к PCM s16le 16 кГц моно. Каждый --speaker идёт отдельной дорожкой.
Режим --drop-silence не шлёт кадры тише порога: так ведёт себя Discord, где в тишине пакеты не приходят.
Это проверяет заполнение пропусков и KeepAlive в хабе.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import time
import wave

from websockets.asyncio.client import connect

from hub.vad import rms_s16le
from hub.wire import encode_frame

FRAME_MS = 20
FRAME_BYTES = 640


def load_pcm(path: str) -> bytes:
    try:
        with wave.open(path, "rb") as wav:
            if wav.getsampwidth() == 2 and wav.getframerate() == 16000 and wav.getnchannels() == 1:
                return wav.readframes(wav.getnframes())
    except (wave.Error, OSError):
        pass
    p = subprocess.run(
        ["ffmpeg", "-v", "error", "-i", path, "-f", "s16le", "-acodec", "pcm_s16le", "-ar", "16000", "-ac", "1", "-"],
        capture_output=True,
    )
    if p.returncode != 0:
        raise SystemExit(f"ffmpeg не смог прочитать {path}: {p.stderr.decode(errors='replace').strip()}")
    return p.stdout


async def play_speaker(ws, args, name: str, path: str, base_ms: int, acks: dict) -> None:
    pcm = load_pcm(path)
    participant = {"id": f"file:{name}", "name": name, "id_source": "display_name"}
    common = {"v": 1, "platform": "file", "room_id": args.room}
    await ws.send(json.dumps({**common, "type": "participant_joined", "participant": participant}, ensure_ascii=False))
    start_wall = time.monotonic()
    sent = skipped = 0
    n_frames = len(pcm) // FRAME_BYTES
    for i in range(n_frames):
        frame = pcm[i * FRAME_BYTES : (i + 1) * FRAME_BYTES]
        if args.drop_silence and rms_s16le(frame) < args.silence_rms:
            skipped += 1
            continue
        # пейсинг по виртуальным часам: i-й кадр уходит в момент i*20мс/speed
        delay = start_wall + i * FRAME_MS / 1000 / args.speed - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        header = {
            **common,
            "participant": participant,
            "t_capture_ms": base_ms + i * FRAME_MS,
            "seq": i,
            "audio": {"encoding": "pcm_s16le", "rate": 16000, "channels": 1, "samples": FRAME_BYTES // 2},
        }
        await ws.send(encode_frame(header, frame))
        sent += 1
    fut = asyncio.get_running_loop().create_future()
    acks[participant["id"]] = fut
    await ws.send(json.dumps({**common, "type": "participant_left", "participant": participant}, ensure_ascii=False))
    print(f"{name}: отправлено кадров {sent}, пропущено как тишина {skipped}", file=sys.stderr)
    try:
        await asyncio.wait_for(fut, args.ack_timeout)
    except asyncio.TimeoutError:
        print(f"{name}: хаб не подтвердил завершение за {args.ack_timeout} с", file=sys.stderr)


async def amain(args) -> int:
    speakers = []
    for s in args.speaker:
        if "=" not in s:
            raise SystemExit(f"--speaker должен быть вида ИМЯ=ФАЙЛ, получено {s!r}")
        name, path = s.split("=", 1)
        speakers.append((name, path))
    base_ms = int(time.time() * 1000)
    acks: dict[str, asyncio.Future] = {}
    async with connect(args.hub, max_size=None) as ws:
        async def reader():
            async for msg in ws:
                try:
                    m = json.loads(msg)
                except (TypeError, json.JSONDecodeError):
                    continue
                if m.get("type") == "ack" and m.get("for") == "participant_left":
                    f = acks.get(m["participant"])
                    if f and not f.done():
                        f.set_result(True)
                elif m.get("type") == "error":
                    print(f"хаб: ошибка протокола: {m.get('message')}", file=sys.stderr)

        rt = asyncio.create_task(reader())
        await asyncio.gather(*(play_speaker(ws, args, n, p, base_ms, acks) for n, p in speakers))
        await ws.send(json.dumps({"v": 1, "type": "room_ended", "platform": "file", "room_id": args.room}))
        rt.cancel()
    return 0


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--hub", default="ws://127.0.0.1:8765")
    ap.add_argument("--room", default="demo")
    ap.add_argument("--speaker", action="append", required=True, metavar="ИМЯ=ФАЙЛ")
    ap.add_argument("--speed", type=float, default=1.0, help="1.0 — в реальном времени; больше — быстрее (время захвата остаётся «реальным»)")
    ap.add_argument("--drop-silence", action="store_true", help="не слать тихие кадры (эмуляция Discord)")
    ap.add_argument("--silence-rms", type=float, default=100.0)
    ap.add_argument("--ack-timeout", type=float, default=10.0)
    raise SystemExit(asyncio.run(amain(ap.parse_args())))


if __name__ == "__main__":
    main()
