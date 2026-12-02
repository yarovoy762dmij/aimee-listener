#!/usr/bin/env python3
"""Стримит аудиофайл в Deepgram (/v1/listen) в реальном времени и печатает расшифровку.

Запуск:
  export DEEPGRAM_API_KEY=...            # ключ только в переменной окружения, не в чате и не в коде
  python3 deepgram_file_stream.py речь.wav --speaker Аня
  python3 deepgram_file_stream.py речь.wav --url ws://localhost:8765/v1/listen   # проверка на локальном моке

Требуется: python3.10+, `pip install websockets`, ffmpeg в PATH.
Формат на выходе в Deepgram: linear16, 16 кГц, моно (внутренний формат проекта).
"""
import argparse, asyncio, json, os, subprocess, sys, time
import websockets

CHUNK_MS = 100
BYTES_PER_MS = 16000 * 2 // 1000   # 16 кГц * 2 байта
KEEPALIVE_S = 4


def load_pcm(path: str) -> bytes:
    cmd = ["ffmpeg", "-v", "error", "-i", path, "-f", "s16le", "-ac", "1", "-ar", "16000", "-"]
    return subprocess.run(cmd, check=True, stdout=subprocess.PIPE).stdout


async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("file")
    ap.add_argument("--speaker", default="speaker")
    ap.add_argument("--lang", default="ru")
    ap.add_argument("--model", default="nova-3")
    ap.add_argument("--url", default="wss://api.deepgram.com/v1/listen")
    ap.add_argument("--speed", type=float, default=1.0, help="1.0 = реальное время")
    a = ap.parse_args()

    key = os.environ.get("DEEPGRAM_API_KEY", "")
    if not key and a.url.startswith("wss://"):
        sys.exit("Задайте DEEPGRAM_API_KEY в окружении")

    pcm = load_pcm(a.file)
    q = (f"?model={a.model}&language={a.lang}&encoding=linear16&sample_rate=16000&channels=1"
         "&interim_results=true&punctuate=true&smart_format=true&endpointing=300")
    t0 = time.monotonic()
    finals = []

    async with websockets.connect(a.url + q, additional_headers={"Authorization": f"Token {key}"}) as ws:
        async def reader():
            async for raw in ws:
                m = json.loads(raw)
                if m.get("type") == "Results":
                    alt = m["channel"]["alternatives"][0]
                    text = alt.get("transcript", "")
                    if not text:
                        continue
                    tag = "FINAL" if m.get("is_final") else "interim"
                    lat = time.monotonic() - t0
                    print(f"[{lat:6.2f}s] {a.speaker} {tag}: {text}")
                    if m.get("is_final"):
                        finals.append(text)
                elif m.get("type") in ("Metadata", "UtteranceEnd", "SpeechStarted"):
                    pass

        async def keepalive():
            while True:
                await asyncio.sleep(KEEPALIVE_S)
                await ws.send(json.dumps({"type": "KeepAlive"}))

        rt = asyncio.create_task(reader())
        kt = asyncio.create_task(keepalive())
        step = CHUNK_MS * BYTES_PER_MS
        for i in range(0, len(pcm), step):
            await ws.send(pcm[i:i + step])                     # бинарный кадр = аудио
            await asyncio.sleep(CHUNK_MS / 1000 / a.speed)
        kt.cancel()
        await ws.send(json.dumps({"type": "Finalize"}))        # сбросить недораспознанное
        await asyncio.sleep(1.0)
        await ws.send(json.dumps({"type": "CloseStream"}))     # корректное закрытие
        try:
            await asyncio.wait_for(rt, timeout=10)
        except asyncio.TimeoutError:
            rt.cancel()
    print("\nИтог:", " ".join(finals))


asyncio.run(main())
