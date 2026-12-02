#!/usr/bin/env python3
"""Локальный мок Deepgram для проверки скриптов без интернета и без ключа. Не имитирует качество распознавания."""
import asyncio, json
import websockets

async def handler(ws):
    n = 0; keepalives = 0; sec_sent = 0
    print("мок: подключился", ws.request.path.split("?")[1][:90])
    async for msg in ws:
        if isinstance(msg, bytes):
            n += len(msg)
            sec = n // 32000
            if sec > sec_sent:
                sec_sent = sec
                await ws.send(json.dumps({"type": "Results", "is_final": False, "channel": {"alternatives": [{"transcript": f"слово {sec}"}]}}))
        else:
            t = json.loads(msg).get("type")
            if t == "KeepAlive": keepalives += 1
            if t == "Finalize":
                await ws.send(json.dumps({"type": "Results", "is_final": True, "from_finalize": True, "channel": {"alternatives": [{"transcript": f"итог, получено {n/32000:.1f} с звука"}]}}))
            if t == "CloseStream":
                await ws.send(json.dumps({"type": "Metadata"}))
                print(f"мок: байт {n}, KeepAlive {keepalives}")
                await ws.close(); return

async def main():
    async with websockets.serve(handler, "localhost", 8765):
        await asyncio.Future()
asyncio.run(main())
