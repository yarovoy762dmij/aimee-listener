"""Выход хаба: события transcript и lifecycle. Сейчас JSONL-файл и печать в консоль.

Redis Stream добавится отдельным классом с тем же методом emit; ядро Aimee при этом не затрагивается.
"""
from __future__ import annotations

import json
import os
import sys
import time


class JsonlSink:
    def __init__(self, path: str):
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._f = open(path, "a", encoding="utf-8")

    def emit(self, event: dict) -> None:
        self._f.write(json.dumps(event, ensure_ascii=False, separators=(",", ":")) + "\n")
        self._f.flush()

    def close(self) -> None:
        self._f.close()


class ConsoleSink:
    """Человекочитаемая печать. Тексты реплик выводятся только здесь, а не в журнал логов."""

    def __init__(self, stream=None):
        self._s = stream or sys.stdout

    def emit(self, event: dict) -> None:
        if event.get("type") == "transcript":
            if not event.get("is_final"):
                return
            p = event["participant"]
            name = p.get("name") or p["id"]
            segments = event.get("segments") or []
            if segments and any(s.get("speaker") is not None for s in segments):
                for seg in segments:
                    t = time.strftime("%H:%M:%S", time.localtime(seg["start_ms"] / 1000))
                    spk = seg.get("speaker")
                    tag = f" [speaker {spk}]" if spk is not None else ""
                    print(f"[{t}] {name}{tag}: {seg['text']}", file=self._s, flush=True)
            else:
                t = time.strftime("%H:%M:%S", time.localtime(event["start_ms"] / 1000))
                print(f"[{t}] {name}: {event['text']}", file=self._s, flush=True)
        elif event.get("type") == "lifecycle":
            p = event.get("participant") or {}
            who = f" {p.get('name') or p.get('id')}" if p else ""
            print(f"  · {event['event']}{who}", file=self._s, flush=True)

    def close(self) -> None:
        pass


class ListSink:
    """Накапливает события в памяти: для тестов."""

    def __init__(self):
        self.events: list[dict] = []

    def emit(self, event: dict) -> None:
        self.events.append(event)

    def close(self) -> None:
        pass


class MultiSink:
    def __init__(self, *sinks):
        self.sinks = [s for s in sinks if s is not None]

    def emit(self, event: dict) -> None:
        for s in self.sinks:
            try:
                s.emit(event)
            except Exception:  # один сломанный получатель не должен ронять остальных
                import logging

                logging.getLogger("hub.sinks").exception("sink failed")

    def close(self) -> None:
        for s in self.sinks:
            s.close()
