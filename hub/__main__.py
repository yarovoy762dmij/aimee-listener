"""Запуск: python -m hub [--host H] [--port P] [--policy always|on_speech] [--out PATH] [--interim]

Ключ Deepgram берётся только из переменной окружения DEEPGRAM_API_KEY.
Для проверки без интернета: --asr-url ws://127.0.0.1:8899/v1/listen (мок из tools/mock_deepgram.py).
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import sys
import threading
from pathlib import Path

from dotenv import load_dotenv

from .config import Config
from .server import Hub
from .sinks import ConsoleSink, JsonlSink, MultiSink


def load_project_env(dotenv_path: Path | None = None) -> None:
    path = dotenv_path or Path(__file__).resolve().parent.parent / ".env"
    load_dotenv(dotenv_path=path, override=False)


def _start_stdin_shutdown_listener(loop: asyncio.AbstractEventLoop, stop: asyncio.Event, stdin) -> None:
    def read_commands() -> None:
        for line in iter(stdin.readline, ""):
            if line.strip() == "shutdown":
                loop.call_soon_threadsafe(stop.set)
                return

    threading.Thread(target=read_commands, name="hub-stdin-shutdown", daemon=True).start()


async def amain(cfg: Config, stdin=None) -> None:
    sink = MultiSink(JsonlSink(cfg.out_path) if cfg.out_path else None, ConsoleSink() if cfg.print_transcripts else None)
    hub = Hub(cfg, sink)
    await hub.start()
    logging.getLogger("hub").info("AIMEE_LISTENER_HUB_READY %s %s", cfg.host, hub.port)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    _start_stdin_shutdown_listener(loop, stop, stdin if stdin is not None else sys.stdin)
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:  # Windows
            pass
    try:
        await stop.wait()
    finally:
        logging.getLogger("hub").info("остановка: закрываю потоки ASR")
        await hub.stop()
        sink.close()


def main() -> None:
    load_project_env()
    cfg = Config.from_env()
    ap = argparse.ArgumentParser(prog="hub")
    ap.add_argument("--host")
    ap.add_argument("--port", type=int)
    ap.add_argument("--policy", choices=["always", "on_speech"])
    ap.add_argument("--out", help="JSONL с событиями; пустая строка отключает файл")
    ap.add_argument("--asr-url")
    ap.add_argument("--model")
    ap.add_argument("--language")
    ap.add_argument("--diarize-model", help="модель диаризации Deepgram (например latest)")
    ap.add_argument("--interim", action="store_true")
    ap.add_argument("--quiet", action="store_true", help="не печатать реплики в консоль")
    ap.add_argument("-v", "--verbose", action="store_true")
    a = ap.parse_args()
    for name in ("host", "port", "policy", "model", "language"):
        if getattr(a, name) is not None:
            setattr(cfg, name, getattr(a, name))
    if a.asr_url:
        cfg.asr_url = a.asr_url
    if a.diarize_model is not None:
        cfg.diarize_model = a.diarize_model or None
    if a.out is not None:
        cfg.out_path = a.out or None
    if a.interim:
        cfg.interim = True
    if a.quiet:
        cfg.print_transcripts = False
    logging.basicConfig(level=logging.DEBUG if a.verbose else logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    try:
        cfg.validate()
    except ValueError as e:
        raise SystemExit(f"Ошибка настроек: {e}")
    asyncio.run(amain(cfg))


if __name__ == "__main__":
    main()
