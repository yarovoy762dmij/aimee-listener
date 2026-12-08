from __future__ import annotations

import argparse
import asyncio
import ipaddress
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Sequence


PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from hub.__main__ import load_project_env  # noqa: E402
from hub.config import Config  # noqa: E402


CONNECTOR_SHUTDOWN_TIMEOUT = 35.0
HUB_SHUTDOWN_TIMEOUT = 10.0
FORCED_EXIT_TIMEOUT = 5.0
HUB_READINESS_TIMEOUT = 20.0
HUB_PROBE_INTERVAL = 0.2
HUB_READY_MARKER = "AIMEE_LISTENER_HUB_READY "
MIN_NODE_VERSION = (22, 12, 0)
NODE_VERSION_PATTERN = re.compile(
    r"^v?(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$"
)
CONNECTOR_ENV_KEYS = {"path", "probe_channel", "pythonutf8"}
WINDOWS_NODE_ENV_KEYS = {
    "appdata",
    "comspec",
    "homedrive",
    "homepath",
    "localappdata",
    "number_of_processors",
    "os",
    "pathext",
    "programdata",
    "programfiles",
    "programfiles(x86)",
    "public",
    "processor_architecture",
    "processor_architew6432",
    "processor_identifier",
    "processor_level",
    "processor_revision",
    "systemdrive",
    "systemroot",
    "temp",
    "tmp",
    "userprofile",
    "username",
    "userdomain",
    "windir",
}


class SupervisorError(Exception):
    pass


class StartupCancelled(Exception):
    pass


@dataclass(frozen=True)
class ConnectorSpec:
    name: str
    platform: str
    url: str | None = None


@dataclass
class ManagedProcess:
    name: str
    process: asyncio.subprocess.Process
    wait_task: asyncio.Task[int]
    log_tasks: tuple[asyncio.Task[None], asyncio.Task[None]]
    shutdown_sent: bool = False


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Запустить AIMEE Listener и выбранные коннекторы.")
    parser.add_argument("--discord", action="store_true", help="запустить Discord Bot")
    parser.add_argument("--telemost-url", help="запустить Browser Connector для Telemost")
    parser.add_argument("--mtslink-url", help="запустить Browser Connector для MTS Link")
    parser.add_argument("--host", help="адрес прослушивания Hub (по умолчанию из LISTENER_HOST)")
    parser.add_argument("--port", type=int, help="порт Hub (по умолчанию из LISTENER_PORT)")
    parser.add_argument("--policy", choices=("always", "on_speech"), help="политика открытия ASR")
    return parser


def selected_connectors(args: argparse.Namespace) -> list[ConnectorSpec]:
    selected = []
    if args.discord:
        selected.append(ConnectorSpec("discord", "discord"))
    if args.telemost_url:
        selected.append(ConnectorSpec("telemost", "telemost", args.telemost_url))
    if args.mtslink_url:
        selected.append(ConnectorSpec("mtslink", "mtslink", args.mtslink_url))
    return selected


def hub_loopback_host(host: str) -> str:
    if host == "0.0.0.0":
        return "127.0.0.1"
    if host == "::":
        return "::1"
    return host


def make_hub_url(host: str, port: int) -> str:
    target = hub_loopback_host(host)
    try:
        parsed = ipaddress.ip_address(target)
    except ValueError:
        parsed = None
    if isinstance(parsed, ipaddress.IPv6Address):
        target = f"[{target}]"
    return f"ws://{target}:{port}"


def prepare_config(args: argparse.Namespace) -> Config:
    load_project_env()
    config = Config.from_env()
    for name in ("host", "port", "policy"):
        value = getattr(args, name)
        if value is not None:
            setattr(config, name, value)
    config.validate()
    return config


class Supervisor:
    def __init__(
        self,
        config: Config,
        connectors: Sequence[ConnectorSpec],
        *,
        root: Path = PROJECT_ROOT,
        check_dependencies: bool = True,
        readiness_timeout: float = HUB_READINESS_TIMEOUT,
        connector_timeout: float = CONNECTOR_SHUTDOWN_TIMEOUT,
        hub_timeout: float = HUB_SHUTDOWN_TIMEOUT,
        force_timeout: float = FORCED_EXIT_TIMEOUT,
        log: Callable[[str], None] | None = None,
    ) -> None:
        self.config = config
        self.connectors = list(connectors)
        self.root = root
        self.check_dependencies = check_dependencies
        self.readiness_timeout = readiness_timeout
        self.connector_timeout = connector_timeout
        self.hub_timeout = hub_timeout
        self.force_timeout = force_timeout
        self.log = log or (lambda line: print(line, flush=True))

        self.processes: dict[str, ManagedProcess] = {}
        self._process_lock = asyncio.Lock()
        self._shutdown_event = asyncio.Event()
        self._hub_ready_event = asyncio.Event()
        self._shutdown_task: asyncio.Task[None] | None = None
        self._monitor_task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._previous_sigint = None
        self._sigint_received = False
        self._no_new_processes = False
        self.shutdown_runs = 0
        self.exit_code = 0
        self._reported_exits: set[str] = set()
        self._redactions = self._sensitive_values()

    def _sensitive_values(self) -> list[str]:
        values = []
        sensitive_markers = ("TOKEN", "KEY", "SECRET", "PASSWORD", "CLIENT_ID", "APPLICATION_ID")
        for key, value in os.environ.items():
            if value and any(part in key.upper() for part in sensitive_markers):
                values.append(value)
        if any(connector.name == "discord" for connector in self.connectors):
            discord_env_file = self.root / "connectors" / "discord" / ".env"
            if discord_env_file.is_file():
                try:
                    lines = discord_env_file.read_text(encoding="utf-8").splitlines()
                except OSError as error:
                    raise SupervisorError(
                        "Не удалось прочитать connectors\\discord\\.env для фильтрации секретов в логах."
                    ) from error
                for line in lines:
                    entry = line.strip()
                    if not entry or entry.startswith("#"):
                        continue
                    if entry.startswith("export "):
                        entry = entry[len("export "):].lstrip()
                    key, separator, raw_value = entry.partition("=")
                    if not separator or not any(
                        part in key.upper() for part in sensitive_markers
                    ):
                        continue
                    value = raw_value.strip()
                    if value[:1] in ("'", '"'):
                        quote = value[0]
                        closing_quote = value.find(quote, 1)
                        value = value[1:closing_quote] if closing_quote >= 0 else value[1:]
                    else:
                        value = re.split(r"\s+#", value, maxsplit=1)[0].strip()
                    if value:
                        values.append(value)
        values.extend(spec.url for spec in self.connectors if spec.url)
        return sorted(set(values), key=len, reverse=True)

    def _emit(self, prefix: str, message: str) -> None:
        for value in self._redactions:
            message = message.replace(value, "[REDACTED]")
        self.log(f"[{prefix}] {message}")

    def _validate_dependencies(self) -> None:
        if not self.check_dependencies:
            return
        if not shutil.which("node"):
            raise SupervisorError("Требуется Node.js >= 22.12.0; Node.js не найден в PATH.")
        self._validate_node_version()

        required = [
            self.root / "connectors" / "node_modules" / "ws",
        ]
        install_commands = ["cd connectors; npm ci"]
        for connector in self.connectors:
            if connector.name == "discord":
                package_dir = self.root / "connectors" / "discord"
                required.extend(
                    package_dir / "node_modules" / package
                    for package in (
                        "discord.js",
                        "@discordjs/voice",
                        "@snazzah/davey",
                        "libsodium-wrappers",
                        "opusscript",
                        "prism-media",
                    )
                )
                install_commands.append("cd connectors\\discord; npm ci")
            elif connector.name in ("telemost", "mtslink"):
                package_dir = self.root / "connectors" / "browser"
                required.append(package_dir / "node_modules" / "playwright")
                install_commands.append(
                    "cd connectors\\browser; npm ci; npx playwright install chromium"
                )

        missing = [path for path in required if not path.is_dir()]
        if missing:
            commands = "\n  ".join(dict.fromkeys(install_commands))
            raise SupervisorError(
                "Не найдены зависимости Node.js: "
                + ", ".join(str(path.relative_to(self.root)) for path in missing)
                + "\nУстановите вручную:\n  "
                + commands
            )

    def _validate_node_version(self) -> None:
        try:
            result = subprocess.run(
                ["node", "--version"],
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            )
        except (OSError, subprocess.TimeoutExpired) as error:
            raise SupervisorError(
                "Требуется Node.js >= 22.12.0; не удалось получить версию командой node --version."
            ) from error

        found = (result.stdout or result.stderr).strip()
        match = NODE_VERSION_PATTERN.fullmatch(found)
        if result.returncode != 0 or match is None:
            raise SupervisorError(
                f"Требуется Node.js >= 22.12.0; обнаружена версия {found or 'неизвестна'}."
            )
        version = tuple(int(match.group(index)) for index in range(1, 4))
        prerelease = bool(match.group(4))
        if version < MIN_NODE_VERSION or (version == MIN_NODE_VERSION and prerelease):
            raise SupervisorError(
                f"Требуется Node.js >= 22.12.0; обнаружена версия {found}."
            )

    def _validate_discord_env_file(self) -> None:
        if not any(connector.name == "discord" for connector in self.connectors):
            return
        env_file = self.root / "connectors" / "discord" / ".env"
        if not env_file.is_file():
            raise SupervisorError(
                "Не найден connectors\\discord\\.env. Создайте его из шаблона командой: "
                "Copy-Item connectors\\discord\\.env.example connectors\\discord\\.env"
            )

    def _check_port_available(self) -> None:
        host = self.config.host
        port = self.config.port
        if not host or not 1 <= port <= 65535:
            raise SupervisorError(f"Недопустимый адрес Hub: host={host!r}, port={port!r}.")
        try:
            addresses = socket.getaddrinfo(
                host,
                port,
                family=socket.AF_UNSPEC,
                type=socket.SOCK_STREAM,
                flags=socket.AI_PASSIVE,
            )
        except OSError as error:
            raise SupervisorError(f"Не удалось разрешить адрес Hub {host!r}: {error}") from error
        if not addresses:
            raise SupervisorError(f"Не удалось определить адрес Hub {host!r}.")

        checked = set()
        for family, socktype, proto, _, address in addresses:
            target = (family, socktype, proto, address)
            if target in checked:
                continue
            checked.add(target)
            listener = socket.socket(family, socktype, proto)
            try:
                exclusive = getattr(socket, "SO_EXCLUSIVEADDRUSE", None)
                if exclusive is not None:
                    listener.setsockopt(socket.SOL_SOCKET, exclusive, 1)
                listener.bind(address)
            except OSError as error:
                raise SupervisorError(
                    f"Порт Hub занят или недоступен: host={host}, port={port} ({error}). "
                    "Другой Hub не будет запущен."
                ) from error
            finally:
                listener.close()

    def preflight(self) -> None:
        if not self.connectors:
            raise SupervisorError("Не выбран ни один коннектор; укажите --discord, --telemost-url или --mtslink-url.")
        self._validate_discord_env_file()
        self._validate_dependencies()
        self._check_port_available()

    def _hub_command(self) -> list[str]:
        return [
            sys.executable,
            "-u",
            "-m",
            "hub",
            "--host",
            self.config.host,
            "--port",
            str(self.config.port),
            "--policy",
            self.config.policy,
        ]

    def _connector_command(self, connector: ConnectorSpec) -> list[str]:
        if connector.name == "discord":
            return ["node", "--env-file=.env", "connect.js"]
        return [
            "node",
            "connect.js",
            "--platform",
            connector.platform,
            "--url",
            connector.url or "",
        ]

    def _connector_cwd(self, connector: ConnectorSpec) -> Path:
        if connector.name == "discord":
            return self.root / "connectors" / "discord"
        return self.root / "connectors" / "browser"

    async def _read_output(self, reader: asyncio.StreamReader, prefix: str) -> None:
        while True:
            line = await reader.readline()
            if not line:
                return
            message = line.decode("utf-8", errors="replace").rstrip("\r\n")
            if prefix == "HUB" and HUB_READY_MARKER in message:
                self._hub_ready_event.set()
            self._emit(prefix, message)

    async def _start_process(
        self,
        name: str,
        command: Sequence[str],
        cwd: Path,
        env: dict[str, str],
    ) -> ManagedProcess:
        async with self._process_lock:
            if self._no_new_processes:
                raise StartupCancelled()
            self._emit(name.upper(), "starting")
            try:
                process = await asyncio.create_subprocess_exec(
                    *command,
                    cwd=str(cwd),
                    env=env,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                )
            except OSError as error:
                raise SupervisorError(f"Не удалось запустить {name}: {error}") from error

            if process.stdout is None or process.stderr is None:
                raise SupervisorError(f"Не удалось подключить логи процесса {name}.")
            child = ManagedProcess(
                name=name,
                process=process,
                wait_task=asyncio.create_task(process.wait()),
                log_tasks=(
                    asyncio.create_task(self._read_output(process.stdout, name.upper())),
                    asyncio.create_task(self._read_output(process.stderr, name.upper())),
                ),
            )
            self.processes[name] = child
            return child

    async def _wait_for_hub_ready(self, hub: ManagedProcess) -> bool:
        deadline = asyncio.get_running_loop().time() + self.readiness_timeout
        probe_host = hub_loopback_host(self.config.host)
        last_error: OSError | None = None
        marker_task = asyncio.create_task(self._hub_ready_event.wait())
        shutdown_task = asyncio.create_task(self._shutdown_event.wait())

        try:
            remaining = deadline - asyncio.get_running_loop().time()
            done, _ = await asyncio.wait(
                {marker_task, shutdown_task, hub.wait_task},
                timeout=max(remaining, 0),
                return_when=asyncio.FIRST_COMPLETED,
            )
            if shutdown_task in done:
                if self._shutdown_task is not None:
                    await self._shutdown_task
                return False
            if hub.wait_task in done:
                raise SupervisorError(
                    f"Hub завершился до готовности (код {hub.wait_task.result()})."
                )
            if marker_task not in done:
                raise SupervisorError(
                    f"Hub не сообщил о готовности за {self.readiness_timeout:g} с."
                )

            while asyncio.get_running_loop().time() < deadline:
                if self._shutdown_event.is_set():
                    if self._shutdown_task is not None:
                        await self._shutdown_task
                    return False
                if hub.wait_task.done():
                    code = hub.wait_task.result()
                    raise SupervisorError(f"Hub завершился во время проверки готовности (код {code}).")

                remaining = deadline - asyncio.get_running_loop().time()
                probe = asyncio.create_task(asyncio.open_connection(probe_host, self.config.port))
                watched = {probe, hub.wait_task, shutdown_task}
                done, _ = await asyncio.wait(
                    watched,
                    timeout=min(HUB_PROBE_INTERVAL, remaining),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if shutdown_task in done:
                    if not probe.done():
                        probe.cancel()
                        await asyncio.gather(probe, return_exceptions=True)
                    if self._shutdown_task is not None:
                        await self._shutdown_task
                    return False
                if hub.wait_task in done:
                    if not probe.done():
                        probe.cancel()
                        await asyncio.gather(probe, return_exceptions=True)
                    code = hub.wait_task.result()
                    raise SupervisorError(f"Hub завершился до готовности (код {code}).")
                if probe in done:
                    try:
                        _, writer = probe.result()
                    except OSError as error:
                        last_error = error
                        delay = min(
                            HUB_PROBE_INTERVAL,
                            max(0.0, deadline - asyncio.get_running_loop().time()),
                        )
                        if delay:
                            await asyncio.sleep(delay)
                    else:
                        writer.close()
                        try:
                            await writer.wait_closed()
                        except OSError:
                            pass
                        if hub.wait_task.done():
                            raise SupervisorError(
                                f"Hub завершился во время проверки готовности (код {hub.wait_task.result()})."
                            )
                        self._emit("HUB", f"ready at {self.config.host}:{self.config.port}")
                        return True
                else:
                    probe.cancel()
                    await asyncio.gather(probe, return_exceptions=True)
        finally:
            for task in (marker_task, shutdown_task):
                if not task.done():
                    task.cancel()
            await asyncio.gather(marker_task, shutdown_task, return_exceptions=True)

        detail = f" ({last_error})" if last_error else ""
        raise SupervisorError(
            f"Hub не стал доступен на {self.config.host}:{self.config.port} "
            f"за {self.readiness_timeout:g} с{detail}."
        )

    def _connector_environment(self) -> dict[str, str]:
        allowed = set(CONNECTOR_ENV_KEYS)
        if os.name == "nt":
            allowed.update(WINDOWS_NODE_ENV_KEYS)
        environment = {
            key: value
            for key, value in os.environ.items()
            if key.casefold() in allowed
        }
        environment["HUB_URL"] = make_hub_url(self.config.host, self.config.port)
        environment["PYTHONUTF8"] = "1"
        return environment

    async def _send_shutdown(self, child: ManagedProcess) -> None:
        if child.shutdown_sent or child.wait_task.done():
            return
        child.shutdown_sent = True
        stream = child.process.stdin
        if stream is None:
            self._emit(child.name.upper(), "stdin недоступен для штатного shutdown.")
            self.exit_code = 1
            return
        try:
            stream.write(b"shutdown\n")
            await asyncio.wait_for(stream.drain(), timeout=2.0)
        except (BrokenPipeError, ConnectionResetError, OSError, asyncio.TimeoutError) as error:
            self._emit(child.name.upper(), f"не удалось отправить shutdown через stdin: {error}")
        finally:
            try:
                stream.close()
                await stream.wait_closed()
            except (BrokenPipeError, ConnectionResetError, OSError, RuntimeError) as error:
                self._emit(child.name.upper(), f"ошибка закрытия stdin: {error}")
                self.exit_code = 1

    async def _force_kill_tree(self, child: ManagedProcess) -> None:
        self._emit(child.name.upper(), "forced shutdown: taskkill /T /F")
        if self.processes.get(child.name) is not child:
            self._emit(
                child.name.upper(),
                "отказ от принудительного завершения: процесс не принадлежит этому Worker.",
            )
            self.exit_code = 1
            return
        if child.wait_task.done():
            return
        if os.name == "nt":
            killer = None
            try:
                killer = await asyncio.create_subprocess_exec(
                    "taskkill",
                    "/PID",
                    str(child.process.pid),
                    "/T",
                    "/F",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    creationflags=getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0),
                )
                stdout, stderr = await asyncio.wait_for(
                    killer.communicate(),
                    timeout=self.force_timeout,
                )
                if killer.returncode != 0:
                    detail = (stderr or stdout).decode("utf-8", errors="replace").strip()
                    suffix = f": {detail}" if detail else ""
                    self._emit(
                        child.name.upper(),
                        f"taskkill завершился с кодом {killer.returncode}{suffix}",
                    )
                    self.exit_code = 1
            except asyncio.TimeoutError:
                self._emit(child.name.upper(), "taskkill не завершился за отведённое время.")
                self.exit_code = 1
                if killer is not None and killer.returncode is None:
                    try:
                        killer.kill()
                    except ProcessLookupError:
                        pass
                    except OSError as kill_error:
                        self._emit(child.name.upper(), f"не удалось остановить процесс taskkill: {kill_error}")
                        self.exit_code = 1
                    try:
                        await asyncio.wait_for(killer.wait(), timeout=min(self.force_timeout, 1.0))
                    except asyncio.TimeoutError:
                        self._emit(child.name.upper(), "не удалось остановить процесс taskkill.")
            except OSError as error:
                self._emit(child.name.upper(), f"taskkill failed: {error}")
                self.exit_code = 1
        if not child.wait_task.done():
            try:
                child.process.kill()
            except ProcessLookupError:
                pass
            except OSError as error:
                self._emit(child.name.upper(), f"не удалось завершить процесс: {error}")
                self.exit_code = 1
        if not child.wait_task.done():
            try:
                await asyncio.wait_for(
                    asyncio.shield(child.wait_task),
                    timeout=self.force_timeout,
                )
            except asyncio.TimeoutError:
                self._emit(child.name.upper(), "не удалось подтвердить принудительное завершение Worker.")
                self.exit_code = 1

    async def _wait_group(self, children: Sequence[ManagedProcess], timeout: float) -> None:
        active = [child for child in children if not child.wait_task.done()]
        if active:
            _, pending = await asyncio.wait(
                [child.wait_task for child in active],
                timeout=timeout,
            )
            pending_tasks = set(pending)
            timed_out = [child for child in active if child.wait_task in pending_tasks]
            for child in timed_out:
                self._emit(
                    child.name.upper(),
                    f"не завершился за {timeout:g} с; принудительно завершаю дерево процессов.",
                )
                self.exit_code = 1
            if timed_out:
                results = await asyncio.gather(
                    *(self._force_kill_tree(child) for child in timed_out),
                    return_exceptions=True,
                )
                for child, result in zip(timed_out, results):
                    if isinstance(result, Exception):
                        self._emit(child.name.upper(), f"ошибка принудительного завершения: {result}")
                        self.exit_code = 1
                _, still_pending = await asyncio.wait(
                    [child.wait_task for child in timed_out],
                    timeout=self.force_timeout,
                )
                for task in still_pending:
                    child = next(child for child in timed_out if child.wait_task is task)
                    self._emit(child.name.upper(), "не удалось подтвердить завершение процесса.")
                    self.exit_code = 1

        finished = [child for child in children if child.wait_task.done()]
        log_tasks = [task for child in finished for task in child.log_tasks]
        if log_tasks:
            done, pending = await asyncio.wait(log_tasks, timeout=self.force_timeout)
            for task in pending:
                task.cancel()
            if pending:
                await asyncio.gather(*pending, return_exceptions=True)
            for task in done:
                try:
                    task.result()
                except Exception as error:
                    self._emit("SUPERVISOR", f"ошибка чтения логов процесса: {error}")

    async def _shutdown(self) -> None:
        self.shutdown_runs += 1
        self._emit("SUPERVISOR", "начинаю штатное завершение.")
        async with self._process_lock:
            children = list(self.processes.values())

        connectors = [child for child in children if child.name != "HUB"]
        send_results = await asyncio.gather(
            *(self._send_shutdown(child) for child in connectors),
            return_exceptions=True,
        )
        for child, result in zip(connectors, send_results):
            if isinstance(result, Exception):
                self._emit(child.name.upper(), f"ошибка отправки shutdown: {result}")
                self.exit_code = 1
        await self._wait_group(connectors, self.connector_timeout)

        hub = self.processes.get("HUB")
        if hub is not None:
            try:
                await self._send_shutdown(hub)
            except Exception as error:
                self._emit("HUB", f"ошибка отправки shutdown: {error}")
                self.exit_code = 1
            await self._wait_group([hub], self.hub_timeout)
        self._emit("SUPERVISOR", "завершение закончено.")

    def _schedule_shutdown(self, exit_code: int | None = None) -> asyncio.Task[None]:
        if exit_code is not None:
            self.exit_code = max(self.exit_code, exit_code)
        if self._shutdown_task is None:
            self._no_new_processes = True
            self._shutdown_task = asyncio.create_task(self._shutdown())
        self._shutdown_event.set()
        return self._shutdown_task

    def _on_sigint(self, signum, frame) -> None:
        if self._sigint_received:
            return
        self._sigint_received = True
        if self._loop is not None and not self._loop.is_closed():
            self._loop.call_soon_threadsafe(self._schedule_shutdown)

    async def _monitor_processes(self) -> None:
        try:
            while self._shutdown_task is None:
                for child in self.processes.values():
                    if not child.wait_task.done() or child.name in self._reported_exits:
                        continue
                    self._reported_exits.add(child.name)
                    code = child.wait_task.result()
                    if child.name == "HUB":
                        self._emit("HUB", f"завершился неожиданно (код {code}).")
                        self._schedule_shutdown(exit_code=1)
                        return
                    self._emit(child.name.upper(), f"процесс завершился (код {code}); перезапуска не будет.")
                    if code != 0:
                        self.exit_code = 1

                if self._shutdown_task is not None:
                    return
                connector_processes = [
                    child for child in self.processes.values() if child.name != "HUB"
                ]
                if connector_processes and all(child.wait_task.done() for child in connector_processes):
                    self._emit("SUPERVISOR", "все коннекторы завершились.")
                    self._schedule_shutdown()
                    return

                waiting = {
                    child.wait_task: child
                    for child in self.processes.values()
                    if not child.wait_task.done()
                }
                if not waiting:
                    self._schedule_shutdown()
                    return
                await asyncio.wait(
                    waiting,
                    return_when=asyncio.FIRST_COMPLETED,
                )
        except Exception as error:
            self._emit("SUPERVISOR", f"ошибка мониторинга процессов: {error}")
            self._schedule_shutdown(exit_code=1)

    def _install_sigint_handler(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._previous_sigint = signal.getsignal(signal.SIGINT)
        signal.signal(signal.SIGINT, self._on_sigint)

    def _restore_sigint_handler(self) -> None:
        if self._previous_sigint is not None:
            signal.signal(signal.SIGINT, self._previous_sigint)
            self._previous_sigint = None

    async def run(self) -> int:
        self._install_sigint_handler()
        try:
            self.preflight()
            if self._no_new_processes:
                return self.exit_code

            env = os.environ.copy()
            hub = await self._start_process(
                "HUB",
                self._hub_command(),
                self.root,
                {**env, "PYTHONUTF8": "1"},
            )
            if not await self._wait_for_hub_ready(hub):
                if self._shutdown_task is not None:
                    await self._shutdown_task
                return self.exit_code

            connector_env = self._connector_environment()
            for connector in self.connectors:
                if self._no_new_processes:
                    break
                if hub.wait_task.done():
                    raise SupervisorError(
                        f"Hub завершился до запуска {connector.name} "
                        f"(код {hub.wait_task.result()})."
                    )
                await self._start_process(
                    connector.name.upper(),
                    self._connector_command(connector),
                    self._connector_cwd(connector),
                    connector_env,
                )

            if self._no_new_processes:
                if self._shutdown_task is not None:
                    await self._shutdown_task
                return self.exit_code

            self._monitor_task = asyncio.create_task(self._monitor_processes())
            await self._shutdown_event.wait()
            if self._shutdown_task is not None:
                await self._shutdown_task
        except StartupCancelled:
            if self._shutdown_task is not None:
                await self._shutdown_task
        except (SupervisorError, OSError, ValueError) as error:
            self._emit("SUPERVISOR", str(error))
            self._schedule_shutdown(exit_code=1)
            if self._shutdown_task is not None:
                await self._shutdown_task
        finally:
            if self._shutdown_task is None and self.processes:
                self._schedule_shutdown(exit_code=self.exit_code)
            if self._shutdown_task is not None and not self._shutdown_task.done():
                await self._shutdown_task
            if self._monitor_task is not None and not self._monitor_task.done():
                self._monitor_task.cancel()
                await asyncio.gather(self._monitor_task, return_exceptions=True)
            self._restore_sigint_handler()
        return self.exit_code


def _apply_config(args: argparse.Namespace, parser: argparse.ArgumentParser) -> tuple[Config, list[ConnectorSpec]]:
    connectors = selected_connectors(args)
    if not connectors:
        parser.error("выберите хотя бы один источник: --discord, --telemost-url или --mtslink-url")
    try:
        config = prepare_config(args)
    except ValueError as error:
        parser.error(f"ошибка конфигурации Hub: {error}")
    return config, connectors


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config, connectors = _apply_config(args, parser)
    if config.policy == "always" and any(item.name in ("telemost", "mtslink") for item in connectors):
        print(
            "[SUPERVISOR] Предупреждение: policy=always может расходовать Deepgram "
            "на пустых браузерных аудиотреках.",
            flush=True,
        )
    try:
        return asyncio.run(Supervisor(config, connectors).run())
    except SupervisorError as error:
        print(f"[SUPERVISOR] {error}", flush=True)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
