from __future__ import annotations

import asyncio
import contextlib
import io
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import unittest
from argparse import Namespace
from pathlib import Path
from unittest.mock import AsyncMock, patch

from scripts.supervisor import (
    ConnectorSpec,
    ManagedProcess,
    Supervisor,
    SupervisorError,
    build_parser,
    main,
    make_hub_url,
    prepare_config,
    selected_connectors,
)
from hub.config import Config


HUB_CHILD = """
import socket
import sys

listener = socket.socket()
listener.bind(("127.0.0.1", int(sys.argv[1])))
listener.listen(8)
print("HUB_READY", flush=True)
print("AIMEE_LISTENER_HUB_READY 127.0.0.1 " + str(listener.getsockname()[1]), flush=True)
for line in sys.stdin:
    if line.strip() == "shutdown":
        print("HUB_SHUTDOWN_RECEIVED", flush=True)
        break
listener.close()
"""

CONNECTOR_CHILD = """
import sys

name = sys.argv[1]
print(name + "_START", flush=True)
for line in sys.stdin:
    if line.strip() == "shutdown":
        print(name + "_SHUTDOWN_RECEIVED", flush=True)
        break
"""

SELF_EXIT_CONNECTOR_CHILD = """
import sys

name = sys.argv[1]
print(name + "_START", flush=True)
print(name + "_SELF_EXIT", flush=True)
"""

TREE_CONNECTOR_CHILD = """
import subprocess
import sys
import time

name = sys.argv[1]
grandchild = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
print(name + "_GRANDCHILD_PID=" + str(grandchild.pid), flush=True)
for line in sys.stdin:
    if line.strip() == "shutdown":
        print(name + "_SHUTDOWN_RECEIVED", flush=True)
while True:
    time.sleep(60)
"""

STUCK_CONNECTOR_CHILD = """
import sys
import time

name = sys.argv[1]
print(name + "_START", flush=True)
for line in sys.stdin:
    if line.strip() == "shutdown":
        print(name + "_SHUTDOWN_RECEIVED", flush=True)
        break
while True:
    time.sleep(60)
"""

RUSSIAN_CONNECTOR_CHILD = """
print("Аудиотрек подключен", flush=True)
"""


def free_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


class ChildProcessSupervisor(Supervisor):
    def __init__(self, *args, stuck=(), russian=(), self_exit=(), tree=(), **kwargs):
        super().__init__(*args, **kwargs)
        self.stuck = set(stuck)
        self.russian = set(russian)
        self.self_exit = set(self_exit)
        self.tree = set(tree)
        self.connector_launches: dict[str, int] = {}
        self.force_calls = 0

    def _validate_discord_env_file(self) -> None:
        return

    def _hub_command(self) -> list[str]:
        return [sys.executable, "-u", "-c", HUB_CHILD, str(self.config.port)]

    def _connector_command(self, connector: ConnectorSpec) -> list[str]:
        self.connector_launches[connector.name] = self.connector_launches.get(connector.name, 0) + 1
        if connector.name in self.russian:
            return [sys.executable, "-u", "-c", RUSSIAN_CONNECTOR_CHILD]
        if connector.name in self.tree:
            script = TREE_CONNECTOR_CHILD
        elif connector.name in self.self_exit:
            script = SELF_EXIT_CONNECTOR_CHILD
        else:
            script = STUCK_CONNECTOR_CHILD if connector.name in self.stuck else CONNECTOR_CHILD
        return [sys.executable, "-u", "-c", script, connector.name]

    async def _force_kill_tree(self, child) -> None:
        self.force_calls += 1
        await super()._force_kill_tree(child)


class SupervisorTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.lines: list[str] = []
        self.events: asyncio.Queue[str] = asyncio.Queue()

    def log(self, line: str) -> None:
        self.lines.append(line)
        self.events.put_nowait(line)

    async def wait_for_line(self, text: str, timeout: float = 5.0) -> str:
        for line in self.lines:
            if text in line:
                return line
        while True:
            line = await asyncio.wait_for(self.events.get(), timeout=timeout)
            if text in line:
                return line

    def make_supervisor(
        self,
        connectors: list[ConnectorSpec],
        *,
        port: int | None = None,
        **kwargs,
    ) -> ChildProcessSupervisor:
        config = Config(host="127.0.0.1", port=port or free_port(), policy="on_speech")
        return ChildProcessSupervisor(
            config,
            connectors,
            check_dependencies=False,
            log=self.log,
            **kwargs,
        )

    async def test_fake_discord_worker_does_not_require_discord_env_file(self):
        with tempfile.TemporaryDirectory() as directory:
            supervisor = ChildProcessSupervisor(
                Config(host="127.0.0.1", port=free_port(), policy="on_speech"),
                [ConnectorSpec("discord", "discord")],
                root=Path(directory),
                check_dependencies=False,
                log=self.log,
            )

            supervisor.preflight()

    def test_connector_selection_is_independent_and_combinable(self):
        parser = build_parser()
        cases = [
            (["--discord"], ["discord"]),
            (["--telemost-url", "https://telemost.test/room"], ["telemost"]),
            (["--mtslink-url", "https://mts.test/room"], ["mtslink"]),
            (
                [
                    "--discord",
                    "--telemost-url",
                    "https://telemost.test/room",
                    "--mtslink-url",
                    "https://mts.test/room",
                ],
                ["discord", "telemost", "mtslink"],
            ),
        ]
        for argv, expected in cases:
            with self.subTest(argv=argv):
                connectors = selected_connectors(parser.parse_args(argv))
                self.assertEqual([item.name for item in connectors], expected)

    async def test_hub_starts_once_connectors_wait_for_ready_and_hub_stops_last(self):
        connectors = [
            ConnectorSpec("discord", "discord"),
            ConnectorSpec("telemost", "telemost", "https://telemost.test/room"),
            ConnectorSpec("mtslink", "mtslink", "https://mts.test/room"),
        ]
        supervisor = self.make_supervisor(connectors)
        running = asyncio.create_task(supervisor.run())

        await self.wait_for_line("HUB_READY")
        for connector in connectors:
            await self.wait_for_line(f"{connector.name}_START")

        hub_ready_index = next(i for i, line in enumerate(self.lines) if "HUB_READY" in line)
        connector_start_indices = [
            next(i for i, line in enumerate(self.lines) if f"{connector.name}_START" in line)
            for connector in connectors
        ]
        self.assertTrue(all(index > hub_ready_index for index in connector_start_indices))
        self.assertEqual(sum(line == "[HUB] starting" for line in self.lines), 1)

        supervisor._on_sigint(None, None)
        supervisor._on_sigint(None, None)
        self.assertEqual(await asyncio.wait_for(running, timeout=8), 0)
        self.assertEqual(supervisor.shutdown_runs, 1)

        connector_shutdown_indices = [
            next(i for i, line in enumerate(self.lines) if f"{connector.name}_SHUTDOWN_RECEIVED" in line)
            for connector in connectors
        ]
        hub_shutdown_index = next(i for i, line in enumerate(self.lines) if "HUB_SHUTDOWN_RECEIVED" in line)
        self.assertTrue(all(index < hub_shutdown_index for index in connector_shutdown_indices))

    async def test_occupied_port_refuses_to_launch_hub(self):
        with socket.socket() as occupied:
            occupied.bind(("127.0.0.1", 0))
            occupied.listen(1)
            port = occupied.getsockname()[1]
            supervisor = self.make_supervisor(
                [ConnectorSpec("telemost", "telemost", "https://telemost.test/room")],
                port=port,
            )
            result = await supervisor.run()

        self.assertEqual(result, 1)
        self.assertNotIn("HUB", supervisor.processes)
        self.assertTrue(any("Другой Hub не будет запущен" in line for line in self.lines))

    async def test_hub_bind_race_is_detected_before_connectors_start(self):
        class RaceSupervisor(ChildProcessSupervisor):
            def _hub_command(self) -> list[str]:
                self.racing_listener = socket.socket()
                self.racing_listener.bind(("127.0.0.1", self.config.port))
                self.racing_listener.listen(1)
                return super()._hub_command()

        supervisor = RaceSupervisor(
            Config(host="127.0.0.1", port=free_port(), policy="on_speech"),
            [ConnectorSpec("telemost", "telemost", "https://t.test")],
            check_dependencies=False,
            readiness_timeout=3,
            log=self.log,
        )
        try:
            result = await asyncio.wait_for(supervisor.run(), timeout=6)
        finally:
            supervisor.racing_listener.close()

        self.assertEqual(result, 1)
        self.assertNotIn("TELEMOST", supervisor.processes)
        self.assertTrue(any("Hub завершился до готовности" in line for line in self.lines))

    async def test_supervisor_shutdown_command_reaches_connectors_then_hub(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("discord", "discord"), ConnectorSpec("telemost", "telemost", "https://t.test")]
        )
        running = asyncio.create_task(supervisor.run())
        await self.wait_for_line("discord_START")
        await self.wait_for_line("telemost_START")
        supervisor._on_sigint(None, None)
        self.assertEqual(await asyncio.wait_for(running, timeout=8), 0)

        discord_line = next(i for i, line in enumerate(self.lines) if "discord_SHUTDOWN_RECEIVED" in line)
        telemost_line = next(i for i, line in enumerate(self.lines) if "telemost_SHUTDOWN_RECEIVED" in line)
        hub_line = next(i for i, line in enumerate(self.lines) if "HUB_SHUTDOWN_RECEIVED" in line)
        self.assertLess(discord_line, hub_line)
        self.assertLess(telemost_line, hub_line)

    async def test_connector_timeout_invokes_tree_kill_fallback(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("telemost", "telemost", "https://t.test")],
            stuck=("telemost",),
            connector_timeout=0.1,
            force_timeout=2.0,
        )
        running = asyncio.create_task(supervisor.run())
        await self.wait_for_line("telemost_START")
        supervisor._on_sigint(None, None)
        await self.wait_for_line("telemost_SHUTDOWN_RECEIVED")
        self.assertEqual(await asyncio.wait_for(running, timeout=8), 1)
        self.assertEqual(supervisor.force_calls, 1)
        self.assertTrue(any("принудительно завершаю дерево процессов" in line for line in self.lines))

    async def test_force_kill_refuses_process_not_owned_by_worker(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("telemost", "telemost", "https://t.test")]
        )
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            "import time; time.sleep(60)",
            stdin=asyncio.subprocess.DEVNULL,
        )
        child = ManagedProcess(
            name="FOREIGN",
            process=process,
            wait_task=asyncio.create_task(process.wait()),
            log_tasks=(),
        )
        try:
            await supervisor._force_kill_tree(child)
            self.assertIsNone(process.returncode)
            self.assertTrue(any("не принадлежит этому Worker" in line for line in self.lines))
        finally:
            if process.returncode is None:
                try:
                    process.kill()
                except ProcessLookupError:
                    pass
            await process.wait()

    async def test_taskkill_failure_is_reported_and_worker_exit_is_verified(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("telemost", "telemost", "https://t.test")],
            force_timeout=0.1,
        )
        exit_future = asyncio.get_running_loop().create_future()

        async def wait_for_worker():
            return await exit_future

        def kill_worker():
            if not exit_future.done():
                exit_future.set_result(1)

        process = type(
            "FakeWorkerProcess",
            (),
            {"pid": 12345, "kill": staticmethod(kill_worker)},
        )()
        child = ManagedProcess(
            name="TELEMOST",
            process=process,
            wait_task=asyncio.create_task(wait_for_worker()),
            log_tasks=(),
        )
        supervisor.processes["TELEMOST"] = child

        class FailedTaskkill:
            returncode = 5

            async def communicate(self):
                return b"", b"Access is denied"

        with patch("scripts.supervisor.os.name", "nt"):
            with patch(
                "scripts.supervisor.asyncio.create_subprocess_exec",
                new=AsyncMock(return_value=FailedTaskkill()),
            ):
                await supervisor._force_kill_tree(child)

        self.assertTrue(child.wait_task.done())
        self.assertEqual(supervisor.exit_code, 1)
        self.assertTrue(any("taskkill завершился с кодом 5" in line for line in self.lines))
        self.assertTrue(any("Access is denied" in line for line in self.lines))

    async def test_unexpected_hub_exit_stops_remaining_connector(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("telemost", "telemost", "https://t.test")]
        )
        running = asyncio.create_task(supervisor.run())
        await self.wait_for_line("telemost_START")
        supervisor.processes["HUB"].process.kill()

        self.assertEqual(await asyncio.wait_for(running, timeout=8), 1)
        self.assertTrue(any("завершился неожиданно" in line for line in self.lines))
        self.assertTrue(any("telemost_SHUTDOWN_RECEIVED" in line for line in self.lines))

    async def test_browser_worker_is_not_restarted_and_utf8_logs_are_preserved(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("telemost", "telemost", "https://t.test")],
            russian=("telemost",),
        )
        result = await asyncio.wait_for(supervisor.run(), timeout=8)

        self.assertEqual(result, 0)
        self.assertEqual(supervisor.connector_launches, {"telemost": 1})
        self.assertTrue(any("Аудиотрек подключен" in line for line in self.lines))
        self.assertTrue(any("HUB_SHUTDOWN_RECEIVED" in line for line in self.lines))

    async def test_self_exited_connector_does_not_stop_hub_or_restart_worker(self):
        supervisor = self.make_supervisor(
            [
                ConnectorSpec("first", "telemost", "https://first.test"),
                ConnectorSpec("second", "mtslink", "https://second.test"),
            ],
            self_exit=("first",),
        )
        running = asyncio.create_task(supervisor.run())
        await self.wait_for_line("first_SELF_EXIT")
        await self.wait_for_line("second_START")

        self.assertFalse(supervisor.processes["HUB"].wait_task.done())
        self.assertFalse(supervisor.processes["SECOND"].wait_task.done())
        self.assertEqual(supervisor.connector_launches, {"first": 1, "second": 1})

        supervisor._on_sigint(None, None)
        self.assertEqual(await asyncio.wait_for(running, timeout=8), 0)
        self.assertEqual(supervisor.connector_launches["first"], 1)

        second_shutdown = next(i for i, line in enumerate(self.lines) if "second_SHUTDOWN_RECEIVED" in line)
        hub_shutdown = next(i for i, line in enumerate(self.lines) if "HUB_SHUTDOWN_RECEIVED" in line)
        self.assertLess(second_shutdown, hub_shutdown)

    @unittest.skipUnless(os.name == "nt", "Windows taskkill tree behavior")
    async def test_timeout_kills_worker_and_its_child_process(self):
        supervisor = self.make_supervisor(
            [ConnectorSpec("tree", "telemost", "https://tree.test")],
            tree=("tree",),
            connector_timeout=0.1,
            force_timeout=3.0,
        )
        running = asyncio.create_task(supervisor.run())
        line = await self.wait_for_line("tree_GRANDCHILD_PID=")
        grandchild_pid = line.rsplit("=", 1)[1]
        supervisor._on_sigint(None, None)

        self.assertEqual(await asyncio.wait_for(running, timeout=12), 1)
        self.assertTrue(supervisor.processes["TREE"].wait_task.done())
        task_list = subprocess.run(
            ["tasklist", "/FI", f"PID eq {grandchild_pid}", "/NH"],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
        self.assertNotRegex(task_list.stdout + task_list.stderr, rf"(?<!\d){re.escape(grandchild_pid)}(?!\d)")

    async def test_real_hub_emits_readiness_only_after_binding_and_shuts_down(self):
        class RealHubSupervisor(Supervisor):
            def _connector_command(self, connector: ConnectorSpec) -> list[str]:
                return [sys.executable, "-u", "-c", CONNECTOR_CHILD, connector.name]

        with tempfile.TemporaryDirectory() as directory:
            config = Config(host="127.0.0.1", port=free_port(), policy="on_speech")
            supervisor = RealHubSupervisor(
                config,
                [ConnectorSpec("telemost", "telemost", "https://t.test")],
                check_dependencies=False,
                log=self.log,
            )
            environment = {
                "DEEPGRAM_URL": "ws://127.0.0.1:1/v1/listen",
                "LISTENER_OUT": str(Path(directory) / "transcripts.jsonl"),
            }
            with patch.dict(os.environ, environment):
                running = asyncio.create_task(supervisor.run())
                await self.wait_for_line("AIMEE_LISTENER_HUB_READY")
                await self.wait_for_line("telemost_START")
                supervisor._on_sigint(None, None)
                self.assertEqual(await asyncio.wait_for(running, timeout=8), 0)

        self.assertTrue(any("остановка: закрываю потоки ASR" in line for line in self.lines))


class SupervisorNodeEnvironmentTests(unittest.IsolatedAsyncioTestCase):
    def test_browser_supervisor_does_not_read_discord_env(self):
        with tempfile.TemporaryDirectory() as directory:
            discord_env = Path(directory) / "connectors" / "discord" / ".env"
            discord_env.parent.mkdir(parents=True)
            discord_env.write_text("DISCORD_TOKEN=unavailable-secret\n", encoding="utf-8")
            with patch.object(Path, "read_text", side_effect=PermissionError("unreadable")):
                supervisor = Supervisor(
                    Config(host="127.0.0.1", port=8765),
                    [ConnectorSpec("telemost", "telemost", "https://t.test")],
                    check_dependencies=False,
                    root=Path(directory),
                )

        self.assertNotIn("unavailable-secret", supervisor._redactions)

    async def test_supervisor_hub_url_overrides_discord_env_file_in_real_node(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("Node.js is not installed")
        with tempfile.TemporaryDirectory() as directory:
            env_file = Path(directory) / ".env"
            env_file.write_text(
                "HUB_URL=ws://discord-env:1111\nDISCORD_TOKEN=file-token\n",
                encoding="utf-8",
            )
            root = Path(directory)
            (root / "connectors" / "discord").mkdir(parents=True)
            (root / "connectors" / "discord" / ".env").write_text(
                "DISCORD_TOKEN=file-token\nDISCORD_CLIENT_ID=file-client-id\n",
                encoding="utf-8",
            )
            messages = []
            (root / ".env").write_text(
                "HUB_URL=ws://discord-env:1111\n"
                "DISCORD_TOKEN=file-token\n"
                "DISCORD_CLIENT_ID=file-client-id\n",
                encoding="utf-8",
            )
            with patch.dict(
                os.environ,
                {
                    "DEEPGRAM_API_KEY": "hub-secret",
                    "DISCORD_TOKEN": "parent-token",
                    "DISCORD_CLIENT_ID": "parent-client-id",
                    "NODE_OPTIONS": "--no-warnings",
                    "PROBE_CHANNEL": "chrome",
                },
            ):
                supervisor = Supervisor(
                    Config(host="0.0.0.0", port=8765),
                    [ConnectorSpec("discord", "discord")],
                    check_dependencies=False,
                    root=root,
                    log=messages.append,
                )
                environment = supervisor._connector_environment()
                process = await asyncio.create_subprocess_exec(
                    node,
                    "--env-file=.env",
                    "-e",
                    "process.stdout.write(JSON.stringify({hub:process.env.HUB_URL,token:process.env.DISCORD_TOKEN,clientId:process.env.DISCORD_CLIENT_ID,probe:process.env.PROBE_CHANNEL,deepgram:process.env.DEEPGRAM_API_KEY||null,nodeOptions:process.env.NODE_OPTIONS||null}))",
                    cwd=directory,
                    env=environment,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
                stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=5)
                self.assertIn("PATH", {key.upper() for key in environment})
                self.assertNotIn("DEEPGRAM_API_KEY", environment)
                self.assertNotIn("DISCORD_TOKEN", environment)
                self.assertNotIn("DISCORD_CLIENT_ID", environment)
                self.assertNotIn("NODE_OPTIONS", environment)
                self.assertEqual(environment["PROBE_CHANNEL"], "chrome")
                if os.name == "nt":
                    self.assertIn("SYSTEMROOT", {key.upper() for key in environment})
                    self.assertIn("TEMP", {key.upper() for key in environment})

            supervisor._emit("TEST", "file-token parent-token hub-secret")

        self.assertEqual(process.returncode, 0, stderr.decode("utf-8", errors="replace"))
        self.assertEqual(
            json.loads(stdout.decode("utf-8")),
            {
                "hub": "ws://127.0.0.1:8765",
                "token": "file-token",
                "clientId": "file-client-id",
                "probe": "chrome",
                "deepgram": None,
                "nodeOptions": None,
            },
        )
        self.assertTrue(
            all(
                secret not in messages[0]
                for secret in ("file-token", "file-client-id", "parent-token", "parent-client-id", "hub-secret")
            )
        )

    def test_node_version_requires_minimum_and_accepts_exact_boundary(self):
        supervisor = Supervisor(
            Config(host="127.0.0.1", port=8765),
            [],
            check_dependencies=False,
        )
        for version in ("v22.12.0", "v23.0.0"):
            result = subprocess.CompletedProcess(
                ["node", "--version"],
                0,
                stdout=version,
                stderr="",
            )
            with self.subTest(version=version):
                with patch("scripts.supervisor.subprocess.run", return_value=result):
                    supervisor._validate_node_version()

        for version in ("v22.11.9", "v22.12.0-rc.1"):
            result = subprocess.CompletedProcess(
                ["node", "--version"],
                0,
                stdout=version,
                stderr="",
            )
            with self.subTest(version=version):
                with patch("scripts.supervisor.subprocess.run", return_value=result):
                    with self.assertRaisesRegex(SupervisorError, "Node.js >= 22.12.0"):
                        supervisor._validate_node_version()

    async def test_old_node_version_is_rejected_before_hub_start(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            lines = []
            for package in (
                root / "connectors" / "node_modules" / "ws",
                root / "connectors" / "browser" / "node_modules" / "playwright",
            ):
                package.mkdir(parents=True)
            supervisor = Supervisor(
                Config(host="127.0.0.1", port=free_port()),
                [ConnectorSpec("telemost", "telemost", "https://t.test")],
                root=root,
                log=lines.append,
            )
            old_version = subprocess.CompletedProcess(
                ["node", "--version"],
                0,
                stdout="v22.11.0\n",
                stderr="",
            )
            with patch("scripts.supervisor.shutil.which", return_value="node"):
                with patch("scripts.supervisor.subprocess.run", return_value=old_version):
                    result = await supervisor.run()

        self.assertEqual(result, 1)
        self.assertNotIn("HUB", supervisor.processes)
        self.assertTrue(any("Требуется Node.js >= 22.12.0" in line and "v22.11.0" in line for line in lines))

    async def test_discord_env_file_is_required_before_hub_start(self):
        with tempfile.TemporaryDirectory() as directory:
            lines = []
            supervisor = Supervisor(
                Config(host="127.0.0.1", port=free_port()),
                [ConnectorSpec("discord", "discord")],
                root=Path(directory),
                check_dependencies=False,
                log=lines.append,
            )
            result = await supervisor.run()

        self.assertEqual(result, 1)
        self.assertNotIn("HUB", supervisor.processes)
        self.assertTrue(any("Copy-Item connectors\\discord\\.env.example" in line for line in lines))


class SupervisorAddressTests(unittest.TestCase):
    def test_hub_command_runs_python_unbuffered(self):
        supervisor = Supervisor(
            Config(host="127.0.0.1", port=8765, policy="on_speech"),
            [],
            check_dependencies=False,
        )

        command = supervisor._hub_command()

        self.assertEqual(command[:4], [sys.executable, "-u", "-m", "hub"])

    def test_existing_env_loader_and_config_precede_cli_overrides(self):
        events = []
        args = Namespace(host="0.0.0.0", port=9000, policy="always")
        base_config = Config(asr_url="ws://127.0.0.1:8899")
        with patch("scripts.supervisor.load_project_env", side_effect=lambda: events.append("env")):
            with patch.object(Config, "from_env", side_effect=lambda: (events.append("config"), base_config)[1]):
                config = prepare_config(args)

        self.assertEqual(events, ["env", "config"])
        self.assertEqual((config.host, config.port, config.policy), ("0.0.0.0", 9000, "always"))

    def test_wildcard_listeners_use_loopback_for_connectors(self):
        from scripts.supervisor import make_hub_url

        self.assertEqual(make_hub_url("0.0.0.0", 8765), "ws://127.0.0.1:8765")
        self.assertEqual(make_hub_url("::", 8765), "ws://[::1]:8765")

    def test_no_connector_selection_is_detected_before_process_creation(self):
        args = Namespace(discord=False, telemost_url=None, mtslink_url=None)
        self.assertEqual(selected_connectors(args), [])

    def test_cli_rejects_empty_connector_selection(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as error:
                main([])
        self.assertEqual(error.exception.code, 2)
