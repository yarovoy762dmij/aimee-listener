from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from hub.__main__ import load_project_env
from hub.config import Config


class ProjectEnvTests(unittest.TestCase):
    def test_loads_variable_from_dotenv_file(self) -> None:
        key = "AIMEE_LISTENER_TEST_DOTENV_VALUE"
        with patch.dict(os.environ):
            os.environ.pop(key, None)
            with tempfile.TemporaryDirectory() as temp_dir:
                dotenv_path = Path(temp_dir) / ".env"
                dotenv_path.write_text(f"{key}=loaded-from-file\n", encoding="utf-8")

                load_project_env(dotenv_path)

            self.assertEqual(os.environ.get(key), "loaded-from-file")

    def test_existing_environment_variable_takes_precedence(self) -> None:
        key = "AIMEE_LISTENER_TEST_DOTENV_OVERRIDE"
        with patch.dict(os.environ, {key: "from-process"}):
            with tempfile.TemporaryDirectory() as temp_dir:
                dotenv_path = Path(temp_dir) / ".env"
                dotenv_path.write_text(f"{key}=from-file\n", encoding="utf-8")

                load_project_env(dotenv_path)

            self.assertEqual(os.environ[key], "from-process")

    def test_default_path_is_project_root_even_from_other_working_directory(self) -> None:
        key = "AIMEE_LISTENER_TEST_DOTENV_PROJECT_ROOT"
        with patch.dict(os.environ):
            os.environ.pop(key, None)
            with tempfile.TemporaryDirectory() as temp_dir:
                project_root = Path(temp_dir) / "project"
                (project_root / "hub").mkdir(parents=True)
                (project_root / "hub" / "__main__.py").touch()
                (project_root / ".env").write_text(f"{key}=from-project-root\n", encoding="utf-8")
                other_directory = Path(temp_dir) / "elsewhere"
                other_directory.mkdir()

                original_cwd = Path.cwd()
                try:
                    os.chdir(other_directory)
                    with patch("hub.__main__.__file__", str(project_root / "hub" / "__main__.py")):
                        load_project_env()
                finally:
                    os.chdir(original_cwd)

            self.assertEqual(os.environ.get(key), "from-project-root")

    def test_loaded_configuration_values_are_read_by_config_from_env(self) -> None:
        with patch.dict(
            os.environ,
            {
                "LISTENER_HOST": "127.0.0.2",
                "LISTENER_PORT": "9876",
                "LISTENER_POLICY": "always",
                "DEEPGRAM_MODEL": "test-model",
                "DEEPGRAM_LANGUAGE": "en",
                "LISTENER_OUT": "out/test.jsonl",
            },
        ):
            cfg = Config.from_env()

        self.assertEqual(cfg.host, "127.0.0.2")
        self.assertEqual(cfg.port, 9876)
        self.assertEqual(cfg.policy, "always")
        self.assertEqual(cfg.model, "test-model")
        self.assertEqual(cfg.language, "en")
        self.assertEqual(cfg.out_path, "out/test.jsonl")


if __name__ == "__main__":
    unittest.main()
