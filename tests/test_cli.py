"""Pruebas de la CLI y del script de reintento del workflow (sin red)."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest
from typer.testing import CliRunner

from secop import cli, pipeline
from secop.extract import SourceReloadedError

_SCRIPT = Path(__file__).resolve().parents[1] / ".github/scripts/con-reintento.sh"


def _invoke_incremental(monkeypatch: pytest.MonkeyPatch, error: Exception) -> int:
    def fail(*_args: object, **_kwargs: object) -> None:
        raise error

    monkeypatch.setattr(pipeline, "incremental", fail)
    monkeypatch.setattr(cli, "_store", lambda _target: object())
    result = CliRunner().invoke(cli.app, ["etl", "incremental", "--target", "local"])
    return result.exit_code


def test_source_reload_exits_with_tempfail_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    code = _invoke_incremental(monkeypatch, SourceReloadedError("recargado"))
    assert code == cli.EXIT_SOURCE_RELOADED == 75


def test_other_errors_do_not_use_the_retry_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert _invoke_incremental(monkeypatch, RuntimeError("otro")) not in (0, 75)


def _git_bash() -> str | None:
    """bash de Git o del sistema; no el de WSL (System32), que no ve estas rutas."""
    found = shutil.which("bash")
    if found is None or "system32" in found.lower():
        return None
    return found


@pytest.mark.skipif(_git_bash() is None, reason="sin bash utilizable")
@pytest.mark.parametrize(("code", "runs"), [(0, 1), (1, 1), (75, 2)])
def test_retry_script_retries_only_on_75(tmp_path: Path, code: int, runs: int) -> None:
    bash = _git_bash()
    assert bash is not None
    counter = tmp_path / "corridas.txt"
    command = f'echo x >> "{counter.as_posix()}"; exit {code}'
    done = subprocess.run(
        [bash, _SCRIPT.as_posix(), bash, "-c", command],
        env={**os.environ, "ESPERA_SEGUNDOS": "0"},
        capture_output=True,
        check=False,
    )
    assert done.returncode == code
    assert len(counter.read_text().splitlines()) == runs
