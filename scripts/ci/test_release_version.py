#!/usr/bin/env python3
# Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
# Licensed under the GNU Lesser General Public License Version 3.0.
# See https://www.gnu.org/licenses/lgpl-3.0.en.html for license details.
"""
Test version updates with local Cargo and uv lockfiles.
"""

import contextlib
import json
import os
import runpy
import subprocess
import tempfile
import tomllib
from pathlib import Path
from typing import Any
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/ci/release-version.py"
FUZZ = Path("crates/adapters/lighter/fuzz/pornin")
EXAMPLES = ("concepts/rust", "how_to/run_rust_backtest", "how_to/run_rust_live_trading")


def _write(path: Path, value: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(value, encoding="utf-8")


def _fixture() -> None:
    _write(
        Path("Cargo.toml"),
        """[workspace]
members = ["crates/core"]
resolver = "3"
[workspace.package]
version = "0.72.0-dev"
[workspace.dependencies]
nautilus-core = { path = "crates/core", version = "0.72.0-dev" }
other = "0.72.0-dev"
""",
    )
    _write(
        Path("crates/core/Cargo.toml"),
        '[package]\nname = "nautilus-core"\nversion.workspace = true\n',
    )
    _write(Path("crates/core/src/lib.rs"), "")
    _write(
        FUZZ / "Cargo.toml",
        '[workspace]\n[package]\nname = "fuzz"\nversion = "0.0.0"\n'
        '[dependencies]\nnautilus-core = { path = "../../../../core" }\n',
    )
    _write(FUZZ / "src/lib.rs", "")
    pyproject = Path("python/pyproject.toml")
    with (ROOT / pyproject).open("rb") as file:
        requires_python = tomllib.load(file)["project"]["requires-python"]
    _write(
        pyproject,
        '[project]\nname = "nautilus-trader"\nversion = "2.0.0"\n'
        f'requires-python = "{requires_python}"\n',
    )
    _write(Path("crates/core/build.rs"), 'const NAUTILUS_VERSION: &str = "2.0.0";\n')
    _write(Path("version.json"), '{"message":"v2.0.0"}\n')

    for name in EXAMPLES:
        _write(
            Path(f"docs/{name}.md"),
            'nautilus-core = "0.71"\n'
            'nautilus-live = { version = "0.71", features = ["examples"] }\n',
        )

    for directory in (Path(), FUZZ):
        subprocess.run(
            ["cargo", "generate-lockfile", "--offline"],  # noqa: S607
            cwd=directory,
            check=True,
        )
    subprocess.run(
        ["uv", "lock", "--offline", "--project", str(pyproject.parent.resolve())],  # noqa: S607
        check=True,
        env={**os.environ, "UV_FROZEN": "false"},
    )


def _snapshot() -> dict[Path, bytes]:
    return {p: p.read_bytes() for p in Path().rglob("*") if p.is_file()}


def _assert_versions(rust: str, python: str) -> None:
    workspace = tomllib.loads(Path("Cargo.toml").read_text(encoding="utf-8"))["workspace"]
    assert workspace["package"]["version"] == rust
    assert workspace["dependencies"]["nautilus-core"]["version"] == rust
    assert workspace["dependencies"]["other"] == "0.72.0-dev"

    for lock in (Path("Cargo.lock"), FUZZ / "Cargo.lock", Path("python/uv.lock")):
        packages = tomllib.loads(lock.read_text(encoding="utf-8"))["package"]
        versions = {p["name"]: p["version"] for p in packages}
        if lock.name == "uv.lock":
            assert versions["nautilus-trader"] == python
        else:
            assert versions["nautilus-core"] == rust
    assert (
        tomllib.loads(Path("python/pyproject.toml").read_text(encoding="utf-8"))["project"][
            "version"
        ]
        == python
    )
    assert (
        Path("crates/core/build.rs").read_text(encoding="utf-8")
        == f'const NAUTILUS_VERSION: &str = "{python}";\n'
    )
    assert json.loads(Path("version.json").read_text(encoding="utf-8"))["message"] == f"v{python}"

    for name in EXAMPLES:
        assert Path(f"docs/{name}.md").read_text(encoding="utf-8") == (
            'nautilus-core = "0.71"\n'
            'nautilus-live = { version = "0.71", features = ["examples"] }\n'
        )


def _test_release_version() -> None:
    update = runpy.run_path(str(SCRIPT))["_update"]
    with tempfile.TemporaryDirectory() as directory, contextlib.chdir(directory):
        _fixture()
        update("0.72.0", "2.0.0rc1")
        _assert_versions("0.72.0", "2.0.0rc1")
        with patch.dict(os.environ, UV_FROZEN="1", UV_WORKING_DIR=str(Path.cwd() / "crates")):
            update(None, "2.0.0")
        _assert_versions("0.72.0", "2.0.0")

        for path, old, error in (
            (
                Path("Cargo.toml"),
                'path = "crates/core", version = "0.72.0"',
                "nautilus-core requirement",
            ),
            (Path("version.json"), "v2.0.0", "version.json"),
            (Path("crates/core/build.rs"), "2.0.0", "NAUTILUS_VERSION"),
        ):
            original = path.read_text(encoding="utf-8")
            _write(path, original.replace(old, old.replace("2.0", "3.0")))
            before = _snapshot()
            try:
                update("0.73.0-dev", "2.1.0")
            except ValueError as e:
                failure = str(e)
            else:
                raise AssertionError(f"Accepted inconsistent {path}")
            assert error in failure
            assert _snapshot() == before
            _write(path, original)

        run = subprocess.run
        before = _snapshot()

        def fail_uv(args: list[str], **kwargs: Any) -> subprocess.CompletedProcess:
            if args[0] == "uv":
                for lock in (Path("Cargo.lock"), FUZZ / "Cargo.lock"):
                    assert lock.read_bytes() == before[lock].replace(b"0.72.0", b"0.73.0-dev")
                raise OSError("lock failure")
            return run(args, **kwargs)

        with patch("subprocess.run", side_effect=fail_uv), contextlib.suppress(OSError):
            update("0.73.0-dev", "2.1.0")
            raise AssertionError("Expected uv failure")
        assert _snapshot() == before
        update("0.73.0-dev", "2.1.0")
        _assert_versions("0.73.0-dev", "2.1.0")
        before = _snapshot()
        update("0.73.0-dev", "2.1.0")
        assert _snapshot() == before
        update("0.73.0", None)
        _assert_versions("0.73.0", "2.1.0")


if __name__ == "__main__":
    _test_release_version()
