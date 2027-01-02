#!/usr/bin/env python3
# Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
# Licensed under the GNU Lesser General Public License Version 3.0.
# See https://www.gnu.org/licenses/lgpl-3.0.en.html for license details.
"""
Update Rust and Python versions and refresh their lockfiles.
"""

# The CLI reports results on stdout and runs fixed commands without a shell
# ruff: noqa: T201, S603
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import tomllib
from pathlib import Path
from typing import NoReturn


CARGO = Path("Cargo.toml")
FUZZ = Path("crates/adapters/lighter/fuzz/pornin/Cargo.toml")
PYPROJECT = Path("python/pyproject.toml")
CORE = Path("crates/core/build.rs")
BADGE = Path("version.json")
NUMBER = r"(?:0|[1-9][0-9]*)"
VERSION = rf"{NUMBER}\.{NUMBER}\.{NUMBER}"
CORE_VERSION = r'^const NAUTILUS_VERSION: &str = "([^"]+)";$'


def _main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    update = commands.add_parser("update")
    update.add_argument("--rust")
    update.add_argument("--python")
    args = parser.parse_args()
    os.chdir(Path(__file__).resolve().parents[2])

    if args.rust is None and args.python is None:
        parser.error("update requires --rust or --python")
    try:
        _update(args.rust, args.python)
    except (OSError, ValueError, KeyError, subprocess.CalledProcessError) as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    return 0


def _stop_on_termination(signum: int, _frame: object) -> NoReturn:
    raise SystemExit(128 + signum)


def _toml(path: Path) -> dict:
    return tomllib.loads(path.read_text(encoding="utf-8"))


def _versions() -> tuple[str, str]:
    workspace = _toml(CARGO)["workspace"]
    rust = workspace["package"]["version"]
    for name, dep in workspace["dependencies"].items():
        if isinstance(dep, dict) and "path" in dep and dep.get("version") != rust:
            raise ValueError(f"Expected {name} requirement {rust}, found {dep.get('version')}")
    python = _toml(PYPROJECT)["project"]["version"]
    if re.findall(CORE_VERSION, CORE.read_text(encoding="utf-8"), re.MULTILINE) != [python]:
        raise ValueError(f"Expected NAUTILUS_VERSION {python}")

    if json.loads(BADGE.read_text(encoding="utf-8"))["message"] != f"v{python}":
        raise ValueError(f"Expected {BADGE} message v{python}")
    return rust, python


def _locks(*, rust: bool, python: bool) -> None:
    if rust:
        with tempfile.TemporaryDirectory() as target:
            args = ["cargo", "tree", "--offline", "--depth", "0", "--workspace"]

            for manifest in (CARGO, FUZZ):
                subprocess.run(
                    [*args, "--manifest-path", str(manifest)],
                    check=True,
                    stdout=subprocess.DEVNULL,
                    env={
                        **os.environ,
                        "CARGO_TARGET_DIR": target,
                        "CARGO_BUILD_BUILD_DIR": target,
                        "RUSTUP_AUTO_INSTALL": "0",
                    },
                )

    if python:
        subprocess.run(
            ["uv", "lock", "--project", str(PYPROJECT.parent.resolve()), "--offline"],  # noqa: S607
            check=True,
            env={**os.environ, "UV_FROZEN": "false"},
        )


def _update(rust: str | None, python: str | None) -> None:
    old_rust, old_python = _versions()
    edits = {}
    locks = []

    if rust is not None:
        if not re.fullmatch(rf"{VERSION}(-dev)?", rust):
            raise ValueError(f"Invalid Rust version {rust}")
        manifest = CARGO.read_text(encoding="utf-8")
        edits[CARGO] = re.sub(
            r'^(version = |nautilus-[\w-]+ = \{ path = "[^"]+", version = )'
            rf'"{re.escape(old_rust)}"',
            rf'\g<1>"{rust}"',
            manifest,
            flags=re.MULTILINE,
        )
        locks.extend([CARGO.with_suffix(".lock"), FUZZ.with_suffix(".lock")])

    if python is not None:
        if not re.fullmatch(rf"{VERSION}((a|b|rc){NUMBER})?", python):
            raise ValueError(f"Invalid Python version {python}")
        edits[PYPROJECT] = PYPROJECT.read_text(encoding="utf-8").replace(
            f'version = "{old_python}"',
            f'version = "{python}"',
            1,
        )
        edits[CORE] = re.sub(
            CORE_VERSION,
            f'const NAUTILUS_VERSION: &str = "{python}";',
            CORE.read_text(encoding="utf-8"),
            flags=re.MULTILINE,
        )
        edits[BADGE] = BADGE.read_text(encoding="utf-8").replace(f'"v{old_python}"', f'"v{python}"')
        locks.append(Path("python/uv.lock"))

    expected = (rust or old_rust, python or old_python)
    _apply(edits, locks, expected)


def _apply(edits: dict[Path, str], locks: list[Path], expected: tuple[str, str]) -> None:
    originals = {path: path.read_bytes() for path in [*edits, *locks]}
    try:
        for path, content in edits.items():
            if content.encode() != originals[path]:
                path.write_bytes(content.encode())

        if _versions() != expected:
            raise ValueError("Incomplete version update")  # noqa: TRY301
        _locks(rust=CARGO in edits, python=PYPROJECT in edits)
    except BaseException:
        for path, original in originals.items():
            if not path.exists() or path.read_bytes() != original:
                path.write_bytes(original)
        raise

    for path, original in originals.items():
        if path.read_bytes() != original:
            print(f"Updated {path}")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, _stop_on_termination)
    if hasattr(signal, "SIGHUP") and signal.getsignal(signal.SIGHUP) == signal.SIG_DFL:
        signal.signal(signal.SIGHUP, _stop_on_termination)
    sys.exit(_main())
