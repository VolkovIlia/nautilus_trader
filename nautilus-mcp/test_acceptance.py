import re
import tomllib
from pathlib import Path

from nautilus_trader.adapters import russian


HERE = Path(__file__).parent
MATRIX = tomllib.loads((HERE / "acceptance.toml").read_text())
SOURCE = HERE.parent / "crates" / "adapters" / "russian" / "src"


def test_public_surface() -> None:
    assert sorted(MATRIX["python_exports"]) == sorted(russian.__all__)
    for name in russian.__all__:
        assert hasattr(russian, name)
    targets = [
        f"{group}.{action}"
        for group, actions in MATRIX["workflow"].items()
        for action in actions
    ]
    assert len(set(targets)) == len(targets)
    assert set(MATRIX["native"]) | set(MATRIX["pending"]) <= set(targets)


def test_native_inventory() -> None:
    sources = "\n".join(
        path.read_text().partition("#[cfg(test)]")[0] for path in SOURCE.glob("*.rs")
    )
    methods = set()
    for entry, *rpcs in MATRIX["native"].values():
        for symbol in entry.split("."):
            assert re.search(rf"\b{symbol}\b", sources), symbol
        for rpc in rpcs:
            assert re.search(rf'["/]{rpc}"', sources), rpc
        methods.update(rpcs)
    policy = sources.split("fn request_policy(", 1)[1].split("\n}", 1)[0]
    reads = set(re.findall(r'"([A-Z]\w+)"', policy))
    assert {name for name in reads if not name.endswith("Service")} <= methods
    assert set(re.findall(r'Service/(\w+)"', sources)) <= methods
