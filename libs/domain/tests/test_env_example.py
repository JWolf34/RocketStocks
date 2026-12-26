""".env.example lists the variables the services and docker-compose.yml read, no more and no
fewer, and shows each one's real default.

What the code reads is found in the sources, so a new variable fails here until it is listed.
"""

import ast
import functools
import importlib
import re
from collections.abc import Iterator
from pathlib import Path

from pydantic_settings import BaseSettings

from rs_migrate.roles import SERVICES, password_var

ROOT = Path(__file__).resolve().parents[3]
# Nobody sets these for a deployment: the image build sets the first two, tests the third.
EXEMPT = {"RS_VERSION", "RS_REVISION", "RS_TEST_DB_URL"}
# Where a name is worked out at run time: roles.py's are added below, and testing.py only
# saves and restores names read elsewhere.
COMPUTED_READS = {
    "tools/migrate/src/rs_migrate/roles.py",
    "libs/observability/src/rs_observability/testing.py",
}

# A variable and the default one reader gives it; None where it has none.
Read = tuple[str, str | None]


def _sources() -> Iterator[tuple[Path, str]]:
    """Every member's source files, with the module each one is."""
    for src in ROOT.glob("*/*/src"):
        for path in src.rglob("*.py"):
            yield path, ".".join(path.relative_to(src).with_suffix("").parts)


def _shown(default: object) -> str | None:
    return None if default is None or default == "" else str(default)


def _settings_reads(module: str, class_name: str) -> Iterator[Read]:
    settings: type[BaseSettings] = getattr(importlib.import_module(module), class_name)
    assert not settings.model_config.get("env_prefix"), f"{class_name}: env_prefix is not read here"
    for name, field in settings.model_fields.items():
        alias = field.validation_alias
        assert alias is None or isinstance(alias, str), f"{class_name}.{name}: {alias!r}"
        yield alias or name.upper(), None if field.is_required() else _shown(field.default)


def _environ_reads(path: Path, tree: ast.Module) -> Iterator[Read]:
    """`os.environ[...]`, `os.environ.get(...)` and `os.getenv(...)`."""
    constants = {
        target.id: node.value.value
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
        for target in node.targets
        if isinstance(target, ast.Name)
    }

    def value(node: ast.expr) -> object:
        if isinstance(node, ast.Constant):
            return node.value
        return constants.get(node.id) if isinstance(node, ast.Name) else None

    def is_environ(node: ast.expr) -> bool:
        return ast.unparse(node) in ("os.environ", "environ")

    for node in ast.walk(tree):
        default: object = None
        if isinstance(node, ast.Subscript) and isinstance(node.ctx, ast.Load):
            if not is_environ(node.value):
                continue
            key = node.slice
        elif isinstance(node, ast.Call) and isinstance(func := node.func, ast.Attribute):
            get = func.attr == "get" and is_environ(func.value)
            if not get and ast.unparse(func) != "os.getenv":
                continue
            key = node.args[0]
            if len(node.args) > 1:
                default = value(node.args[1])
                assert default is not None, f"{path}:{node.lineno}: unreadable default"
        else:
            continue
        name = value(key)
        if isinstance(name, str):
            yield name, _shown(default)
        else:
            assert path.relative_to(ROOT).as_posix() in COMPUTED_READS, f"{path}:{node.lineno}: unreadable variable name"


@functools.cache
def _code_reads() -> tuple[Read, ...]:
    return tuple(_scan_code())


def _scan_code() -> Iterator[Read]:
    for path, module in _sources():
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in tree.body:
            if isinstance(node, ast.ClassDef) and any(
                ast.unparse(base).endswith("Settings") for base in node.bases
            ):
                yield from _settings_reads(module, node.name)
        yield from _environ_reads(path, tree)
    for service in SERVICES:
        yield password_var(service), None


def _compose_reads() -> Iterator[Read]:
    """What compose takes from .env: `${NAME...}`, and a `NAME:` with no value."""
    for line in (ROOT / "docker-compose.yml").read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("#"):
            continue
        for name, default in re.findall(r"\$\{(\w+)(?::?-([^}]*))?[^}]*\}", line):
            yield name, _shown(default)
        if passed := re.fullmatch(r"\s+([A-Z][A-Z0-9_]*):\s*", line):
            yield passed[1], None


def _listed() -> dict[str, tuple[bool, str]]:
    """Each variable in .env.example: whether it is commented out, and the value shown."""
    listed: dict[str, tuple[bool, str]] = {}
    for line in (ROOT / ".env.example").read_text(encoding="utf-8").splitlines():
        if match := re.fullmatch(r"(# )?([A-Z][A-Z0-9_]*)=(.*)", line):
            assert match[2] not in listed, f"{match[2]} is listed twice"
            listed[match[2]] = (match[1] is not None, match[3])
    return listed


def _defaults() -> dict[str, set[str]]:
    """Every variable the code or compose reads, with the defaults they give it."""
    defaults: dict[str, set[str]] = {}
    for name, default in (*_code_reads(), *_compose_reads()):
        values = defaults.setdefault(name, set())
        if default is not None:
            values.add(default)
    return defaults


def test_env_example_matches_what_is_read_and_its_defaults():
    defaults = _defaults()
    listed = _listed()
    read = defaults.keys() - EXEMPT
    assert not read - listed.keys(), "read, but not in .env.example"
    assert not listed.keys() - read, "in .env.example, but nothing reads it"

    wrong = {
        name: f"shows {value!r} {'' if commented else '(uncommented) '}for {sorted(defaults[name])}"
        for name, (commented, value) in listed.items()
        if defaults[name] and (not commented or defaults[name] != {value})
    }
    assert not wrong, "a default in .env.example is not the real one"


def test_compose_sets_no_variable_that_nothing_reads():
    """A removed variable given a fixed value is not read from .env, so is looked for here."""
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    set_for_a_container = set(re.findall(r"(?m)^\s+((?:RS|SCHWAB)_\w+):", compose))
    read_by_code = {name for name, _ in _code_reads()}
    assert not set_for_a_container - read_by_code, "compose sets it, but nothing reads it"
