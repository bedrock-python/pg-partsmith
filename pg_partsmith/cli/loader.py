"""Reading the document off disk, and deciding what to connect to.

The library parses no files and opens no connections; the CLI is where both
happen, and this is that layer. It is deliberately thin: a format is chosen by
extension, parsed by whoever owns it, and handed to
:class:`~pg_partsmith.PartitionsDocument` to be validated in one place.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from pg_partsmith.document import HookOptions, PartitionsDocument
from pg_partsmith.entities import TablePartitionConfig
from pg_partsmith.events import HookPhase
from pg_partsmith.plan import MaintenancePlan
from pg_partsmith.python_hooks import compile_hook_source

from .render import OUTPUT_VERSION

__all__ = [
    "DSN_ENV_VAR",
    "DSN_FILE_ENV_VAR",
    "ConfigError",
    "async_url",
    "asyncpg_connect_args",
    "load_document",
    "load_plans",
    "load_python_hooks",
    "resolve_dsn",
    "select_configs",
]

DSN_ENV_VAR = "PG_PARTSMITH_DSN"
"""Environment variable read when neither ``--dsn`` nor the document carries one."""

DSN_FILE_ENV_VAR = "PG_PARTSMITH_DSN_FILE"
"""A file holding the DSN -- a Docker or Swarm secret under ``/run/secrets`` -- read after the variable."""

_YAML_SUFFIXES = frozenset({".yaml", ".yml"})
_JSON_SUFFIXES = frozenset({".json"})


class ConfigError(Exception):
    """The document cannot be read, parsed, or validated."""


def load_document(path: Path) -> PartitionsDocument:
    """Read one configuration document.

    The format is chosen by extension: ``.json`` by the standard library,
    ``.yaml`` / ``.yml`` by PyYAML's safe loader. A document is validated the
    same way whichever it came from -- the format is not the contract, the
    document is.

    Args:
        path: The file to read.

    Returns:
        The validated document.

    Raises:
        ConfigError: If the file is missing, is in a format this build cannot
            read, does not parse, or does not validate.
    """
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as exc:
        msg = f"Cannot read {path}: {exc.strerror or exc}"
        raise ConfigError(msg) from exc

    suffix = path.suffix.lower()
    if suffix in _JSON_SUFFIXES:
        payload = _parse_json(text, path)
    elif suffix in _YAML_SUFFIXES:
        payload = _parse_yaml(text, path)
    else:
        known = ", ".join(sorted(_JSON_SUFFIXES | _YAML_SUFFIXES))
        msg = f"{path} has no format this reads; name it with one of: {known}"
        raise ConfigError(msg)

    if not isinstance(payload, dict):
        msg = f"{path} is not a document: its top level is {type(payload).__name__}, not a mapping"
        raise ConfigError(msg)
    try:
        return PartitionsDocument.model_validate(payload)
    except ValueError as exc:
        msg = f"{path} is not a valid document:\n{exc}"
        raise ConfigError(msg) from exc


def resolve_dsn(document: PartitionsDocument, *, override: str | None = None) -> str:
    """The connection string: the flag, the environment, a secret file, then the document.

    In that order, because that is the order of how specific to this run each
    one is -- and because a DSN carries a password, which a deployment may well
    want to keep out of a file it mounts from a ConfigMap. ``PG_PARTSMITH_DSN_FILE``
    is the Docker and Swarm secrets convention: the secret arrives as a file
    under ``/run/secrets``, and naming the file is how a Compose stack hands it
    over without a shell in between.

    Args:
        document: The document, which may carry a ``dsn``.
        override: What ``--dsn`` said, when it said anything.

    Returns:
        The connection string.

    Raises:
        ConfigError: If none of the four names one, or the named file cannot be read.
    """
    dsn = override or os.environ.get(DSN_ENV_VAR) or _dsn_from_file() or document.dsn
    if not dsn:
        msg = f"No connection string: pass --dsn, set {DSN_ENV_VAR} or {DSN_FILE_ENV_VAR}, or give the document a dsn"
        raise ConfigError(msg)
    return dsn


def _dsn_from_file() -> str | None:
    """The DSN a secret file holds, when ``PG_PARTSMITH_DSN_FILE`` names one."""
    path = os.environ.get(DSN_FILE_ENV_VAR)
    if not path:
        return None
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError as exc:
        msg = f"Cannot read the DSN from {path} ({DSN_FILE_ENV_VAR}): {exc.strerror or exc}"
        raise ConfigError(msg) from exc


# libpq's parameters that asyncpg reads the way libpq does, but only from a DSN
# it parses itself: SQLAlchemy hands the parameters of its URL to
# asyncpg.connect() as keywords, and asyncpg has no keyword by these names -- a
# DSN copied from psql with ?sslmode=require failed with a TypeError.
_READ_BY_ASYNCPG = frozenset(
    {
        "application_name",
        "options",
        "sslmode",
        "sslcert",
        "sslkey",
        "sslrootcert",
        "sslcrl",
        "sslpassword",
        "sslnegotiation",
        "ssl_min_protocol_version",
        "ssl_max_protocol_version",
    }
)

# Two more that asyncpg does not read from anywhere under libpq's names.
_CONNECT_TIMEOUT = "connect_timeout"
_CHANNEL_BINDING = "channel_binding"
_LIBPQ_PARAMETERS = _READ_BY_ASYNCPG | {_CONNECT_TIMEOUT, _CHANNEL_BINDING}


def async_url(dsn: str) -> str:
    """The DSN with an async driver named, since that is what the CLI drives.

    ``postgresql://…`` means psycopg2 to SQLAlchemy, which cannot be driven
    asynchronously; a DSN that already names its driver is left exactly as it
    is, so ``postgresql+psycopg://`` keeps working for whoever installed it.
    libpq's own parameters leave the URL on the way, for
    :func:`asyncpg_connect_args` to hand to asyncpg.
    """
    rewritten = _asyncpg_rewrite(dsn)
    if rewritten is None:
        return dsn
    rest, _ = rewritten
    return f"postgresql+asyncpg://{rest}"


def asyncpg_connect_args(dsn: str) -> dict[str, Any]:
    """The ``connect_args`` that carry a DSN's libpq parameters to asyncpg.

    Those it can read travel as a DSN of their own, ``postgresql://?sslmode=…``,
    which asyncpg parses the way libpq would -- ``sslrootcert`` and the rest
    included -- while host, user and database still come from the URL.
    ``connect_timeout`` becomes the keyword asyncpg has for it. Empty when the
    DSN names its own driver or carries none of them.

    Raises:
        ConfigError: If the DSN asks for what asyncpg cannot do.
    """
    rewritten = _asyncpg_rewrite(dsn)
    if rewritten is None:
        return {}
    args: dict[str, Any] = {}
    parsed: list[str] = []
    for parameter in rewritten[1]:
        name, _, value = parameter.partition("=")
        if name == _CONNECT_TIMEOUT:
            args["timeout"] = _connect_timeout(value)
        elif name == _CHANNEL_BINDING:
            _check_channel_binding(value)
        else:
            parsed.append(parameter)
    if parsed:
        args["dsn"] = "postgresql://?" + "&".join(parsed)
    return args


def _connect_timeout(value: str) -> int | None:
    """``connect_timeout`` as asyncpg's ``timeout``: whole seconds, and None for libpq's "wait forever"."""
    try:
        seconds = int(value)
    except ValueError as exc:
        msg = f"The connection string's {_CONNECT_TIMEOUT} is {value!r}, not a whole number of seconds"
        raise ConfigError(msg) from exc
    return seconds if seconds > 0 else None


def _check_channel_binding(value: str) -> None:
    """Refuse ``channel_binding=require``, which asyncpg has no support for.

    ``prefer`` and ``disable`` are both honoured by connecting without it.
    ``require`` is a promise about the connection, so it is never dropped quietly.
    """
    if value in {"prefer", "disable"}:
        return
    msg = (
        f"The connection string has {_CHANNEL_BINDING}={value}, and asyncpg does not support channel binding: "
        "take the parameter out (sslmode=verify-full still checks the server), or install psycopg and name it, "
        "postgresql+psycopg://"
    )
    raise ConfigError(msg)


def _asyncpg_rewrite(dsn: str) -> tuple[str, list[str]] | None:
    """Split a DSN the CLI will hand to asyncpg: the rest, and its libpq query parameters.

    None for a DSN that is not rewritten -- one naming its driver, or not a
    ``postgresql://`` URL at all. Parameters are split as written, never
    decoded and encoded again, so everything that stays reads exactly as it did.
    """
    scheme, separator, rest = dsn.partition("://")
    if not separator or "+" in scheme or scheme not in {"postgresql", "postgres"}:
        return None
    base, question, query = rest.partition("?")
    if not question:
        return rest, []
    kept: list[str] = []
    libpq: list[str] = []
    for parameter in query.split("&"):
        name = parameter.partition("=")[0]
        (libpq if name in _LIBPQ_PARAMETERS else kept).append(parameter)
    return (f"{base}?{'&'.join(kept)}" if kept else base), libpq


def select_configs(document: PartitionsDocument, tables: tuple[str, ...]) -> tuple[TablePartitionConfig, ...]:
    """The document's configurations, narrowed to the tables ``--table`` named.

    A name is matched as written and as it qualifies -- ``events`` finds
    ``public.events`` -- so an operator does not have to know whether the
    document spelled the schema out.

    Args:
        document: The document.
        tables: The names asked for; empty means every table.

    Returns:
        The configurations, in document order.

    Raises:
        ConfigError: If a name matches no table in the document.
    """
    configs = document.configs()
    if not tables:
        return configs
    selected: list[TablePartitionConfig] = []
    for name in tables:
        matches = [c for c in configs if name in {c.qualified_name, c.table_name}]
        if not matches:
            known = ", ".join(c.qualified_name for c in configs)
            msg = f"{name!r} is not in this document; it describes {known}"
            raise ConfigError(msg)
        selected.extend(m for m in matches if m not in selected)
    return tuple(selected)


def _parse_json(text: str, path: Path) -> Any:
    try:
        return json.loads(text)
    except json.JSONDecodeError as exc:
        msg = f"{path} is not valid JSON: {exc}"
        raise ConfigError(msg) from exc


def _parse_yaml(text: str, path: Path) -> Any:
    # Imported here, not at the top: PyYAML is an extra, and a JSON document
    # must load on an installation without it. A module-level fallback to None
    # is unreachable to mypy once the stubs are installed, which CI has.
    try:
        import yaml  # noqa: PLC0415
    except ImportError as exc:  # pragma: no cover - exercised by the extra being absent
        msg = f"Reading {path} needs PyYAML: pip install 'pg-partsmith[cli]' (or write the document as JSON)"
        raise ConfigError(msg) from exc
    try:
        return yaml.safe_load(text)
    except yaml.YAMLError as exc:
        msg = f"{path} is not valid YAML: {exc}"
        raise ConfigError(msg) from exc


def load_plans(path: Path) -> dict[str, MaintenancePlan]:
    """Read plans written by ``plan --save``, keyed by the table each is for.

    The envelope carries its own version so a reader can tell what it is
    holding; a file from a future format is refused rather than half-read.

    Args:
        path: The file ``plan --save`` wrote.

    Returns:
        One plan per table named in the file.

    Raises:
        ConfigError: If the file cannot be read, is not that envelope, or holds
            a plan this version cannot validate.
    """
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except OSError as exc:
        msg = f"Cannot read {path}: {exc.strerror or exc}"
        raise ConfigError(msg) from exc
    except json.JSONDecodeError as exc:
        msg = f"{path} is not valid JSON: {exc}"
        raise ConfigError(msg) from exc

    if not isinstance(payload, dict) or "tables" not in payload:
        msg = f"{path} is not a saved plan: it has no 'tables'"
        raise ConfigError(msg)
    version = payload.get("version")
    if version != OUTPUT_VERSION:
        msg = f"{path} is version {version!r}; this reads version {OUTPUT_VERSION}"
        raise ConfigError(msg)

    plans: dict[str, MaintenancePlan] = {}
    for entry in payload["tables"]:
        if not isinstance(entry, dict) or "plan" not in entry:
            msg = f"{path} holds an entry with no plan in it"
            raise ConfigError(msg)
        try:
            plan = MaintenancePlan.model_validate(entry["plan"])
        except ValueError as exc:
            msg = f"{path} holds a plan this version cannot read:\n{exc}"
            raise ConfigError(msg) from exc
        plans[plan.table_name] = plan
    if not plans:
        msg = f"{path} names no table"
        raise ConfigError(msg)
    return plans


def load_python_hooks(hooks: HookOptions, base_dir: Path) -> tuple[dict[HookPhase, str], dict[HookPhase, str]]:
    """Every Python block the document names, with file-backed ones read and compiled.

    Inline blocks were compiled when the document validated. A ``python_file``
    is resolved here, relative to the document, because only the reader knows
    where the document lives -- and it is compiled here for the same reason the
    inline ones were: a mistake belongs to ``validate``, not to 03:00.

    Args:
        hooks: The document's hooks section.
        base_dir: The directory the document was read from.

    Returns:
        The source per phase, and what tracebacks should call each one.

    Raises:
        ConfigError: If a file cannot be read or does not parse.
    """
    sources: dict[HookPhase, str] = {}
    names: dict[HookPhase, str] = {}
    for phase, block in hooks.python_blocks().items():
        if block.python is not None:
            sources[phase] = block.python
            names[phase] = f"<hooks.{phase.value}>"
            continue
        path = (base_dir / str(block.python_file)).resolve()
        try:
            source = path.read_text(encoding="utf-8")
        except OSError as exc:
            msg = f"Cannot read the {phase.value} hook {path}: {exc.strerror or exc}"
            raise ConfigError(msg) from exc
        try:
            compile_hook_source(source, name=str(path))
        except SyntaxError as exc:
            msg = f"The {phase.value} hook {path} does not parse: {exc.msg} (line {exc.lineno})"
            raise ConfigError(msg) from exc
        sources[phase] = source
        names[phase] = str(path)
    return sources, names
