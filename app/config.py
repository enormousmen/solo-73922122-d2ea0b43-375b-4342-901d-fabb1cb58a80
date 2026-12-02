"""Configuration loading for shard definitions.

A single YAML file describes:

* ``shards``: every log shard, its data file and its *declared latency upper
  bound* (ms).  The bound is a promise about how slow a shard can be: the
  query engine may use it to prune shards that cannot influence the top-N.
* ``fault_injection``: per-shard simulated behaviour for this demo (latency,
  hard failure, silent hang).  This is what the web UI can change at runtime.
* ``limits``: global bounds for user supplied query limits.
"""

from __future__ import annotations

import dataclasses
import pathlib
from typing import Any

import yaml

BASE_DIR = pathlib.Path(__file__).resolve().parent.parent
DEFAULT_CONFIG_PATH = BASE_DIR / "config" / "shards.yaml"


class ConfigError(ValueError):
    """Raised when the shard configuration is unusable."""


@dataclasses.dataclass(frozen=True)
class ShardConfig:
    id: str
    label: str
    path: pathlib.Path
    latency_bound_ms: int
    # Simulated runtime behaviour (demo only).
    delay_ms: int = 0
    fail: bool = False
    hang: bool = False

    def with_faults(
        self, *, delay_ms: int | None = None, fail: bool | None = None, hang: bool | None = None
    ) -> ShardConfig:
        return dataclasses.replace(
            self,
            delay_ms=self.delay_ms if delay_ms is None else delay_ms,
            fail=self.fail if fail is None else fail,
            hang=self.hang if hang is None else hang,
        )


@dataclasses.dataclass(frozen=True)
class Limits:
    max_top_n: int
    max_query_timeout_ms: int
    max_injected_delay_ms: int
    max_recheck_ms: int = 10_000


def _require(mapping: dict[str, Any], key: str, kind: type, where: str) -> Any:
    if key not in mapping:
        raise ConfigError(f"{where}: missing required key {key!r}")
    value = mapping[key]
    if not isinstance(value, kind) or isinstance(value, bool) and kind is not bool:
        raise ConfigError(f"{where}: {key!r} must be {kind.__name__}, got {type(value).__name__}")
    return value


def load_config(path: pathlib.Path | str = DEFAULT_CONFIG_PATH) -> tuple[list[ShardConfig], Limits]:
    path = pathlib.Path(path)
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc
    if not isinstance(raw, dict):
        raise ConfigError("config root must be a mapping")

    limits_raw = raw.get("limits") or {}
    if not isinstance(limits_raw, dict):
        raise ConfigError("limits must be a mapping")
    limits = Limits(
        max_top_n=int(limits_raw.get("max_top_n", 1000)),
        max_query_timeout_ms=int(limits_raw.get("max_query_timeout_ms", 60_000)),
        max_injected_delay_ms=int(limits_raw.get("max_injected_delay_ms", 60_000)),
        max_recheck_ms=int(limits_raw.get("max_recheck_ms", 10_000)),
    )
    if limits.max_top_n < 1 or limits.max_query_timeout_ms < 1:
        raise ConfigError("limits must be positive")
    if limits.max_recheck_ms < 1:
        raise ConfigError("limits.max_recheck_ms must be positive")

    shards_raw = raw.get("shards")
    if not isinstance(shards_raw, list) or not shards_raw:
        raise ConfigError("config must define a non-empty 'shards' list")

    faults: dict[str, dict[str, Any]] = {}
    faults_raw = raw.get("fault_injection") or {}
    if not isinstance(faults_raw, dict):
        raise ConfigError("fault_injection must be a mapping of shard id -> settings")
    for shard_id, settings in faults_raw.items():
        if not isinstance(settings, dict):
            raise ConfigError(f"fault_injection.{shard_id} must be a mapping")
        faults[str(shard_id)] = settings

    shards: list[ShardConfig] = []
    seen: set[str] = set()
    for index, entry in enumerate(shards_raw):
        where = f"shards[{index}]"
        if not isinstance(entry, dict):
            raise ConfigError(f"{where} must be a mapping")
        shard_id = _require(entry, "id", str, where)
        if not shard_id or "/" in shard_id or "\\" in shard_id:
            raise ConfigError(f"{where}: invalid id {shard_id!r}")
        if shard_id in seen:
            raise ConfigError(f"duplicate shard id {shard_id!r}")
        seen.add(shard_id)

        label = entry.get("label", shard_id)
        if not isinstance(label, str):
            raise ConfigError(f"{where}: label must be a string")

        file_name = _require(entry, "file", str, where)
        data_path = pathlib.Path(file_name)
        if not data_path.is_absolute():
            data_path = path.parent / data_path
        data_path = data_path.resolve()

        bound = entry.get("latency_bound_ms")
        if not isinstance(bound, int) or isinstance(bound, bool) or bound < 0:
            raise ConfigError(f"{where}: latency_bound_ms must be a non-negative integer")

        fault = faults.get(shard_id, {})
        delay = fault.get("delay_ms", 0)
        if not isinstance(delay, int) or isinstance(delay, bool) or delay < 0:
            raise ConfigError(f"fault_injection.{shard_id}.delay_ms must be a non-negative integer")
        if delay > limits.max_injected_delay_ms:
            raise ConfigError(
                f"fault_injection.{shard_id}.delay_ms={delay} exceeds "
                f"limits.max_injected_delay_ms={limits.max_injected_delay_ms}"
            )
        fail = bool(fault.get("fail", False))
        hang = bool(fault.get("hang", False))
        if fail and hang:
            raise ConfigError(f"fault_injection.{shard_id}: fail and hang are mutually exclusive")

        shards.append(
            ShardConfig(
                id=shard_id,
                label=label,
                path=data_path,
                latency_bound_ms=bound,
                delay_ms=delay,
                fail=fail,
                hang=hang,
            )
        )

    unknown_faults = set(faults) - seen
    if unknown_faults:
        raise ConfigError(f"fault_injection references unknown shards: {sorted(unknown_faults)}")

    return shards, limits
