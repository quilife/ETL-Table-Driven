from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

import polars as pl


class LoadStrategy(ABC):
    @abstractmethod
    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        """Write df to target using executor-specific transport."""
        ...

    @classmethod
    def for_key(cls, key: str) -> type[LoadStrategy]:
        klass = _REGISTRY.get(key)
        if not klass:
            raise ValueError(
                f"Unknown load_strategy '{key}'. Available: {sorted(_REGISTRY)}")
        return klass()


class AppendStrategy(LoadStrategy):
    """
    Append rows to target. Used for immutable event logs:
    viewing events, CDRs, clickstream, ATM events.
    """

    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        executor.write_append(df, target_config)


class MergeStrategy(LoadStrategy):
    """
    Merge / reconcile against existing data by merge_keys.
    Used for inventory sync, merchant settlements.
    """

    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        executor.write_merge(df, target_config)


class UpsertStrategy(LoadStrategy):
    """
    Insert or update by merge_keys. Used for shipments, subscriptions,
    KYC refresh, property listings.
    """

    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        executor.write_upsert(df, target_config)


class OverwriteStrategy(LoadStrategy):
    """
    Truncate and reload. Used for monthly snapshots:
    headcount, price indices, actuarial reserve snapshots.
    """

    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        executor.write_overwrite(df, target_config)


class DeltaMergeStrategy(LoadStrategy):
    """
    SCD Type 2 delta-merge. Used for employee org hierarchy,
    claim lifecycle, smart meter corrections.
    """

    def execute(self, df: "pl.DataFrame", target_config: dict[str, Any], executor: Any) -> None:
        executor.write_delta_merge(df, target_config)


_REGISTRY: dict[str, type[LoadStrategy]] = {
    "append": AppendStrategy,
    "merge": MergeStrategy,
    "upsert": UpsertStrategy,
    "overwrite": OverwriteStrategy,
    "delta-merge": DeltaMergeStrategy,
}


def get_load_strategy(key: str) -> LoadStrategy:
    return LoadStrategy.for_key(key)
