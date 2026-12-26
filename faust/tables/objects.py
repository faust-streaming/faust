"""Storing objects in tables.

This is also used to store data structures such as sets/lists.

"""

import abc
import weakref
from contextlib import contextmanager
from typing import (
    Any,
    Callable,
    ClassVar,
    Dict,
    Iterable,
    Iterator,
    MutableMapping,
    Optional,
    Set,
    Type,
    Union,
)

from mode import Service

from faust.stores.base import Store
from faust.streams import _current_event, current_event
from faust.types import TP, EventT
from faust.types.stores import StoreT
from faust.types.tables import CollectionT

from .table import Table


@contextmanager
def _using_event(event: EventT) -> Iterator[None]:
    # Stores such as RocksDB take the partition from the current event.
    token = _current_event.set(weakref.ref(event))
    try:
        yield
    finally:
        _current_event.reset(token)


class ChangeloggedObject:
    """A changelogged object in a :class:`ChangeloggedObjectManager` store."""

    manager: "ChangeloggedObjectManager"

    def __init__(self, manager: "ChangeloggedObjectManager", key: Any) -> None:
        self.manager = manager
        self.key = key
        self.__post_init__()

    def __post_init__(self) -> None:  # pragma: no cover
        ...

    @abc.abstractmethod
    def sync_from_storage(self, value: Any) -> None:
        """Sync value from storage."""
        ...

    @abc.abstractmethod
    def as_stored_value(self) -> Any:
        """Return value as represented in storage."""
        ...

    @abc.abstractmethod
    def apply_changelog_event(self, operation: int, value: Any) -> None:
        """Apply event in changelog topic to local table state."""
        ...


class ChangeloggedObjectManager(Store):
    """Store of changelogged objects."""

    ValueType: ClassVar[Type[ChangeloggedObject]]

    table: Table
    data: MutableMapping

    _storage: Optional[StoreT] = None

    def __init__(self, table: Table, **kwargs: Any) -> None:
        self.table = table
        self.table_name = self.table.name
        self.data = {}
        Service.__init__(self, loop=table.loop, **kwargs)

    def send_changelog_event(self, key: Any, operation: int, value: Any) -> None:
        """Send changelog event to the tables changelog topic."""
        event = current_event()
        self.table._send_changelog(event, (operation, key), value)
        self.storage[key] = self[key].as_stored_value()

    def __getitem__(self, key: Any) -> ChangeloggedObject:
        if key in self.data:
            return self.data[key]
        s = self.data[key] = self.ValueType(self, key)
        return s

    def __setitem__(self, key: Any, value: Any) -> None:
        raise NotImplementedError(f"{self._table_type_name}: cannot set key")

    def __delitem__(self, key: Any) -> None:
        raise NotImplementedError(f"{self._table_type_name}: cannot del key")

    @property
    def _table_type_name(self) -> str:
        return f"{type(self.table).__name__}"

    async def on_start(self) -> None:
        """Call when the changelogged object manager starts."""
        await self.add_runtime_dependency(self.storage)

    def persisted_offset(self, tp: TP) -> Optional[int]:
        """Get the last persisted offset for changelog topic partition."""
        return self.storage.persisted_offset(tp)

    def set_persisted_offset(self, tp: TP, offset: int) -> None:
        """Set the last persisted offset for changelog topic partition."""
        self.storage.set_persisted_offset(tp, offset)

    # XXX This override is signature-incompatible with StoreT.on_rebalance /
    # Store.on_rebalance, which take (assigned, revoked, newly_assigned,
    # generation_id=0).  This class takes a leading `table` argument instead and
    # forwards it on, so any caller holding a StoreT will call it wrongly.  This
    # is a real defect, not intended design; reconciling it changes runtime
    # behaviour and is out of scope for a typing pass.
    async def on_rebalance(  # type: ignore[override]
        self,
        table: CollectionT,
        assigned: Set[TP],
        revoked: Set[TP],
        newly_assigned: Set[TP],
    ) -> None:
        """Call when cluster is rebalancing."""
        # XXX Same defect on the forwarding side: `table` is passed as the
        # `assigned` argument of the underlying store and every later argument
        # is shifted by one.
        await self.storage.on_rebalance(
            table,  # type: ignore[arg-type]
            assigned,
            revoked,
            newly_assigned,  # type: ignore[arg-type]
        )

    async def on_recovery_completed(
        self, active_tps: Set[TP], standby_tps: Set[TP]
    ) -> None:
        """Call when table recovery is completed after rebalancing."""
        self.sync_from_storage()

    def sync_from_storage(self) -> None:
        """Sync set contents from storage."""
        to_key = self.table._to_key
        for key, value in self.storage.items():
            self[to_key(key)].sync_from_storage(value)

    def reset_state(self) -> None:
        """Reset table local state."""
        # delegate to underlying RocksDB store.
        self.storage.reset_state()

    @property
    def storage(self) -> StoreT:
        """Return underlying storage used by this set table."""
        if self._storage is None:
            self._storage = self.table._new_store_by_url(
                self.table._store or self.table.app.conf.store
            )
        return self._storage

    def apply_changelog_batch(
        self,
        batch: Iterable[EventT],
        to_key: Callable[[Any], Any],
        to_value: Callable[[Any], Any],
    ) -> None:
        """Apply batch of changelog events to local state and storage."""
        tp_offsets: Dict[TP, int] = {}
        changed: Dict[Any, EventT] = {}
        for event in batch:
            tp, offset = event.message.tp, event.message.offset
            tp_offsets[tp] = (
                offset if tp not in tp_offsets else max(offset, tp_offsets[tp])
            )

            if event.key is None:
                raise RuntimeError("Changelog key cannot be None")

            operation, key = event.key
            key = to_key(key)
            value: Any = to_value(event.value)
            if key not in changed:
                # After a restart only the storage has the earlier contents.
                with _using_event(event):
                    stored = self.storage.get(key)
                if stored is not None:
                    self[key].sync_from_storage(stored)
            changed[key] = event
            self[key].apply_changelog_event(operation, value)

        # These events are not read again once the offset is persisted.
        for key, event in changed.items():
            with _using_event(event):
                self.storage[key] = self[key].as_stored_value()

        for tp, offset in tp_offsets.items():
            self.set_persisted_offset(tp, offset)

    async def backup_partition(
        self,
        tp: Union[TP, int],
        flush: bool = True,
        purge: bool = False,
        keep: int = 1,
    ) -> None:
        raise NotImplementedError

    def restore_backup(
        self,
        tp: Union[TP, int],
        latest: bool = True,
        backup_id: int = 0,
    ) -> None:
        raise NotImplementedError
