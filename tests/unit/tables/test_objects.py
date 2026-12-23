from unittest.mock import MagicMock, Mock, patch

import pytest

from faust.streams import current_event as get_current_event
from faust.tables.objects import ChangeloggedObjectManager
from faust.tables.sets import OPERATION_ADD, OPERATION_DISCARD, ChangeloggedSetManager
from faust.types import TP
from tests.helpers import AsyncMock

TP1 = TP("foo", 3)


@pytest.fixture()
def key():
    return Mock(name="key")


@pytest.fixture()
def table():
    return Mock(
        name="table",
        _new_store_by_url=Mock(
            return_value=Mock(
                on_rebalance=AsyncMock(),
            ),
        ),
        _to_key=lambda key: key,
    )


@pytest.fixture()
def current_event():
    with patch("faust.tables.objects.current_event") as current_event:
        yield current_event


class ValueType:
    def __init__(self, man, key):
        self.man = man
        self.key = key
        self.synced = set()
        self.changes = []

    def sync_from_storage(self, value):
        self.synced.add(value)

    def as_stored_value(self):
        return f"{self.key}-stored"

    def apply_changelog_event(self, operation, value):
        self.changes.append((operation, value))


class Test_ChangeloggedObjectManager:
    @pytest.fixture()
    def man(self, *, table):
        man = ChangeloggedObjectManager(table)
        man.ValueType = ValueType
        man.storage.__setitem__ = MagicMock()
        return man

    @pytest.fixture()
    def storage(self, *, table):
        return table._new_store_by_url.return_value

    def test_send_changelog_event(self, *, man, table, key, current_event):
        man.send_changelog_event(key, 3, "value")
        man.storage.__setitem__.assert_called_once()
        table._send_changelog.assert_called_once_with(
            current_event(),
            (3, key),
            "value",
        )

    def test__getitem__(self, *, man):
        v1 = man["k"]
        v2 = man["k"]
        assert v1 is v2
        v3 = man["j"]
        assert v3 is not v1

        assert man.data["k"].man is man
        assert man.data["k"].key == "k"
        assert man.data["j"].man is man
        assert man.data["j"].key == "j"

    def test__setitem__(self, *, man):
        with pytest.raises(NotImplementedError):
            man["k"] = 3

    def test__delitem__(self, *, man):
        with pytest.raises(NotImplementedError):
            del man["k"]

    def test_table_type_name(self, *, man):
        assert man._table_type_name

    @pytest.mark.asyncio
    async def test_on_start(self, *, man):
        man.add_runtime_dependency = AsyncMock()
        await man.on_start()
        man.add_runtime_dependency.assert_called_once_with(man.storage)

    def test_persisted_offset(self, *, man, storage):
        ret = man.persisted_offset(TP1)
        storage.persisted_offset.assert_called_once_with(TP1)
        assert ret is storage.persisted_offset()

    def test_set_persisted_offset(self, *, man, storage):
        man.set_persisted_offset(TP1, 3003)
        storage.set_persisted_offset.assert_called_once_with(TP1, 3003)

    @pytest.mark.asyncio
    async def test_on_rebalance(self, *, man, storage, table):
        await man.on_rebalance(table, {TP1}, {TP1}, {TP1})
        man.storage.on_rebalance.assert_called_once_with(
            table,
            {TP1},
            {TP1},
            {TP1},
        )

    @pytest.mark.asyncio
    async def test_on_recovery_completed(self, *, man):
        man.sync_from_storage = Mock()
        await man.on_recovery_completed({TP1}, {TP1})
        man.sync_from_storage.assert_called_once_with()

    def test_sync_from_storage(self, *, man, storage):
        storage.items.return_value = [("foo", 1), ("bar", 2)]
        man.sync_from_storage()
        assert 1 in man["foo"].synced
        assert 2 in man["bar"].synced

    def test_reset_state(self, *, man, storage):
        man.reset_state()
        storage.reset_state.assert_called_once_with()

    def test_apply_changelog_batch__key_is_None(self, *, man):
        event1 = Mock(name="event1")
        event1.key = None
        with pytest.raises(RuntimeError):
            man.apply_changelog_batch([event1], Mock(), Mock())

    def test_apply_changelog_batch__empty(self, *, man):
        man.apply_changelog_batch([], lambda k: k, lambda v: v)

    def test_apply_changelog_batch(self, *, man):
        event1 = Mock(name="event1")
        event1.key = 3, "k"
        event1.value = "foo"
        man.apply_changelog_batch([event1], lambda k: k, lambda v: v)
        assert (3, "foo") in man["k"].changes


class PartitionedStorage(dict):
    """Keeps a copy of the value in the partition of the event, like RocksDB."""

    def __setitem__(self, key, value):
        super().__setitem__(key, (get_current_event().message.partition, set(value)))

    def __getitem__(self, key):
        return super().__getitem__(key)[1]

    def get(self, key):
        return self[key] if key in self else None

    def items(self):
        return [(key, self[key]) for key in self]

    set_persisted_offset = Mock()


class Test_recover_sets:
    @pytest.fixture()
    def table(self, *, app):
        return app.SetTable("foo")

    def _start(self, table, storage):
        man = ChangeloggedSetManager(table)
        man._storage = storage
        man.sync_from_storage()
        return man

    def _apply(self, man, *operations):
        table = man.table
        batch = []
        for operation, key, value in operations:
            event = Mock(key=[operation, key], value=value)
            event.message.tp = TP1
            event.message.partition = TP1.partition
            event.message.offset = len(batch)
            batch.append(event)
        man.apply_changelog_batch(batch, table._to_key, table._to_value)
        assert get_current_event() is None

    def test_recovered_sets_are_stored(self, *, table):
        storage = PartitionedStorage()
        self._apply(
            self._start(table, storage),
            (OPERATION_ADD, "a", 1),
            (OPERATION_ADD, "a", 2),
            (OPERATION_ADD, "b", 3),
        )
        assert dict.items(storage) == {"a": (3, {1, 2}), "b": (3, {3})}.items()

        man = self._start(table, storage)
        assert man["a"].data == {1, 2}
        assert man["b"].data == {3}

    def test_continues_from_stored_set(self, *, table):
        storage = PartitionedStorage()
        self._apply(
            self._start(table, storage),
            (OPERATION_ADD, "a", 1),
            (OPERATION_ADD, "a", 2),
        )
        man = ChangeloggedSetManager(table)
        man._storage = storage
        self._apply(man, (OPERATION_ADD, "a", 3), (OPERATION_DISCARD, "a", 1))
        assert man["a"].data == {2, 3}
        man.sync_from_storage()
        assert man["a"].data == {2, 3}

    def test_sync_from_storage__windowed_key(self, *, table):
        man = ChangeloggedSetManager(table)
        # tuples are serialized to lists
        man._storage = Mock(items=lambda: [(["a", [0.0, 9.9]], [1, 2])])
        man.sync_from_storage()
        assert man["a", (0.0, 9.9)].data == {1, 2}
