"""Unit tests for the aio ``PlanExecutor``: how a plan becomes DDL, hooks, counters and issues."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from itertools import count
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from pg_partsmith.aio.hooks import BasePartitionLifecycleHooks
from pg_partsmith.aio.services.base import BasePartitionService
from pg_partsmith.aio.services.execution import PlanExecutor
from pg_partsmith.boundaries import NumericBoundaries, TimeBoundaries
from pg_partsmith.entities import (
    DefaultBounds,
    HashBounds,
    ListBounds,
    MaintenanceIssueStep,
    PartitionGranularity,
    PartitionInfo,
    PartitionNode,
    PartitionType,
    RangeBounds,
    TablePartitionConfig,
)
from pg_partsmith.events import HookPhase, PartitionEvent
from pg_partsmith.exceptions import (
    PartitionAlreadyExistsError,
    PartitionAttachedError,
    PartitionError,
    PartitionReferencedError,
    PartitionTopologyError,
    PlanConfigMismatchError,
    PlanStaleError,
    RowMoveRefusedError,
)
from pg_partsmith.leaves import ForeignLeaves, LocalLeaves
from pg_partsmith.lifecycle import DetachMode
from pg_partsmith.plan import (
    AttachPartition,
    CreatePartition,
    DetachPartition,
    DropPartition,
    Finding,
    FindingReason,
    MaintenancePlan,
    Operation,
    PartitionBy,
    Reason,
    TruncatePartition,
)
from pg_partsmith.scheme import HashPartitioning, ListGroup, ListPartitioning, RangePartitioning
from pg_partsmith.topology import PartitionBounds

NOW = datetime(2024, 3, 15, 12, 0, tzinfo=UTC)
APRIL = RangeBounds(from_value="2024-04-01", to_value="2024-05-01")
MARCH = RangeBounds(from_value="2024-03-01", to_value="2024-04-01")

# ── fixtures and builders ────────────────────────────────────────────────────────


class _RecordingHooks(BasePartitionLifecycleHooks):
    """Hooks that remember every call with the payload they were handed."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []

    async def before_create(self, event: PartitionEvent) -> None:
        self.calls.append(("before_create", event.partition))

    async def after_create(self, event: PartitionEvent) -> None:
        self.calls.append(("after_create", event.partition))

    async def before_detach(self, event: PartitionEvent) -> None:
        self.calls.append(("before_detach", (event.table_name, event.partition)))

    async def after_detach(self, event: PartitionEvent) -> None:
        self.calls.append(("after_detach", (event.table_name, event.partition.name)))

    async def before_drop(self, event: PartitionEvent) -> None:
        self.calls.append(("before_drop", (event.table_name, event.partition.name)))

    async def after_drop(self, event: PartitionEvent) -> None:
        self.calls.append(("after_drop", (event.table_name, event.partition.name)))

    def names(self) -> list[str]:
        return [name for name, _ in self.calls]


def _hook_event(target: str = "events__2023_12", phase: HookPhase = HookPhase.BEFORE_DROP) -> PartitionEvent:
    """An event of the shape the executor builds, for testing the runner directly."""
    return PartitionEvent.build(
        phase,
        _config(),
        PartitionInfo(name=target, partition_type=PartitionType.RANGE, is_attached=False),
        _drop_op(target=target),
    )


class _BoomError(Exception):
    """An exception outside the (ValueError, TypeError, RuntimeError) family."""


@pytest.fixture
def repo() -> MagicMock:
    repo = MagicMock()
    # Every created relation reports the OID its creating transaction read;
    # the counter makes a parent branch and its children distinguishable.
    oids = count(101)
    repo.create_table_like = AsyncMock(side_effect=lambda *_args, **_kwargs: next(oids))
    repo.create_foreign_table_like = AsyncMock(side_effect=lambda *_args, **_kwargs: next(oids))
    repo.attach_partition = AsyncMock(return_value=None)
    repo.detach_partition = AsyncMock(return_value=None)
    repo.truncate_partition = AsyncMock(return_value=None)
    repo.drop_partition = AsyncMock(return_value=0)
    repo.reconcile_default_rows = AsyncMock(return_value=0)
    repo.reconcile_and_attach = AsyncMock(return_value=0)
    return repo


@pytest.fixture
def metadata() -> MagicMock:
    metadata = MagicMock()
    metadata.is_partition_attached = AsyncMock(return_value=False)
    metadata.get_partition_tree = AsyncMock(return_value=None)
    metadata.get_default_partition = AsyncMock(return_value=None)
    metadata.get_relation_oid = AsyncMock(return_value=4242)
    return metadata


@pytest.fixture
def hooks() -> _RecordingHooks:
    return _RecordingHooks()


@pytest.fixture
def executor(repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks) -> PlanExecutor:
    return PlanExecutor(repo, metadata, hooks=[hooks])


def _config() -> TablePartitionConfig:
    return TablePartitionConfig(
        table_name="events",
        partition_column="created_at",
        granularity=PartitionGranularity.MONTH,
        create_ahead_count=1,
        retention_count=2,
    )


def _nested_config() -> TablePartitionConfig:
    return TablePartitionConfig(
        table_name="events",
        partition_column="created_at",
        granularity=PartitionGranularity.MONTH,
        subpartition=HashPartitioning(key="tenant_id", modulus=2),
    )


def _hash_root_config() -> TablePartitionConfig:
    return TablePartitionConfig(
        table_name="events",
        scheme=HashPartitioning(
            key="tenant_id",
            modulus=2,
            child=RangePartitioning(
                key="created_at", boundaries=TimeBoundaries(granularity=PartitionGranularity.MONTH)
            ),
        ),
    )


def _plan(*operations: Operation, findings: tuple[Finding, ...] = (), table_name: str = "events") -> MaintenancePlan:
    return MaintenancePlan(table_name=table_name, generated_at=NOW, operations=tuple(operations), findings=findings)


def _create_op(
    target: str = "events__2024_04",
    *,
    parent: str = "events",
    bounds: PartitionBounds | None = None,
    partition_by: PartitionBy | None = None,
    key_columns: tuple[str, ...] = ("created_at",),
    children: tuple[CreatePartition, ...] = (),
    counts_as: str = "created",
) -> CreatePartition:
    return CreatePartition(
        target=target,
        parent_name=parent,
        bounds=APRIL if bounds is None else bounds,
        partition_by=partition_by,
        key_columns=key_columns,
        children=children,
        counts_as=counts_as,  # type: ignore[arg-type]
        reason=Reason.CREATE_AHEAD,
    )


def _branch_op() -> CreatePartition:
    """An April branch subpartitioned into two hash buckets."""
    return _create_op(
        partition_by=PartitionBy(method=PartitionType.HASH, columns=("tenant_id",)),
        children=(
            _create_op(
                "events__2024_04__h0",
                parent="events__2024_04",
                bounds=HashBounds(modulus=2, remainder=0),
                key_columns=("tenant_id",),
                counts_as="subtree",
            ),
            _create_op(
                "events__2024_04__h1",
                parent="events__2024_04",
                bounds=HashBounds(modulus=2, remainder=1),
                key_columns=("tenant_id",),
                counts_as="subtree",
            ),
        ),
    )


def _attach_op(oid: int | None = 77, parent: str = "events", target: str = "events__2024_04") -> AttachPartition:
    return AttachPartition(
        target=target, oid=oid, parent_name=parent, bounds=APRIL, key_columns=("created_at",), reason=Reason.REATTACH
    )


def _detach_op(
    oid: int | None = 77, bounds: PartitionBounds | None = MARCH, mode: DetachMode = DetachMode.AUTO
) -> DetachPartition:
    return DetachPartition(
        target="events__2024_03",
        oid=oid,
        parent_name="events",
        mode=mode,
        bounds=bounds,
        reason=Reason.RETENTION_EXPIRED,
    )


def _drop_op(target: str = "events__2023_12", *, oid: int | None = 55, follows_detach: bool = False) -> DropPartition:
    return DropPartition(target=target, oid=oid, reason=Reason.GRACE_ELAPSED, follows_detach=follows_detach)


def _sqlstate_error(sqlstate: str, message: str = "pg error") -> SQLAlchemyError:
    exc = SQLAlchemyError(message)
    orig = MagicMock()
    orig.sqlstate = sqlstate
    exc.orig = orig  # type: ignore[attr-defined]
    return exc


def _default_conflict() -> SQLAlchemyError:
    return _sqlstate_error("23514", "updated partition constraint for default partition would be violated by some row")


class _DriverError(Exception):
    """What a repository built on psycopg or asyncpg raises: no SQLAlchemy in sight."""

    def __init__(self, message: str, sqlstate: str | None = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


def _driver_default_conflict() -> _DriverError:
    return _DriverError("updated partition constraint for default partition would be violated by some row", "23514")


def _default_partition() -> PartitionInfo:
    return PartitionInfo(name="events_default", partition_type=PartitionType.RANGE, is_default=True, is_attached=True)


def _record_ddl(repo: MagicMock) -> list[str]:
    """Make the repository log creates and attaches in the order they happen."""
    order: list[str] = []

    oids = count(201)

    async def _create(template: str, name: str, partition_by: PartitionBy | None) -> int:
        order.append(f"create {name}")
        return next(oids)

    async def _attach(
        parent: str,
        name: str,
        bounds: PartitionBounds,
        *,
        key_arity: int,
        expected_oid: int | None = None,
        expected_parent_oid: int | None = None,
    ) -> None:
        order.append(f"attach {name}")

    repo.create_table_like.side_effect = _create
    repo.attach_partition.side_effect = _attach
    return order


# ── create: attach-last, key arity, hooks, counters ─────────────────────────────


async def test__apply__create_op__creates_table_then_attaches_with_key_arity(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    op = _create_op(key_columns=("created_at", "tenant_id"))

    # Act
    result = await executor.apply(_config(), _plan(op))

    # Assert
    repo.create_table_like.assert_awaited_once_with("events", "events__2024_04", None)
    repo.attach_partition.assert_awaited_once_with(
        "events", "events__2024_04", APRIL, key_arity=2, expected_oid=101, expected_parent_oid=None
    )
    assert result.created_count == 1
    assert result.issues == ()
    assert result.plan is not None


async def test__apply__create_op_without_key_columns__attaches_with_arity_one(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    op = _create_op(key_columns=())

    # Act
    await executor.apply(_config(), _plan(op))

    # Assert
    assert repo.attach_partition.call_args.kwargs["key_arity"] == 1


async def test__apply__branch_with_children__children_are_attached_before_the_parent(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    order = _record_ddl(repo)

    # Act
    result = await executor.apply(_nested_config(), _plan(_branch_op()))

    # Assert -- attach-last: the branch goes live only once every bucket is in place
    assert order == [
        "create events__2024_04",
        "create events__2024_04__h0",
        "attach events__2024_04__h0",
        "create events__2024_04__h1",
        "attach events__2024_04__h1",
        "attach events__2024_04",
    ]
    assert repo.create_table_like.call_args_list[0].args == ("events", "events__2024_04", _branch_op().partition_by)
    assert result.created_count == 1
    assert result.repaired_count == 0


async def test__apply__create_op__hooks_receive_the_partition_before_and_after(
    executor: PlanExecutor, hooks: _RecordingHooks
) -> None:
    # Arrange
    config = _nested_config()

    # Act
    await executor.apply(config, _plan(_branch_op()))

    # Assert -- one pair of calls for the lifecycle unit, none for its buckets
    assert hooks.names() == ["before_create", "after_create"]
    before = hooks.calls[0][1]
    after = hooks.calls[1][1]
    assert before == PartitionInfo(
        name="events__2024_04",
        partition_type=PartitionType.RANGE,
        bounds=APRIL,
        boundaries_expr="range",
        is_attached=False,
        subpartition_type=PartitionType.HASH,
        parent_table="events",
    )
    assert before.from_value == "2024-04-01"
    assert before.to_value == "2024-05-01"
    assert after == before.model_copy(update={"is_attached": True})


@pytest.mark.parametrize("counts_as", ["repaired", "subtree"])
async def test__apply__create_op_not_counting_as_created__fires_no_hooks(
    executor: PlanExecutor, hooks: _RecordingHooks, counts_as: str
) -> None:
    # Arrange
    op = _create_op(counts_as=counts_as)

    # Act
    result = await executor.apply(_config(), _plan(op))

    # Assert
    assert hooks.calls == []
    assert result.created_count == 0
    assert result.repaired_count == (1 if counts_as == "repaired" else 0)


async def test__apply__hash_and_list_and_default_bounds__partition_info_reports_the_parent_method(
    executor: PlanExecutor, hooks: _RecordingHooks
) -> None:
    # Arrange
    ops = (
        _create_op("events__h1", bounds=HashBounds(modulus=2, remainder=1), key_columns=("tenant_id",)),
        _create_op("events__eu", bounds=ListBounds(values=("de", "fr")), key_columns=("region",)),
        _create_op("events__other", bounds=DefaultBounds(), key_columns=("region",)),
    )

    # Act
    await executor.apply(_config(), _plan(*ops))

    # Assert
    infos = [partition for name, partition in hooks.calls if name == "before_create"]
    assert [p.partition_type for p in infos] == [PartitionType.HASH, PartitionType.LIST, PartitionType.RANGE]
    assert [p.is_default for p in infos] == [False, False, True]
    assert [p.boundaries_expr for p in infos] == ["hash", "list", "default"]


async def test__apply__before_create_hook_raises__create_never_happens(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    class _Refusing(BasePartitionLifecycleHooks):
        async def before_create(self, event: PartitionEvent) -> None:
            raise RuntimeError("hook failed")

    executor = PlanExecutor(repo, metadata, hooks=[_Refusing()])

    # Act / Assert
    with pytest.raises(RuntimeError, match="hook failed"):
        await executor.apply(_config(), _plan(_create_op()))

    repo.create_table_like.assert_not_awaited()


async def test__apply__multiple_hooks__fire_in_registration_order(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    first, second = _RecordingHooks(), _RecordingHooks()
    seen: list[str] = []
    first.calls = _Appending(seen, "A")  # type: ignore[assignment]
    second.calls = _Appending(seen, "B")  # type: ignore[assignment]
    executor = PlanExecutor(repo, metadata, hooks=[first, second])

    # Act
    await executor.apply(_config(), _plan(_drop_op()))

    # Assert
    assert seen == ["A", "B", "A", "B"]


class _Appending(list):  # type: ignore[type-arg]
    """A list stand-in that reports which hook appended, in order."""

    def __init__(self, sink: list[str], label: str) -> None:
        super().__init__()
        self._sink = sink
        self._label = label

    def append(self, item: object) -> None:
        self._sink.append(self._label)
        super().append(item)


# ── create: the relation already exists ─────────────────────────────────────────


async def test__apply__already_exists_and_attached_with_planned_bounds__is_a_benign_no_op(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange -- another worker won the race and its relation owns exactly our bounds
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert result.created_count == 0
    assert result.issues == ()
    repo.attach_partition.assert_not_awaited()
    assert hooks.names() == ["before_create"]


async def test__apply__already_exists_and_attached_with_other_bounds__records_topology_issue_and_continues(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the name is taken by a relation that is not the partition we planned
    other = RangeBounds(from_value="2024-04-01", to_value="2024-04-15")
    repo.create_table_like.side_effect = [PartitionAlreadyExistsError("events__2024_04"), 909]
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=other)
    second = _create_op("events__2024_05", bounds=RangeBounds(from_value="2024-05-01", to_value="2024-06-01"))

    # Act
    result = await executor.apply(_config(), _plan(_create_op(), second))

    # Assert -- recorded, never raised, and the next operation still ran
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert result.issues[0].partition_name == "events__2024_04"
    assert "PartitionTopologyError" in result.issues[0].error
    assert "not the planned ones" in result.issues[0].error
    assert result.created_count == 1
    repo.attach_partition.assert_awaited_once()
    assert repo.attach_partition.call_args.args[1] == "events__2024_05"


async def test__apply__attach_not_granted_its_lock_in_time__records_an_issue_and_the_next_operation_runs(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange -- another session holds the table past the repository's lock_timeout
    repo.attach_partition.side_effect = [_sqlstate_error("55P03", "canceling statement due to lock timeout"), None]
    second = _create_op("events__2024_05", bounds=RangeBounds(from_value="2024-05-01", to_value="2024-06-01"))

    # Act
    result = await executor.apply(_config(), _plan(_create_op(), second))

    # Assert -- recorded in words a person can act on, and the run went on
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert result.issues[0].partition_name == "events__2024_04"
    assert "ddl_lock_timeout_ms" in result.issues[0].error
    assert result.created_count == 1
    assert repo.attach_partition.await_count == 2


async def test__apply__detach_not_granted_its_lock_in_time__records_an_issue_and_skips_its_drop(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True
    repo.detach_partition.side_effect = _sqlstate_error("55P03", "canceling statement due to lock timeout")
    drop = _drop_op("events__2024_03", oid=77, follows_detach=True)

    # Act
    result = await executor.apply(_config(), _plan(_detach_op(), drop))

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.DETACH]
    assert "ddl_lock_timeout_ms" in result.issues[0].error
    assert (result.detached_count, result.dropped_count) == (0, 0)
    repo.drop_partition.assert_not_awaited()


async def test__apply__already_exists_attached_but_unreadable__records_topology_issue(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the relation cannot even be inspected, so its bounds cannot be trusted
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = None

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert result.created_count == 0


async def test__apply__already_exists_not_attached_single_level__attaches_without_inspecting_a_subtree(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a leaf left behind by an interrupted run has no subtree to complete
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    metadata.get_partition_tree.assert_not_awaited()
    repo.attach_partition.assert_awaited_once_with(
        "events", "events__2024_04", APRIL, key_arity=1, expected_oid=4242, expected_parent_oid=None
    )
    assert result.created_count == 1
    assert result.repaired_count == 0


async def test__apply__already_exists_not_attached_branch__missing_buckets_are_repaired_then_attached(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the branch exists detached with one of its two buckets
    order = _record_ddl(repo)

    async def _create(template: str, name: str, partition_by: PartitionBy | None) -> int:
        if name == "events__2024_04":
            raise PartitionAlreadyExistsError(name)
        order.append(f"create {name}")
        return 777

    repo.create_table_like.side_effect = _create
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04",
        partition_type=PartitionType.HASH,
        partition_columns=("tenant_id",),
        is_attached=False,
        children=(PartitionNode(name="events__2024_04__h0", bounds=HashBounds(modulus=2, remainder=0)),),
    )

    # Act
    result = await executor.apply(_nested_config(), _plan(_branch_op()))

    # Assert -- only the gap is filled, and the branch goes live last
    assert order == ["create events__2024_04__h1", "attach events__2024_04__h1", "attach events__2024_04"]
    metadata.get_partition_tree.assert_awaited_once_with("events__2024_04")
    h1_attach = repo.attach_partition.call_args_list[0]
    assert h1_attach.args == ("events__2024_04", "events__2024_04__h1", HashBounds(modulus=2, remainder=1))
    assert h1_attach.kwargs == {"key_arity": 1, "expected_oid": 777, "expected_parent_oid": 4242}
    assert result.created_count == 1
    assert result.repaired_count == 1


async def test__apply__buckets_repaired_inside_a_detached_branch__fire_no_create_hooks(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    async def _create(template: str, name: str, partition_by: PartitionBy | None) -> int:
        if name == "events__2024_04":
            raise PartitionAlreadyExistsError(name)
        return 909

    repo.create_table_like.side_effect = _create
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04",
        partition_type=PartitionType.HASH,
        partition_columns=("tenant_id",),
        is_attached=False,
        children=(PartitionNode(name="events__2024_04__h0", bounds=HashBounds(modulus=2, remainder=0)),),
    )

    # Act
    await executor.apply(_nested_config(), _plan(_branch_op()))

    # Assert -- the week is the lifecycle unit; its buckets are not
    assert [partition.name for _, partition in hooks.calls] == ["events__2024_04", "events__2024_04"]


async def test__apply__already_exists_not_attached_branch_with_range_children__windows_are_replanned(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a HASH root whose buckets hold monthly partitions; bucket 0 exists detached and empty
    order = _record_ddl(repo)

    async def _create(template: str, name: str, partition_by: PartitionBy | None) -> int:
        if name == "events__h0":
            raise PartitionAlreadyExistsError(name)
        order.append(f"create {name}")
        return 909

    repo.create_table_like.side_effect = _create
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__h0", partition_type=PartitionType.RANGE, partition_columns=("created_at",), is_attached=False
    )
    bucket = _create_op(
        "events__h0",
        bounds=HashBounds(modulus=2, remainder=0),
        partition_by=PartitionBy(method=PartitionType.RANGE, columns=("created_at",)),
        key_columns=("tenant_id",),
        children=(
            _create_op("events__h0__2024_03", parent="events__h0", bounds=MARCH, counts_as="subtree"),
            _create_op(
                "events__h0__2024_04",
                parent="events__h0",
                bounds=RangeBounds(from_value="MINVALUE", to_value="2024-05-01"),
                counts_as="subtree",
            ),
            _create_op("events__h0__other", parent="events__h0", bounds=DefaultBounds(), counts_as="subtree"),
        ),
    )

    # Act
    result = await executor.apply(_hash_root_config(), _plan(bucket))

    # Assert -- the readable window is rebuilt from the planned children; the unreadable one is not guessed at
    assert order == ["create events__h0__2024_03", "attach events__h0__2024_03", "attach events__h0"]
    assert result.repaired_count == 1
    assert result.created_count == 1


async def test__apply__already_exists_not_attached_but_tree_unreadable__attaches_without_repairs(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.get_partition_tree.return_value = None

    # Act
    result = await executor.apply(_nested_config(), _plan(_branch_op()))

    # Assert
    repo.attach_partition.assert_awaited_once()
    assert result.repaired_count == 0
    assert result.created_count == 1


async def test__apply__detached_branch_with_a_different_method__finding_becomes_an_issue(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the detached relation is LIST-partitioned where the scheme asks for HASH
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04", partition_type=PartitionType.LIST, partition_columns=("tenant_id",), is_attached=False
    )

    # Act
    result = await executor.apply(_nested_config(), _plan(_branch_op()))

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.RECONCILE]
    assert result.issues[0].partition_name == "events__2024_04"
    assert "asks for HASH" in result.issues[0].error
    assert result.repaired_count == 0
    repo.attach_partition.assert_awaited_once()


# ── attach: DEFAULT reconciliation ──────────────────────────────────────────────


async def test__apply__default_conflict_on_range_attach__moves_the_bulk_then_attaches_under_one_lock(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_default_rows.return_value = 5
    metadata.get_default_partition.return_value = _default_partition()

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert -- the bulk moves in its own transaction, the tail and the attach share one
    metadata.get_default_partition.assert_awaited_once_with("events")
    repo.reconcile_default_rows.assert_awaited_once_with(
        default_partition_name="events_default",
        target_partition_name="events__2024_04",
        key_columns=("created_at",),
        from_value="2024-04-01",
        to_value="2024-05-01",
        expected_source_oid=None,
        expected_target_oid=101,
    )
    repo.reconcile_and_attach.assert_awaited_once_with(
        "events",
        "events__2024_04",
        APRIL,
        key_columns=("created_at",),
        default_partition_name="events_default",
        expected_oid=101,
        expected_parent_oid=None,
        expected_default_oid=None,
    )
    assert repo.attach_partition.await_count == 1
    assert result.created_count == 1
    assert result.issues == ()


async def test__apply__default_conflict_survives_the_locked_attach__restores_rows_and_records_an_issue(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a DEFAULT partition nothing can clear: a foreign one, which no lock covers
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _default_conflict()
    repo.reconcile_default_rows.return_value = 5
    metadata.get_default_partition.return_value = _default_partition()

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert -- a topology finding, not an exception out of the run
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert "could not clear them" in result.issues[0].error
    assert result.created_count == 0
    assert repo.reconcile_default_rows.await_count == 2
    restore = repo.reconcile_default_rows.call_args_list[-1].kwargs
    assert restore["default_partition_name"] == "events__2024_04"
    assert restore["target_partition_name"] == "events_default"


async def test__apply__default_conflict_with_nothing_moved__nothing_is_restored(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _default_conflict()
    repo.reconcile_default_rows.return_value = 0
    metadata.get_default_partition.return_value = _default_partition()

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert "could not clear them" in result.issues[0].error
    assert repo.reconcile_default_rows.await_count == 1


async def test__apply__default_conflict_without_a_default_partition__raises(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    metadata.get_default_partition.return_value = None
    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.execution.logger", logger), pytest.raises(SQLAlchemyError):
        await executor.apply(_config(), _plan(_create_op()))

    repo.reconcile_default_rows.assert_not_awaited()
    assert repo.attach_partition.await_count == 1
    logger.warning.assert_called_once()


async def test__apply__default_conflict_on_non_range_bounds__records_default_holds_rows(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- only a RANGE window can be moved by its key; a hash bucket is reported for a human
    repo.attach_partition.side_effect = [_default_conflict(), None]
    bucket = _create_op("events__h1", bounds=HashBounds(modulus=2, remainder=1), key_columns=("tenant_id",))
    second = _create_op("events__h0", bounds=HashBounds(modulus=2, remainder=0), key_columns=("tenant_id",))

    # Act
    result = await executor.apply(_config(), _plan(bucket, second))

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert "DEFAULT partition holds rows" in result.issues[0].error
    assert result.issues[0].partition_name == "events__h1"
    metadata.get_default_partition.assert_not_awaited()
    assert result.created_count == 1


async def test__apply__default_conflict_error_with_wrong_text__is_not_a_default_conflict(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- 23514 alone is any check violation; only the DEFAULT wording triggers reconciliation
    repo.attach_partition.side_effect = _sqlstate_error("23514", "check constraint violated")

    # Act / Assert
    with pytest.raises(SQLAlchemyError, match="check constraint violated"):
        await executor.apply(_config(), _plan(_create_op()))

    metadata.get_default_partition.assert_not_awaited()


# ── attach: races and conflicts ─────────────────────────────────────────────────


@pytest.mark.parametrize("sqlstate", ["42P07", "42710", "42809"])
async def test__apply__attach_conflict_and_attached_with_planned_bounds__is_benign(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, sqlstate: str
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _sqlstate_error(sqlstate, "already a partition")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert result.issues == ()
    metadata.is_partition_attached.assert_awaited_once_with("events", "events__2024_04")


@pytest.mark.parametrize("sqlstate", ["42P07", "42710", "42809"])
async def test__apply__attach_conflict_and_attached_with_other_bounds__records_topology_issue(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, sqlstate: str
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _sqlstate_error(sqlstate, "already a partition")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04", bounds=RangeBounds(from_value="2024-04-01", to_value="2024-04-02")
    )

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert "not the planned ones" in result.issues[0].error
    assert result.created_count == 0


@pytest.mark.parametrize("sqlstate", ["42P07", "42710", "42809"])
async def test__apply__attach_conflict_but_not_attached__propagates(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, sqlstate: str
) -> None:
    # Arrange -- the SQLSTATE alone is not proof of a lost race
    repo.attach_partition.side_effect = _sqlstate_error(sqlstate, "already a partition")
    metadata.is_partition_attached.return_value = False

    # Act / Assert
    with pytest.raises(SQLAlchemyError, match="already a partition"):
        await executor.apply(_config(), _plan(_create_op()))


async def test__apply__attach_conflict_after_reconcile__rows_are_restored_before_the_race_is_judged(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _sqlstate_error("42P07", "duplicate")
    repo.reconcile_default_rows.return_value = 3
    metadata.get_default_partition.return_value = _default_partition()
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert result.issues == ()
    move, restore = repo.reconcile_default_rows.call_args_list
    assert move.kwargs["default_partition_name"] == "events_default"
    assert restore.kwargs["default_partition_name"] == "events__2024_04"
    assert restore.kwargs["target_partition_name"] == "events_default"


async def test__apply__unrelated_database_error_on_attach__propagates_after_restoring_rows(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _sqlstate_error("53100", "disk full")
    repo.reconcile_default_rows.return_value = 3
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert
    with pytest.raises(SQLAlchemyError, match="disk full"):
        await executor.apply(_config(), _plan(_create_op()))

    assert repo.reconcile_default_rows.await_count == 2


@pytest.mark.parametrize("error", [OSError("connection reset"), TimeoutError()])
async def test__apply__transport_error_on_attach__propagates_after_restoring_rows(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, error: BaseException
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = error
    repo.reconcile_default_rows.return_value = 3
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert
    with pytest.raises(type(error)):
        await executor.apply(_config(), _plan(_create_op()))

    assert repo.reconcile_default_rows.await_count == 2


async def test__apply__restore_fails__original_attach_error_still_propagates(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _sqlstate_error("53100", "disk full")
    repo.reconcile_default_rows.side_effect = [3, SQLAlchemyError("restore failed")]
    metadata.get_default_partition.return_value = _default_partition()
    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.execution.logger", logger), pytest.raises(SQLAlchemyError, match="disk full"):
        await executor.apply(_config(), _plan(_create_op()))

    logger.exception.assert_called_once()


async def test__apply__cancelled_while_restoring_rows__propagates_the_cancellation(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the compensating move-back itself is cancelled
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = _sqlstate_error("53100", "disk full")
    repo.reconcile_default_rows.side_effect = [5, asyncio.CancelledError()]
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert
    with pytest.raises(asyncio.CancelledError):
        await executor.apply(_config(), _plan(_create_op()))


async def test__apply__cancelled_during_attach_after_reconcile__restores_rows_and_reraises(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_and_attach.side_effect = asyncio.CancelledError()
    repo.reconcile_default_rows.return_value = 5
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert -- cancellation wins, but only after the compensating move-back
    with pytest.raises(asyncio.CancelledError):
        await executor.apply(_config(), _plan(_create_op()), continue_on_error=True)

    restore = repo.reconcile_default_rows.call_args_list[-1].kwargs
    assert restore["default_partition_name"] == "events__2024_04"
    assert restore["target_partition_name"] == "events_default"


# ── attach: a repository that is not built on SQLAlchemy ────────────────────────
#
# The executor is built from protocols, so a repository may raise a psycopg or
# asyncpg error rather than a SQLAlchemyError. Recovery is keyed to the SQLSTATE
# the exception carries, so all three behaviours -- the benign race, the DEFAULT
# retry, and the compensating move-back -- have to survive that.


@pytest.mark.parametrize("sqlstate", ["42P07", "42710", "42809"])
async def test__apply__driver_error_attach_conflict__is_benign_like_a_sqlalchemy_one(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, sqlstate: str
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _DriverError("already a partition", sqlstate)
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert result.issues == ()
    assert result.created_count == 1


async def test__apply__driver_error_default_conflict__moves_rows_and_retries(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _driver_default_conflict()
    repo.reconcile_default_rows.return_value = 5
    metadata.get_default_partition.return_value = _default_partition()

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert repo.attach_partition.await_count == 1
    assert repo.reconcile_and_attach.await_count == 1
    assert repo.reconcile_default_rows.await_count == 1
    assert result.created_count == 1
    assert result.issues == ()


async def test__apply__driver_error_on_attach__propagates_after_restoring_rows(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    repo.attach_partition.side_effect = _driver_default_conflict()
    repo.reconcile_and_attach.side_effect = _DriverError("disk full", "53100")
    repo.reconcile_default_rows.return_value = 3
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert
    with pytest.raises(_DriverError, match="disk full"):
        await executor.apply(_config(), _plan(_create_op()))

    # the rows moved out of DEFAULT are put back rather than stranded in a
    # table nothing can reach through the parent
    move, restore = repo.reconcile_default_rows.call_args_list
    assert move.kwargs["default_partition_name"] == "events_default"
    assert restore.kwargs["default_partition_name"] == "events__2024_04"
    assert restore.kwargs["target_partition_name"] == "events_default"


async def test__apply__repository_error_without_a_sqlstate__propagates_after_restoring_rows(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a stub or a caching layer failing on its own terms
    repo.attach_partition.side_effect = _driver_default_conflict()
    repo.reconcile_and_attach.side_effect = RuntimeError("stub repository")
    repo.reconcile_default_rows.return_value = 3
    metadata.get_default_partition.return_value = _default_partition()

    # Act / Assert
    with pytest.raises(RuntimeError, match="stub repository"):
        await executor.apply(_config(), _plan(_create_op()))

    assert repo.reconcile_default_rows.await_count == 2


# ── re-attach ───────────────────────────────────────────────────────────────────


async def test__apply__attach_op__revalidates_oid_then_attaches(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77

    # Act
    result = await executor.apply(_config(), _plan(_attach_op(oid=77)))

    # Assert
    metadata.get_relation_oid.assert_awaited_once_with("events__2024_04")
    repo.attach_partition.assert_awaited_once_with(
        "events", "events__2024_04", APRIL, key_arity=1, expected_oid=77, expected_parent_oid=None
    )
    repo.create_table_like.assert_not_awaited()
    assert result.attached_count == 1
    assert result.created_count == 0
    assert hooks.calls == []


async def test__apply__attach_op_without_oid__skips_revalidation(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange / Act
    result = await executor.apply(_config(), _plan(_attach_op(oid=None)))

    # Assert
    metadata.get_relation_oid.assert_not_awaited()
    assert result.attached_count == 1


async def test__apply__attach_op_with_other_oid__is_stale_and_raises(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the name now belongs to a relation the plan never saw
    metadata.get_relation_oid.return_value = 78

    # Act / Assert
    with pytest.raises(PlanStaleError, match="OID 78"):
        await executor.apply(_config(), _plan(_attach_op(oid=77)))

    repo.attach_partition.assert_not_awaited()


async def test__apply__attach_op_relation_gone__is_stale_and_recorded_when_continuing(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = None

    # Act
    result = await executor.apply(_config(), _plan(_attach_op(oid=77)), continue_on_error=True)

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.ATTACH]
    assert "no longer exists" in result.issues[0].error
    assert result.attached_count == 0


async def test__apply__attach_op_on_a_branch__missing_buckets_are_repaired_first(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    order = _record_ddl(repo)
    metadata.get_relation_oid.return_value = 77
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04",
        partition_type=PartitionType.HASH,
        partition_columns=("tenant_id",),
        is_attached=False,
        children=(PartitionNode(name="events__2024_04__h1", bounds=HashBounds(modulus=2, remainder=1)),),
    )

    # Act
    result = await executor.apply(_nested_config(), _plan(_attach_op(oid=77)))

    # Assert
    assert order == ["create events__2024_04__h0", "attach events__2024_04__h0", "attach events__2024_04"]
    assert result.repaired_count == 1
    assert result.attached_count == 1


async def test__apply__attach_op_under_a_bucket_of_a_hash_root__depth_comes_from_the_range_level(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the monthly partitions live one level down, under each bucket
    op = _attach_op(oid=None, parent="events__h0", target="events__h0__2024_04")

    # Act
    result = await executor.apply(_hash_root_config(), _plan(op))

    # Assert -- a leaf level has nothing below it to converge
    metadata.get_partition_tree.assert_not_awaited()
    repo.attach_partition.assert_awaited_once_with(
        "events__h0", "events__h0__2024_04", APRIL, key_arity=1, expected_oid=None, expected_parent_oid=None
    )
    assert result.attached_count == 1


async def test__apply__attach_op_under_a_non_root_parent_without_a_deeper_range_level__falls_back_to_the_root(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    op = AttachPartition(
        target="events__2024_04__h1",
        parent_name="events__2024_04",
        bounds=HashBounds(modulus=2, remainder=1),
        key_columns=("tenant_id",),
        reason=Reason.REATTACH,
    )

    # Act
    result = await executor.apply(_nested_config(), _plan(op))

    # Assert
    metadata.get_partition_tree.assert_awaited_once_with("events__2024_04__h1")
    assert result.attached_count == 1


# ── detach ──────────────────────────────────────────────────────────────────────


async def test__apply__detach_op__revalidates_then_detaches_with_hooks_around_it(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True

    # Act
    result = await executor.apply(_config(), _plan(_detach_op(mode=DetachMode.BLOCKING)))

    # Assert
    repo.detach_partition.assert_awaited_once_with(
        "events", "events__2024_03", mode=DetachMode.BLOCKING, expected_oid=77
    )
    assert hooks.names() == ["before_detach", "after_detach"]
    table_name, info = hooks.calls[0][1]
    assert table_name == "events"
    assert info == PartitionInfo(
        name="events__2024_03",
        oid=77,
        partition_type=PartitionType.RANGE,
        bounds=MARCH,
        boundaries_expr="range",
        is_attached=True,
        parent_table="events",
    )
    assert hooks.calls[1][1] == ("events", "events__2024_03")
    assert result.detached_count == 1


@pytest.mark.parametrize(
    "bounds,expected",
    [
        (HashBounds(modulus=4, remainder=1), PartitionType.HASH),
        (ListBounds(values=("eu",)), PartitionType.LIST),
        (DefaultBounds(), PartitionType.RANGE),
    ],
)
async def test__detach_single_partition__non_range_bounds__hook_sees_the_parent_method(
    executor: PlanExecutor,
    metadata: MagicMock,
    hooks: _RecordingHooks,
    bounds: PartitionBounds,
    expected: PartitionType,
) -> None:
    # Arrange
    metadata.is_partition_attached.return_value = True

    # Act
    await executor.detach_single_partition(_config(), _detach_op(oid=None, bounds=bounds))

    # Assert
    _, info = hooks.calls[0][1]
    assert info.partition_type is expected
    assert info.bounds == bounds


async def test__apply__detach_op_oid_mismatch__is_stale_and_nothing_is_detached(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 999

    # Act / Assert
    with pytest.raises(PlanStaleError):
        await executor.apply(_config(), _plan(_detach_op(oid=77)))

    repo.detach_partition.assert_not_awaited()
    assert hooks.calls == []


async def test__apply__detach_op_relation_gone__is_stale(executor: PlanExecutor, metadata: MagicMock) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = None

    # Act / Assert
    with pytest.raises(PlanStaleError, match="no longer exists"):
        await executor.apply(_config(), _plan(_detach_op(oid=77)))


async def test__apply__detach_op_no_longer_attached__is_stale(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = False

    # Act / Assert
    with pytest.raises(PlanStaleError, match="no longer attached"):
        await executor.apply(_config(), _plan(_detach_op(oid=77)))

    repo.detach_partition.assert_not_awaited()


async def test__apply__detach_op_stale_with_continue_on_error__records_a_detach_issue(
    executor: PlanExecutor, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 999

    # Act
    result = await executor.apply(_config(), _plan(_detach_op(oid=77)), continue_on_error=True)

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.DETACH]
    assert "PlanStaleError" in result.issues[0].error
    assert result.detached_count == 0


# ── truncate ────────────────────────────────────────────────────────────────────


def _truncate_op(oid: int | None = 77) -> TruncatePartition:
    return TruncatePartition(
        target="events__2024_03", oid=oid, parent_name="events", bounds=MARCH, reason=Reason.RETENTION_EXPIRED
    )


async def test__apply__truncate_op__revalidates_then_empties_in_place_with_hooks_around_it(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True
    seen: list[tuple[HookPhase, PartitionInfo]] = []

    class Truncates(BasePartitionLifecycleHooks):
        async def on_event(self, event: PartitionEvent) -> None:
            seen.append((event.phase, event.partition))

    # Act
    result = await PlanExecutor(repo, metadata, hooks=[Truncates()]).apply(_config(), _plan(_truncate_op()))

    # Assert: the partition stays attached on both sides of the statement
    repo.truncate_partition.assert_awaited_once_with("events", "events__2024_03", expected_oid=77)
    repo.detach_partition.assert_not_awaited()
    assert [phase for phase, _ in seen] == [HookPhase.BEFORE_TRUNCATE, HookPhase.AFTER_TRUNCATE]
    expected = PartitionInfo(
        name="events__2024_03",
        oid=77,
        partition_type=PartitionType.RANGE,
        bounds=MARCH,
        boundaries_expr="range",
        is_attached=True,
        parent_table="events",
    )
    assert [info for _, info in seen] == [expected, expected]
    assert result.truncated_count == 1
    assert result.detached_count == 0


async def test__apply__before_truncate_refuses__nothing_is_emptied(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True

    class Refuses(BasePartitionLifecycleHooks):
        async def before_truncate(self, event: PartitionEvent) -> None:
            raise RuntimeError("export failed")

    # Act
    result = await PlanExecutor(repo, metadata, hooks=[Refuses()]).apply(
        _config(), _plan(_truncate_op()), continue_on_error=True
    )

    # Assert
    repo.truncate_partition.assert_not_awaited()
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.TRUNCATE]
    assert result.truncated_count == 0


async def test__apply__truncate_op_oid_mismatch__is_stale_and_nothing_is_emptied(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 999

    # Act / Assert
    with pytest.raises(PlanStaleError):
        await executor.apply(_config(), _plan(_truncate_op()))

    repo.truncate_partition.assert_not_awaited()
    assert hooks.calls == []


async def test__apply__truncate_op_no_longer_attached__is_stale_and_recorded_when_continuing(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange: someone detached it in between; a detached table is not this plan's to empty
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = False

    # Act
    result = await executor.apply(_config(), _plan(_truncate_op()), continue_on_error=True)

    # Assert
    repo.truncate_partition.assert_not_awaited()
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.TRUNCATE]
    assert "no longer attached" in result.issues[0].error


async def test__apply__truncate_not_granted_its_lock_in_time__records_an_issue_and_the_next_operation_runs(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True
    repo.truncate_partition.side_effect = _sqlstate_error("55P03", "canceling statement due to lock timeout")

    # Act
    result = await executor.apply(_config(), _plan(_truncate_op(), _drop_op()))

    # Assert
    assert [(issue.step, issue.partition_name) for issue in result.issues] == [
        (MaintenanceIssueStep.TRUNCATE, "events__2024_03")
    ]
    assert result.truncated_count == 0
    assert result.dropped_count == 1


# ── drop ────────────────────────────────────────────────────────────────────────


async def test__apply__drop_op__drops_with_the_expected_oid_and_hooks_around_it(
    executor: PlanExecutor, repo: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange / Act
    result = await executor.apply(_config(), _plan(_drop_op(oid=55)))

    # Assert
    repo.drop_partition.assert_awaited_once_with("events__2023_12", expected_oid=55, drain_into=None)
    assert hooks.calls == [
        ("before_drop", ("events", "events__2023_12")),
        ("after_drop", ("events", "events__2023_12")),
    ]
    assert result.dropped_count == 1


async def test__apply__drop_op_still_attached__is_skipped_without_after_hook(
    executor: PlanExecutor, repo: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    repo.drop_partition.side_effect = PartitionAttachedError("events__2023_12", "events")
    logger = MagicMock()

    # Act
    with patch("pg_partsmith.aio.services.execution.logger", logger):
        result = await executor.apply(_config(), _plan(_drop_op()))

    # Assert
    assert result.dropped_count == 0
    assert result.issues == ()
    assert hooks.names() == ["before_drop"]
    logger.warning.assert_called_once()


async def test__drop_single_partition__attached__returns_false(executor: PlanExecutor, repo: MagicMock) -> None:
    # Arrange
    repo.drop_partition.side_effect = PartitionAttachedError("events__2023_12", "events")

    # Act / Assert
    assert await executor.drop_single_partition(_config(), _drop_op()) is None


async def test__apply__drop_following_a_failed_detach__is_skipped(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True
    repo.detach_partition.side_effect = SQLAlchemyError("detach failed")
    plan = _plan(_detach_op(oid=77), _drop_op("events__2024_03", oid=77, follows_detach=True), _drop_op())
    logger = MagicMock()

    # Act
    with patch("pg_partsmith.aio.services.execution.logger", logger):
        result = await executor.apply(_config(), plan, continue_on_error=True)

    # Assert -- the pre-existing orphan is still dropped; the would-be-detached partition is not
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.DETACH]
    repo.drop_partition.assert_awaited_once_with("events__2023_12", expected_oid=55, drain_into=None)
    assert result.dropped_count == 1
    assert any("did not happen" in call.args[0] for call in logger.info.call_args_list)


async def test__apply__drop_following_a_detach_that_is_not_in_the_plan__is_skipped(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange -- the detach was filtered out; the drop must not run on a still-attached partition
    plan = _plan(_drop_op("events__2024_03", oid=77, follows_detach=True))

    # Act
    result = await executor.apply(_config(), plan)

    # Assert
    repo.drop_partition.assert_not_awaited()
    assert result.dropped_count == 0


async def test__apply__drop_following_a_successful_detach__is_dropped(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True
    plan = _plan(_detach_op(oid=77), _drop_op("events__2024_03", oid=77, follows_detach=True))

    # Act
    result = await executor.apply(_config(), plan)

    # Assert
    repo.drop_partition.assert_awaited_once_with("events__2024_03", expected_oid=77, drain_into=None)
    assert result.detached_count == 1
    assert result.dropped_count == 1


# ── errors, issues, cancellation ────────────────────────────────────────────────


async def test__apply__error_without_continue_on_error__propagates_and_stops(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    repo.create_table_like.side_effect = SQLAlchemyError("create failed")

    # Act / Assert
    with pytest.raises(SQLAlchemyError, match="create failed"):
        await executor.apply(_config(), _plan(_create_op(), _drop_op()))

    repo.drop_partition.assert_not_awaited()


@pytest.mark.parametrize(
    "op,method,step",
    [
        (_create_op(), "create_table_like", MaintenanceIssueStep.CREATE),
        (_create_op(counts_as="repaired"), "create_table_like", MaintenanceIssueStep.RECONCILE),
        (_attach_op(oid=None), "attach_partition", MaintenanceIssueStep.ATTACH),
        (_detach_op(oid=None), "detach_partition", MaintenanceIssueStep.DETACH),
        (_drop_op(), "drop_partition", MaintenanceIssueStep.DROP),
    ],
)
async def test__apply__error_with_continue_on_error__records_the_step_and_carries_on(
    executor: PlanExecutor,
    repo: MagicMock,
    metadata: MagicMock,
    op: Operation,
    method: str,
    step: MaintenanceIssueStep,
) -> None:
    # Arrange -- only the operation under test fails; the trailing drop must still run
    async def _fail_for_target(*args: object, **kwargs: object) -> None:
        if op.target in args:
            raise SQLAlchemyError("boom")

    metadata.is_partition_attached.return_value = True
    getattr(repo, method).side_effect = _fail_for_target
    trailing = _drop_op("events__2020_01", oid=1)
    logger = MagicMock()

    # Act
    with patch("pg_partsmith.aio.services.execution.logger", logger):
        result = await executor.apply(_config(), _plan(op, trailing), continue_on_error=True)

    # Assert
    assert [issue.step for issue in result.issues] == [step]
    assert result.issues[0].error == "SQLAlchemyError: boom"
    assert result.issues[0].partition_name == op.target
    assert result.created_count + result.repaired_count + result.attached_count + result.detached_count == 0
    assert repo.drop_partition.call_args.args[0] == "events__2020_01"
    assert logger.warning.call_args.kwargs["extra"]["step"] == step.value


async def test__apply__cancellation__propagates_even_when_continuing_on_error(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    repo.create_table_like.side_effect = asyncio.CancelledError()

    # Act / Assert
    with pytest.raises(asyncio.CancelledError):
        await executor.apply(_config(), _plan(_create_op(), _drop_op()), continue_on_error=True)

    repo.drop_partition.assert_not_awaited()


async def test__apply__actionable_findings__become_reconcile_issues(executor: PlanExecutor) -> None:
    # Arrange
    warning = Finding(
        partition_name="events__2024_02_15", reason=FindingReason.RANGE_OVERLAP, detail="overlaps the March window"
    )
    info = Finding(partition_name="events__2023_01", reason=FindingReason.LEGACY_LEAF, detail="a plain leaf")
    plan = _plan(findings=(warning, info))

    # Act
    result = await executor.apply(_config(), plan)

    # Assert
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.RECONCILE]
    assert result.issues[0].partition_name == "events__2024_02_15"
    assert "overlaps the March window" in result.issues[0].error
    assert result.plan is plan


async def test__apply__empty_plan__zero_counters_and_the_plan_echoed_back(executor: PlanExecutor) -> None:
    # Arrange
    plan = _plan()

    # Act
    result = await executor.apply(_config(), plan)

    # Assert
    assert (result.created_count, result.repaired_count, result.attached_count) == (0, 0, 0)
    assert (result.detached_count, result.dropped_count) == (0, 0)
    assert result.issues == ()
    assert result.plan is plan


async def test__apply__topology_error_raised_while_executing__is_logged_as_a_warning(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    repo.create_table_like.side_effect = PartitionTopologyError("events", "custom_reason", "the detail")
    logger = MagicMock()

    # Act
    with patch("pg_partsmith.aio.services.execution.logger", logger):
        result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    logger.warning.assert_called_once_with(
        "the detail", extra={"partition_name": "events__2024_04", "reason": "custom_reason"}
    )
    assert result.issues[0].partition_name == "events__2024_04"


# ── hook failure logging ────────────────────────────────────────────────────────


async def test__run_hooks__runtime_error__logged_as_warning_and_reraised(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    class _Hooks(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise RuntimeError("no export today")

    executor = PlanExecutor(repo, metadata, hooks=[_Hooks()])
    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.execution.logger", logger), pytest.raises(RuntimeError, match="no export"):
        await executor.drop_single_partition(_config(), _drop_op())

    logger.warning.assert_called_once()
    assert logger.warning.call_args.args[0] == "before_drop hook failed"
    assert logger.warning.call_args.kwargs["extra"]["hook_type"] == "_Hooks"
    assert logger.warning.call_args.kwargs["extra"]["error"] == "no export today"
    logger.exception.assert_not_called()
    repo.drop_partition.assert_not_awaited()


async def test__run_hooks__unexpected_error__logged_with_traceback_and_reraised(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    class _Hooks(BasePartitionLifecycleHooks):
        async def after_drop(self, event: PartitionEvent) -> None:
            raise _BoomError("kafka down")

    executor = PlanExecutor(repo, metadata, hooks=[_Hooks()])
    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.execution.logger", logger), pytest.raises(_BoomError):
        await executor.drop_single_partition(_config(), _drop_op())

    logger.exception.assert_called_once()
    assert logger.exception.call_args.args[0] == "after_drop hook failed with unexpected error"
    logger.warning.assert_not_called()


async def test__run_hooks__cancelled__propagates_without_logging(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    class _Hooks(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise asyncio.CancelledError()

    executor = PlanExecutor(repo, metadata, hooks=[_Hooks()])
    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.execution.logger", logger), pytest.raises(asyncio.CancelledError):
        await executor.drop_single_partition(_config(), _drop_op())

    logger.warning.assert_not_called()
    logger.exception.assert_not_called()


async def test__executor__without_hooks__runs_operations_silently(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange
    executor = PlanExecutor(repo, metadata)

    # Act
    result = await executor.apply(_config(), _plan(_create_op(), _drop_op()))

    # Assert
    assert (result.created_count, result.dropped_count) == (1, 1)


# ── numeric axis in a converged subtree ─────────────────────────────────────────


async def test__apply__detached_branch_with_numeric_windows__replans_from_the_planned_bounds(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a HASH root over integer windows; the bucket exists detached and empty
    config = TablePartitionConfig(
        table_name="queue",
        scheme=HashPartitioning(
            key="worker",
            modulus=2,
            child=RangePartitioning(key="id", boundaries=NumericBoundaries(step=1000)),
        ),
    )
    order = _record_ddl(repo)

    async def _create(template: str, name: str, partition_by: PartitionBy | None) -> int:
        if name == "queue__h0":
            raise PartitionAlreadyExistsError(name)
        order.append(f"create {name}")
        return 909

    repo.create_table_like.side_effect = _create
    metadata.get_partition_tree.return_value = PartitionNode(
        name="queue__h0", partition_type=PartitionType.RANGE, partition_columns=("id",), is_attached=False
    )
    bucket = CreatePartition(
        target="queue__h0",
        parent_name="queue",
        bounds=HashBounds(modulus=2, remainder=0),
        partition_by=PartitionBy(method=PartitionType.RANGE, columns=("id",)),
        key_columns=("worker",),
        children=(
            CreatePartition(
                target="queue__h0__2000",
                parent_name="queue__h0",
                bounds=RangeBounds(from_value="2000", to_value="3000"),
                key_columns=("id",),
                counts_as="subtree",
                reason=Reason.SUBTREE,
            ),
        ),
        reason=Reason.HASH_GAP,
    )
    plan = MaintenancePlan(table_name="queue", generated_at=NOW, cursors={"id": 2500}, operations=(bucket,))

    # Act
    result = await executor.apply(config, plan)

    # Assert
    assert order == ["create queue__h0__2000", "attach queue__h0__2000", "attach queue__h0"]
    assert result.repaired_count == 1


async def test__apply__hooks_with_on_event__it_fires_for_every_phase_beside_the_named_one(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the audit shape: one method, every phase, no six delegating stubs
    seen: list[tuple[str, str]] = []

    class _Audit(BasePartitionLifecycleHooks):
        async def on_event(self, event: PartitionEvent) -> None:
            seen.append((event.phase.value, event.partition.name))

        async def before_drop(self, event: PartitionEvent) -> None:
            seen.append(("named", event.partition.name))

    executor = PlanExecutor(repo, metadata, hooks=[_Audit()])

    # Act
    await executor.apply(_config(), _plan(_create_op(), _drop_op()))

    # Assert -- both, and the watcher before the method that may refuse the operation
    assert seen == [
        ("before_create", "events__2024_04"),
        ("after_create", "events__2024_04"),
        ("before_drop", "events__2023_12"),
        ("named", "events__2023_12"),
        ("after_drop", "events__2023_12"),
    ]


async def test__apply__hooks__the_event_carries_the_operation_and_the_window(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- what a drop hook could not know before: why, how big, and which period
    events: list[PartitionEvent] = []

    class _Watching(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            events.append(event)

    executor = PlanExecutor(repo, metadata, hooks=[_Watching()])
    op = DropPartition(
        target="events__2023_12",
        oid=55,
        bounds=RangeBounds(from_value="2023-12-01", to_value="2024-01-01"),
        reason=Reason.GRACE_ELAPSED,
        detail="grace of 7 days elapsed",
        size_bytes=1024,
    )

    # Act
    await executor.apply(_config(), _plan(op))

    # Assert
    (event,) = events
    assert event.phase is HookPhase.BEFORE_DROP
    assert event.table_name == "events"  # the config carries no schema here
    assert event.operation.reason is Reason.GRACE_ELAPSED
    assert event.operation.size_bytes == 1024
    assert event.window is not None
    assert event.window.start == datetime(2023, 12, 1, tzinfo=UTC)
    assert event.partition.is_attached is False


async def test__apply__reattached_orphan__attach_hooks_fire_around_it(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange -- a partition retention released comes back; anything derived from it
    # while it was out is about to go stale, which is what the hooks are for
    seen: list[tuple[str, bool]] = []

    class _Watching(BasePartitionLifecycleHooks):
        async def before_attach(self, event: PartitionEvent) -> None:
            seen.append((event.phase.value, event.partition.is_attached))

        async def after_attach(self, event: PartitionEvent) -> None:
            seen.append((event.phase.value, event.partition.is_attached))

    executor = PlanExecutor(repo, metadata, hooks=[_Watching()])
    metadata.get_relation_oid.return_value = 77  # the relation the plan decided about
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    await executor.apply(_config(), _plan(_attach_op()))

    # Assert -- not attached when asked, attached when told
    assert seen == [("before_attach", False), ("after_attach", True)]


async def test__apply__named_hook_refuses__on_event_still_recorded_it(repo: MagicMock, metadata: MagicMock) -> None:
    # Arrange -- an auditor and a veto in the same run: a refusal must not leave the
    # audit trail with nothing in it
    seen: list[str] = []

    class _Audit(BasePartitionLifecycleHooks):
        async def on_event(self, event: PartitionEvent) -> None:
            seen.append(event.phase.value)

    class _Veto(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise RuntimeError("not exported yet")

    executor = PlanExecutor(repo, metadata, hooks=[_Audit(), _Veto()])

    # Act
    result = await executor.apply(_config(), _plan(_drop_op()), continue_on_error=True)

    # Assert -- the drop was refused, and the auditor saw the attempt
    assert seen == ["before_drop"]
    assert result.dropped_count == 0
    repo.drop_partition.assert_not_awaited()


async def test__apply__after_attach_hook_raises__the_attach_is_still_counted(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the DDL committed; a failing after-hook must not make the result lie
    class _Loud(BasePartitionLifecycleHooks):
        async def after_attach(self, event: PartitionEvent) -> None:
            raise RuntimeError("notification failed")

    executor = PlanExecutor(repo, metadata, hooks=[_Loud()])
    metadata.get_relation_oid.return_value = 77
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)

    # Act
    result = await executor.apply(_config(), _plan(_attach_op()), continue_on_error=True)

    # Assert
    assert result.attached_count == 1
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.ATTACH]


async def test__apply__attach_of_a_branch__the_event_names_how_it_partitions_its_children(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a RANGE branch coming back holds a HASH subtree
    events: list[PartitionEvent] = []

    class _Watching(BasePartitionLifecycleHooks):
        async def before_attach(self, event: PartitionEvent) -> None:
            events.append(event)

    executor = PlanExecutor(repo, metadata, hooks=[_Watching()])
    metadata.get_relation_oid.return_value = 77
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)
    op = _attach_op().model_copy(
        update={"partition_by": PartitionBy(method=PartitionType.HASH, columns=("tenant_id",))}
    )

    # Act
    await executor.apply(_config(), _plan(op))

    # Assert
    assert events[0].partition.subpartition_type is PartitionType.HASH


async def test__apply__default_member_of_a_list_root__the_event_names_the_roots_method(
    repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- DEFAULT bounds say nothing about the parent's method; the config does
    events: list[PartitionEvent] = []

    class _Watching(BasePartitionLifecycleHooks):
        async def before_create(self, event: PartitionEvent) -> None:
            events.append(event)

    executor = PlanExecutor(repo, metadata, hooks=[_Watching()])
    config = TablePartitionConfig(
        table_name="events",
        scheme=ListPartitioning(key="region", groups=(ListGroup(name="eu", values=("de",)),)),
    )

    # Act
    await executor.apply(config, _plan(_create_op("events__other", bounds=DefaultBounds(), key_columns=("region",))))

    # Assert
    assert events[0].partition.is_default is True
    assert events[0].partition.partition_type is PartitionType.LIST


# ── the legacy BasePartitionService hook runner ─────────────────────────────────


async def test__base_partition_service__hooks_run_in_order_and_failures_are_logged_by_kind() -> None:
    # Arrange
    calls: list[str] = []

    class _Fine(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            calls.append(event.partition.name)

    class _Loud(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise _BoomError("kafka down")

    class _Typed(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise ValueError("bad value")

    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.base.logger", logger):
        await BasePartitionService([_Fine()])._run_hooks(
            lambda h: h.before_drop(_hook_event("events__x")), "before_drop", partition_name="events__x"
        )
        with pytest.raises(_BoomError):
            await BasePartitionService([_Loud()])._run_hooks(
                lambda h: h.before_drop(_hook_event("events__x")), "before_drop", partition_name="events__x"
            )
        with pytest.raises(ValueError, match="bad value"):
            await BasePartitionService([_Typed()])._run_hooks(
                lambda h: h.before_drop(_hook_event("events__x")), "before_drop", partition_name="events__x"
            )

    assert calls == ["events__x"]
    logger.exception.assert_called_once()
    logger.warning.assert_called_once()
    assert logger.warning.call_args.kwargs["extra"]["hook_type"] == "_Typed"


async def test__base_partition_service__no_hooks__runs_nothing() -> None:
    # Arrange
    service = BasePartitionService()
    caller = AsyncMock()

    # Act
    await service._run_hooks(caller, "before_drop", partition_name="events__x")

    # Assert
    caller.assert_not_awaited()


async def test__base_partition_service__cancelled_hook__propagates_without_logging() -> None:
    # Arrange
    class _Cancelled(BasePartitionLifecycleHooks):
        async def before_drop(self, event: PartitionEvent) -> None:
            raise asyncio.CancelledError()

    logger = MagicMock()

    # Act / Assert
    with patch("pg_partsmith.aio.services.base.logger", logger), pytest.raises(asyncio.CancelledError):
        await BasePartitionService([_Cancelled()])._run_hooks(
            lambda h: h.before_drop(_hook_event("events__x")), "before_drop", partition_name="events__x"
        )

    logger.warning.assert_not_called()
    logger.exception.assert_not_called()


# ── leaf backends ───────────────────────────────────────────────────────────────


def _leaves_config(leaves: LocalLeaves | ForeignLeaves, *, nested: bool = False) -> TablePartitionConfig:
    return TablePartitionConfig(
        schema="public",
        table_name="events",
        partition_column="created_at",
        granularity=PartitionGranularity.MONTH,
        subpartition=HashPartitioning(key="tenant_id", modulus=2) if nested else None,
        leaves=leaves,
    )


async def test__apply__plain_local_leaves__create_is_spelled_as_it_always_was(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange / Act
    await executor.apply(
        _leaves_config(LocalLeaves()),
        _plan(_create_op("public.events__2024_04", parent="public.events"), table_name="public.events"),
    )

    # Assert
    repo.create_table_like.assert_awaited_once_with("public.events", "public.events__2024_04", None)
    repo.create_foreign_table_like.assert_not_awaited()


async def test__apply__customised_local_leaves__physical_spec_reaches_the_repository(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    leaves = LocalLeaves(tablespace="fast", storage_parameters={"fillfactor": 70})

    # Act
    await executor.apply(_leaves_config(leaves), _plan(_create_op(), table_name="public.events"))

    # Assert
    repo.create_table_like.assert_awaited_once_with("events", "events__2024_04", None, physical=leaves)


async def test__apply__foreign_leaves__leaf_is_a_foreign_table_with_rendered_options(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    leaves = ForeignLeaves(server="archive", options={"table_name": "{relname}", "schema_name": "{schema}"})
    op = _create_op("public.events__2024_04", parent="public.events")

    # Act
    result = await executor.apply(_leaves_config(leaves), _plan(op, table_name="public.events"))

    # Assert
    repo.create_foreign_table_like.assert_awaited_once_with(
        "public.events",
        "public.events__2024_04",
        server="archive",
        options={"table_name": "events__2024_04", "schema_name": "public"},
    )
    repo.create_table_like.assert_not_awaited()
    repo.attach_partition.assert_awaited_once_with(
        "public.events", "public.events__2024_04", APRIL, key_arity=1, expected_oid=101, expected_parent_oid=None
    )
    assert result.created_count == 1


async def test__apply__foreign_leaves__branch_stays_local_and_its_buckets_are_foreign(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange
    leaves = ForeignLeaves(server="archive", options={"table_name": "{parent}_{relname}"})

    # Act
    await executor.apply(_leaves_config(leaves, nested=True), _plan(_branch_op(), table_name="public.events"))

    # Assert
    repo.create_table_like.assert_awaited_once_with("events", "events__2024_04", _branch_op().partition_by)
    assert [call.args[1] for call in repo.create_foreign_table_like.call_args_list] == [
        "events__2024_04__h0",
        "events__2024_04__h1",
    ]
    assert repo.create_foreign_table_like.call_args_list[0].kwargs == {
        "server": "archive",
        "options": {"table_name": "events__2024_04_events__2024_04__h0"},
    }


# ── create_partition with a fill step ───────────────────────────────────────────


async def test__create_partition__fill_runs_between_the_build_and_the_attach(
    executor: PlanExecutor, repo: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    order = _record_ddl(repo)

    async def fill(target: str, oid: int | None) -> bool:
        order.append(f"fill {target}")
        return True

    # Act
    attached = await executor.create_partition(_config(), _plan(), _create_op(), issues=[], fill=fill)

    # Assert
    assert attached
    assert order == ["create events__2024_04", "fill events__2024_04", "attach events__2024_04"]
    assert hooks.names() == ["before_create", "after_create"]


async def test__create_partition__fill_declines__relation_stays_detached_and_no_after_hook(
    executor: PlanExecutor, repo: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange
    async def fill(target: str, oid: int | None) -> bool:
        return False

    # Act
    attached = await executor.create_partition(_config(), _plan(), _create_op(), issues=[], fill=fill)

    # Assert
    assert not attached
    repo.attach_partition.assert_not_awaited()
    assert hooks.names() == ["before_create"]


async def test__create_partition__relation_already_attached__fill_is_skipped(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a lost race: another worker attached it with the planned bounds
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", bounds=APRIL)
    filled: list[str] = []

    async def fill(target: str, oid: int | None) -> bool:
        filled.append(target)
        return True

    # Act
    attached = await executor.create_partition(_config(), _plan(), _create_op(), issues=[], fill=fill)

    # Assert
    assert attached
    assert filled == []
    repo.attach_partition.assert_not_awaited()


@pytest.mark.parametrize(
    ("from_value", "to_value", "conflicts"),
    [
        ("2024-04-01 00:00:00+00", "2024-05-01 00:00:00+00", False),
        ("2024-04-01 00:00:00", "2024-05-01 00:00:00", False),
        ("2024-04-01 03:00:00+03", "2024-05-01 03:00:00+03", False),
        ("2024-04-01 00:00:00+00", "2024-05-02 00:00:00+00", True),
        ("MINVALUE", "2024-05-01 00:00:00+00", True),
    ],
)
async def test__apply__already_attached__bounds_are_compared_as_instants(
    executor: PlanExecutor,
    repo: MagicMock,
    metadata: MagicMock,
    from_value: str,
    to_value: str,
    conflicts: bool,
) -> None:
    # Arrange -- the plan says '2024-04-01'; the catalog spells the instant out
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.is_partition_attached.return_value = True
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04", bounds=RangeBounds(from_value=from_value, to_value=to_value)
    )

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert
    assert bool(result.issues) is conflicts


async def test__create_partition__relation_exists_detached__fill_runs_before_it_is_attached(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- an earlier call built it and stopped short of the attach
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.is_partition_attached.return_value = False
    metadata.get_partition_tree.return_value = PartitionNode(name="events__2024_04", is_attached=False)
    filled: list[str] = []

    async def fill(target: str, oid: int | None) -> bool:
        filled.append(target)
        return True

    # Act
    attached = await executor.create_partition(_config(), _plan(), _create_op(), issues=[], fill=fill)

    # Assert
    assert attached
    assert filled == ["events__2024_04"]
    repo.attach_partition.assert_awaited_once()


# ── detach refused by a foreign key ─────────────────────────────────────────────


async def test__apply__detach_refused_by_a_foreign_key__recorded_and_the_run_goes_on(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock, hooks: _RecordingHooks
) -> None:
    # Arrange -- June is still referenced; July is not
    metadata.is_partition_attached.return_value = True
    repo.detach_partition.side_effect = [
        PartitionReferencedError("events__2024_06", "violates foreign key constraint refs_fk"),
        None,
    ]
    june = DetachPartition(target="events__2024_06", parent_name="events", reason=Reason.RETENTION_EXPIRED)
    july = DetachPartition(target="events__2024_07", parent_name="events", reason=Reason.RETENTION_EXPIRED)
    june_drop = DropPartition(target="events__2024_06", reason=Reason.FOLLOWS_DETACH, follows_detach=True)

    # Act
    result = await executor.apply(_config(), _plan(june, july, june_drop))

    # Assert -- June's drop is skipped with its detach; nothing else is affected
    assert result.detached_count == 1
    assert result.dropped_count == 0
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.DETACH]
    assert result.issues[0].partition_name == "events__2024_06"
    assert "still referenced by rows of another table" in result.issues[0].error
    assert hooks.names().count("after_detach") == 1


# ── review follow-ups: identity under the detach lock, refused moves, filled attaches ─


async def test__detach_single_partition__passes_the_expected_oid_to_the_repository(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 77
    metadata.is_partition_attached.return_value = True

    # Act
    await executor.detach_single_partition(_config(), _detach_op(oid=77))

    # Assert -- the repository re-checks the identity under its own lock
    repo.detach_partition.assert_awaited_once_with("events", "events__2024_03", mode=DetachMode.AUTO, expected_oid=77)


async def test__attach_partition__fill_returns_false__stays_detached(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 9
    metadata.get_partition_tree.return_value = None
    op = _attach_op(oid=9)
    seen: list[str] = []

    async def fill(name: str, oid: int | None) -> bool:
        seen.append(name)
        return False

    # Act
    attached = await executor.attach_partition(_config(), _plan(op), op, issues=[], fill=fill)

    # Assert
    assert attached is False
    assert seen == [op.target]
    repo.attach_partition.assert_not_awaited()


async def test__attach_partition__fill_returns_true__is_attached(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange
    metadata.get_relation_oid.return_value = 9
    metadata.get_partition_tree.return_value = None
    op = _attach_op(oid=9)

    async def fill(name: str, oid: int | None) -> bool:
        return True

    # Act
    attached = await executor.attach_partition(_config(), _plan(op), op, issues=[], fill=fill)

    # Assert
    assert attached is True
    repo.attach_partition.assert_awaited_once_with(
        "events", "events__2024_04", APRIL, key_arity=1, expected_oid=9, expected_parent_oid=None
    )


async def test__apply__reconcile_refused_by_a_foreign_key_action__recorded_and_the_run_goes_on(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the attach hits the DEFAULT conflict, and the move out of DEFAULT is refused
    repo.attach_partition.side_effect = _default_conflict()
    metadata.is_partition_attached.return_value = False
    metadata.get_default_partition.return_value = PartitionInfo(
        name="events_default", partition_type=PartitionType.RANGE, is_default=True, parent_table="events"
    )
    repo.reconcile_default_rows.side_effect = RowMoveRefusedError(
        "events_default", "foreign key fk_orders (ON DELETE CASCADE) would act on the rows"
    )

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert -- an issue, not an abort
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert "ON DELETE CASCADE" in result.issues[0].error
    assert result.created_count == 0


async def test__apply__attach_target_swapped_during_the_bulk_reconcile__fails_closed(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the relation the rows would be moved into is no longer the planned one
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_default_rows.side_effect = PlanStaleError("events__2024_04", "the name now resolves to OID 9")
    metadata.get_default_partition.return_value = _default_partition()
    logger = MagicMock()

    # Act / Assert -- nothing is handed to the replacement, and nothing is restored blindly
    with (
        patch("pg_partsmith.aio.services.execution.logger", logger),
        pytest.raises(PlanStaleError, match="events__2024_04"),
    ):
        await executor.apply(_config(), _plan(_create_op()))

    repo.reconcile_and_attach.assert_not_awaited()
    assert repo.reconcile_default_rows.await_count == 1
    logger.warning.assert_called_once()


async def test__apply__tail_move_refused_inside_the_locked_attach__rows_go_back_and_it_is_an_issue(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a row that became referenced between the bulk move and the attach
    repo.attach_partition.side_effect = _default_conflict()
    repo.reconcile_default_rows.return_value = 4
    repo.reconcile_and_attach.side_effect = RowMoveRefusedError(
        "events_default", "rows are still referenced through a foreign key"
    )
    metadata.get_default_partition.return_value = _default_partition()

    # Act
    result = await executor.apply(_config(), _plan(_create_op()))

    # Assert -- the atomic move rolled back with the attach; the bulk one is put back here
    assert [issue.step for issue in result.issues] == [MaintenanceIssueStep.CREATE]
    assert "still referenced" in result.issues[0].error
    assert result.created_count == 0
    restore = repo.reconcile_default_rows.call_args_list[-1].kwargs
    assert restore["default_partition_name"] == "events__2024_04"
    assert restore["target_partition_name"] == "events_default"


async def test__create_partition__existing_relation_vanished_before_recovery__is_stale(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the name was taken when the create ran and empty when its identity was read
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.get_relation_oid.return_value = None

    # Act / Assert -- a missing identity is never a licence to carry on by name
    with pytest.raises(PlanStaleError, match="identity cannot be held"):
        await executor.apply(_config(), _plan(_create_op()))
    repo.attach_partition.assert_not_awaited()


async def test__create_partition__repository_reports_no_identity__refuses_to_go_on_by_name(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a repository that predates the contract returns nothing
    repo.create_table_like.side_effect = None
    repo.create_table_like.return_value = None

    # Act / Assert -- there is no identity to hold, and no second look-up to invent one
    with pytest.raises(PartitionError, match="without reporting its OID"):
        await executor.apply(_config(), _plan(_create_op()))
    metadata.get_relation_oid.assert_not_awaited()
    repo.attach_partition.assert_not_awaited()


async def test__create_partition__recovery_identity_is_read_once(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- the relation was already there when the create ran
    repo.create_table_like.side_effect = PartitionAlreadyExistsError("events__2024_04")
    metadata.get_relation_oid.return_value = None

    # Act / Assert -- one read; a second could only let a replacement answer
    with pytest.raises(PlanStaleError, match="identity cannot be held"):
        await executor.apply(_config(), _plan(_create_op()))
    assert metadata.get_relation_oid.await_count == 1


async def test__attach_partition__branch_orphan__its_children_carry_the_planned_parent(
    executor: PlanExecutor, repo: MagicMock, metadata: MagicMock
) -> None:
    # Arrange -- a detached branch that is missing one of its buckets
    metadata.get_relation_oid.return_value = 77
    metadata.get_partition_tree.return_value = PartitionNode(
        name="events__2024_04",
        partition_type=PartitionType.HASH,
        partition_columns=("tenant_id",),
        is_attached=False,
        children=(PartitionNode(name="events__2024_04__h0", bounds=HashBounds(modulus=2, remainder=0)),),
    )

    # Act
    await executor.apply(_nested_config(), _plan(_attach_op(oid=77)))

    # Assert -- the bucket goes into the branch the plan chose, by identity
    bucket = repo.attach_partition.call_args_list[0]
    assert bucket.args[0] == "events__2024_04"
    assert bucket.kwargs["expected_parent_oid"] == 77


async def test__apply__a_plan_made_for_another_table__is_refused_before_any_ddl(
    executor: PlanExecutor, repo: MagicMock
) -> None:
    # Arrange: the plan names relations that exist, under a configuration that
    # describes a different table -- reachable once a plan is an artifact.
    plan = _plan(_create_op(), table_name="public.audit")

    # Act / Assert
    with pytest.raises(PlanConfigMismatchError):
        await executor.apply(_config(), plan)
    repo.create_table_like.assert_not_awaited()
