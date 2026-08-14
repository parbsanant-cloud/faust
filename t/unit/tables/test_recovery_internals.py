import asyncio
from collections import Counter, deque

import pytest
from mode.utils.mocks import AsyncMock, MagicMock, Mock, patch

from faust.exceptions import ConsistencyError
from faust.tables.recovery import (
    RebalanceAgain,
    Recovery,
    RecoveryStats,
    ServiceStopped,
)
from faust.types import TP

TP1 = TP('foo', 6)
TP2 = TP('foo', 3)
TP3 = TP('bar', 1)
TP4 = TP('xuz', 0)


class FakeTable:
    """Minimal but real Collection used to assert on table contents."""

    def __init__(self,
                 name='table',
                 *,
                 recovery_buffer_size=1000,
                 standby_buffer_size=1000,
                 persisted=None):
        self.name = name
        self.data = {}
        self.applied_batches = []
        self.changelog_events = []
        self.recovery_buffer_size = recovery_buffer_size
        self.standby_buffer_size = standby_buffer_size
        self.recovery_completed_with = None
        self._persisted = dict(persisted or {})

    def persisted_offset(self, tp):
        return self._persisted.get(tp)

    def apply_changelog_batch(self, batch):
        batch = list(batch)
        self.applied_batches.append(batch)
        for event in batch:
            self.data[event.message.key] = event.message.value

    async def on_changelog_event(self, event):
        self.changelog_events.append(event)

    async def on_recovery_completed(self, actives, standbys):
        self.recovery_completed_with = (set(actives), set(standbys))

    def __repr__(self):
        return f'<FakeTable: {self.name}>'


def new_event(tp, offset, key=None, value=None):
    message = Mock(
        tp=tp,
        offset=offset,
        key=key if key is not None else f'k{tp.partition}-{offset}',
        value=value if value is not None else f'v{tp.partition}-{offset}',
    )
    return Mock(message=message)


class ChangelogQueue:
    """Queue yielding pre-seeded events, then raising TimeoutError."""

    def __init__(self, events, on_empty=None):
        self.events = deque(events)
        self.on_empty = on_empty

    async def get(self):
        if self.events:
            return self.events.popleft()
        if self.on_empty is not None:
            self.on_empty()
        raise asyncio.TimeoutError()


@pytest.fixture()
def tables():
    return Mock(name='tables')


@pytest.fixture()
def recovery(*, app, tables):
    recovery = Recovery(app, tables)
    recovery.recovery_delay = 0.0
    return recovery


class test_Recovery_bookkeeping:

    def test_add_active_uses_persisted_offset(self, *, recovery):
        table = FakeTable(persisted={TP1: 300})
        recovery.add_active(table, TP1)
        recovery.add_active(table, TP2)

        assert recovery.active_tps == {TP1, TP2}
        assert recovery.actives_for_table[table] == {TP1, TP2}
        assert recovery.tp_to_table[TP1] is table
        assert recovery.active_offsets[TP1] == 300
        assert recovery.active_offsets[TP2] is None
        assert not recovery.standby_tps

    def test_add_standby_uses_persisted_offset(self, *, recovery):
        table = FakeTable(persisted={TP3: 12})
        recovery.add_standby(table, TP3)
        recovery.add_standby(table, TP4)

        assert recovery.standby_tps == {TP3, TP4}
        assert recovery.standbys_for_table[table] == {TP3, TP4}
        assert recovery.standby_offsets[TP3] == 12
        assert recovery.standby_offsets[TP4] is None
        assert not recovery.active_tps

    def test_revoke_removes_offsets_and_highwaters(self, *, recovery):
        table = FakeTable(persisted={TP1: 1, TP3: 2})
        recovery.add_active(table, TP1)
        recovery.add_standby(table, TP3)
        recovery.active_highwaters[TP1] = 10
        recovery.standby_highwaters[TP3] = 20

        recovery.revoke(TP1)

        assert TP1 not in recovery.active_offsets
        assert TP1 not in recovery.active_highwaters
        assert recovery.standby_offsets[TP3] == 2
        assert recovery.standby_highwaters[TP3] == 20

        recovery.revoke(TP3)
        assert TP3 not in recovery.standby_offsets
        assert TP3 not in recovery.standby_highwaters

        # revoking an unknown partition is a noop
        recovery.revoke(TP4)

    def test_on_partitions_revoked_flushes_and_resets(self, *, recovery):
        table = FakeTable()
        recovery.buffers[table].append(new_event(TP1, 0))
        recovery.signal_recovery_reset.clear()

        recovery.on_partitions_revoked({TP1})

        assert table.data == {'k6-0': 'v6-0'}
        assert not recovery.buffers[table]
        assert recovery.signal_recovery_reset.is_set()

    @pytest.mark.asyncio
    async def test_on_rebalance_assigns_actives_and_standbys(
            self, *, recovery, app, tables):
        table1 = FakeTable('table1', persisted={TP1: 40})
        table2 = FakeTable('table2')
        tables._changelogs = {TP1.topic: table1, TP3.topic: table2}
        app.assignor = Mock()
        app.assignor.assigned_actives.return_value = {TP1, TP2}
        app.assignor.assigned_standbys.return_value = {TP3}
        recovery.signal_recovery_reset.set()
        recovery.signal_recovery_start.clear()

        await recovery.on_rebalance({TP1, TP2, TP3}, set(), {TP1, TP2, TP3})

        assert recovery.active_tps == {TP1, TP2}
        assert recovery.standby_tps == {TP3}
        assert recovery.actives_for_table[table1] == {TP1, TP2}
        assert recovery.standbys_for_table[table2] == {TP3}
        assert recovery.active_offsets[TP1] == 40
        assert recovery.active_offsets[TP2] is None
        assert recovery.standby_offsets[TP3] is None
        assert recovery.signal_recovery_start.is_set()
        assert not recovery.signal_recovery_reset.is_set()

    @pytest.mark.asyncio
    async def test_on_rebalance_ignores_unknown_changelog_topics(
            self, *, recovery, app, tables):
        tables._changelogs = {}
        app.assignor = Mock()
        app.assignor.assigned_actives.return_value = {TP1}
        app.assignor.assigned_standbys.return_value = {TP3}

        await recovery.on_rebalance({TP1, TP3}, set(), {TP1, TP3})

        assert not recovery.active_tps
        assert not recovery.standby_tps
        assert not recovery.tp_to_table

    @pytest.mark.asyncio
    async def test_on_rebalance_drops_revoked_and_stale_actives(
            self, *, recovery, app, tables):
        table = FakeTable()
        tables._changelogs = {TP1.topic: table}
        app.assignor = Mock()
        app.assignor.assigned_actives.return_value = {TP1}
        app.assignor.assigned_standbys.return_value = set()

        # partition we no longer own, but that is not in ``revoked``
        recovery.active_offsets[TP4] = 808
        recovery.active_highwaters[TP4] = 900
        # partition explicitly revoked
        recovery.active_offsets[TP3] = 3
        recovery.active_highwaters[TP3] = 4

        await recovery.on_rebalance({TP1}, {TP3}, {TP1})

        assert set(recovery.active_offsets) == {TP1}
        assert TP3 not in recovery.active_highwaters
        # NOTE: highwaters of partitions not in ``revoked`` are kept,
        # they are rebuilt (cleared) by _build_highwaters on recovery.
        assert recovery.active_highwaters[TP4] == 900

    @pytest.mark.asyncio
    async def test_on_rebalance_standby_promoted_to_active(
            self, *, recovery, app, tables):
        table = FakeTable()
        tables._changelogs = {TP1.topic: table}
        app.assignor = Mock()
        app.assignor.assigned_actives.return_value = set()
        app.assignor.assigned_standbys.return_value = {TP1}

        await recovery.on_rebalance({TP1}, set(), {TP1})
        assert recovery.standby_tps == {TP1}
        # standby made some progress before the next rebalance
        recovery.standby_offsets[TP1] = 5

        app.assignor.assigned_actives.return_value = {TP1}
        app.assignor.assigned_standbys.return_value = set()
        await recovery.on_rebalance({TP1}, set(), set())

        assert recovery.active_tps == {TP1}
        assert not recovery.standby_tps
        assert recovery.actives_for_table[table] == {TP1}
        assert not recovery.standbys_for_table[table]
        # NOTE: unlike active_offsets, standby_offsets are not pruned to
        # the newly assigned standby partitions, so the offset of the
        # promoted partition is left behind in standby_offsets.
        assert recovery.standby_offsets[TP1] == 5

    @pytest.mark.asyncio
    async def test_on_rebalance_starts_recovery_span(
            self, *, recovery, app, tables):
        tables._changelogs = {}
        app.assignor = Mock()
        app.assignor.assigned_actives.return_value = set()
        app.assignor.assigned_standbys.return_value = set()
        span = Mock(name='span')
        tracer = Mock(name='tracer')
        tracer.start_span.return_value = span
        app.tracer = Mock(get_tracer=Mock(return_value=tracer))
        app._span_add_default_tags = Mock()
        app._rebalancing_span = Mock(name='rebalancing_span')

        await recovery.on_rebalance(set(), set(), set())

        assert recovery._recovery_span is span
        assert tracer.start_span.call_args[0][0] == 'recovery'
        assert tracer.start_span.call_args[1]['child_of'] is (
            app._rebalancing_span)
        app._span_add_default_tags.assert_called_once_with(span)

    def test_is_changelog_tp(self, *, recovery, tables):
        tables.changelog_topics = {TP1.topic}
        assert recovery._is_changelog_tp(TP1)
        assert recovery._is_changelog_tp(TP2)  # same topic
        assert not recovery._is_changelog_tp(TP3)

    def test_signals_are_cached(self, *, recovery):
        assert recovery.signal_recovery_start is recovery.signal_recovery_start
        assert recovery.signal_recovery_end is recovery.signal_recovery_end
        assert recovery.signal_recovery_reset is recovery.signal_recovery_reset

    @pytest.mark.asyncio
    async def test_on_stop_flushes_buffers(self, *, recovery):
        table = FakeTable()
        recovery.buffers[table].extend([
            new_event(TP1, 0), new_event(TP1, 1)])

        await recovery.on_stop()

        assert table.data == {'k6-0': 'v6-0', 'k6-1': 'v6-1'}
        assert not recovery.buffers[table]


class test_Recovery_arithmetic:

    def _setup(self, recovery):
        recovery.active_offsets.update({TP1: 10, TP2: -1})
        recovery.active_highwaters.update({TP1: 30, TP2: -1})
        recovery.standby_offsets.update({TP3: 5, TP4: 7})
        recovery.standby_highwaters.update({TP3: 15, TP4: 7})

    def test_remaining(self, *, recovery):
        self._setup(recovery)

        assert recovery.active_remaining() == Counter({TP1: 20, TP2: 0})
        assert recovery.active_remaining_total() == 20
        assert recovery.standby_remaining() == Counter({TP3: 10, TP4: 0})
        assert recovery.standby_remaining_total() == 10
        assert recovery.need_recovery()

    def test_remaining__ignores_unknown_offsets(self, *, recovery):
        recovery.active_highwaters.update({TP1: 30})
        recovery.active_offsets[TP1] = None

        assert recovery.active_remaining() == Counter()
        assert recovery.active_remaining_total() == 0
        assert not recovery.need_recovery()

    def test_standby_remaining__ignores_negative(self, *, recovery):
        recovery.standby_highwaters.update({TP3: -1, TP4: 10})
        recovery.standby_offsets.update({TP3: -1, TP4: -1})

        assert recovery.standby_remaining() == Counter()
        assert recovery.standby_remaining_total() == 0

    def test_stats(self, *, recovery):
        self._setup(recovery)

        assert recovery.active_stats() == {
            TP1: RecoveryStats(highwater=30, offset=10, remaining=20),
        }
        assert recovery.standby_stats() == {
            TP3: RecoveryStats(highwater=15, offset=5, remaining=10),
        }

    def test_need_recovery__when_up_to_date(self, *, recovery):
        recovery.active_offsets.update({TP1: 30})
        recovery.active_highwaters.update({TP1: 30})

        assert not recovery.need_recovery()
        assert recovery.active_remaining_total() == 0
        assert recovery.active_stats() == {}

    def test_recovery_started_and_ended(self, *, recovery):
        recovery._active_events_received_at[TP1] = 1.0
        recovery._standby_events_received_at[TP3] = 2.0
        recovery._processing_times.append(0.1)

        recovery._set_recovery_started()
        assert recovery.in_recovery
        assert recovery._recovery_started_at is not None
        assert not recovery._active_events_received_at
        assert not recovery._standby_events_received_at
        assert not recovery._processing_times
        assert recovery._last_active_event_processed_at is None

        recovery._active_events_received_at[TP1] = 3.0
        recovery._processing_times.append(0.2)

        recovery._set_recovery_ended()
        assert not recovery.in_recovery
        assert recovery._recovery_ended_at is not None
        assert not recovery._active_events_received_at
        assert not recovery._processing_times

    def test_active_remaining_seconds__no_samples(self, *, recovery):
        assert recovery.active_remaining_seconds(100) == '???'
        assert recovery._estimated_active_remaining_secs(100) is None

    def test_active_remaining_seconds__with_samples(self, *, recovery):
        recovery.num_samples_required_for_estimate = 3
        recovery._processing_times.extend([1.0, 1.0, 1.0])

        assert recovery._estimated_active_remaining_secs(10) == 11.0
        assert '11' in recovery.active_remaining_seconds(10)

    def test_current_total_buffer_size(self, *, recovery):
        table1, table2 = FakeTable('t1'), FakeTable('t2')
        assert recovery._current_total_buffer_size() == 0
        recovery.buffers[table1].extend([new_event(TP1, 0)])
        recovery.buffers[table2].extend([
            new_event(TP2, 0), new_event(TP2, 1)])

        assert recovery._current_total_buffer_size() == 3

    def test_flush_buffers(self, *, recovery):
        table1 = FakeTable('t1')
        table2 = FakeTable('t2')
        recovery.buffers[table1].extend([
            new_event(TP1, 0), new_event(TP1, 1)])
        recovery.buffers[table2].append(new_event(TP3, 4))

        recovery.flush_buffers()

        assert table1.data == {'k6-0': 'v6-0', 'k6-1': 'v6-1'}
        assert table2.data == {'k1-4': 'v1-4'}
        assert recovery._current_total_buffer_size() == 0
        assert recovery._last_flush_at is not None

    def test_consolidate_table_keys(self, *, recovery):
        data = [
            ['foo', '1', '2'],
            ['foo', '2', '3'],
            ['bar', '0', '1'],
        ]
        assert list(recovery._consolidate_table_keys(data)) == [
            ['foo', '1', '2'],
            ['〃', '2', '3'],
            ['bar', '0', '1'],
        ]

    def test_logtables(self, *, recovery):
        highwaters = {TP1: 30, TP2: 10}
        offsets = {TP1: 3, TP2: 1}
        stats = {TP1: RecoveryStats(30, 3, 27)}

        hw_table = recovery._highwater_logtable(highwaters, title='active')
        assert 'Highwater - Active' in hw_table
        assert '30' in hw_table

        offset_table = recovery._start_offsets_logtable(
            offsets, title='active')
        assert 'Reading Starts At - Active' in offset_table
        assert 'foo' in offset_table

        stats_table = recovery._stats_to_logtable('remaining', stats)
        assert 'remaining' in stats_table
        assert '27' in stats_table


class test_Recovery_slurp_changelogs:

    def _prepare(self, recovery, tables, events, on_empty=None):
        if on_empty is None:
            def on_empty():
                recovery._stopped.set()
        tables.changelog_queue = ChangelogQueue(events, on_empty=on_empty)

    @pytest.mark.asyncio
    async def test_buffers_are_flushed_at_buffer_size(
            self, *, recovery, tables):
        table = FakeTable(recovery_buffer_size=2)
        recovery.add_active(table, TP1)
        recovery.active_highwaters[TP1] = 100
        recovery._set_recovery_started()
        self._prepare(recovery, tables, [
            new_event(TP1, 0), new_event(TP1, 1), new_event(TP1, 2)])

        await Recovery._slurp_changelogs(recovery)

        assert recovery.buffer_sizes[TP1] == 2
        assert len(table.changelog_events) == 3
        # first two events applied when buffer filled up,
        # last one still sitting in the buffer.
        assert table.data == {'k6-0': 'v6-0', 'k6-1': 'v6-1'}
        assert len(recovery.buffers[table]) == 1
        assert recovery.active_offsets[TP1] == 2
        assert recovery._last_flush_at is not None

        recovery.flush_buffers()
        assert table.data['k6-2'] == 'v6-2'
        assert recovery.in_recovery

    @pytest.mark.asyncio
    async def test_signals_recovery_end_when_caught_up(
            self, *, recovery, tables):
        table = FakeTable(recovery_buffer_size=100)
        recovery.add_active(table, TP1)
        recovery.active_highwaters[TP1] = 1
        recovery._set_recovery_started()
        recovery._actives_span = Mock(name='actives_span')
        recovery.signal_recovery_end.clear()
        self._prepare(recovery, tables, [
            new_event(TP1, 0), new_event(TP1, 1)])

        await Recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 1
        assert recovery.active_remaining_total() == 0
        # buffers are flushed even though buffer size was never reached
        assert table.data == {'k6-0': 'v6-0', 'k6-1': 'v6-1'}
        assert not recovery.in_recovery
        assert recovery.signal_recovery_end.is_set()
        recovery._actives_span.set_tag.assert_called_once_with(
            'Actives-Ready', True)

    @pytest.mark.asyncio
    async def test_signals_recovery_end_on_queue_timeout(
            self, *, recovery, tables):
        table = FakeTable()
        recovery.add_active(table, TP1)
        recovery._set_recovery_started()
        recovery.active_offsets[TP1] = 10
        recovery.active_highwaters[TP1] = 10
        recovery.buffers[table].append(new_event(TP1, 10))
        recovery.signal_recovery_end.clear()

        calls = []

        def on_empty():
            calls.append(1)
            if len(calls) > 1:
                recovery._stopped.set()

        self._prepare(recovery, tables, [], on_empty=on_empty)

        await Recovery._slurp_changelogs(recovery)

        assert len(calls) == 2
        assert table.data == {'k6-10': 'v6-10'}
        assert not recovery.in_recovery
        assert recovery.signal_recovery_end.is_set()

    @pytest.mark.asyncio
    async def test_older_offsets_are_ignored(self, *, recovery, tables):
        table = FakeTable(recovery_buffer_size=1)
        recovery.add_active(table, TP1)
        recovery._set_recovery_started()
        recovery.active_offsets[TP1] = 5
        recovery.active_highwaters[TP1] = 100
        self._prepare(recovery, tables, [
            new_event(TP1, 3), new_event(TP1, 5), new_event(TP1, 6)])

        await Recovery._slurp_changelogs(recovery)

        # only the event with offset > seen offset is applied
        assert table.data == {'k6-6': 'v6-6'}
        assert [e.message.offset for e in table.changelog_events] == [6]
        assert recovery.active_offsets[TP1] == 6

    @pytest.mark.asyncio
    async def test_unassigned_partitions_are_skipped(
            self, *, recovery, tables):
        table = FakeTable(recovery_buffer_size=1)
        recovery.add_active(table, TP1)
        recovery.active_highwaters[TP1] = 100
        recovery._set_recovery_started()
        self._prepare(recovery, tables, [
            new_event(TP4, 0), new_event(TP1, 0)])

        await Recovery._slurp_changelogs(recovery)

        assert table.data == {'k6-0': 'v6-0'}
        assert TP4 not in recovery.active_offsets
        assert TP4 not in recovery.buffer_sizes

    @pytest.mark.asyncio
    async def test_standby_events_use_standby_buffer_size(
            self, *, recovery, tables):
        table = FakeTable(standby_buffer_size=2)
        recovery.add_standby(table, TP3)
        recovery.standby_highwaters[TP3] = 100
        recovery._set_recovery_ended()
        self._prepare(recovery, tables, [
            new_event(TP3, 0), new_event(TP3, 1)])

        await Recovery._slurp_changelogs(recovery)

        assert recovery.buffer_sizes[TP3] == 2
        assert table.data == {'k1-0': 'v1-0', 'k1-1': 'v1-1'}
        assert recovery.standby_offsets[TP3] == 1
        assert not recovery.active_offsets
        assert TP3 in recovery._standby_events_received_at
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test_standbys_ready_when_standbys_caught_up(
            self, *, recovery, tables):
        table = FakeTable(standby_buffer_size=1)
        recovery.add_standby(table, TP3)
        recovery.standby_highwaters[TP3] = 5
        recovery.standbys_pending = True
        recovery._set_recovery_ended()
        recovery._standbys_span = Mock(name='standbys_span')
        self._prepare(recovery, tables, [new_event(TP3, 5)])

        await Recovery._slurp_changelogs(recovery)

        assert recovery.standby_offsets[TP3] == 5
        assert recovery.standby_remaining_total() == 0
        assert recovery._standbys_span is None
        tables.on_standbys_ready.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_processing_times_are_capped(self, *, recovery, tables):
        table = FakeTable(recovery_buffer_size=100)
        recovery.add_active(table, TP1)
        recovery.active_highwaters[TP1] = 100
        recovery._set_recovery_started()
        recovery.num_samples_required_for_estimate = 2
        self._prepare(recovery, tables, [
            new_event(TP1, i) for i in range(4)])

        await Recovery._slurp_changelogs(recovery)

        # first event has no previous event to compare with,
        # and the deque is capped at num_samples_required_for_estimate.
        assert len(recovery._processing_times) == 2
        assert all(t >= 0.0 for t in recovery._processing_times)
        assert recovery._last_active_event_processed_at is not None

    @pytest.mark.xfail(raises=AttributeError, strict=True,
                       reason='_last_active_event_processed_at is never '
                              'initialized in Recovery.__init__')
    @pytest.mark.asyncio
    async def test_slurp_before_recovery_state_initialized(
            self, *, recovery, tables):
        # Recovery declares _last_active_event_processed_at as an
        # attribute, but only ever sets it in _set_recovery_started/
        # _set_recovery_ended, so slurping an active changelog event
        # before either of those ran raises AttributeError.
        table = FakeTable(recovery_buffer_size=1)
        recovery.add_active(table, TP1)
        recovery.active_highwaters[TP1] = 100
        recovery.in_recovery = True
        self._prepare(recovery, tables, [new_event(TP1, 0)])

        await Recovery._slurp_changelogs(recovery)

    @pytest.mark.asyncio
    async def test_returns_when_stopped(self, *, recovery, tables):
        recovery._stopped.set()
        self._prepare(recovery, tables, [new_event(TP1, 0)])

        await Recovery._slurp_changelogs(recovery)

        assert not recovery.buffers


class test_Recovery_restart_recovery:

    @pytest.fixture()
    def consumer(self):
        return Mock(
            name='consumer',
            highwaters=AsyncMock(return_value={}),
            earliest_offsets=AsyncMock(return_value={}),
            seek_wait=AsyncMock(),
            perform_seek=AsyncMock(),
            assignment=Mock(return_value=set()),
        )

    def _setup(self, recovery, app, tables, consumer, *,
               table=None,
               highwaters=None,
               earliest=None,
               iterations=1):
        app.consumer = consumer
        app._producer = Mock(name='producer', flush=AsyncMock())
        app._fetcher = Mock(name='fetcher', maybe_start=AsyncMock())
        app.flow_control = Mock(name='flow_control')
        app.on_rebalance_complete = Mock(send=AsyncMock())
        app.on_rebalance_end = Mock()
        app.assignor = Mock(assigned_standbys=Mock(return_value=set()))
        consumer.highwaters.coro.return_value = highwaters or {}
        consumer.earliest_offsets.coro.return_value = earliest or {}
        tables.values.return_value = [table] if table is not None else []
        recovery.wait_for_stopped = AsyncMock(
            side_effect=[False] * iterations + [True])
        recovery.signal_recovery_start.set()

        async def _wait(coro):
            if asyncio.iscoroutine(coro):
                return await coro
            return None
        recovery._wait = _wait

    @pytest.mark.asyncio
    async def test_recovery_of_actives(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_active(table, TP1)
        recovery.add_active(table, TP2)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP1: 11, TP2: 5},
            earliest={TP1: 0, TP2: 3},
        )

        await Recovery._restart_recovery(recovery)

        assert recovery.active_highwaters == Counter({TP1: 10, TP2: 4})
        # earliest offset -1, since we commit offset + 1
        assert recovery.active_offsets == Counter({TP1: -1, TP2: 2})
        # -1 is seeked to 0
        consumer.seek_wait.assert_called_once_with({TP1: 0, TP2: 2})
        consumer.resume_partitions.assert_any_call(recovery.active_tps)
        consumer.pause_partitions.assert_called_once_with(
            recovery.active_tps)
        app._producer.flush.assert_called_once_with()
        assert table.recovery_completed_with == ({TP1, TP2}, set())
        assert recovery.completed.is_set()
        assert not recovery.in_recovery
        assert recovery._recovery_started_at is not None
        assert recovery._recovery_ended_at is not None
        assert not recovery.signal_recovery_start.is_set()
        tables.on_actives_ready.assert_called_once_with()
        tables.on_standbys_ready.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_no_recovery_needed(
            self, *, recovery, app, tables, consumer):
        table = FakeTable(persisted={TP1: 9})
        recovery.add_active(table, TP1)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP1: 10},
            earliest={TP1: 0},
        )

        await Recovery._restart_recovery(recovery)

        assert recovery.active_highwaters[TP1] == 9
        assert recovery.active_offsets[TP1] == 9
        assert not recovery.need_recovery()
        # never resumed changelog partitions for fetching
        consumer.pause_partitions.assert_not_called()
        app.flow_control.resume.assert_called_once_with()
        assert recovery.completed.is_set()

    @pytest.mark.asyncio
    async def test_recovery_of_standbys(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_standby(table, TP3)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP3: 21},
            earliest={TP3: 5},
        )

        await Recovery._restart_recovery(recovery)

        assert recovery.standby_offsets == Counter({TP3: 4})
        assert recovery.standby_highwaters == Counter({TP3: 20})
        consumer.seek_wait.assert_any_call({TP3: 4})
        consumer.resume_partitions.assert_any_call({TP3})
        assert recovery.standbys_pending
        assert table.recovery_completed_with == (set(), {TP3})

    @pytest.mark.asyncio
    async def test_persisted_offset_higher_than_highwater(
            self, *, recovery, app, tables, consumer):
        table = FakeTable(persisted={TP1: 100})
        recovery.add_active(table, TP1)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP1: 11},
            earliest={TP1: 0},
        )

        with pytest.raises(ConsistencyError):
            await Recovery._restart_recovery(recovery)

        assert not recovery.completed.is_set()

    @pytest.mark.asyncio
    async def test_persisted_standby_offset_higher_than_highwater(
            self, *, recovery, app, tables, consumer):
        table = FakeTable(persisted={TP3: 100})
        recovery.add_standby(table, TP3)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP3: 11},
            earliest={TP3: 0},
        )

        with pytest.raises(ConsistencyError):
            await Recovery._restart_recovery(recovery)

        assert not recovery.completed.is_set()

    @pytest.mark.asyncio
    async def test_no_tables_resumes_streams(
            self, *, recovery, app, tables, consumer):
        self._setup(recovery, app, tables, consumer)
        recovery.tables = {}
        recovery._resume_streams = AsyncMock()

        await Recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test_rebalance_again_restarts_recovery(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_active(table, TP1)
        self._setup(recovery, app, tables, consumer, table=table)
        calls = []

        async def _wait(coro):
            calls.append(coro)
            if asyncio.iscoroutine(coro):
                coro.close()
            raise RebalanceAgain()
        recovery._wait = _wait

        await Recovery._restart_recovery(recovery)

        # aborted before any highwaters were built
        assert len(calls) == 1
        assert not recovery.active_highwaters
        assert not recovery.completed.is_set()
        assert not recovery.in_recovery
        # loop went around and waited for the next rebalance
        assert recovery.wait_for_stopped.call_count == 2

    @pytest.mark.asyncio
    async def test_service_stopped_breaks_out(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_active(table, TP1)
        self._setup(recovery, app, tables, consumer, table=table)

        async def _wait(coro):
            if asyncio.iscoroutine(coro):
                coro.close()
            raise ServiceStopped()
        recovery._wait = _wait

        await Recovery._restart_recovery(recovery)

        assert not recovery.completed.is_set()
        assert not recovery.in_recovery
        assert recovery.wait_for_stopped.call_count == 1

    @pytest.mark.asyncio
    async def test_unexpected_error_propagates(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_active(table, TP1)
        self._setup(recovery, app, tables, consumer, table=table)
        app._producer.flush.coro.side_effect = RuntimeError('foo')

        with pytest.raises(RuntimeError):
            await Recovery._restart_recovery(recovery)

        assert not recovery.completed.is_set()

    @pytest.mark.asyncio
    async def test_rebalance_while_waiting_for_actives(
            self, *, recovery, app, tables, consumer):
        # NOTE: exceptions raised while waiting for the actives to be
        # up to date (including RebalanceAgain) are swallowed by the
        # ``except Exception`` around the wait, so recovery is marked
        # as completed even though it never finished reading.
        table = FakeTable()
        recovery.add_active(table, TP1)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP1: 11},
            earliest={TP1: 0},
        )
        signal_recovery_end = recovery.signal_recovery_end

        async def _wait(coro):
            if coro is signal_recovery_end:
                raise RebalanceAgain()
            if asyncio.iscoroutine(coro):
                return await coro
            return None
        recovery._wait = _wait

        await Recovery._restart_recovery(recovery)

        assert recovery.active_offsets[TP1] == -1
        assert recovery.need_recovery()
        assert recovery.completed.is_set()
        consumer.pause_partitions.assert_called_once_with(
            recovery.active_tps)

    @pytest.mark.asyncio
    async def test_recovery_with_tracing(
            self, *, recovery, app, tables, consumer):
        table = FakeTable()
        recovery.add_active(table, TP1)
        recovery.add_standby(table, TP3)
        self._setup(
            recovery, app, tables, consumer,
            table=table,
            highwaters={TP1: 11, TP3: 11},
            earliest={TP1: 0, TP3: 0},
        )
        thread_span = MagicMock(name='thread_span')
        tracer = MagicMock(name='tracer')
        tracer.start_span.return_value = thread_span
        app.tracer = Mock(get_tracer=Mock(return_value=tracer))
        app._span_add_default_tags = Mock()
        recovery._recovery_span = MagicMock(name='recovery_span')
        recovery_span = recovery._recovery_span

        await Recovery._restart_recovery(recovery)

        started = [
            call[0][0] for call in tracer.start_span.call_args_list
        ]
        assert started == [
            'recovery-thread', 'recovery-actives', 'recovery-standbys']
        thread_span.set_tag.assert_any_call('Recovery-Completed', True)
        assert recovery._actives_span is None
        thread_span.finish.assert_called()
        recovery_span.finish.assert_called()

    @pytest.mark.asyncio
    async def test_stopped_before_recovery_starts(
            self, *, recovery, app, tables, consumer):
        self._setup(recovery, app, tables, consumer)
        recovery.wait_for_stopped = AsyncMock(return_value=True)

        await Recovery._restart_recovery(recovery)

        assert not recovery.signal_recovery_start.is_set()
        assert not recovery.in_recovery
        consumer.highwaters.assert_not_called()


#: Fixed value returned by the patched clock, so tests never depend on
#: the real (uptime-dependent) monotonic clock.
NOW = 1000.0


class test_Recovery_stats_publishing:

    @pytest.fixture()
    def frozen_monotonic(self):
        with patch('faust.tables.recovery.monotonic',
                   return_value=NOW) as monotonic:
            yield monotonic

    @pytest.fixture()
    def recovery_with_timer(self, *, recovery, frozen_monotonic):
        recovery.sleep = AsyncMock()
        recovery.log = Mock(name='log')

        async def itertimer(interval, name=None, **kwargs):
            yield interval
        recovery.itertimer = itertimer
        return recovery

    @pytest.mark.asyncio
    async def test_publish_stats__not_in_recovery(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = False

        await Recovery._publish_stats(recovery)

        recovery.log.info.assert_not_called()

    @pytest.mark.asyncio
    async def test_publish_stats__with_estimate(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = True
        recovery.num_samples_required_for_estimate = 2
        recovery._processing_times.extend([0.1, 0.1])
        recovery.active_offsets[TP1] = 10
        recovery.active_highwaters[TP1] = 30

        await Recovery._publish_stats(recovery)

        recovery.log.info.assert_called_once()
        assert 'estimated time remaining' in recovery.log.info.call_args[0][0]

    @pytest.mark.asyncio
    async def test_publish_stats__verifies_remaining(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = True
        recovery.active_offsets[TP1] = 10
        recovery.active_highwaters[TP1] = 30
        recovery._verify_remaining = AsyncMock()

        await Recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_called_once()
        assert recovery._verify_remaining.call_args[0][0] == NOW
        assert recovery._verify_remaining.call_args[0][1] == {
            TP1: RecoveryStats(highwater=30, offset=10, remaining=20),
        }

    @pytest.mark.asyncio
    async def test_publish_stats__no_stats_missing_timestamp(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = True
        recovery._recovery_started_at = None

        await Recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_stats__no_stats_stuck_in_recovery(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = True
        recovery._recovery_started_at = NOW - 60.0

        await Recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_publish_stats__no_stats_just_started(
            self, *, recovery_with_timer):
        recovery = recovery_with_timer
        recovery.in_recovery = True
        recovery._recovery_started_at = NOW - 1.0

        await Recovery._publish_stats(recovery)

        recovery.log.error.assert_not_called()


class test_Recovery_verify_remaining:

    @pytest.fixture()
    def stats(self):
        return {TP1: RecoveryStats(highwater=30, offset=10, remaining=20)}

    @pytest.fixture()
    def recovery_verify(self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        return recovery

    @pytest.mark.asyncio
    async def test_no_recovery_started_at(self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._recovery_started_at = None

        await recovery._verify_remaining(1000.0, stats)

        recovery.log.warning.assert_not_called()
        recovery.app.consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test_never_flushed(self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._last_flush_at = None
        recovery.buffers[FakeTable()].extend([
            new_event(TP1, 0), new_event(TP1, 1)])
        now = 1000.0 + recovery.flush_timeout_secs

        await recovery._verify_remaining(now, stats)

        [flush_warning, *rest] = recovery.log.warning.call_args_list
        assert 'not flushed buffers since' in flush_warning[0][0]
        assert flush_warning[0][2] == 2  # total buffer size
        # no events received at all for the active tp
        assert 'No event received for active tp' in rest[0][0][0]
        recovery.app.consumer.verify_recovery_event_path.assert_called_once_with(  # noqa: E501
            now, TP1)

    @pytest.mark.asyncio
    async def test_stale_flush(self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._last_flush_at = 1000.0
        now = 1000.0 + recovery.flush_timeout_secs
        recovery._active_events_received_at[TP1] = now

        await recovery._verify_remaining(now, stats)

        assert recovery.log.warning.call_count == 1
        assert 'not flushed buffers in the last' in (
            recovery.log.warning.call_args[0][0])

    @pytest.mark.asyncio
    async def test_stale_event(self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._last_flush_at = 1000.0
        now = 1000.0 + recovery.event_timeout_secs
        recovery._active_events_received_at[TP1] = 1000.0

        await recovery._verify_remaining(now, stats)

        assert recovery.log.warning.call_count == 1
        assert 'No event received for active tp' in (
            recovery.log.warning.call_args[0][0])
        assert recovery.log.warning.call_args[0][1] == TP1

    @pytest.mark.asyncio
    async def test_no_warning_when_healthy(self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._last_flush_at = 1000.0
        recovery._active_events_received_at[TP1] = 1000.0

        await recovery._verify_remaining(1000.1, stats)

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test_stops_when_no_longer_in_recovery(
            self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery.in_recovery = False
        recovery._last_flush_at = 1000.0

        await recovery._verify_remaining(2000.0, stats)

        recovery.app.consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test_stops_when_service_stopped(
            self, *, recovery_verify, stats):
        recovery = recovery_verify
        recovery._last_flush_at = 1000.0
        recovery._stopped.set()

        await recovery._verify_remaining(2000.0, stats)

        recovery.app.consumer.verify_recovery_event_path.assert_not_called()
