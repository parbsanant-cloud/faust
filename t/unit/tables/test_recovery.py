import asyncio
from collections import Counter, deque
import pytest
from faust.exceptions import ConsistencyError
from faust.tables.recovery import RebalanceAgain, Recovery, ServiceStopped
from faust.types import TP
from mode.utils.mocks import ANY, AsyncMock, MagicMock, Mock, call, patch

TP1 = TP('foo', 6)
TP2 = TP('bar', 3)
TP3 = TP('baz', 1)
TP4 = TP('xuz', 0)

#: Sentinel used by the mocked changelog queue to simulate
#: :exc:`asyncio.TimeoutError` while waiting for the next event.
TIMEOUT = object()


@pytest.fixture()
def tables():
    return Mock(name='tables')


@pytest.fixture()
def recovery(*, tables, app):
    return Recovery(app, tables)


class test_Recovery:

    @pytest.fixture()
    def table(self):
        return Mock(name='table')

    def test_init(self, *, recovery, tables):
        assert recovery.tables is tables
        assert recovery.signal_recovery_start
        assert recovery.signal_recovery_end
        assert recovery.signal_recovery_reset

    @pytest.mark.asyncio
    async def test_on_stop(self, *, recovery):
        recovery.flush_buffers = Mock()
        await recovery.on_stop()
        recovery.flush_buffers.assert_called_once_with()

    def test_add_active(self, *, recovery, table):
        recovery.add_active(table, TP1)
        assert TP1 in recovery.active_tps
        assert TP1 in recovery.actives_for_table[table]
        assert recovery.tp_to_table[TP1] is table
        assert recovery.active_offsets[TP1] is table.persisted_offset()
        recovery.revoke(TP1)
        assert TP1 not in recovery.active_offsets

    def test_add_standby(self, *, recovery, table):
        recovery.add_standby(table, TP1)
        assert TP1 in recovery.standby_tps
        assert TP1 in recovery.standbys_for_table[table]
        assert recovery.tp_to_table[TP1] is table
        assert recovery.standby_offsets[TP1] is table.persisted_offset()
        recovery.revoke(TP1)
        assert TP1 not in recovery.standby_offsets

    def test_on_partitions_revoked(self, *, recovery):
        recovery.signal_recovery_reset.clear()
        recovery.flush_buffers = Mock()

        recovery.on_partitions_revoked({TP1})

        recovery.flush_buffers.assert_called_once_with()
        assert recovery.signal_recovery_reset.is_set()

    @pytest.mark.asyncio
    async def test_on_rebalance(self, *, recovery, app, tables):
        recovery.signal_recovery_reset.set()
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = {TP1}
        app.assignor.assigned_actives.return_value = {TP2}
        tables._changelogs = {
            TP1.topic: Mock(name='table1'),
            TP2.topic: Mock(name='table2'),
        }
        await recovery.on_rebalance({TP1, TP2, TP3}, {TP4}, {TP3})
        assert recovery.signal_recovery_start.is_set()
        assert not recovery.signal_recovery_reset.is_set()

        assert TP1 in recovery.standby_tps
        assert TP2 in recovery.active_tps

    @pytest.mark.asyncio
    async def test_on_rebalance__empty(self, *, recovery, app):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = set()
        await recovery.on_rebalance(set(), set(), set())
        assert recovery.signal_recovery_start.is_set()

    @pytest.mark.asyncio
    async def test__resume_streams(self, *, recovery, tables, app):
        app.tables = tables
        app.on_rebalance_complete = Mock(send=AsyncMock())
        app.on_rebalance_end = Mock()
        app.flow_control = Mock()
        app._fetcher = Mock(maybe_start=AsyncMock())
        consumer = app.consumer = Mock()
        recovery._wait = AsyncMock()

        await recovery._resume_streams()
        app.on_rebalance_complete.send.assert_called_once_with()
        consumer.resume_flow.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        recovery._wait.assert_called_once_with(consumer.perform_seek())
        consumer.resume_partitions.assert_called_once_with(
            consumer.assignment())

        assert recovery.completed.is_set()
        app._fetcher.maybe_start.assert_called_once_with()
        app.tables.on_actives_ready.assert_called_once_with()
        app.tables.on_standbys_ready.assert_called_once_with()
        app.on_rebalance_end.assert_called_once_with()

        consumer.assignment.return_value = set()
        await recovery._resume_streams()

    @pytest.mark.asyncio
    async def test__wait(self, *, recovery):
        assert await self.assert_wait(
            recovery, stopped=False, done=None) is None

    @pytest.mark.asyncio
    async def test__wait__stopped(self, *, recovery):
        with pytest.raises(ServiceStopped):
            await self.assert_wait(recovery, stopped=True, done=None)

    @pytest.mark.asyncio
    async def test__wait__recovery_restart(self, *, recovery):
        with pytest.raises(RebalanceAgain):
            await self.assert_wait(
                recovery,
                stopped=False,
                done=recovery.signal_recovery_start)

    @pytest.mark.asyncio
    async def test__wait__recovery_reset(self, *, recovery):
        with pytest.raises(RebalanceAgain):
            await self.assert_wait(
                recovery,
                stopped=False,
                done=recovery.signal_recovery_reset)

    async def assert_wait(self, recovery,
                          stopped=False,
                          done=None):
        coro = Mock()
        recovery.wait_first = AsyncMock()
        recovery.wait_first.coro.return_value.stopped = stopped
        recovery.wait_first.coro.return_value.done = {done} if done else set()

        ret = await recovery._wait(coro)
        recovery.wait_first.assert_called_once_with(
            coro,
            recovery.signal_recovery_reset,
            recovery.signal_recovery_start,
        )
        return ret

    @pytest.mark.asyncio
    async def test_on_recovery_completed(self, *, recovery, tables, app):
        assignment = {TP1, TP2, TP3, TP4}
        consumer = app.consumer = Mock(
            name='consumer',
            perform_seek=AsyncMock(),
            assignment=Mock(return_value=assignment),
        )
        app.assignor = Mock(assigned_standbys=Mock(return_value={TP2}))
        recovery._is_changelog_tp = Mock(return_value=True)
        app._fetcher = Mock(maybe_start=AsyncMock())
        app.on_rebalance_complete = Mock(send=AsyncMock())
        app.on_rebalance_end = Mock()
        table1 = Mock(name='table1', on_recovery_completed=AsyncMock())
        table2 = Mock(name='table2', on_recovery_completed=AsyncMock())
        tables.values.return_value = [table1, table2]
        recovery.actives_for_table[table1] = {TP1}
        recovery.actives_for_table[table2] = {TP2}
        recovery.standbys_for_table[table1] = {TP3}
        recovery.standbys_for_table[table2] = {TP4}

        await recovery.on_recovery_completed()
        app.on_rebalance_complete.send.assert_called_once_with()
        table1.on_recovery_completed.assert_called_once_with({TP1}, {TP3})
        table2.on_recovery_completed.assert_called_once_with({TP2}, {TP4})
        consumer.perform_seek.assert_called_once_with()
        assert recovery.completed.is_set()
        consumer.resume_partitions.assert_called_once()
        app._fetcher.maybe_start.assert_called_once_with()
        tables.on_actives_ready.assert_called_once_with()
        app.on_rebalance_end.assert_called_once_with()

        assignment.clear()
        app.assignor.assigned_standbys.return_value = set()
        await recovery.on_recovery_completed()

        tables.values.return_value = []
        await recovery.on_recovery_completed()

    @pytest.mark.asyncio
    async def test__build_highwaters(self, *, recovery):
        tps = {TP1, TP2, TP3}
        dest = Counter({TP1: 103, TP4: 10})
        consumer = Mock(
            name='consumer',
            highwaters=AsyncMock(
                return_value={
                    TP1: 1001,
                    TP2: 0,
                    TP3: 202,
                },
            ),
        )
        await recovery._build_highwaters(consumer, tps, dest, 'title')
        assert dest == Counter({
            TP1: 1000,
            TP2: -1,
            TP3: 201,
        })

    @pytest.mark.asyncio
    async def test__build_offsets(self, *, recovery):
        tps = {TP1, TP2, TP3}
        dest = Counter({
            TP1: 300,
            TP2: 101,
            TP3: 2003,
        })
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(
                return_value={
                    TP1: 0,
                    TP2: 201,
                    TP3: 3003,
                },
            ),
        )
        await recovery._build_offsets(consumer, tps, dest, 'title')
        assert dest == Counter({
            TP1: 300,
            TP2: 200,
            TP3: 3002,
        })

    @pytest.mark.asyncio
    async def test__seek_offsets(self, *, recovery):
        consumer = Mock(
            name='consumer',
            seek_wait=AsyncMock(),
        )
        offsets = {
            TP1: -1,
            TP2: 1001,
            TP3: 2002,
        }
        tps = {TP1, TP2, TP3}

        await recovery._seek_offsets(consumer, tps, offsets, 'seek')
        consumer.seek_wait.assert_called_once_with({
            TP1: 0,
            TP2: 1001,
            TP3: 2002,
        })

    def test_flush_buffers(self, *, recovery):
        recovery.buffers.update({
            Mock(name='table1'): Mock(name='buffer1'),
            Mock(name='table2'): Mock(name='buffer2'),
        })
        recovery.flush_buffers()

        assert len(recovery.buffers) == 2
        for table, buffer in recovery.buffers.items():
            table.apply_changelog_batch.assert_called_once_with(buffer)
            buffer.clear.assert_called_once_with()

    def test_need_recovery__yes(self, *, recovery):
        self._setup_active_offsets(recovery)
        assert recovery.need_recovery()

    def test_need_recovery__no(self, *, recovery):
        self._setup_active_offsets(recovery)
        recovery.active_offsets = recovery.active_highwaters
        assert not recovery.need_recovery()

    def test_active_remaining(self, *, recovery):
        self._setup_active_offsets(recovery)
        assert recovery.active_remaining_total() == 2002

    def test_standby_remaining(self, *, recovery):
        self._setup_standby_offsets(recovery)
        assert recovery.standby_remaining_total() == 2002

    def test_active_stats(self, *, recovery):
        self._setup_active_offsets(recovery)
        assert recovery.active_stats() == {
            TP2: (3003, 2002, 1001),
            TP3: (4004, 3003, 1001),
        }

    def _setup_active_offsets(self, recovery):
        recovery.active_offsets = Counter({
            TP1: 1001,
            TP2: 2002,
            TP3: 3003,
        })
        recovery.active_highwaters = Counter({
            TP1: 1001,
            TP2: 3003,
            TP3: 4004,
        })

    def test_standby_stats(self, *, recovery):
        self._setup_standby_offsets(recovery)
        assert recovery.standby_stats() == {
            TP2: (3003, 2002, 1001),
            TP3: (4004, 3003, 1001),
        }

    def _setup_standby_offsets(self, recovery):
        recovery.standby_offsets = Counter({
            TP1: 1001,
            TP2: 2002,
            TP3: 3003,
        })
        recovery.standby_highwaters = Counter({
            TP1: 1001,
            TP2: 3003,
            TP3: 4004,
        })

    #
    # Signals / bookkeeping
    #

    def test_signals__cached(self, *, recovery):
        assert recovery.signal_recovery_start is recovery.signal_recovery_start
        assert recovery.signal_recovery_end is recovery.signal_recovery_end
        assert recovery.signal_recovery_reset is recovery.signal_recovery_reset

    def test_add__persisted_offset_is_none(self, *, recovery, table):
        table.persisted_offset.return_value = None
        recovery.add_active(table, TP1)
        assert recovery.active_offsets[TP1] is None
        assert recovery.tp_to_table[TP1] is table

    def test_add__keeps_existing_offset(self, *, recovery, table):
        table.persisted_offset.return_value = 30
        recovery.add_active(table, TP1)
        assert recovery.active_offsets[TP1] == 30

    def test_revoke(self, *, recovery):
        recovery.active_offsets[TP1] = 1
        recovery.active_highwaters[TP1] = 2
        recovery.standby_offsets[TP1] = 3
        recovery.standby_highwaters[TP1] = 4

        recovery.revoke(TP1)

        assert TP1 not in recovery.active_offsets
        assert TP1 not in recovery.active_highwaters
        assert TP1 not in recovery.standby_offsets
        assert TP1 not in recovery.standby_highwaters

        # revoking unknown partitions is a noop
        recovery.revoke(TP2)

    @pytest.mark.asyncio
    async def test_on_rebalance__revokes(self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = set()
        tables._changelogs = {}
        recovery.active_offsets[TP1] = 30
        recovery.active_highwaters[TP1] = 40
        recovery.standby_offsets[TP2] = 10

        await recovery.on_rebalance(set(), {TP1, TP2}, set())

        assert TP1 not in recovery.active_offsets
        assert TP1 not in recovery.active_highwaters
        assert TP2 not in recovery.standby_offsets

    @pytest.mark.asyncio
    async def test_on_rebalance__unknown_changelog_topic(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = {TP1}
        app.assignor.assigned_actives.return_value = {TP2}
        tables._changelogs = {}

        await recovery.on_rebalance({TP1, TP2}, set(), {TP1, TP2})

        assert not recovery.active_tps
        assert not recovery.standby_tps
        assert not recovery.tp_to_table

    @pytest.mark.asyncio
    async def test_on_rebalance__forgets_unassigned_offsets(
            self, *, recovery, app, tables, table):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = {TP2}
        tables._changelogs = {TP2.topic: table}
        table.persisted_offset.return_value = 10
        # offset for a partition that is no longer assigned as active,
        # and that is not in the revoked set either.
        recovery.active_offsets[TP4] = 808

        await recovery.on_rebalance({TP2}, set(), {TP2})

        assert recovery.active_offsets == Counter({TP2: 10})
        assert TP4 not in recovery.active_offsets

    @pytest.mark.asyncio
    async def test_on_rebalance__tracing(self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = set()
        tables._changelogs = {}
        rebalancing_span = app._rebalancing_span = Mock(name='rebalance-span')
        tracer = app.tracer = Mock(name='tracer')
        span = tracer.get_tracer.return_value.start_span.return_value

        await recovery.on_rebalance(set(), set(), set())

        tracer.get_tracer.assert_called_once_with('_faust')
        tracer.get_tracer.return_value.start_span.assert_called_once_with(
            'recovery', child_of=rebalancing_span)
        assert recovery._recovery_span is span

    def test__set_recovery_started(self, *, recovery):
        recovery._active_events_received_at[TP1] = 30.0
        recovery._standby_events_received_at[TP2] = 40.0
        recovery._processing_times.append(1.0)
        recovery._last_active_event_processed_at = 300.0
        with patch('faust.tables.recovery.monotonic') as monotonic:
            monotonic.return_value = 101.0
            recovery._set_recovery_started()
        assert recovery.in_recovery
        assert recovery._recovery_started_at == 101.0
        assert not recovery._active_events_received_at
        assert not recovery._standby_events_received_at
        assert not recovery._processing_times
        assert recovery._last_active_event_processed_at is None
        # NOTE: _set_recovery_started sets `_recovery_ended` and not
        # `_recovery_ended_at` (suspected typo in the module).
        assert recovery._recovery_ended is None

    def test__set_recovery_ended(self, *, recovery):
        recovery.in_recovery = True
        recovery._active_events_received_at[TP1] = 30.0
        recovery._standby_events_received_at[TP2] = 40.0
        recovery._processing_times.append(1.0)
        recovery._last_active_event_processed_at = 300.0
        with patch('faust.tables.recovery.monotonic') as monotonic:
            monotonic.return_value = 202.0
            recovery._set_recovery_ended()
        assert not recovery.in_recovery
        assert recovery._recovery_ended_at == 202.0
        assert not recovery._active_events_received_at
        assert not recovery._standby_events_received_at
        assert not recovery._processing_times
        assert recovery._last_active_event_processed_at is None

    def test_active_remaining_seconds__no_estimate(self, *, recovery):
        assert recovery._estimated_active_remaining_secs(100) is None
        assert recovery.active_remaining_seconds(100) == '???'

    def test_active_remaining_seconds(self, *, recovery):
        recovery.num_samples_required_for_estimate = 3
        recovery._processing_times.extend([1.0, 2.0, 3.0])
        # mean(1, 2, 3) == 2.0, 2.0 * 10 * 1.10 == 22.0
        assert recovery._estimated_active_remaining_secs(10) == 22.0
        assert recovery.active_remaining_seconds(10) == '22.00 seconds'

    def test_active_remaining__skips_none(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: None})
        recovery.active_offsets.update({TP1: None, TP2: 3})
        assert recovery.active_remaining() == Counter()
        assert recovery.active_remaining_total() == 0
        assert not recovery.need_recovery()

    def test_standby_remaining__negative_offsets_ignored(self, *, recovery):
        recovery.standby_highwaters.update({TP1: 10, TP2: -1})
        recovery.standby_offsets.update({TP1: 4, TP2: -1})
        assert recovery.standby_remaining() == Counter({TP1: 6})
        assert recovery.standby_remaining_total() == 6

    def test_standby_remaining__none_offset_raises(self, *, recovery):
        # NOTE: unlike active_remaining(), standby_remaining() does not
        # handle offsets that are None (suspected bug).
        recovery.standby_highwaters.update({TP1: 10})
        recovery.standby_offsets[TP1] = None
        with pytest.raises(TypeError):
            recovery.standby_remaining()

    def test_stats__ignores_up_to_date_partitions(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: 10})
        recovery.active_offsets.update({TP1: 10, TP2: 3})
        assert recovery.active_stats() == {TP2: (10, 3, 7)}
        recovery.standby_highwaters.update({TP1: 10, TP2: 10})
        recovery.standby_offsets.update({TP1: 10, TP2: 3})
        assert recovery.standby_stats() == {TP2: (10, 3, 7)}

    def test__current_total_buffer_size(self, *, recovery, table):
        assert recovery._current_total_buffer_size() == 0
        recovery.buffers[table].extend([Mock(), Mock()])
        recovery.buffers[Mock(name='table2')].append(Mock())
        assert recovery._current_total_buffer_size() == 3

    def test__consolidate_table_keys(self, *, recovery):
        assert list(recovery._consolidate_table_keys([
            ['foo', '0', '1'],
            ['foo', '1', '2'],
            ['bar', '0', '3'],
        ])) == [
            ['foo', '0', '1'],
            ['〃', '1', '2'],
            ['bar', '0', '3'],
        ]

    def test__stats_to_logtable(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: 30})
        recovery.active_offsets.update({TP1: 3, TP2: 4})
        table = recovery._stats_to_logtable(
            'Remaining for active recovery', recovery.active_stats())
        assert TP1.topic in table
        assert TP2.topic in table
        assert 'remaining' in table

    def test__highwater_logtable(self, *, recovery):
        table = recovery._highwater_logtable(
            {TP1: 10, TP2: 20}, title='active')
        assert 'Highwater - Active' in table

    def test__start_offsets_logtable(self, *, recovery):
        table = recovery._start_offsets_logtable(
            {TP1: 10, TP2: 20}, title='standby')
        assert 'Reading Starts At - Standby' in table

    @pytest.mark.asyncio
    async def test__build_offsets__no_previous_offset(self, *, recovery):
        tps = {TP1, TP2}
        dest = Counter()
        dest[TP1] = None
        dest[TP2] = 300
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(return_value={
                TP1: 11,
                TP2: 31,
            }),
        )
        await recovery._build_offsets(consumer, tps, dest, 'title')
        assert dest[TP1] == 10
        assert dest[TP2] == 300

    @pytest.mark.asyncio
    async def test__build_offsets__earliest_is_none(self, *, recovery):
        # NOTE: _build_offsets has a branch for earliest offsets that are
        # None, but it is unreachable since the offsets are decremented
        # before that (suspected bug).
        dest = Counter({TP1: 300})
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(return_value={TP1: None}),
        )
        with pytest.raises(TypeError):
            await recovery._build_offsets(consumer, {TP1}, dest, 'title')

    #
    # _restart_recovery
    #

    def _setup_restart_recovery(self, recovery, app, *, iterations=1):
        recovery.recovery_delay = 0.0
        recovery.wait_for_stopped = AsyncMock(
            side_effect=[False] * iterations + [True])
        recovery.signal_recovery_start.set()
        recovery.on_recovery_completed = AsyncMock()
        recovery.log = Mock(name='log')
        app.tracer = None
        app._producer = None
        app.flow_control = Mock(name='flow_control')
        app._fetcher = Mock(name='fetcher', maybe_start=AsyncMock())
        return recovery

    def _mock_wait(self, recovery, *, raises=None, raises_for=None):
        async def on_wait(arg=None, *args, **kwargs):
            if asyncio.iscoroutine(arg):
                await arg
            if raises_for is not None:
                if arg is raises_for:
                    raise raises
            elif raises is not None:
                raise raises

        recovery._wait = AsyncMock(side_effect=on_wait)
        return recovery._wait

    def _mock_tracer(self, recovery, app):
        recovery._recovery_span = MagicMock(name='recovery_span')
        tracer = app.tracer = Mock(name='tracer')
        tracer.get_tracer.return_value.start_span.return_value = MagicMock(
            name='span')
        return tracer

    def _mock_consumer(self, app, *,
                       highwaters=None,
                       earliest_offsets=None,
                       assignment=None):
        consumer = app.consumer = Mock(
            name='consumer',
            highwaters=AsyncMock(side_effect=highwaters or []),
            earliest_offsets=AsyncMock(side_effect=earliest_offsets or []),
            seek_wait=AsyncMock(),
            perform_seek=AsyncMock(),
            assignment=Mock(return_value=assignment or set()),
        )
        return consumer

    @pytest.mark.asyncio
    async def test__restart_recovery__stopped(self, *, recovery, app):
        recovery.wait_for_stopped = AsyncMock(return_value=True)
        recovery.signal_recovery_start.set()
        recovery._resume_streams = AsyncMock()

        await recovery._restart_recovery(recovery)

        assert not recovery.signal_recovery_start.is_set()
        assert not recovery.in_recovery
        recovery._resume_streams.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__no_tables(self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        self._mock_consumer(app)
        tracer = self._mock_tracer(recovery, app)
        span = tracer.get_tracer.return_value.start_span.return_value
        recovery.tables = {}
        recovery._resume_streams = AsyncMock()

        await recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        recovery.on_recovery_completed.assert_not_called()
        assert not recovery.in_recovery
        span.finish.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery(self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        consumer = self._mock_consumer(
            app,
            highwaters=[{TP1: 11}, {TP2: 6}],
            earliest_offsets=[{TP1: 0}, {TP2: 2}],
        )
        app._producer = Mock(name='producer', flush=AsyncMock())
        recovery.active_tps = {TP1}
        recovery.standby_tps = {TP2}
        recovery.active_offsets[TP1] = 5
        recovery.standby_offsets[TP2] = 1

        await recovery._restart_recovery(recovery)

        app._producer.flush.assert_called_once_with()
        assert recovery.active_highwaters == Counter({TP1: 10})
        assert recovery.active_offsets == Counter({TP1: 5})
        assert recovery.standby_highwaters == Counter({TP2: 5})
        assert recovery.standby_offsets == Counter({TP2: 1})
        assert consumer.seek_wait.call_args_list == [
            call({TP1: 5}),
            call({TP2: 1}),
        ]
        # actives are resumed to recover, then paused again,
        # and standbys are resumed to keep them up to date.
        assert consumer.resume_partitions.call_args_list == [
            call({TP1}),
            call({TP2}),
        ]
        consumer.pause_partitions.assert_called_once_with({TP1})
        app._fetcher.maybe_start.assert_called_once_with()
        recovery.on_recovery_completed.assert_called_once_with()
        assert recovery.standbys_pending
        assert not recovery.in_recovery
        assert recovery.wait_for_stopped.call_count == 2

    @pytest.mark.asyncio
    async def test__restart_recovery__no_recovery_needed(
            self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        consumer = self._mock_consumer(
            app,
            highwaters=[{TP1: 1}],
            earliest_offsets=[{TP1: 1}, {}],
        )
        recovery.active_tps = {TP1}
        recovery.active_offsets[TP1] = 0

        await recovery._restart_recovery(recovery)

        assert not recovery.need_recovery()
        consumer.resume_flow.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        consumer.resume_partitions.assert_not_called()
        consumer.pause_partitions.assert_not_called()
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__active_offset_too_high(
            self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        self._mock_consumer(
            app,
            highwaters=[{TP1: 6}],
            earliest_offsets=[{TP1: 0}],
        )
        recovery.active_tps = {TP1}
        recovery.active_offsets[TP1] = 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

    @pytest.mark.asyncio
    async def test__restart_recovery__standby_offset_too_high(
            self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        self._mock_consumer(
            app,
            highwaters=[{TP1: 11}, {TP2: 6}],
            earliest_offsets=[{TP1: 0}, {TP2: 11}],
        )
        recovery.active_tps = {TP1}
        recovery.standby_tps = {TP2}
        recovery.active_offsets[TP1] = 5
        recovery.standby_offsets[TP2] = 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__rebalance_again(
            self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery, raises=RebalanceAgain())
        self._mock_consumer(app)
        tracer = self._mock_tracer(recovery, app)
        span = tracer.get_tracer.return_value.start_span.return_value

        await recovery._restart_recovery(recovery)

        tracer.get_tracer.return_value.start_span.assert_called_once_with(
            'recovery-thread', child_of=recovery._recovery_span)
        # the spans are finished with the error
        span.__exit__.assert_called_once()
        # loop restarted, then service stopped
        assert recovery.wait_for_stopped.call_count == 2
        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__service_stopped(self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery, raises=ServiceStopped())
        self._mock_consumer(app)
        tracer = self._mock_tracer(recovery, app)
        span = tracer.get_tracer.return_value.start_span.return_value
        recovery.wait_for_stopped = AsyncMock(return_value=False)

        await recovery._restart_recovery(recovery)

        # breaks out of the loop, so only waited for recovery start once.
        assert recovery.wait_for_stopped.call_count == 1
        recovery.on_recovery_completed.assert_not_called()
        assert not recovery.in_recovery
        span.__exit__.assert_called_once()

    @pytest.mark.asyncio
    async def test__restart_recovery__raises(self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery, raises=RuntimeError('foo'))
        self._mock_consumer(app)
        tracer = self._mock_tracer(recovery, app)
        span = tracer.get_tracer.return_value.start_span.return_value

        with pytest.raises(RuntimeError):
            await recovery._restart_recovery(recovery)

        span.__exit__.assert_called_once()

    @pytest.mark.asyncio
    async def test__restart_recovery__rebalance_while_reading_actives(
            self, *, recovery, app):
        # NOTE: an error (including RebalanceAgain) raised while waiting
        # for the actives to be up to date is swallowed, so recovery
        # completes as if all changelogs were read (suspected bug).
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(
            recovery,
            raises=RebalanceAgain(),
            raises_for=recovery.signal_recovery_end,
        )
        self._mock_consumer(
            app,
            highwaters=[{TP1: 11}],
            earliest_offsets=[{TP1: 0}, {}],
        )
        recovery._actives_span = MagicMock(name='actives_span')
        actives_span = recovery._actives_span
        recovery.active_tps = {TP1}
        recovery.active_offsets[TP1] = 5

        await recovery._restart_recovery(recovery)

        actives_span.__exit__.assert_called_once()
        assert recovery._actives_span is None
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing(self, *, recovery, app):
        self._setup_restart_recovery(recovery, app)
        self._mock_wait(recovery)
        self._mock_consumer(
            app,
            highwaters=[{TP1: 11}, {TP2: 6}],
            earliest_offsets=[{TP1: 0}, {TP2: 2}],
        )
        recovery.active_tps = {TP1}
        recovery.standby_tps = {TP2}
        recovery.active_offsets[TP1] = 5
        recovery.standby_offsets[TP2] = 1
        recovery._recovery_span = MagicMock(name='recovery_span')
        tracer = app.tracer = Mock(name='tracer')
        start_span = tracer.get_tracer.return_value.start_span
        start_span.return_value = MagicMock(name='span')

        await recovery._restart_recovery(recovery)

        started = [c[0][0] for c in start_span.call_args_list if c[0]]
        assert 'recovery-thread' in started
        assert 'recovery-actives' in started
        assert 'recovery-standbys' in started
        assert recovery._actives_span is None
        recovery.on_recovery_completed.assert_called_once_with()

    #
    # _slurp_changelogs
    #

    def _new_event(self, tp, offset):
        return Mock(
            name=f'event-{tp.topic}-{tp.partition}-{offset}',
            message=Mock(tp=tp, offset=offset),
        )

    def _new_table(self, *, recovery_buffer_size=1000,
                   standby_buffer_size=1000):
        return Mock(
            name='table',
            on_changelog_event=AsyncMock(),
            recovery_buffer_size=recovery_buffer_size,
            standby_buffer_size=standby_buffer_size,
        )

    def _mock_changelog_queue(self, recovery, events):
        pending = deque(events)

        async def get():
            if pending:
                event = pending.popleft()
                if event is TIMEOUT:
                    raise asyncio.TimeoutError()
                return event
            # no more events: stop the service and end the loop.
            recovery._stopped.set()
            raise asyncio.TimeoutError()

        queue = Mock(name='changelog_queue', get=AsyncMock(side_effect=get))
        recovery.tables.changelog_queue = queue
        return queue

    @pytest.mark.asyncio
    async def test__slurp_changelogs__active(self, *, recovery):
        table = self._new_table(recovery_buffer_size=2)
        recovery._set_recovery_ended()
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = None
        events = [self._new_event(TP1, 3), self._new_event(TP1, 4)]
        self._mock_changelog_queue(recovery, events)

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 4
        assert recovery.buffer_sizes[TP1] == 2
        assert table.on_changelog_event.call_args_list == [
            call(events[0]), call(events[1]),
        ]
        # buffer filled up, so it was applied and cleared.
        table.apply_changelog_batch.assert_called_once_with([])
        assert recovery.buffers[table] == []
        assert recovery._last_flush_at is not None
        assert TP1 in recovery._active_events_received_at
        # one sample: the first event has nothing to compare to.
        assert len(recovery._processing_times) == 1

    @pytest.mark.asyncio
    async def test__slurp_changelogs__buffer_not_full(self, *, recovery):
        table = self._new_table(recovery_buffer_size=1000)
        recovery._set_recovery_ended()
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        event = self._new_event(TP1, 3)
        self._mock_changelog_queue(recovery, [event])

        await recovery._slurp_changelogs(recovery)

        table.apply_changelog_batch.assert_not_called()
        assert recovery.buffers[table] == [event]
        assert recovery._last_flush_at is None

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standby(self, *, recovery):
        table = self._new_table(standby_buffer_size=1000)
        recovery._set_recovery_ended()
        recovery.standby_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        events = [self._new_event(TP1, 3), self._new_event(TP1, 10)]
        self._mock_changelog_queue(recovery, events)

        with patch('faust.tables.recovery.monotonic') as monotonic:
            monotonic.side_effect = [float(i) for i in range(1, 100)]
            await recovery._slurp_changelogs(recovery)

        assert recovery.standby_offsets[TP1] == 10
        assert recovery.buffer_sizes[TP1] == 1000
        assert recovery.buffers[table] == events
        assert not recovery.active_offsets
        # NOTE: the received timestamp for standbys is only updated when
        # the buffer size is first calculated (suspected bug), so it stays
        # at the timestamp of the very first event.
        assert recovery._standby_events_received_at[TP1] == 1.0
        # no processing time samples are collected for standbys.
        assert not recovery._processing_times

    @pytest.mark.asyncio
    async def test__slurp_changelogs__unknown_tp(self, *, recovery):
        recovery._set_recovery_ended()
        recovery.active_tps = {TP1}
        recovery.standby_tps = {TP2}
        self._mock_changelog_queue(recovery, [self._new_event(TP3, 3)])

        await recovery._slurp_changelogs(recovery)

        assert not recovery.buffers
        assert TP3 not in recovery.active_offsets
        assert TP3 not in recovery.standby_offsets

    @pytest.mark.asyncio
    async def test__slurp_changelogs__old_offset(self, *, recovery):
        table = self._new_table()
        recovery._set_recovery_ended()
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 10
        self._mock_changelog_queue(recovery, [self._new_event(TP1, 5)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 10
        table.on_changelog_event.assert_not_called()
        assert not recovery.buffers[table]
        # the event was still counted as received for the partition.
        assert TP1 in recovery._active_events_received_at

    @pytest.mark.asyncio
    async def test__slurp_changelogs__processing_times_max_samples(
            self, *, recovery):
        table = self._new_table()
        recovery._set_recovery_ended()
        recovery.num_samples_required_for_estimate = 2
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        self._mock_changelog_queue(recovery, [
            self._new_event(TP1, i) for i in range(5)
        ])

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 4
        assert len(recovery._processing_times) == 2

    @pytest.mark.asyncio
    async def test__slurp_changelogs__signals_recovery_end(self, *, recovery):
        table = self._new_table()
        recovery._set_recovery_started()
        recovery.in_recovery = True
        recovery._actives_span = Mock(name='actives_span')
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 2
        recovery.active_highwaters[TP1] = 3
        recovery.signal_recovery_end.clear()
        self._mock_changelog_queue(recovery, [self._new_event(TP1, 3)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery
        recovery._actives_span.set_tag.assert_called_once_with(
            'Actives-Ready', True)
        # buffers are flushed when recovery ends
        table.apply_changelog_batch.assert_called_once()
        assert recovery.buffers[table] == []

    @pytest.mark.asyncio
    async def test__slurp_changelogs__timeout_signals_recovery_end(
            self, *, recovery):
        recovery._set_recovery_started()
        recovery.in_recovery = True
        recovery.signal_recovery_end.clear()
        self._mock_changelog_queue(recovery, [TIMEOUT])

        await recovery._slurp_changelogs(recovery)

        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test__slurp_changelogs__still_recovering(self, *, recovery):
        table = self._new_table()
        recovery._set_recovery_started()
        recovery.in_recovery = True
        recovery.active_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 2
        recovery.active_highwaters[TP1] = 30
        recovery.signal_recovery_end.clear()
        self._mock_changelog_queue(recovery, [self._new_event(TP1, 3)])

        await recovery._slurp_changelogs(recovery)

        assert not recovery.signal_recovery_end.is_set()
        assert recovery.in_recovery

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standbys_ready(
            self, *, recovery, tables):
        table = self._new_table()
        recovery._set_recovery_ended()
        recovery.standbys_pending = True
        recovery._standbys_span = Mock(name='standbys_span')
        recovery.standby_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.standby_offsets[TP1] = 2
        recovery.standby_highwaters[TP1] = 3
        self._mock_changelog_queue(recovery, [self._new_event(TP1, 3)])

        await recovery._slurp_changelogs(recovery)

        tables.on_standbys_ready.assert_called_once_with()
        assert recovery._standbys_span is None

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standbys_not_ready(
            self, *, recovery, tables):
        table = self._new_table()
        recovery._set_recovery_ended()
        recovery.standbys_pending = True
        recovery.standby_tps = {TP1}
        recovery.tp_to_table[TP1] = table
        recovery.standby_offsets[TP1] = 2
        recovery.standby_highwaters[TP1] = 300
        self._mock_changelog_queue(recovery, [self._new_event(TP1, 3)])

        await recovery._slurp_changelogs(recovery)

        tables.on_standbys_ready.assert_not_called()

    #
    # _publish_stats
    #

    def _itertimer_values(self, values):
        async def on_itertimer(*args, **kwargs):
            for value in values:
                yield value
        return on_itertimer

    async def _publish_stats(self, recovery, values=(1.0,)):
        recovery.sleep = AsyncMock()
        recovery.log = Mock(name='log')
        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = self._itertimer_values(values)
            await recovery._publish_stats(recovery)

    @pytest.mark.asyncio
    async def test__publish_stats__not_in_recovery(self, *, recovery):
        recovery.in_recovery = False
        await self._publish_stats(recovery)
        recovery.log.info.assert_not_called()
        recovery.log.error.assert_not_called()

    @pytest.mark.asyncio
    async def test__publish_stats__with_estimate(self, *, recovery):
        recovery.in_recovery = True
        recovery.num_samples_required_for_estimate = 2
        recovery._processing_times.extend([1.0, 1.0])
        recovery.active_highwaters.update({TP1: 30})
        recovery.active_offsets.update({TP1: 10})

        await self._publish_stats(recovery)

        recovery.log.info.assert_called_once()
        assert 'estimated time remaining' in recovery.log.info.call_args[0][0]

    @pytest.mark.asyncio
    async def test__publish_stats__verifies_remaining(self, *, recovery):
        recovery.in_recovery = True
        recovery.active_highwaters.update({TP1: 30})
        recovery.active_offsets.update({TP1: 10})
        recovery._verify_remaining = AsyncMock()

        await self._publish_stats(recovery)

        recovery._verify_remaining.assert_called_once_with(
            ANY, {TP1: (30, 10, 20)})

    @pytest.mark.asyncio
    async def test__publish_stats__no_started_at(self, *, recovery):
        recovery.in_recovery = True
        recovery._recovery_started_at = None

        await self._publish_stats(recovery)

        recovery.log.error.assert_called_once()
        assert 'missing' in recovery.log.error.call_args[0][0]

    @pytest.mark.asyncio
    async def test__publish_stats__stuck_in_recovery(self, *, recovery):
        recovery.in_recovery = True
        with patch('faust.tables.recovery.monotonic') as monotonic:
            monotonic.return_value = 1000.0
            recovery._recovery_started_at = 900.0
            await self._publish_stats(recovery)

        recovery.log.error.assert_called_once()
        assert 'no remaining offsets' in recovery.log.error.call_args[0][0]

    @pytest.mark.asyncio
    async def test__publish_stats__recently_started(self, *, recovery):
        recovery.in_recovery = True
        with patch('faust.tables.recovery.monotonic') as monotonic:
            monotonic.return_value = 1000.0
            recovery._recovery_started_at = 999.0
            await self._publish_stats(recovery)

        recovery.log.error.assert_not_called()

    #
    # _verify_remaining
    #

    @pytest.fixture()
    def stats(self):
        return {TP1: (30, 10, 20)}

    @pytest.mark.asyncio
    async def test__verify_remaining__no_started_at(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery._recovery_started_at = None

        await recovery._verify_remaining(1000.0, stats)

        app.consumer.verify_recovery_event_path.assert_not_called()
        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__no_flush_since_started(
            self, *, recovery, app, stats):
        consumer = app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = None
        recovery._active_events_received_at[TP1] = 1500.0

        await recovery._verify_remaining(1500.0, stats)

        consumer.verify_recovery_event_path.assert_called_once_with(
            1500.0, TP1)
        assert recovery.log.warning.call_count == 1
        assert 'not flushed buffers since' in (
            recovery.log.warning.call_args[0][0])

    @pytest.mark.asyncio
    async def test__verify_remaining__no_flush_recently(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0
        recovery._active_events_received_at[TP1] = 1500.0

        await recovery._verify_remaining(1500.0, stats)

        assert 'not flushed buffers in the last' in (
            recovery.log.warning.call_args[0][0])

    @pytest.mark.asyncio
    async def test__verify_remaining__flushed_recently(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1010.0
        recovery._active_events_received_at[TP1] = 1010.0

        await recovery._verify_remaining(1011.0, stats)

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__no_event_received(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0

        await recovery._verify_remaining(1031.0, stats)

        warnings = [c[0][0] for c in recovery.log.warning.call_args_list]
        assert any('No event received for active tp' in w and
                   'since recovery' in w for w in warnings)

    @pytest.mark.asyncio
    async def test__verify_remaining__no_event_received__too_early(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0

        await recovery._verify_remaining(1010.0, stats)

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__no_recent_event(
            self, *, recovery, app, stats):
        app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0
        recovery._active_events_received_at[TP1] = 1000.0

        await recovery._verify_remaining(1031.0, stats)

        warnings = [c[0][0] for c in recovery.log.warning.call_args_list]
        assert any('in the last' in w and 'active tp' in w for w in warnings)

    @pytest.mark.asyncio
    async def test__verify_remaining__should_stop(
            self, *, recovery, app, stats):
        consumer = app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = True
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0
        recovery._stopped.set()

        await recovery._verify_remaining(1031.0, stats)

        consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__not_in_recovery(
            self, *, recovery, app, stats):
        consumer = app.consumer = Mock(name='consumer')
        recovery.log = Mock(name='log')
        recovery.sleep = AsyncMock()
        recovery.in_recovery = False
        recovery._recovery_started_at = 1000.0
        recovery._last_flush_at = 1000.0

        await recovery._verify_remaining(1031.0, stats)

        consumer.verify_recovery_event_path.assert_not_called()

    def test__is_changelog_tp(self, *, recovery, tables):
        tables.changelog_topics = {TP1.topic}
        assert recovery._is_changelog_tp(TP1)


@pytest.mark.parametrize('highwaters,offsets,needs_recovery,total,remaining', [
    ({TP1: 0, TP2: -1}, {TP1: -1, TP2: -1}, True, 1, {TP1: 1, TP2: 0}),
    ({TP1: -1, TP2: -1}, {TP1: -1, TP2: -1}, False, 0, {TP1: 0, TP2: 0}),
    ({TP1: 100, TP2: -1}, {TP1: -1, TP2: -1}, True, 101, {TP1: 101, TP2: 0}),
])
def test_recovery_from_offset_0(
        highwaters, offsets, needs_recovery, total, remaining, *,
        recovery):
    recovery.active_highwaters.update(highwaters)
    recovery.active_offsets.update(offsets)

    if needs_recovery:
        assert recovery.need_recovery()
    else:
        assert not recovery.need_recovery()
    assert recovery.active_remaining_total() == total
    if remaining:
        assert recovery.active_remaining() == remaining
