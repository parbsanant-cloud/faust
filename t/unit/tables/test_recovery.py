import asyncio
from collections import Counter
from time import monotonic
import pytest
from faust.exceptions import ConsistencyError
from faust.tables.recovery import (
    RebalanceAgain,
    Recovery,
    RecoveryStats,
    ServiceStopped,
)
from faust.types import TP
from mode.utils.mocks import AsyncMock, MagicMock, Mock, call, patch

TP1 = TP('foo', 6)
TP2 = TP('bar', 3)
TP3 = TP('baz', 1)
TP4 = TP('xuz', 0)


def new_event(tp, offset):
    """Create changelog event mock for topic partition/offset."""
    return Mock(name=f'event-{tp.topic}-{tp.partition}-{offset}',
                message=Mock(tp=tp, offset=offset))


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
    async def test__build_offsets__no_persisted_offset(self, *, recovery):
        tps = {TP1}
        dest = Counter()
        dest[TP1] = None
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(return_value={TP1: 10}),
        )
        await recovery._build_offsets(consumer, tps, dest, 'title')
        # nothing persisted, so we start from the earliest offset - 1.
        assert dest == Counter({TP1: 9})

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

    def test__is_changelog_tp(self, *, recovery, tables):
        tables.changelog_topics = {TP1.topic}
        assert recovery._is_changelog_tp(TP1)

    def test__is_changelog_tp__not_changelog(self, *, recovery, tables):
        tables.changelog_topics = {TP1.topic}
        assert not recovery._is_changelog_tp(TP2)

    def test_signals_are_memoized(self, *, recovery):
        assert recovery.signal_recovery_start is recovery.signal_recovery_start
        assert recovery.signal_recovery_end is recovery.signal_recovery_end
        assert recovery.signal_recovery_reset is recovery.signal_recovery_reset

    def test__add__no_persisted_offset(self, *, recovery, table):
        table.persisted_offset.return_value = None
        recovery.add_active(table, TP1)
        assert recovery.active_offsets[TP1] is None
        assert recovery.active_tps == {TP1}

    def test__add__persisted_offset(self, *, recovery, table):
        table.persisted_offset.return_value = 3003
        recovery.add_standby(table, TP2)
        assert recovery.standby_offsets[TP2] == 3003

    def test_revoke__removes_highwaters(self, *, recovery):
        recovery.active_offsets[TP1] = 1
        recovery.active_highwaters[TP1] = 2
        recovery.standby_offsets[TP2] = 3
        recovery.standby_highwaters[TP2] = 4

        recovery.revoke(TP1)
        recovery.revoke(TP2)
        recovery.revoke(TP3)  # unknown tp does not raise

        assert not recovery.active_offsets
        assert not recovery.active_highwaters
        assert not recovery.standby_offsets
        assert not recovery.standby_highwaters

    # -- on_rebalance

    @pytest.mark.asyncio
    async def test_on_rebalance__unknown_changelog_topics_ignored(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = {TP1}
        app.assignor.assigned_actives.return_value = {TP2}
        tables._changelogs = {}

        await recovery.on_rebalance({TP1, TP2}, set(), {TP1, TP2})

        assert not recovery.standby_tps
        assert not recovery.active_tps
        assert recovery.signal_recovery_start.is_set()

    @pytest.mark.asyncio
    async def test_on_rebalance__forgets_offsets_for_unassigned(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = {TP2}
        table = Mock(name='table2')
        table.persisted_offset.return_value = 30
        tables._changelogs = {TP2.topic: table}
        # TP1 is no longer assigned as active, and was never revoked.
        recovery.active_offsets[TP1] = 10

        await recovery.on_rebalance({TP2}, set(), {TP2})

        assert TP1 not in recovery.active_offsets
        assert recovery.active_offsets[TP2] == 30

    @pytest.mark.asyncio
    async def test_on_rebalance__starts_tracing_span(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = set()
        tables._changelogs = {}
        span = MagicMock(name='span')
        app.tracer = Mock(get_tracer=Mock(
            return_value=Mock(start_span=Mock(return_value=span))))
        app._rebalancing_span = MagicMock(name='rebalancing_span')

        await recovery.on_rebalance(set(), set(), set())

        assert recovery._recovery_span is span
        span.set_tag.assert_has_calls([
            call('faust_app', app.conf.name),
            call('faust_id', app.conf.id),
        ])

    # -- _restart_recovery

    def _prepare_restart_recovery(self, recovery, app, *, iterations=1):
        recovery.recovery_delay = 0.0
        app.tracer = None
        app._producer = Mock(flush=AsyncMock())
        app._fetcher = Mock(maybe_start=AsyncMock())
        app.flow_control = Mock(name='flow_control')

        async def highwaters(*tps):
            return {tp: 11 for tp in tps}

        async def earliest_offsets(*tps):
            return {tp: 0 for tp in tps}

        consumer = app.consumer = Mock(
            name='consumer',
            highwaters=AsyncMock(side_effect=highwaters),
            earliest_offsets=AsyncMock(side_effect=earliest_offsets),
            seek_wait=AsyncMock(),
        )
        recovery._resume_streams = AsyncMock()
        recovery.on_recovery_completed = AsyncMock()

        async def _wait(arg, **kwargs):
            # execute the real coroutines, but never block on events.
            if asyncio.iscoroutine(arg):
                await arg
        recovery._wait = AsyncMock(side_effect=_wait)

        remaining_iterations = [iterations]

        async def wait_for_stopped(*args, **kwargs):
            remaining_iterations[0] -= 1
            if remaining_iterations[0] <= 0:
                # exit the while loop after this iteration.
                recovery._stopped.set()
            return False
        recovery.wait_for_stopped = AsyncMock(side_effect=wait_for_stopped)
        return consumer

    @pytest.mark.asyncio
    async def test__restart_recovery__service_stopped_while_waiting(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.wait_for_stopped = AsyncMock(return_value=True)
        recovery.signal_recovery_start.set()

        await recovery._restart_recovery(recovery)

        assert not recovery.signal_recovery_start.is_set()
        assert not recovery.in_recovery
        recovery._resume_streams.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__no_tables(self, *, recovery, app):
        consumer = self._prepare_restart_recovery(recovery, app)
        recovery.tables = {}

        await recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        consumer.highwaters.assert_not_called()
        recovery.on_recovery_completed.assert_not_called()
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test__restart_recovery__sleeps_recovery_delay(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.recovery_delay = 30.0
        recovery.tables = {}

        with patch('faust.tables.recovery.asyncio.sleep',
                   AsyncMock()) as sleep:
            await recovery._restart_recovery(recovery)

        sleep.assert_called_once_with(30.0)

    @pytest.mark.asyncio
    async def test__restart_recovery__actives(self, *, recovery, app):
        consumer = self._prepare_restart_recovery(recovery, app)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 5
        recovery.buffers[Mock(name='table')] = []

        await recovery._restart_recovery(recovery)

        # highwater is highwater - 1, offset is max(persisted, earliest - 1)
        assert recovery.active_highwaters == Counter({TP1: 10})
        assert recovery.active_offsets == Counter({TP1: 5})
        consumer.seek_wait.assert_called_once_with({TP1: 5})

        # recovery was needed: partitions resumed, then paused again.
        consumer.resume_partitions.assert_called_once_with(recovery.active_tps)
        consumer.pause_partitions.assert_called_once_with(recovery.active_tps)
        app._fetcher.maybe_start.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        app._producer.flush.assert_called_once_with()

        recovery.on_recovery_completed.assert_called_once_with()
        assert recovery.standbys_pending
        assert not recovery.in_recovery
        assert recovery._recovery_ended_at is not None

    @pytest.mark.asyncio
    async def test__restart_recovery__no_recovery_needed(
            self, *, recovery, app):
        consumer = self._prepare_restart_recovery(recovery, app)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 10  # already at highwater

        await recovery._restart_recovery(recovery)

        assert not recovery.need_recovery()
        consumer.resume_flow.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        consumer.pause_partitions.assert_not_called()
        app._fetcher.maybe_start.assert_not_called()
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__standbys_only(self, *, recovery, app):
        consumer = self._prepare_restart_recovery(recovery, app)
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 3

        await recovery._restart_recovery(recovery)

        assert recovery.standby_highwaters == Counter({TP2: 10})
        assert call({TP2: 3}) in consumer.seek_wait.call_args_list
        consumer.resume_partitions.assert_called_once_with(
            recovery.standby_tps)
        consumer.pause_partitions.assert_not_called()
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__active_offset_ahead_of_highwater(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 1000  # highwater will be 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__standby_offset_ahead_of_highwater(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 1000  # highwater will be 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test__restart_recovery__rebalance_again(self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app, iterations=2)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 5
        calls = [0]

        async def _wait(arg, **kwargs):
            calls[0] += 1
            if calls[0] == 1:
                if asyncio.iscoroutine(arg):
                    arg.close()
                raise RebalanceAgain()
            if asyncio.iscoroutine(arg):
                await arg
        recovery._wait = AsyncMock(side_effect=_wait)

        await recovery._restart_recovery(recovery)

        # the loop continued and started a second recovery round.
        assert calls[0] > 1
        assert recovery.wait_for_stopped.call_count == 2
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test__restart_recovery__service_stopped(self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app, iterations=2)
        recovery._wait = AsyncMock(side_effect=ServiceStopped())

        await recovery._restart_recovery(recovery)

        # loop was broken out of, so we never waited for a second recovery.
        assert recovery.wait_for_stopped.call_count == 1
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test__restart_recovery__unexpected_error_reraised(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery._wait = AsyncMock(side_effect=KeyError('foo'))

        with pytest.raises(KeyError):
            await recovery._restart_recovery(recovery)

    @pytest.mark.asyncio
    async def test__restart_recovery__no_producer(self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        app._producer = None
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 5

        await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__error_while_waiting_for_actives(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 5
        actives_span = MagicMock(name='actives_span')

        async def _wait(arg, **kwargs):
            if arg is recovery.signal_recovery_end:
                recovery._actives_span = actives_span
                raise RebalanceAgain()
            if asyncio.iscoroutine(arg):
                await arg
        recovery._wait = AsyncMock(side_effect=_wait)

        await recovery._restart_recovery(recovery)

        # NOTE: errors raised while waiting for actives to be up to date
        # are only used to mark the span as failed - recovery then
        # continues as if it had completed successfully.
        assert actives_span.__exit__.called
        assert recovery._actives_span is None
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing__service_stopped(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        spans = []

        def start_span(*args, **kwargs):
            span = MagicMock(name=f'span{len(spans)}')
            spans.append(span)
            return span
        app.tracer = Mock(get_tracer=Mock(
            return_value=MagicMock(start_span=start_span)))
        recovery._recovery_span = MagicMock(name='recovery-span')
        recovery._wait = AsyncMock(side_effect=ServiceStopped())

        await recovery._restart_recovery(recovery)

        assert len(spans) == 1
        # spans are exited with the error that ended recovery.
        assert spans[0].__exit__.called
        assert recovery._recovery_span.__exit__.called

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing__rebalance_again(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app, iterations=2)
        span = MagicMock(name='span')
        app.tracer = Mock(get_tracer=Mock(
            return_value=MagicMock(start_span=Mock(return_value=span))))
        recovery._recovery_span = MagicMock(name='recovery-span')
        recovery._wait = AsyncMock(side_effect=RebalanceAgain())

        await recovery._restart_recovery(recovery)

        assert recovery.wait_for_stopped.call_count == 2
        assert span.__exit__.called

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing__unexpected_error(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        span = MagicMock(name='span')
        app.tracer = Mock(get_tracer=Mock(
            return_value=MagicMock(start_span=Mock(return_value=span))))
        recovery._recovery_span = MagicMock(name='recovery-span')
        recovery._wait = AsyncMock(side_effect=KeyError('foo'))

        with pytest.raises(KeyError):
            await recovery._restart_recovery(recovery)

        assert span.__exit__.called
        assert recovery._recovery_span.__exit__.called

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing__no_tables(
            self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        recovery.tables = {}
        span = MagicMock(name='span')
        app.tracer = Mock(get_tracer=Mock(
            return_value=MagicMock(start_span=Mock(return_value=span))))
        recovery._recovery_span = MagicMock(name='recovery-span')

        await recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        span.finish.assert_called_once_with()
        recovery._recovery_span.finish.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__restart_recovery__tracing(self, *, recovery, app):
        self._prepare_restart_recovery(recovery, app)
        spans = []

        def start_span(*args, **kwargs):
            span = MagicMock(name=f'span{len(spans)}')
            spans.append(span)
            return span
        app.tracer = Mock(get_tracer=Mock(
            return_value=MagicMock(start_span=start_span)))
        recovery._recovery_span = MagicMock(name='recovery-span')
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 5
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 3

        await recovery._restart_recovery(recovery)

        # spans: recovery-thread, recovery-actives, recovery-standbys
        assert len(spans) == 3
        thread_span, actives_span, standbys_span = spans
        thread_span.set_tag.assert_has_calls([
            call('Recovery-Completed', True)])
        thread_span.finish.assert_called_once_with()
        actives_span.finish.assert_called_once_with()
        recovery._recovery_span.finish.assert_called_once_with()
        assert recovery._actives_span is None

    # -- _slurp_changelogs

    def _setup_changelog_queue(self, recovery, tables, events):
        pending = list(events)

        async def get():
            event = pending.pop(0)
            if not pending:
                recovery._stopped.set()
            return event
        tables.changelog_queue = Mock(name='changelog_queue', get=get)

    def _init_processing_state(self, recovery):
        # Recovery._last_active_event_processed_at is only initialized by
        # _set_recovery_started/_set_recovery_ended (see
        # test__slurp_changelogs__last_processed_at_uninitialized).
        recovery._set_recovery_ended()

    def _tracking_table(self, name='table', buffer_size=100):
        applied = []
        table = Mock(
            name=name,
            on_changelog_event=AsyncMock(),
            recovery_buffer_size=buffer_size,
            standby_buffer_size=buffer_size,
        )
        table.apply_changelog_batch = Mock(
            side_effect=lambda buf: applied.append(list(buf)))
        return table, applied

    @pytest.mark.asyncio
    async def test__slurp_changelogs__active(self, *, recovery, tables):
        table, applied = self._tracking_table(buffer_size=2)
        self._init_processing_state(recovery)
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 3
        e1, e2, e3 = new_event(TP1, 4), new_event(TP1, 2), new_event(TP1, 5)
        self._setup_changelog_queue(recovery, tables, [e1, e2, e3])

        await recovery._slurp_changelogs(recovery)

        # e2 has an offset we have already seen and must be skipped.
        assert recovery.active_offsets[TP1] == 5
        assert table.on_changelog_event.call_count == 2
        # buffer applied and cleared when reaching recovery_buffer_size.
        assert applied == [[e1, e3]]
        assert recovery.buffers[table] == []
        assert recovery.buffer_sizes[TP1] == 2
        assert recovery._last_flush_at is not None
        assert TP1 in recovery._active_events_received_at

    @pytest.mark.asyncio
    async def test__slurp_changelogs__active__buffer_not_full(
            self, *, recovery, tables):
        table, applied = self._tracking_table(buffer_size=10)
        self._init_processing_state(recovery)
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = None
        e1, e2 = new_event(TP1, 0), new_event(TP1, 1)
        self._setup_changelog_queue(recovery, tables, [e1, e2])

        await recovery._slurp_changelogs(recovery)

        # None offset means we have never seen an offset for this tp.
        assert recovery.active_offsets[TP1] == 1
        assert applied == []
        assert recovery.buffers[table] == [e1, e2]

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standby(self, *, recovery, tables):
        table, applied = self._tracking_table(buffer_size=1)
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 5
        recovery.standbys_pending = True
        recovery._standbys_span = MagicMock(name='standbys_span')
        self._setup_changelog_queue(
            recovery, tables, [new_event(TP2, 3), new_event(TP2, 5)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.standby_offsets[TP2] == 5
        assert recovery.buffer_sizes[TP2] == 1
        assert len(applied) == 2
        # standbys caught up with the highwater.
        assert not recovery.standby_remaining_total()
        tables.on_standbys_ready.assert_called_with()
        assert recovery._standbys_span is None

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standby__no_span(
            self, *, recovery, tables):
        table, applied = self._tracking_table()
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 5
        recovery.standbys_pending = True
        recovery._standbys_span = None
        self._setup_changelog_queue(recovery, tables, [new_event(TP2, 5)])

        await recovery._slurp_changelogs(recovery)

        tables.on_standbys_ready.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__slurp_changelogs__standby_still_behind(
            self, *, recovery, tables):
        table, applied = self._tracking_table()
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 10
        recovery.standbys_pending = True
        self._setup_changelog_queue(recovery, tables, [new_event(TP2, 3)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.standby_remaining_total() == 7
        tables.on_standbys_ready.assert_not_called()

    @pytest.mark.asyncio
    async def test__slurp_changelogs__unassigned_tp_ignored(
            self, *, recovery, tables):
        table, applied = self._tracking_table()
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        self._setup_changelog_queue(recovery, tables, [new_event(TP4, 1)])

        await recovery._slurp_changelogs(recovery)

        assert TP4 not in recovery.active_offsets
        assert TP4 not in recovery.standby_offsets
        assert not recovery.buffers
        table.on_changelog_event.assert_not_called()

    @pytest.mark.asyncio
    async def test__slurp_changelogs__signals_recovery_end(
            self, *, recovery, tables):
        table, applied = self._tracking_table(buffer_size=100)
        self._init_processing_state(recovery)
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 0
        recovery.active_highwaters[TP1] = 5
        recovery.in_recovery = True
        recovery._actives_span = Mock(name='actives_span')
        event = new_event(TP1, 5)
        self._setup_changelog_queue(recovery, tables, [event])

        await recovery._slurp_changelogs(recovery)

        # buffers flushed even though buffer size was not reached.
        assert applied == [[event]]
        assert recovery.buffers[table] == []
        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery
        recovery._actives_span.set_tag.assert_called_once_with(
            'Actives-Ready', True)

    @pytest.mark.asyncio
    async def test__slurp_changelogs__timeout(self, *, recovery, tables):
        recovery.in_recovery = True
        recovery.active_highwaters[TP1] = 10
        recovery.active_offsets[TP1] = 10
        recovery.flush_buffers = Mock()
        calls = [0]

        async def get():
            calls[0] += 1
            if calls[0] > 1:
                recovery._stopped.set()
            raise asyncio.TimeoutError()
        tables.changelog_queue = Mock(name='changelog_queue', get=get)

        await recovery._slurp_changelogs(recovery)

        # first timeout signalled recovery end, second one exited the loop.
        assert calls[0] == 2
        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery
        recovery.flush_buffers.assert_called_once_with()

    @pytest.mark.asyncio
    async def test__slurp_changelogs__timeout_when_stopped(
            self, *, recovery, tables):
        recovery.in_recovery = True
        recovery._stopped.set()
        recovery.flush_buffers = Mock()

        async def get():
            raise asyncio.TimeoutError()
        tables.changelog_queue = Mock(name='changelog_queue', get=get)
        # while loop is never entered as the service is stopped.
        await recovery._slurp_changelogs(recovery)

        assert not recovery.signal_recovery_end.is_set()
        recovery.flush_buffers.assert_not_called()

    @pytest.mark.asyncio
    async def test__slurp_changelogs__tracks_processing_times(
            self, *, recovery, tables):
        table, applied = self._tracking_table()
        self._init_processing_state(recovery)
        recovery.num_samples_required_for_estimate = 2
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = -1
        self._setup_changelog_queue(recovery, tables, [
            new_event(TP1, offset) for offset in range(4)
        ])

        await recovery._slurp_changelogs(recovery)

        # first event has no previous event to compare with, and the
        # deque is trimmed to num_samples_required_for_estimate.
        assert len(recovery._processing_times) == 2
        assert all(t >= 0.0 for t in recovery._processing_times)
        assert recovery._last_active_event_processed_at is not None

    @pytest.mark.xfail(
        raises=AttributeError, strict=True,
        reason='Recovery._last_active_event_processed_at is declared but '
               'never initialized in __init__, so processing an active '
               'changelog event before _set_recovery_started/'
               '_set_recovery_ended has run raises AttributeError. '
               'Left unfixed: this is a test-only change.')
    @pytest.mark.asyncio
    async def test__slurp_changelogs__last_processed_at_uninitialized(
            self, *, recovery, tables):
        table, applied = self._tracking_table()
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = -1
        self._setup_changelog_queue(recovery, tables, [new_event(TP1, 0)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 0

    # -- recovery state

    def test__set_recovery_started(self, *, recovery):
        recovery._active_events_received_at[TP1] = 300.0
        recovery._standby_events_received_at[TP2] = 300.0
        recovery._processing_times.append(0.1)
        recovery._last_active_event_processed_at = 300.0

        recovery._set_recovery_started()

        assert recovery.in_recovery
        assert recovery._recovery_started_at is not None
        assert not recovery._active_events_received_at
        assert not recovery._standby_events_received_at
        assert not recovery._processing_times
        assert recovery._last_active_event_processed_at is None

    def test__set_recovery_ended(self, *, recovery):
        recovery.in_recovery = True
        recovery._active_events_received_at[TP1] = 300.0
        recovery._standby_events_received_at[TP2] = 300.0
        recovery._processing_times.append(0.1)
        recovery._last_active_event_processed_at = 300.0

        recovery._set_recovery_ended()

        assert not recovery.in_recovery
        assert recovery._recovery_ended_at is not None
        assert not recovery._active_events_received_at
        assert not recovery._standby_events_received_at
        assert not recovery._processing_times
        assert recovery._last_active_event_processed_at is None

    def test_active_remaining_seconds__not_enough_samples(self, *, recovery):
        recovery.num_samples_required_for_estimate = 10
        recovery._processing_times.extend([0.1] * 9)
        assert recovery._estimated_active_remaining_secs(100) is None
        assert recovery.active_remaining_seconds(100) == '???'

    def test_active_remaining_seconds(self, *, recovery):
        recovery.num_samples_required_for_estimate = 10
        recovery._processing_times.extend([2.0] * 10)
        # mean (2.0) * remaining (100) + 10%
        assert recovery._estimated_active_remaining_secs(100) == pytest.approx(
            220.0)
        assert recovery.active_remaining_seconds(100) == '3.67 minutes'

    def test_active_remaining__ignores_none_offsets(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: 10})
        recovery.active_offsets[TP1] = None
        recovery.active_offsets[TP2] = 4
        assert recovery.active_remaining() == Counter({TP2: 6})
        assert recovery.active_remaining_total() == 6

    def test_standby_remaining__ignores_negative(self, *, recovery):
        # unlike active_remaining, tps with an offset/highwater of -1
        # (nothing persisted/nothing in the topic) are not included.
        recovery.standby_highwaters.update({TP1: -1, TP2: 10})
        recovery.standby_offsets.update({TP1: -1, TP2: -1})
        assert recovery.standby_remaining() == Counter()
        assert recovery.standby_remaining_total() == 0

        recovery.standby_offsets[TP2] = 4
        assert recovery.standby_remaining() == Counter({TP2: 6})
        assert recovery.standby_remaining_total() == 6

    def test_active_stats__excludes_up_to_date(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: 10})
        recovery.active_offsets.update({TP1: 10, TP2: 3})
        assert recovery.active_stats() == {
            TP2: RecoveryStats(highwater=10, offset=3, remaining=7),
        }

    def test__current_total_buffer_size(self, *, recovery):
        assert recovery._current_total_buffer_size() == 0
        recovery.buffers[Mock(name='table1')] = [Mock(), Mock()]
        recovery.buffers[Mock(name='table2')] = [Mock()]
        assert recovery._current_total_buffer_size() == 3

    # -- log tables

    def test__consolidate_table_keys(self, *, recovery):
        assert list(recovery._consolidate_table_keys([
            ['foo', '0', '1'],
            ['foo', '1', '2'],
            ['bar', '0', '3'],
            ['bar', '1', '4'],
        ])) == [
            ['foo', '0', '1'],
            ['〃', '1', '2'],
            ['bar', '0', '3'],
            ['〃', '1', '4'],
        ]

    def test__highwater_logtable(self, *, recovery):
        table = recovery._highwater_logtable(
            {TP1: 1001, TP2: 2002}, title='active')
        assert 'Highwater - Active' in table
        assert '1001' in table
        assert '2002' in table

    def test__start_offsets_logtable(self, *, recovery):
        table = recovery._start_offsets_logtable(
            {TP1: 1001}, title='standby')
        assert 'Reading Starts At - Standby' in table
        assert '1001' in table

    def test__stats_to_logtable(self, *, recovery):
        recovery.active_highwaters.update({TP1: 10, TP2: 20})
        recovery.active_offsets.update({TP1: 5, TP2: 5})
        table = recovery._stats_to_logtable(
            'Remaining for active recovery', recovery.active_stats())
        assert 'Remaining for active recovery' in table
        for expected in ('foo', 'bar', '15'):
            assert expected in table

    # -- _publish_stats

    def _mock_publish_stats(self, recovery):
        recovery.sleep = AsyncMock()
        recovery.log = Mock(name='log')
        recovery._verify_remaining = AsyncMock()

        async def on_itertimer(*args, **kwargs):
            yield 5.0
            recovery._stopped.set()
            yield 5.0
        return on_itertimer

    @pytest.mark.asyncio
    async def test__publish_stats__not_in_recovery(self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = False

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_not_called()
        recovery.log.info.assert_not_called()
        recovery.log.error.assert_not_called()

    @pytest.mark.asyncio
    async def test__publish_stats__estimate(self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = True
        recovery.num_samples_required_for_estimate = 2
        recovery._processing_times.extend([1.0, 1.0])
        recovery.active_highwaters[TP1] = 10
        recovery.active_offsets[TP1] = 4

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery.log.info.assert_called_once()
        assert recovery.log.info.call_args[0][1] == '6.60 seconds'
        recovery._verify_remaining.assert_not_called()

    @pytest.mark.asyncio
    async def test__publish_stats__no_estimate_verifies_remaining(
            self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = True
        recovery.active_highwaters[TP1] = 10
        recovery.active_offsets[TP1] = 4

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_called_once()
        assert recovery._verify_remaining.call_args[0][1] == {
            TP1: RecoveryStats(highwater=10, offset=4, remaining=6),
        }
        recovery.log.info.assert_not_called()

    @pytest.mark.asyncio
    async def test__publish_stats__no_stats__missing_started_at(
            self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = True
        recovery._recovery_started_at = None

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test__publish_stats__no_stats__stuck_in_recovery(
            self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = True
        recovery._recovery_started_at = monotonic() - 300.0

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test__publish_stats__no_stats__recently_started(
            self, *, recovery):
        on_itertimer = self._mock_publish_stats(recovery)
        recovery.in_recovery = True
        recovery._recovery_started_at = monotonic()

        with patch('mode.services.Timer') as Timer:
            Timer.side_effect = on_itertimer
            await recovery._publish_stats(recovery)

        recovery.log.error.assert_not_called()

    # -- _verify_remaining

    def _mock_verify_remaining(self, recovery, app):
        recovery.sleep = AsyncMock()
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        return app.consumer

    def _stats_for(self, recovery, tp, *, highwater=10, offset=4):
        recovery.active_highwaters[tp] = highwater
        recovery.active_offsets[tp] = offset
        return recovery.active_stats()

    @pytest.mark.asyncio
    async def test__verify_remaining__missing_started_at(
            self, *, recovery, app):
        app.consumer = consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        recovery._recovery_started_at = None

        await recovery._verify_remaining(
            monotonic(), self._stats_for(recovery, TP1))

        consumer.verify_recovery_event_path.assert_not_called()
        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__no_flush_since_start(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        consumer = self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = None
        recovery.buffers[Mock(name='table')] = [Mock(), Mock()]

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        assert 'not flushed buffers since' in \
            recovery.log.warning.call_args_list[0][0][0]
        consumer.verify_recovery_event_path.assert_called_once_with(now, TP1)

    @pytest.mark.asyncio
    async def test__verify_remaining__no_flush_but_within_timeout(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 1.0
        recovery._last_flush_at = None
        recovery._active_events_received_at[TP1] = now

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__flush_too_long_ago(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now - 200.0

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        assert 'not flushed buffers in the last' in \
            recovery.log.warning.call_args_list[0][0][0]

    @pytest.mark.asyncio
    async def test__verify_remaining__recent_flush_and_event(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now
        recovery._active_events_received_at[TP1] = now

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__no_event_received(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        assert 'No event received for active tp' in \
            recovery.log.warning.call_args_list[0][0][0]
        assert 'since recovery' in \
            recovery.log.warning.call_args_list[0][0][0]

    @pytest.mark.asyncio
    async def test__verify_remaining__no_event_received__within_timeout(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 1.0
        recovery._last_flush_at = now

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__event_received_too_long_ago(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now
        recovery._active_events_received_at[TP1] = now - 60.0

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        assert 'in the last' in recovery.log.warning.call_args_list[0][0][0]

    @pytest.mark.asyncio
    async def test__verify_remaining__stops_when_service_stopped(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        consumer = self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now
        recovery._stopped.set()

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test__verify_remaining__stops_when_recovery_ended(
            self, *, recovery, app):
        app.consumer = Mock(name='consumer')
        consumer = self._mock_verify_remaining(recovery, app)
        now = monotonic()
        recovery._recovery_started_at = now - 300.0
        recovery._last_flush_at = now
        recovery.in_recovery = False

        await recovery._verify_remaining(
            now, self._stats_for(recovery, TP1))

        consumer.verify_recovery_event_path.assert_not_called()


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
