import asyncio
from collections import Counter
import pytest
from faust.exceptions import ConsistencyError
from faust.tables.recovery import RebalanceAgain, Recovery, ServiceStopped
from faust.types import TP
from mode.utils.mocks import ANY, AsyncMock, MagicMock, Mock, patch

TP1 = TP('foo', 6)
TP2 = TP('bar', 3)
TP3 = TP('baz', 1)
TP4 = TP('xuz', 0)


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


def new_event(tp, offset):
    return Mock(name=f'event-{tp}-{offset}',
                message=Mock(tp=tp, offset=offset))


def new_table(name, *, recovery_buffer_size=1000, standby_buffer_size=1000):
    return Mock(
        name=name,
        recovery_buffer_size=recovery_buffer_size,
        standby_buffer_size=standby_buffer_size,
        on_changelog_event=AsyncMock(),
    )


class test_Recovery_restart_recovery:
    """Tests for the Recovery._restart_recovery background task."""

    @pytest.fixture()
    def consumer(self):
        return Mock(
            name='consumer',
            highwaters=AsyncMock(),
            earliest_offsets=AsyncMock(),
            seek_wait=AsyncMock(),
            perform_seek=AsyncMock(),
        )

    def _setup(self, recovery, app, consumer, *,
               iterations=1):
        app.consumer = consumer
        app.flow_control = Mock(name='flow_control')
        app._fetcher = Mock(name='fetcher', maybe_start=AsyncMock())
        app._producer = None
        app.tracer = None
        recovery.recovery_delay = 0.0
        recovery.flush_buffers = Mock(name='flush_buffers')
        recovery._resume_streams = AsyncMock()
        recovery.on_recovery_completed = AsyncMock()
        recovery._build_highwaters = AsyncMock()
        recovery._build_offsets = AsyncMock()
        recovery._seek_offsets = AsyncMock()
        recovery.wait_for_stopped = AsyncMock()
        # exit the ``while not should_stop`` loop after N iterations.
        recovery.wait_for_stopped.coro.side_effect = (
            [False] * iterations + [True])

    def _enable_tracing(self, recovery, app):
        span = MagicMock(name='span')
        tracer = Mock(name='tracer')
        tracer.start_span.return_value = span
        app.tracer = Mock(name='app.tracer')
        app.tracer.get_tracer.return_value = tracer
        recovery._recovery_span = MagicMock(name='recovery_span')
        return span

    def _mock_wait(self, recovery, *, raises=None, raise_after=0):
        waited = []

        async def _wait(arg):
            waited.append(arg)
            if asyncio.iscoroutine(arg):
                await arg
            if raises is not None and len(waited) > raise_after:
                raise raises
        recovery._wait = _wait
        return waited

    @pytest.mark.asyncio
    async def test_no_tables(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.tables = MagicMock()
        recovery.tables.__bool__.return_value = False

        await recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        recovery.on_recovery_completed.assert_not_called()
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test_no_tables__traced(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        span = self._enable_tracing(recovery, app)
        recovery.tables = MagicMock()
        recovery.tables.__bool__.return_value = False

        await recovery._restart_recovery(recovery)

        recovery._resume_streams.assert_called_once_with()
        span.finish.assert_called_once_with()
        recovery._recovery_span.finish.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_rebalance_again__traced(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery, raises=RebalanceAgain())
        span = self._enable_tracing(recovery, app)

        await recovery._restart_recovery(recovery)

        span.__exit__.assert_called_once()
        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test_service_stopped__traced(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery, raises=ServiceStopped())
        span = self._enable_tracing(recovery, app)

        await recovery._restart_recovery(recovery)

        span.__exit__.assert_called_once()
        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test_error_while_waiting_for_actives(
            self, *, recovery, app, consumer):
        # Characterizes current behavior: any exception raised while
        # waiting for actives to catch up (faust/tables/recovery.py:421-429)
        # is swallowed, and recovery continues as if it had completed.
        # That includes RebalanceAgain/ServiceStopped raised by _wait.
        self._setup(recovery, app, consumer)
        span = self._enable_tracing(recovery, app)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 0
        recovery.active_highwaters[TP1] = 10

        async def _wait(arg):
            if arg is recovery.signal_recovery_end:
                raise RebalanceAgain()
        recovery._wait = _wait

        await recovery._restart_recovery(recovery)

        assert recovery._actives_span is None
        # actives span was finished with the error set.
        span.__exit__.assert_called_once()
        consumer.pause_partitions.assert_called_once_with({TP1})
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_stopped_while_recovering(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)

        def on_wait_for_stopped(*args, **kwargs):
            recovery._stopped.set()
            return False
        recovery.wait_for_stopped.coro.side_effect = on_wait_for_stopped

        await recovery._restart_recovery(recovery)

        # the loop exited by ``while not self.should_stop``.
        assert recovery.wait_for_stopped.call_count == 1
        recovery.on_recovery_completed.assert_called_once_with()
        assert not recovery.in_recovery

    @pytest.mark.asyncio
    async def test_stopped_before_start(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer, iterations=0)
        self._mock_wait(recovery)
        recovery.signal_recovery_start.set()

        await recovery._restart_recovery(recovery)

        assert not recovery.signal_recovery_start.is_set()
        recovery._resume_streams.assert_not_called()
        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test_actives_need_recovery(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 0
        recovery.active_highwaters[TP1] = 10
        recovery.signal_recovery_end.set()

        await recovery._restart_recovery(recovery)

        consumer.resume_partitions.assert_called_once_with({TP1})
        consumer.pause_partitions.assert_called_once_with({TP1})
        app._fetcher.maybe_start.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        recovery.on_recovery_completed.assert_called_once_with()
        assert not recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery
        assert recovery._actives_span is None

    @pytest.mark.asyncio
    async def test_nothing_to_recover(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 10
        recovery.active_highwaters[TP1] = 10

        await recovery._restart_recovery(recovery)

        consumer.resume_flow.assert_called_once_with()
        app.flow_control.resume.assert_called_once_with()
        consumer.resume_partitions.assert_not_called()
        consumer.pause_partitions.assert_not_called()
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_empty_changelog_set(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)

        await recovery._restart_recovery(recovery)

        assert not recovery.need_recovery()
        consumer.resume_partitions.assert_not_called()
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_flushes_producer(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        app._producer = Mock(name='producer', flush=AsyncMock())

        await recovery._restart_recovery(recovery)

        app._producer.flush.assert_called_once_with()
        recovery.flush_buffers.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_standbys(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 3
        recovery.standby_highwaters[TP2] = 30

        await recovery._restart_recovery(recovery)

        recovery._seek_offsets.assert_called_with(
            consumer, {TP2}, recovery.standby_offsets, 'standby')
        recovery._build_highwaters.assert_called_with(
            consumer, {TP2}, recovery.standby_highwaters, 'standby')
        consumer.resume_partitions.assert_called_once_with({TP2})
        recovery.on_recovery_completed.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_active_consistency_error(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 100
        recovery.active_highwaters[TP1] = 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test_standby_consistency_error(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 100
        recovery.standby_highwaters[TP2] = 10

        with pytest.raises(ConsistencyError):
            await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()

    @pytest.mark.asyncio
    async def test_rebalance_again(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        waited = self._mock_wait(recovery, raises=RebalanceAgain())

        await recovery._restart_recovery(recovery)

        # only the first _wait call happened before we restarted.
        assert len(waited) == 1
        recovery.on_recovery_completed.assert_not_called()
        assert recovery.wait_for_stopped.call_count == 2

    @pytest.mark.asyncio
    async def test_service_stopped(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery, raises=ServiceStopped())

        await recovery._restart_recovery(recovery)

        recovery.on_recovery_completed.assert_not_called()
        # loop was exited, so wait_for_stopped only called once.
        assert recovery.wait_for_stopped.call_count == 1

    @pytest.mark.asyncio
    async def test_unhandled_error_propagates(self, *, recovery, app,
                                              consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        exc = KeyError('foo')
        recovery.on_recovery_completed.coro.side_effect = exc

        with pytest.raises(KeyError):
            await recovery._restart_recovery(recovery)

    @pytest.mark.asyncio
    async def test_traced(self, *, recovery, app, consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        span = MagicMock(name='span')
        actives_span = MagicMock(name='actives_span')
        standbys_span = MagicMock(name='standbys_span')
        tracer = Mock(name='tracer')
        tracer.start_span.side_effect = [span, actives_span, standbys_span]
        app.tracer = Mock(name='app.tracer')
        app.tracer.get_tracer.return_value = tracer
        recovery._recovery_span = MagicMock(name='recovery_span')
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 0
        recovery.active_highwaters[TP1] = 10
        recovery.standby_tps.add(TP2)
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 10

        await recovery._restart_recovery(recovery)

        span.set_tag.assert_any_call('Recovery-Completed', True)
        # actives/standbys spans are created and finished.
        assert tracer.start_span.call_count == 3
        actives_span.set_tag.assert_not_called()
        actives_span.finish.assert_called_once_with()
        assert recovery._actives_span is None
        assert recovery._standbys_span is standbys_span
        span.finish.assert_called_once_with()
        recovery._recovery_span.finish.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_traced__error_finishes_spans(self, *, recovery, app,
                                                consumer):
        self._setup(recovery, app, consumer)
        self._mock_wait(recovery)
        span = MagicMock(name='span')
        tracer = Mock(name='tracer')
        tracer.start_span.return_value = span
        app.tracer = Mock(name='app.tracer')
        app.tracer.get_tracer.return_value = tracer
        recovery._recovery_span = MagicMock(name='recovery_span')
        recovery.on_recovery_completed.coro.side_effect = KeyError('foo')

        with pytest.raises(KeyError):
            await recovery._restart_recovery(recovery)

        span.__exit__.assert_called_once()
        recovery._recovery_span.__exit__.assert_called_once()


class test_Recovery_slurp_changelogs:
    """Tests for the Recovery._slurp_changelogs background task."""

    def _setup_queue(self, recovery, events, *, timeouts=0):
        pending = list(events)
        state = {'timeouts': timeouts}

        async def get():
            if pending:
                return pending.pop(0)
            if state['timeouts']:
                state['timeouts'] -= 1
                raise asyncio.TimeoutError()
            recovery._stopped.set()
            raise asyncio.TimeoutError()

        recovery.tables.changelog_queue = Mock(name='queue', get=get)

    @pytest.mark.asyncio
    async def test_should_stop_immediately(self, *, recovery):
        self._setup_queue(recovery, [])
        recovery._stopped.set()

        await recovery._slurp_changelogs(recovery)

        assert not recovery.buffers

    @pytest.mark.asyncio
    async def test_active(self, *, recovery):
        table = new_table('table1', recovery_buffer_size=2)
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = None
        recovery._last_active_event_processed_at = None
        events = [new_event(TP1, 1), new_event(TP1, 2), new_event(TP1, 3)]
        self._setup_queue(recovery, events)

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 3
        assert recovery.buffer_sizes[TP1] == 2
        assert table.on_changelog_event.call_count == 3
        # buffer flushed when reaching buffer size, third event still buffered
        assert table.apply_changelog_batch.call_count == 1
        assert recovery.buffers[table] == [events[2]]
        assert recovery._last_flush_at is not None
        assert TP1 in recovery._active_events_received_at
        # processing times recorded for 2nd and 3rd active event.
        assert len(recovery._processing_times) == 2

    @pytest.mark.asyncio
    async def test_active__processing_times_bounded(self, *, recovery):
        table = new_table('table1')
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = None
        recovery._last_active_event_processed_at = None
        recovery.num_samples_required_for_estimate = 1
        self._setup_queue(recovery, [
            new_event(TP1, 1), new_event(TP1, 2), new_event(TP1, 3)])

        await recovery._slurp_changelogs(recovery)

        assert len(recovery._processing_times) == 1

    @pytest.mark.asyncio
    async def test_active__old_offsets_ignored(self, *, recovery):
        table = new_table('table1')
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 10
        self._setup_queue(recovery, [new_event(TP1, 3), new_event(TP1, 10)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.active_offsets[TP1] == 10
        assert not recovery.buffers[table]
        table.on_changelog_event.assert_not_called()

    @pytest.mark.asyncio
    async def test_standby(self, *, recovery, tables):
        table = new_table('table1', standby_buffer_size=1)
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 1
        recovery.standbys_pending = True
        recovery._standbys_span = MagicMock(name='standbys_span')
        self._setup_queue(recovery, [new_event(TP2, 1)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.standby_offsets[TP2] == 1
        assert recovery.buffer_sizes[TP2] == 1
        table.apply_changelog_batch.assert_called_once_with([])
        assert not recovery.buffers[table]
        assert recovery._standbys_span is None
        tables.on_standbys_ready.assert_called_with()
        # no active events, so no processing time samples.
        assert not recovery._processing_times

    @pytest.mark.asyncio
    async def test_standby__no_span(self, *, recovery, tables):
        table = new_table('table1')
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 1
        recovery.buffer_sizes[TP2] = 100
        recovery.standbys_pending = True
        self._setup_queue(recovery, [new_event(TP2, 1)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.buffer_sizes[TP2] == 100
        assert TP2 not in recovery._standby_events_received_at
        assert recovery.buffers[table]
        tables.on_standbys_ready.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_standby__still_pending(self, *, recovery, tables):
        table = new_table('table1')
        recovery.standby_tps.add(TP2)
        recovery.tp_to_table[TP2] = table
        recovery.standby_offsets[TP2] = 0
        recovery.standby_highwaters[TP2] = 100
        recovery.standbys_pending = True
        self._setup_queue(recovery, [new_event(TP2, 1)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.standby_remaining_total() == 99
        tables.on_standbys_ready.assert_not_called()

    @pytest.mark.asyncio
    async def test_unknown_tp_ignored(self, *, recovery):
        recovery.active_tps.add(TP1)
        self._setup_queue(recovery, [new_event(TP3, 1)])

        await recovery._slurp_changelogs(recovery)

        assert not recovery.buffers
        assert TP3 not in recovery.active_offsets
        assert TP3 not in recovery.standby_offsets

    @pytest.mark.asyncio
    async def test_signals_recovery_end(self, *, recovery):
        table = new_table('table1')
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = 0
        recovery.active_highwaters[TP1] = 1
        recovery.in_recovery = True
        recovery._last_active_event_processed_at = None
        recovery._actives_span = Mock(name='actives_span')
        actives_span = recovery._actives_span
        self._setup_queue(recovery, [new_event(TP1, 1)])

        await recovery._slurp_changelogs(recovery)

        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery
        actives_span.set_tag.assert_called_once_with('Actives-Ready', True)
        # buffers flushed when recovery ends.
        table.apply_changelog_batch.assert_called_once()
        assert not recovery.buffers[table]

    @pytest.mark.asyncio
    async def test_active__uninitialized_processed_at(self, *, recovery):
        # Characterizes a bug: Recovery.__init__ never initializes
        # _last_active_event_processed_at (faust/tables/recovery.py:134),
        # so processing the first active changelog event on a fresh
        # instance raises AttributeError (recovery.py:763).
        # In production _set_recovery_ended() sets it before any event
        # is received, hiding the bug.
        table = new_table('table1')
        recovery.active_tps.add(TP1)
        recovery.tp_to_table[TP1] = table
        recovery.active_offsets[TP1] = None
        self._setup_queue(recovery, [new_event(TP1, 1)])

        with pytest.raises(AttributeError):
            await recovery._slurp_changelogs(recovery)

    @pytest.mark.asyncio
    async def test_signals_recovery_end_on_timeout(self, *, recovery):
        recovery.in_recovery = True
        recovery.active_tps.add(TP1)
        recovery.active_offsets[TP1] = 1
        recovery.active_highwaters[TP1] = 1
        self._setup_queue(recovery, [], timeouts=1)

        await recovery._slurp_changelogs(recovery)

        assert recovery.signal_recovery_end.is_set()
        assert not recovery.in_recovery


class test_Recovery_publish_stats:
    """Tests for Recovery._publish_stats and Recovery._verify_remaining."""

    def _setup(self, recovery, *, iterations=1):
        recovery.sleep = AsyncMock()
        recovery.log = Mock(name='log')
        recovery._verify_remaining = AsyncMock()

        async def on_itertimer(*args, **kwargs):
            for _ in range(iterations):
                yield 0.1
        return patch('mode.services.Timer', side_effect=on_itertimer)

    def _setup_active_stats(self, recovery):
        recovery.active_offsets.update({TP1: 10})
        recovery.active_highwaters.update({TP1: 100})

    @pytest.mark.asyncio
    async def test_not_in_recovery(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = False
            self._setup_active_stats(recovery)

            await recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_not_called()
        recovery.log.info.assert_not_called()

    @pytest.mark.asyncio
    async def test_with_estimate(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = True
            self._setup_active_stats(recovery)
            recovery._processing_times.extend(
                [0.1] * recovery.num_samples_required_for_estimate)

            await recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_not_called()
        recovery.log.info.assert_called_once()

    @pytest.mark.asyncio
    async def test_verifies_remaining(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = True
            self._setup_active_stats(recovery)

            await recovery._publish_stats(recovery)

        recovery._verify_remaining.assert_called_once_with(ANY, {
            TP1: (100, 10, 90),
        })

    @pytest.mark.asyncio
    async def test_no_stats__missing_started_at(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = True
            recovery._recovery_started_at = None

            await recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_no_stats__stuck_in_recovery(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = True
            with patch('faust.tables.recovery.monotonic') as monotonic:
                monotonic.return_value = 1000.0
                recovery._recovery_started_at = 100.0

                await recovery._publish_stats(recovery)

        recovery.log.error.assert_called_once()

    @pytest.mark.asyncio
    async def test_no_stats__recently_started(self, *, recovery):
        with self._setup(recovery):
            recovery.in_recovery = True
            with patch('faust.tables.recovery.monotonic') as monotonic:
                monotonic.return_value = 100.0
                recovery._recovery_started_at = 99.0

                await recovery._publish_stats(recovery)

        recovery.log.error.assert_not_called()


class test_Recovery_verify_remaining:

    @pytest.fixture()
    def consumer(self, *, app):
        app.consumer = Mock(name='consumer')
        return app.consumer

    @pytest.fixture()
    def stats(self):
        return {TP1: (100, 10, 90)}

    @pytest.mark.asyncio
    async def test_no_recovery_started_at(self, *, recovery, consumer, stats):
        recovery.in_recovery = True
        recovery._recovery_started_at = None

        await recovery._verify_remaining(300.0, stats)

        consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test_never_flushed(self, *, recovery, consumer, stats):
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 0.0
        recovery._last_flush_at = None
        recovery.buffers[Mock(name='table')] = [Mock(), Mock()]

        await recovery._verify_remaining(1000.0, stats)

        recovery.log.warning.assert_any_call(
            ANY, ANY, 2)
        consumer.verify_recovery_event_path.assert_called_once_with(
            1000.0, TP1)

    @pytest.mark.asyncio
    async def test_flushed_recently(self, *, recovery, consumer, stats):
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 999.0
        recovery._last_flush_at = 999.5
        recovery._active_events_received_at[TP1] = 999.9

        await recovery._verify_remaining(1000.0, stats)

        recovery.log.warning.assert_not_called()

    @pytest.mark.asyncio
    async def test_flush_timeout(self, *, recovery, consumer, stats):
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 0.0
        recovery._last_flush_at = 100.0
        recovery._active_events_received_at[TP1] = 999.9

        await recovery._verify_remaining(1000.0, stats)

        assert recovery.log.warning.call_count == 1

    @pytest.mark.asyncio
    async def test_no_event_received(self, *, recovery, consumer, stats):
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 999.0
        recovery._last_flush_at = 999.0

        await recovery._verify_remaining(1000.0, stats)

        # not enough time has passed to warn about missing events.
        recovery.log.warning.assert_not_called()

        await recovery._verify_remaining(2000.0, stats)
        assert recovery.log.warning.call_count

    @pytest.mark.asyncio
    async def test_event_received_long_ago(self, *, recovery, consumer, stats):
        recovery.log = Mock(name='log')
        recovery.in_recovery = True
        recovery._recovery_started_at = 999.0
        recovery._last_flush_at = 999.0
        recovery._active_events_received_at[TP1] = 100.0

        await recovery._verify_remaining(1000.0, stats)

        assert recovery.log.warning.call_count == 1

    @pytest.mark.asyncio
    async def test_stops_when_no_longer_in_recovery(
            self, *, recovery, consumer, stats):
        recovery.in_recovery = False
        recovery._recovery_started_at = 999.0

        await recovery._verify_remaining(1000.0, stats)

        consumer.verify_recovery_event_path.assert_not_called()

    @pytest.mark.asyncio
    async def test_stops_when_service_stopped(
            self, *, recovery, consumer, stats):
        recovery.in_recovery = True
        recovery._recovery_started_at = 999.0
        recovery._stopped.set()

        await recovery._verify_remaining(1000.0, stats)

        consumer.verify_recovery_event_path.assert_not_called()


class test_Recovery_bookkeeping:

    def test_add__no_persisted_offset(self, *, recovery):
        table = Mock(name='table')
        table.persisted_offset.return_value = None
        recovery.add_active(table, TP1)
        assert recovery.active_offsets[TP1] is None

    def test_revoke__removes_highwaters(self, *, recovery):
        recovery.active_offsets[TP1] = 10
        recovery.active_highwaters[TP1] = 30
        recovery.standby_offsets[TP2] = 3
        recovery.standby_highwaters[TP2] = 5

        recovery.revoke(TP1)
        recovery.revoke(TP2)
        recovery.revoke(TP3)  # unknown tp is a no-op

        assert not recovery.active_offsets
        assert not recovery.active_highwaters
        assert not recovery.standby_offsets
        assert not recovery.standby_highwaters

    @pytest.mark.asyncio
    async def test_on_rebalance__unknown_changelog_topics(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = {TP1}
        app.assignor.assigned_actives.return_value = {TP2}
        tables._changelogs = {}

        await recovery.on_rebalance({TP1, TP2}, set(), {TP1, TP2})

        assert not recovery.standby_tps
        assert not recovery.active_tps

    @pytest.mark.asyncio
    async def test_on_rebalance__removes_unassigned_offsets(
            self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = {TP2}
        table = Mock(name='table')
        table.persisted_offset.return_value = 30
        tables._changelogs = {TP2.topic: table}
        recovery.active_offsets[TP3] = 808

        await recovery.on_rebalance({TP2}, set(), {TP2})

        assert recovery.active_offsets == Counter({TP2: 30})

    @pytest.mark.asyncio
    async def test_on_rebalance__traced(self, *, recovery, app, tables):
        app.assignor = Mock()
        app.assignor.assigned_standbys.return_value = set()
        app.assignor.assigned_actives.return_value = set()
        tables._changelogs = {}
        span = Mock(name='span')
        tracer = Mock(name='tracer')
        tracer.start_span.return_value = span
        app.tracer = Mock(name='app.tracer')
        app.tracer.get_tracer.return_value = tracer
        app._rebalancing_span = Mock(name='rebalancing_span')

        await recovery.on_rebalance(set(), set(), set())

        assert recovery._recovery_span is span
        span.set_tag.assert_any_call('faust_id', app.conf.id)

    def test_set_recovery_started(self, *, recovery):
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

    def test_set_recovery_ended(self, *, recovery):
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

    def test_active_remaining_seconds__no_samples(self, *, recovery):
        assert recovery.active_remaining_seconds(100.0) == '???'

    def test_active_remaining_seconds(self, *, recovery):
        recovery._processing_times.extend(
            [1.0] * recovery.num_samples_required_for_estimate)
        # 1.0 secs per event * 100 events + 10% == 110 seconds
        assert recovery._estimated_active_remaining_secs(100.0) == (
            pytest.approx(110.0))
        assert recovery.active_remaining_seconds(100.0) == '1.83 minute'

    def test_active_remaining__missing_highwater(self, *, recovery):
        recovery.active_offsets.update({TP1: 10, TP2: 30})
        recovery.active_highwaters.update({TP1: None, TP2: 40})

        assert recovery.active_remaining() == Counter({TP2: 10})
        assert recovery.active_remaining_total() == 10
        assert recovery.need_recovery()

    def test_active_remaining__missing_offset(self, *, recovery):
        recovery.active_offsets.update({TP1: None, TP2: 30})
        recovery.active_highwaters.update({TP1: 100, TP2: 40})

        assert recovery.active_remaining() == Counter({TP2: 10})

    def test_active_stats__missing_offset(self, *, recovery):
        recovery.active_offsets.update({TP1: None, TP2: 30})
        recovery.active_highwaters.update({TP1: 100, TP2: 40})

        assert recovery.active_stats() == {TP2: (40, 30, 10)}

    def test_standby_remaining__negative(self, *, recovery):
        recovery.standby_offsets.update({TP1: -1, TP2: 30})
        recovery.standby_highwaters.update({TP1: 100, TP2: 40})

        assert recovery.standby_remaining() == Counter({TP2: 10})
        assert recovery.standby_remaining_total() == 10

    def test_standby_stats__no_remaining(self, *, recovery):
        recovery.standby_offsets.update({TP1: 100})
        recovery.standby_highwaters.update({TP1: 100})

        assert recovery.standby_stats() == {}

    def test_current_total_buffer_size(self, *, recovery):
        recovery.buffers[Mock(name='table1')] = [Mock(), Mock()]
        recovery.buffers[Mock(name='table2')] = [Mock()]

        assert recovery._current_total_buffer_size() == 3

    def test_is_changelog_tp__no(self, *, recovery, tables):
        tables.changelog_topics = {TP1.topic}
        assert not recovery._is_changelog_tp(TP2)

    @pytest.mark.asyncio
    async def test_build_offsets__missing_destination_offsets(
            self, *, recovery):
        dest = Counter()
        dest[TP1] = None
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(return_value={TP1: 30, TP2: 10}),
        )

        await recovery._build_offsets(consumer, {TP1, TP2}, dest, 'active')

        assert dest == Counter({TP1: 29, TP2: 9})

    @pytest.mark.asyncio
    async def test_build_offsets__no_tps(self, *, recovery):
        dest = Counter()
        consumer = Mock(
            name='consumer',
            earliest_offsets=AsyncMock(return_value={}),
        )

        await recovery._build_offsets(consumer, set(), dest, 'active')

        assert not dest

    @pytest.mark.asyncio
    async def test_build_highwaters__none_highwater(self, *, recovery):
        dest = Counter()
        consumer = Mock(
            name='consumer',
            highwaters=AsyncMock(return_value={TP1: None, TP2: 4}),
        )

        await recovery._build_highwaters(consumer, {TP1, TP2}, dest, 'active')

        assert dest == Counter({TP1: -1, TP2: 3})


class test_Recovery_logtables:

    def test_consolidate_table_keys(self, *, recovery):
        assert list(recovery._consolidate_table_keys([
            ['foo', '0', '3'],
            ['foo', '1', '4'],
            ['bar', '0', '5'],
        ])) == [
            ['foo', '0', '3'],
            ['〃', '1', '4'],
            ['bar', '0', '5'],
        ]

    def test_highwater_logtable(self, *, recovery):
        table = recovery._highwater_logtable(
            {TP1: 3, TP2: 4}, title='active')
        assert 'Highwater - Active' in table
        assert TP1.topic in table

    def test_start_offsets_logtable(self, *, recovery):
        table = recovery._start_offsets_logtable(
            {TP1: 3, TP2: 4}, title='standby')
        assert 'Reading Starts At - Standby' in table
        assert TP2.topic in table

    def test_stats_to_logtable(self, *, recovery):
        recovery.active_offsets.update({TP1: 10, TP2: 20})
        recovery.active_highwaters.update({TP1: 100, TP2: 30})
        table = recovery._stats_to_logtable(
            'Remaining for active recovery', recovery.active_stats())
        assert 'Remaining for active recovery' in table
        assert '90' in table
        assert '10' in table
