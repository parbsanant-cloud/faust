import asyncio
import logging
import warnings
from pathlib import Path

import pytest
from faust import Sensor
from faust.types import TP
from faust.worker import (
    Worker,
    _iter_consecutive_numbers,
    _partition_set_logtable,
    _repr_partition_set,
)
from faust.utils import terminal
from mode.utils.logging import CompositeLogger
from mode.utils.trees import Node
from mode.utils.mocks import AsyncMock, Mock, patch
from yarl import URL


class CoroEq:

    def __init__(self, coro):
        self.coro = coro

    def __eq__(self, other):
        return other.cr_code.co_name == self.coro.__name__


class test_Worker:

    @pytest.fixture
    def worker(self, app):
        return Worker(app)

    def test_constructor(self, app):
        w = Worker(app)
        assert w.app is app
        assert w.sensors == set()
        assert w.workdir == Path.cwd()
        assert isinstance(w.spinner, terminal.Spinner)
        w2 = Worker(app, redirect_stdouts=False)
        assert not w2.redirect_stdouts
        w3 = Worker(app, redirect_stdouts_level='DEBUG')
        assert w3.redirect_stdouts_level == 10
        w4 = Worker(app, logging_config={'foo': 1})
        assert w4.logging_config == {'foo': 1}

    def test_constructor__logging_config_from_app(self, app):
        app.conf.logging_config = {'version': 1}
        w = Worker(app)
        assert w.logging_config == {'version': 1}
        # the app configuration is copied, not shared.
        assert w.logging_config is not app.conf.logging_config

    def test_constructor__explicit_logging_config_wins(self, app):
        app.conf.logging_config = {'version': 1}
        w = Worker(app, logging_config={'version': 2})
        assert w.logging_config == {'version': 2}

    def test_constructor__blocking_timeout_defaults_to_zero(self, app):
        assert Worker(app).blocking_timeout == 0.0
        assert Worker(app, blocking_timeout=3.0).blocking_timeout == 3.0

    def test_set_sensors(self, app):
        assert Worker(app, sensors=[1, 2]).sensors == {1, 2}

    def test_set_workdir(self, app):
        assert Worker(app, workdir='/foo').workdir == Path('/foo')

    @pytest.mark.asyncio
    async def test_on_start(self, worker):
        await worker.on_start()

    @pytest.mark.asyncio
    async def test_on_siginit(self, worker):
        with warnings.catch_warnings():
            with patch('asyncio.ensure_future') as ensure_future:
                worker._on_sigint()
                assert worker._shutdown_immediately
                assert worker.spinner.stopped
                ensure_future.assert_called_with(
                    CoroEq(worker._stop_on_signal), loop=worker.loop)
                coro = ensure_future.call_args[0][0]
        asyncio.ensure_future(coro).cancel()  # silence warning

    @pytest.mark.asyncio
    async def test_on_siginit__no_spinner(self, worker, loop):
        worker.spinner = None
        with patch('asyncio.ensure_future') as ensure_future:
            worker._on_sigint()
            coro = ensure_future.call_args[0][0]
        asyncio.ensure_future(coro, loop=loop).cancel()

    @pytest.mark.asyncio
    async def test__on_sigterm(self, worker):
        with patch('asyncio.ensure_future') as ensure_future:
            worker._on_sigterm()
            assert worker._shutdown_immediately
            assert worker.spinner.stopped
            ensure_future.assert_called_with(
                CoroEq(worker._stop_on_signal), loop=worker.loop)
            coro = ensure_future.call_args[0][0]
        asyncio.ensure_future(coro).cancel()  # silence warning

    @pytest.mark.asyncio
    async def test_on_startup_finished__shutdown_requested(self, worker):
        worker._shutdown_immediately = True
        worker._on_shutdown_immediately = Mock(name='on_shutdown_immediately')
        await worker.on_startup_finished()
        worker._on_shutdown_immediately.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_on_startup_finished(self, worker):
        worker.maybe_start_blockdetection = AsyncMock(name='maybe_start_block')
        worker._on_startup_end_spinner = Mock(name='on_startup_end_spinner')
        await worker.on_startup_finished()
        worker.maybe_start_blockdetection.assert_called_once_with()
        worker._on_startup_end_spinner.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_maybe_start_blockdetection(self, worker):
        worker.blocking_timeout = 10.0
        worker._blocking_detector = Mock(
            name='blocking_detector',
            maybe_start=AsyncMock(),
        )
        await worker.maybe_start_blockdetection()
        worker.blocking_detector.maybe_start.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_maybe_start_blockdetection__disabled(self, worker):
        worker.blocking_timeout = 0.0
        worker._blocking_detector = Mock(
            name='blocking_detector',
            maybe_start=AsyncMock(),
        )
        await worker.maybe_start_blockdetection()
        worker.blocking_detector.maybe_start.assert_not_called()

    @pytest.mark.asyncio
    async def test_on_startup_finished__starts_blockdetection(self, worker):
        worker.blocking_timeout = 10.0
        worker._blocking_detector = Mock(
            name='blocking_detector',
            maybe_start=AsyncMock(),
        )
        worker._on_startup_end_spinner = Mock(name='on_startup_end_spinner')
        await worker.on_startup_finished()
        worker.blocking_detector.maybe_start.assert_called_once_with()

    def test_on_startup_end_spinner(self, worker):
        spinner = worker.spinner = Mock(
            name='spinner',
            autospec=terminal.Spinner,
        )
        spinner.file.isatty.return_value = True
        worker.say = Mock(name='say')
        worker._on_startup_end_spinner()
        spinner.finish.assert_called_once_with()
        worker.say.assert_called_once_with(' 😊')

    def test_on_startup_end_spinner__no_spinner(self, worker):
        worker.spinner = None
        worker.log = Mock(name='log', spec=CompositeLogger)
        worker._on_startup_end_spinner()
        worker.log.info.assert_called_once_with('Ready')

    def test_on_startup_end_spinner__notatty(self, worker):
        spinner = worker.spinner = Mock(
            name='spinner',
            autospec=terminal.Spinner,
        )
        spinner.file.isatty.return_value = False
        worker.say = Mock(name='say')
        worker._on_startup_end_spinner()
        spinner.finish.assert_called_once_with()
        worker.say.assert_called_once_with(' OK ^')

    def test_on_shutdown_immediately(self, worker):
        worker.say = Mock(name='say')
        worker._on_shutdown_immediately()
        worker.say.assert_called_once_with('')

    def test_on_init_dependencies(self, worker, app):
        app.beacon = Mock(name='app.beacon', autospec=Node)
        deps = worker.on_init_dependencies()
        assert list(deps) == list(worker.services) + [app]
        app.beacon.reattach.assert_called_once_with(worker.beacon)
        assert app.on_startup_finished == worker.on_startup_finished

    def test_on_init_dependencies__sensors_to_app(self, worker, app):
        s1 = Mock(name='S1', autospec=Sensor)
        s2 = Mock(name='S2', autospec=Sensor)
        worker.sensors = {s1, s2}
        worker.on_init_dependencies()
        assert app.sensors._sensors.issubset(worker.sensors)

    @pytest.mark.asyncio
    async def test_on_first_start(self, worker):
        worker.change_workdir = Mock(name='change_workdir')
        worker.autodiscover = Mock(name='autodiscover')
        worker.default_on_first_start = AsyncMock(name='on_first_start')
        await worker.on_first_start()
        worker.change_workdir.assert_called_once_with(worker.workdir)
        worker.autodiscover.assert_called_once_with()
        worker.default_on_first_start.assert_called_once_with()

    def test_change_workdir(self, worker):
        with patch('os.chdir') as chdir:
            p = Path('baz')
            worker.change_workdir(p)
            chdir.assert_called_once_with(p.absolute())

    def test_change_workdir__already_cwd(self, worker):
        with patch('os.chdir') as chdir:
            p = Path.cwd()
            worker.change_workdir(p)
            chdir.assert_not_called()

    def test_autodiscover(self, worker):
        worker.app.conf.autodiscover = True
        worker.app.discover = Mock(name='discover')
        worker.autodiscover()
        worker.app.discover.assert_called_once_with()

    def test_autodiscover__disabled(self, worker):
        worker.app.conf.autodiscover = False
        worker.app.discover = Mock(name='discover')
        worker.autodiscover()
        worker.app.discover.assert_not_called()

    def test_setproctitle(self, worker, app):
        with patch('faust.worker.setproctitle') as setproctitle:
            worker._setproctitle('foo')
            setproctitle.assert_called_with(
                f'[Faust:Worker] -foo- testid -p {app.conf.web_port} '
                f'{app.conf.datadir.absolute()}')

    def test_proc_ident(self, worker, app):
        assert (worker._proc_ident() ==
                f'testid -p {app.conf.web_port} {app.conf.datadir.absolute()}')

    def test_proc_web_ident__unix(self, worker, app):
        worker.app.conf.web_transport = URL('unix:')
        assert worker._proc_web_ident() == str(URL('unix:'))

    def test_proc_web_ident__tcp(self, worker):
        worker.app.conf.web_transport_scheme = 'tcp'
        assert worker._proc_web_ident() == '-p 6066'

    def test_on_worker_shutdown(self, worker):
        worker.spinner = None
        worker._say = Mock(name='say')
        worker.on_worker_shutdown()
        worker.spinner = Mock(name='spinner')
        worker.on_worker_shutdown()
        worker.spinner.reset.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_on_execute(self, worker):
        worker._setproctitle = Mock(name='setproctitle')
        worker.spinner = Mock(
            name='spinner',
            autospec=terminal.Spinner,
        )
        worker._say = Mock(name='say')
        await worker.on_execute()
        worker._setproctitle.assert_called_with('init')
        worker._say.assert_called_with('starting➢ ', end='', flush=True)
        worker.spinner = None
        await worker.on_execute()

    def test_on_setup_root_logger(self, worker):
        worker._disable_spinner_if_level_below_WARN = Mock(name='dd')
        worker._setup_spinner_handler = Mock(name='ss')
        logger = Mock(name='logger', autospec=logging.Logger)
        worker.on_setup_root_logger(logger, logging.INFO)
        worker._disable_spinner_if_level_below_WARN.assert_called_with(
            logging.INFO)
        worker._setup_spinner_handler.assert_called_with(logger, logging.INFO)

    @pytest.mark.parametrize('loglevel,expected', [
        (None, True),
        (logging.CRITICAL, True),
        (logging.ERROR, True),
        (logging.WARN, True),
        (logging.INFO, False),
        (logging.DEBUG, False),
    ])
    def test_disable_spinner_if_level_below_WARN(self, loglevel, expected,
                                                 worker):
        worker._disable_spinner_if_level_below_WARN(loglevel)
        if expected:
            assert worker.spinner
        else:
            assert worker.spinner is None

    def test_setup_spinner_handler(self, worker):
        logger = Mock(name='logger', autospec=logging.Logger)
        logger.handlers = [Mock(name='handler', autospec=logging.Handler)]
        with patch('faust.utils.terminal.SpinnerHandler') as SpinnerHandler:
            worker._setup_spinner_handler(logger, logging.INFO)
            logger.handlers[0].setLevel.assert_called_with(logging.INFO)
            SpinnerHandler.assert_called_once_with(
                worker.spinner, level=logging.DEBUG)
            logger.addHandler.assert_called_once_with(SpinnerHandler())
            logger.setLevel.assert_called_once_with(logging.DEBUG)

    def test_setup_spinner_handler__when_no_spinner(self, worker):
        worker.spinner = None
        worker._setup_spinner_handler(
            Mock(
                name='logger',
                autospec=logging.Logger,
            ),
            logging.INFO,
        )


@pytest.mark.parametrize('numbers,expected', [
    ([], []),
    ([1], ['1']),
    ([1, 2], ['1-2']),
    ([1, 3], ['1', '3']),
    ([1, 2, 3, 7, 8, 9, 10, 34, 35, 36, 37, 38, 50],
     ['1-3', '7-10', '34-38', '50']),
])
def test_iter_consecutive_numbers(numbers, expected):
    assert list(_iter_consecutive_numbers(numbers)) == expected


@pytest.mark.parametrize('partitions,expected', [
    ({3}, '{3}'),
    ({1, 2, 3}, '{1-3}'),
    ({3, 1, 2, 9, 8, 7, 10, 50}, '{1-3, 7-10, 50}'),
])
def test_repr_partition_set(partitions, expected):
    assert _repr_partition_set(partitions) == expected


def test_partition_set_logtable():
    table = _partition_set_logtable([
        TP('foo', 1),
        TP('foo', 2),
        TP('foo', 5),
        TP('bar', 0),
    ])
    assert table.startswith('\n')
    assert 'Topic Partition Set' in table
    assert '{1-2, 5}' in table
    assert '{0}' in table
    # topics are sorted by name.
    assert table.index('bar') < table.index('foo')
