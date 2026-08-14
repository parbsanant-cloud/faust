import socket
import sys
from typing import Any

import pytest
from faust.cli import worker as _worker
from faust.cli.worker import worker
from mode.utils.mocks import Mock, patch
from yarl import URL


class test_worker:

    @pytest.fixture()
    def command(self, *, context):
        return worker(context)

    @pytest.fixture()
    def mock_worker(self, *, app):
        return Mock(
            name='worker',
            app=app,
            logfile=None,
            loglevel=None,
            loop=Mock(name='loop'),
        )

    def test_options(self):
        # the worker command must accept both its own web options,
        # and the options moved to the toplevel `faust` command.
        flags = {
            flag
            for opt in worker.options
            for flag in opt.args
        }
        assert '--with-web/--without-web' in flags
        assert '--web-port' in flags
        assert '--web-transport' in flags
        assert '--web-bind' in flags
        assert '--web-host' in flags
        # from now_builtin_worker_options
        assert '--logfile' in flags
        assert '--loglevel' in flags
        assert len(worker.options) > len(worker.worker_options)

    def test_class_attributes(self):
        assert worker.daemon
        assert worker.redirect_stdouts

    def test_on_worker_created(self, *, command, mock_worker):
        command.say = Mock(name='say')
        command.banner = Mock(name='banner')
        command.on_worker_created(mock_worker)
        command.banner.assert_called_once_with(mock_worker)
        command.say.assert_called_once_with(command.banner())

    def test_as_service(self, *, command, app):
        command._init_worker_options = Mock(name='_init_worker_options')
        loop = Mock(name='loop')
        service = command.as_service(loop, 1, 2, kw=3)
        assert service is app
        command._init_worker_options.assert_called_once_with(1, 2, kw=3)

    def test_Worker(self, *, command, app):
        assert command._Worker is app.conf.Worker

    def _init(self, command, **kwargs: Any) -> None:
        options = {
            'with_web': True,
            'web_port': None,
            'web_bind': None,
            'web_host': 'localhost',
            'web_transport': None,
        }
        options.update(kwargs)
        command._init_worker_options(**options)

    def test_init_worker_options(self, *, command, app):
        self._init(
            command,
            with_web=False,
            web_port=3030,
            web_bind='2.2.2.2',
            web_host='foo.example.com',
            web_transport=URL('udp://'),
        )
        assert not app.conf.web_enabled
        assert app.conf.web_port == 3030
        assert app.conf.web_bind == '2.2.2.2'
        assert app.conf.web_host == 'foo.example.com'
        assert app.conf.web_transport == URL('udp://')

    def test_init_worker_options__defaults_are_kept(self, *, command, app):
        expected_port = app.conf.web_port
        expected_bind = app.conf.web_bind
        expected_transport = app.conf.web_transport

        self._init(command, web_host='hostname.example.com')

        assert app.conf.web_enabled
        assert app.conf.web_port == expected_port
        assert app.conf.web_bind == expected_bind
        assert app.conf.web_transport == expected_transport
        assert app.conf.web_host == 'hostname.example.com'

    def test_init_worker_options__empty_web_bind_ignored(
            self, *, command, app):
        expected_bind = app.conf.web_bind
        self._init(command, web_bind='')
        assert app.conf.web_bind == expected_bind

    def test_banner(self, *, command, mock_worker):
        command._banner_data = Mock(return_value=[('a', 'b'), ('c', 'd')])
        banner = command.banner(mock_worker)
        command._banner_data.assert_called_once_with(mock_worker)
        assert 'a' in banner
        assert 'b' in banner
        assert 'c' in banner
        assert 'd' in banner

    def test_banner__table_arguments(self, *, command, mock_worker):
        command._banner_data = Mock(return_value=[('a', 'b')])
        table = Mock(name='table')
        command.table = Mock(name='self.table', return_value=table)
        assert command.banner(mock_worker) is table.table
        # keys are emphasized, values coerced to str
        command.table.assert_called_once_with(
            [(command.bold('a'), 'b')],
            title=command._banner_title(),
        )
        assert table.inner_heading_row_border is False
        assert table.inner_row_border is False

    def test_banner_title(self, *, command):
        assert command._banner_title() == command.faust_ident()

    def test_banner_data(self, *, command, mock_worker, app):
        data = dict(command._banner_data(mock_worker))
        assert data['id'] == app.conf.id
        assert data['store'] == str(app.conf.store)
        assert data['web'] == str(app.web.url)
        assert data['log'] == '-stderr- (warn)'
        assert data['hostname'] == socket.gethostname()
        assert data['platform'] == command.platform()
        assert data['  transport'] == app.transport.driver_version
        assert data['  web'] == app.web.driver_version
        assert data['datadir'].strip() == str(app.conf.datadir.absolute())
        assert data['appdir'].strip() == str(app.conf.appdir.absolute())
        # NOTE: conf.broker is a list of URLs, so the banner shows
        # the list repr (e.g. "[URL('kafka://localhost:9092')]").
        assert data['transport'] == f'{app.conf.broker} '

    def test_banner_data__logfile_and_loglevel(self, *, command, mock_worker):
        mock_worker.logfile = '/var/log/faust.log'
        mock_worker.loglevel = 'INFO'
        data = dict(command._banner_data(mock_worker))
        assert data['log'] == '/var/log/faust.log (info)'

    def test_banner_data__web_disabled(self, *, command, mock_worker, app):
        app.conf.web_enabled = False
        data = dict(command._banner_data(mock_worker))
        assert 'web' not in data

    def test_banner_data__uvloop(self, *, command, mock_worker):
        mock_worker.loop = Mock()
        mock_worker.loop.__class__ = type(
            'Loop', (object,), {'__module__': 'uvloop'})
        data = dict(command._banner_data(mock_worker))
        assert data['transport'].endswith('+uvloop')

    def test_banner_data__cython(self, *, command, mock_worker):
        command._human_cython_info = Mock(return_value=('       +', 'Cython'))
        data = dict(command._banner_data(mock_worker))
        assert data['       +'] == 'Cython'

    def test_human_cython_info__missing(self, *, command):
        with patch.dict(sys.modules, {'faust._cython.windows': None}):
            assert command._human_cython_info() is None

    def test_human_cython_info__present(self, *, command):
        with patch.dict(sys.modules, {'faust._cython.windows': Mock()}):
            with patch('platform.python_compiler') as compiler:
                compiler.return_value = 'GCC'
                assert command._human_cython_info() == (
                    '       +', 'Cython (GCC)')

    def test_human_transport_info(self, *, command):
        assert command._human_transport_info(Mock()) == ''

    def test_driver_versions(self, *, command, app):
        assert command._driver_versions(app) == [
            app.transport.driver_version,
            app.web.driver_version,
        ]

    def test_faust_ident(self, *, command):
        ident = command.faust_ident()
        assert _worker.FAUST in ident
        assert _worker.faust_version in ident

    def test_platform(self, *, command):
        assert command.platform()
