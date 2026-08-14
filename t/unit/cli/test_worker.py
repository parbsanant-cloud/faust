import socket

import pytest
from faust.cli.worker import worker
from faust.worker import Worker as FaustWorker
from mode.utils.mocks import Mock, patch
from yarl import URL

WEB_OPTIONS = {
    'with_web': True,
    'web_port': None,
    'web_bind': None,
    'web_host': None,
    'web_transport': None,
}


class test_worker:

    @pytest.fixture()
    def command(self, *, context):
        command = worker(context)
        command.quiet = False
        return command

    @pytest.fixture()
    def faust_worker(self, *, app):
        return FaustWorker(
            app, loglevel='info', logfile=None, loop=app.loop,
            blocking_timeout=13.0, redirect_stdouts=False)

    def test_as_service__returns_app(self, *, app, command):
        assert command.as_service(app.loop, **WEB_OPTIONS) is app

    def test_init_worker_options(self, *, app, command):
        command._init_worker_options(
            with_web=True,
            web_port=8181,
            web_bind='0.0.0.0',
            web_host='example.com',
            web_transport=URL('udp://'),
        )
        assert app.conf.web_enabled
        assert app.conf.web_port == 8181
        assert app.conf.web_bind == '0.0.0.0'
        assert app.conf.web_host == 'example.com'
        assert app.conf.web_transport == URL('udp://')

    def test_init_worker_options__defaults_are_kept(self, *, app, command):
        expected = {
            'web_port': app.conf.web_port,
            'web_bind': app.conf.web_bind,
            'web_host': app.conf.web_host,
            'web_transport': app.conf.web_transport,
        }
        command._init_worker_options(**{**WEB_OPTIONS, 'web_host': None})
        assert app.conf.web_port == expected['web_port']
        assert app.conf.web_bind == expected['web_bind']
        assert app.conf.web_host == expected['web_host']
        assert app.conf.web_transport == expected['web_transport']

    def test_init_worker_options__without_web(self, *, app, command):
        command._init_worker_options(**{**WEB_OPTIONS, 'with_web': False})
        assert not app.conf.web_enabled

    def test_worker_for_service__uses_app_worker(self, *, app, command):
        assert command._Worker is app.conf.Worker

        command.loglevel = 'warn'
        command.blocking_timeout = 43.0
        worker = command.worker_for_service(app, app.loop)

        assert isinstance(worker, app.conf.Worker)
        assert worker.loglevel == 'warn'
        assert worker.blocking_timeout == 43.0
        assert worker.daemon
        assert worker.redirect_stdouts

    def test_on_worker_created__says_banner(self, *, command, faust_worker):
        said = []
        command.say = said.append
        command.on_worker_created(faust_worker)
        banner, = said
        assert command.app.conf.id in banner
        assert 'info' in banner

    def test_banner(self, *, app, command, faust_worker):
        banner = command.banner(faust_worker)
        assert str(app.conf.broker[0]) in banner
        assert str(app.conf.store) in banner
        assert socket.gethostname() in banner
        assert command.platform() in banner
        assert str(app.conf.datadir.absolute()) in banner
        assert str(app.conf.appdir.absolute()) in banner
        # log destination defaults to stderr, and the level is included.
        assert '-stderr-' in banner
        assert 'info' in banner

    def test_banner__without_web(self, *, app, command, faust_worker):
        app.conf.web_enabled = False
        assert str(app.web.url) not in command.banner(faust_worker)

    def test_banner__with_web(self, *, app, command, faust_worker):
        app.conf.web_enabled = True
        assert str(app.web.url) in command.banner(faust_worker)

    def test_banner_data__logfile(self, *, command, faust_worker):
        faust_worker.logfile = 'foo.log'
        data = dict(command._banner_data(faust_worker))
        assert data['log'] == 'foo.log (info)'

    def test_banner_data__no_loglevel(self, *, command, faust_worker):
        faust_worker.loglevel = None
        data = dict(command._banner_data(faust_worker))
        assert data['log'] == '-stderr- (warn)'

    def test_human_cython_info__no_cython(self, *, command):
        with patch.dict('sys.modules', {'faust._cython.windows': None}):
            assert command._human_cython_info() is None

    def test_human_transport_info(self, *, command):
        assert command._human_transport_info(Mock()) == ''

    def test_human_transport_info__uvloop(self, *, command):
        class Loop:
            ...
        Loop.__module__ = 'uvloop'
        assert command._human_transport_info(Loop()) == '+uvloop'

    def test_driver_versions(self, *, app, command):
        assert command._driver_versions(app) == [
            app.transport.driver_version,
            app.web.driver_version,
        ]

    def test_faust_ident(self, *, command):
        import faust
        assert faust.__version__ in command.faust_ident()

    def test_platform(self, *, command):
        import platform
        assert platform.python_version() in command.platform()
        assert platform.machine() in command.platform()
