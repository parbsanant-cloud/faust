import socket

import pytest
from click.testing import CliRunner
from faust.cli.worker import worker
from mode.utils.mocks import Mock, patch
from yarl import URL


class uvloop:
    """Module stand-in: ``_human_transport_info`` looks at the module name."""

    class Loop:
        pass


Loop = uvloop.Loop
Loop.__module__ = 'uvloop'


class test_worker:

    @pytest.fixture()
    def command(self, *, context):
        command = worker(context)
        command.no_color = True
        command.json = False
        return command

    @pytest.fixture()
    def mock_worker(self, *, command):
        return Mock(
            name='worker',
            app=command.app,
            logfile=None,
            loglevel=None,
            loop=Mock(name='loop'),
        )

    def test_init_worker_options(self, *, command):
        command._init_worker_options(
            with_web=True,
            web_port=8080,
            web_bind='0.0.0.0',
            web_host='foo.example.com',
            web_transport=URL('tcp://'),
        )
        conf = command.app.conf
        assert conf.web_enabled
        assert conf.web_port == 8080
        assert conf.web_bind == '0.0.0.0'
        assert conf.web_host == 'foo.example.com'
        assert conf.web_transport == URL('tcp://')

    def test_init_worker_options__without_web(self, *, command):
        command._init_worker_options(
            with_web=False,
            web_port=None,
            web_bind=None,
            web_host='foo.example.com',
            web_transport=None,
        )
        assert not command.app.conf.web_enabled

    def test_init_worker_options__defaults_kept(self, *, command):
        conf = command.app.conf
        previous_port = conf.web_port
        previous_bind = conf.web_bind
        previous_host = conf.web_host
        previous_transport = conf.web_transport
        command._init_worker_options(
            with_web=True,
            web_port=None,
            web_bind='',
            web_host=None,
            web_transport=None,
        )
        assert conf.web_port == previous_port
        assert conf.web_bind == previous_bind
        assert conf.web_host == previous_host
        assert conf.web_transport == previous_transport

    def test_as_service(self, *, command):
        loop = Mock(name='loop')
        command._init_worker_options = Mock()
        assert command.as_service(loop, 1, kw=2) is command.app
        command._init_worker_options.assert_called_once_with(1, kw=2)

    def test_on_worker_created(self, *, command, mock_worker):
        command.say = Mock()
        command.banner = Mock()
        command.on_worker_created(mock_worker)
        command.banner.assert_called_once_with(mock_worker)
        command.say.assert_called_once_with(command.banner.return_value)

    def test__Worker(self, *, command):
        assert command._Worker is command.app.conf.Worker

    def test_banner_data(self, *, command, mock_worker):
        data = dict(command._banner_data(mock_worker))
        assert data['id'] == command.app.conf.id
        assert data['store'] == str(command.app.conf.store)
        assert data['log'] == '-stderr- (warn)'
        assert data['hostname'] == socket.gethostname()
        assert data['platform'] == command.platform()
        # NOTE characterizing current behavior: the broker column is
        # formatted from the list of URLs, so it renders as the repr
        # of a list (e.g. "[URL('kafka://localhost:9092')]").
        assert data['transport'] == f'{command.app.conf.broker} '
        assert data['datadir'].strip() == str(
            command.app.conf.datadir.absolute())
        assert data['appdir'].strip() == str(
            command.app.conf.appdir.absolute())

    def test_banner_data__logfile_and_loglevel(self, *, command, mock_worker):
        mock_worker.logfile = '/tmp/foo.log'
        mock_worker.loglevel = 'INFO'
        data = dict(command._banner_data(mock_worker))
        assert data['log'] == '/tmp/foo.log (info)'

    def test_banner_data__web_disabled(self, *, command, mock_worker):
        command.app.conf.web_enabled = False
        assert 'web' not in dict(command._banner_data(mock_worker))

    def test_banner_data__web_enabled(self, *, command, mock_worker):
        command.app.conf.web_enabled = True
        mock_worker.app = Mock(name='app', conf=command.app.conf)
        mock_worker.app.web.url = URL('http://foo:8080')
        data = dict(command._banner_data(mock_worker))
        assert data['web'] == 'http://foo:8080'

    def test_banner(self, *, command, mock_worker):
        command._banner_data = Mock(return_value=[
            ('id', 'the-id'),
            ('store', 'memory://'),
        ])
        banner = command.banner(mock_worker)
        assert 'the-id' in banner
        assert 'memory://' in banner
        assert 'id' in banner

    def test_format_banner_table(self, *, command):
        table = command._format_banner_table([('foo', 1), ('bar', 2)])
        assert 'foo' in table
        assert '1' in table
        assert 'bar' in table
        assert '2' in table

    def test_banner_title(self, *, command):
        assert command._banner_title() == command.faust_ident()

    def test_human_cython_info__not_available(self, *, command):
        with patch.dict('sys.modules', {'faust._cython.windows': None}):
            assert command._human_cython_info() is None

    def test_human_cython_info__available(self, *, command):
        with patch.dict('sys.modules', {
                'faust._cython': Mock(name='faust._cython'),
                'faust._cython.windows': Mock(name='windows')}):
            label, description = command._human_cython_info()
            assert label.strip() == '+'
            assert description.startswith('Cython (')

    def test_human_transport_info(self, *, command):
        assert command._human_transport_info(Mock(name='loop')) == ''
        assert command._human_transport_info(Loop()) == '+uvloop'

    def test_driver_versions(self, *, command):
        app = Mock(name='app')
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


class test_worker_arguments:

    def test_help(self):
        result = CliRunner().invoke(worker._click, ['--help'])
        assert result.exit_code == 0
        for expected in ['--web-port', '--web-bind', '--without-web',
                         '--logfile', '--loglevel', '--web-host',
                         '--web-transport']:
            assert expected in result.output

    def test_web_port_out_of_range(self):
        result = CliRunner().invoke(worker._click, ['--web-port', '99999'])
        assert result.exit_code == 2
        assert '99999' in result.output

    def test_web_port_not_a_number(self):
        result = CliRunner().invoke(worker._click, ['--web-port', 'foo'])
        assert result.exit_code == 2

    def test_unknown_loglevel(self):
        result = CliRunner().invoke(worker._click, ['--loglevel', 'FOO'])
        assert result.exit_code == 2
