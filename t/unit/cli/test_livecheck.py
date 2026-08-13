import pytest
from click.testing import CliRunner
from faust.cli.livecheck import livecheck
from faust.cli.worker import worker
from mode.utils.mocks import Mock


class test_livecheck:

    @pytest.fixture()
    def livecheck_app(self, *, app):
        livecheck_app = Mock(name='livecheck')
        livecheck_app.conf = app.conf
        app.livecheck = livecheck_app
        return livecheck_app

    def test_is_a_worker_command(self):
        assert issubclass(livecheck, worker)
        assert livecheck.daemon

    def test_init__uses_livecheck_app(self, *, context, livecheck_app):
        command = livecheck(context)
        assert command.app is livecheck_app
        livecheck_app.finalize.assert_called_with()
        livecheck_app.worker_init.assert_called_with()

    def test_init__app_without_livecheck(self, *, context):
        with pytest.raises(livecheck.UsageError) as excinfo:
            livecheck(context)
        assert 'not associated with LiveCheck' in str(excinfo.value)

    def test_options_are_inherited_from_worker(self):
        assert livecheck.options == worker.options


class test_livecheck_arguments:

    def test_help(self):
        result = CliRunner().invoke(livecheck._click, ['--help'])
        assert result.exit_code == 0
        assert '--web-port' in result.output
        assert 'LiveCheck' in result.output
