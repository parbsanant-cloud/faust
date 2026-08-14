import pytest
from faust.cli.livecheck import livecheck
from faust.livecheck import LiveCheck

WEB_OPTIONS = {
    'with_web': True,
    'web_port': None,
    'web_bind': None,
    'web_host': None,
    'web_transport': None,
}


class test_livecheck:

    @pytest.fixture()
    def livecheck_app(self, *, app):
        app.livecheck = app.LiveCheck()
        return app.livecheck

    @pytest.fixture()
    def command(self, *, context, livecheck_app):
        return livecheck(context)

    def test_init__uses_livecheck_app(self, *, command, livecheck_app):
        assert command.app is livecheck_app
        assert isinstance(command.app, LiveCheck)
        assert command.app.finalized

    def test_init__app_without_livecheck(self, *, context):
        with pytest.raises(livecheck.UsageError):
            livecheck(context)

    def test_as_service__is_the_livecheck_app(
            self, *, command, livecheck_app):
        service = command.as_service(livecheck_app.loop, **WEB_OPTIONS)
        assert service is livecheck_app

    def test_as_service__applies_web_options(self, *, command, livecheck_app):
        command.as_service(
            livecheck_app.loop, **{**WEB_OPTIONS, 'web_port': 6969})
        assert livecheck_app.conf.web_port == 6969
