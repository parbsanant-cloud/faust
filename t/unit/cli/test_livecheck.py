import pytest
from faust.cli.livecheck import livecheck
from faust.cli.worker import worker


class test_livecheck:

    def test_is_worker(self):
        assert issubclass(livecheck, worker)

    def test_init__replaces_app_with_livecheck(self, *, context, app):
        app.livecheck = app.LiveCheck()
        command = livecheck(context)
        assert command.app is app.livecheck
        assert command.app.conf.origin is not None

    def test_init__no_livecheck(self, *, context, app):
        assert not hasattr(app, 'livecheck')
        with pytest.raises(livecheck.UsageError):
            livecheck(context)

    def test_as_service__starts_livecheck_app(self, *, context, app):
        app.livecheck = app.LiveCheck()
        command = livecheck(context)
        service = command.as_service(
            None,
            with_web=True,
            web_port=None,
            web_bind=None,
            web_host='localhost',
            web_transport=None,
        )
        assert service is app.livecheck
