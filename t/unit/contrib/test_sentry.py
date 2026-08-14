import asyncio
import io
import logging
import sys
import types

import pytest
from faust.contrib import sentry
from faust.exceptions import ImproperlyConfigured
from mode.utils.mocks import Mock, patch


class FakeSentryHandler(logging.Handler):
    """Stand-in for :class:`raven.handlers.logging.SentryHandler`."""

    #: Value returned by :meth:`can_record`.
    base_can_record = True

    def __init__(self, client):
        logging.Handler.__init__(self)
        self.client = client
        self.emitted = []

    def can_record(self, record):
        return self.base_can_record

    def _emit(self, record):
        self.emitted.append(record)


def new_record(msg='msg', args=(), exc_info=None):
    return logging.LogRecord(
        name='test',
        level=logging.ERROR,
        pathname=__file__,
        lineno=1,
        msg=msg,
        args=args,
        exc_info=exc_info,
    )


@pytest.fixture()
def raven_module():
    logging_mod = types.ModuleType('raven.handlers.logging')
    logging_mod.SentryHandler = FakeSentryHandler
    logging_mod.to_string = lambda obj: f'to_string({obj})'
    handlers_mod = types.ModuleType('raven.handlers')
    handlers_mod.logging = logging_mod
    raven_mod = types.ModuleType('raven')
    raven_mod.handlers = handlers_mod
    raven_mod.Client = Mock(name='raven.Client')
    modules = {
        'raven': raven_mod,
        'raven.handlers': handlers_mod,
        'raven.handlers.logging': logging_mod,
    }
    with patch.dict(sys.modules, modules):
        with patch.object(sentry, 'raven', raven_mod):
            yield raven_mod


@pytest.fixture()
def raven_aiohttp():
    mod = Mock(name='raven_aiohttp')
    with patch.object(sentry, 'raven_aiohttp', mod):
        yield mod


@pytest.fixture()
def Handler(raven_module):
    return sentry._build_sentry_handler()


@pytest.fixture()
def handler(Handler):
    return Handler(Mock(name='client'))


class test_build_sentry_handler:

    def test_subclasses_raven_handler(self, Handler):
        assert issubclass(Handler, FakeSentryHandler)
        assert Handler.__name__ == 'FaustSentryHandler'

    def test_can_record(self, handler):
        assert handler.can_record(new_record())

    def test_can_record__base_says_no(self, handler):
        handler.base_can_record = False
        assert not handler.can_record(new_record())

    def test_can_record__expected_cancel(self, handler):
        exc = asyncio.CancelledError()
        exc.is_expected = True
        record = new_record(exc_info=(type(exc), exc, None))
        assert not handler.can_record(record)

    def test_can_record__unexpected_cancel(self, handler):
        exc = asyncio.CancelledError()
        exc.is_expected = False
        record = new_record(exc_info=(type(exc), exc, None))
        assert handler.can_record(record)

    def test_is_expected_cancel__default_is_expected(self, handler):
        # CancelledError without .is_expected is treated as expected.
        exc = asyncio.CancelledError()
        record = new_record(exc_info=(type(exc), exc, None))
        assert handler._is_expected_cancel(record)

    def test_is_expected_cancel__other_exception(self, handler):
        exc = KeyError('foo')
        record = new_record(exc_info=(type(exc), exc, None))
        assert not handler._is_expected_cancel(record)

    def test_is_expected_cancel__no_exc_info(self, handler):
        assert not handler._is_expected_cancel(new_record())

    def test_is_expected_cancel__empty_exc_info(self, handler):
        assert not handler._is_expected_cancel(
            new_record(exc_info=(None, None, None)))

    def test_emit(self, handler):
        record = new_record(msg='hello %s', args=('world',))
        handler.emit(record)
        assert handler.emitted == [record]
        assert record.message == 'hello world'

    def test_emit__cannot_record_carps(self, handler, monkeypatch):
        stderr = io.StringIO()
        monkeypatch.setattr(sys, '__stderr__', stderr)
        handler.base_can_record = False
        handler.emit(new_record(msg='hello %s', args=('world',)))
        assert handler.emitted == []
        assert stderr.getvalue() == 'to_string(hello world)\n'

    def test_emit__error_reraised(self, handler):
        handler.client.raise_send_errors = True
        handler.format = Mock(side_effect=RuntimeError('cannot format'))
        with pytest.raises(RuntimeError):
            handler.emit(new_record())

    def test_emit__error_carped(self, handler, monkeypatch):
        stderr = io.StringIO()
        monkeypatch.setattr(sys, '__stderr__', stderr)
        handler.client.raise_send_errors = False
        handler.format = Mock(side_effect=RuntimeError('cannot format'))
        handler.emit(new_record(msg='the message'))
        assert handler.emitted == []
        output = stderr.getvalue()
        assert 'Top level Sentry exception caught' in output
        assert 'to_string(the message)' in output
        assert 'cannot format' in output

    def test_carp(self, handler, monkeypatch):
        stderr = io.StringIO()
        monkeypatch.setattr(sys, '__stderr__', stderr)
        handler.carp('foo')
        assert stderr.getvalue() == 'to_string(foo)\n'


class test_handler_from_dsn:

    def test_no_raven(self, raven_aiohttp):
        with patch.object(sentry, 'raven', None):
            with pytest.raises(ImproperlyConfigured):
                sentry.handler_from_dsn(dsn='http://foo:bar@example.com/1')

    def test_no_raven_aiohttp(self, raven_module):
        with patch.object(sentry, 'raven_aiohttp', None):
            with pytest.raises(ImproperlyConfigured):
                sentry.handler_from_dsn(dsn='http://foo:bar@example.com/1')

    def test_no_dsn(self, raven_module, raven_aiohttp):
        assert sentry.handler_from_dsn(dsn=None) is None
        raven_module.Client.assert_not_called()

    def test_default_loglevel(self, raven_module, raven_aiohttp):
        handler = sentry.handler_from_dsn(dsn='http://foo:bar@example.com/1')
        assert isinstance(handler, FakeSentryHandler)
        assert handler.level == sentry.DEFAULT_LEVEL

    def test_explicit_loglevel(self, raven_module, raven_aiohttp):
        handler = sentry.handler_from_dsn(
            dsn='http://foo:bar@example.com/1', loglevel=logging.DEBUG)
        assert handler.level == logging.DEBUG

    def test_client_arguments(self, raven_module, raven_aiohttp):
        handler = sentry.handler_from_dsn(
            dsn='http://foo:bar@example.com/1',
            workers=10,
            include_paths=['foo', 'bar'],
            qsize=300,
            environment='production',
        )
        _, kwargs = raven_module.Client.call_args
        assert handler.client is raven_module.Client.return_value
        assert kwargs['dsn'] == 'http://foo:bar@example.com/1'
        assert kwargs['include_paths'] == ['foo', 'bar']
        assert kwargs['disable_existing_loggers'] is False
        assert kwargs['environment'] == 'production'
        transport = kwargs['transport']
        assert transport.func is raven_aiohttp.QueuedAioHttpTransport
        assert transport.keywords == {'workers': 10, 'qsize': 300}


class test_setup:

    @pytest.fixture()
    def sentry_sdk(self):
        sdk = Mock(name='sentry_sdk')
        aiohttp = Mock(name='sentry_sdk.integrations.aiohttp')
        with patch.object(sentry, 'sentry_sdk', sdk):
            with patch.object(sentry, '_sdk_aiohttp', aiohttp):
                yield sdk, aiohttp

    def test_no_dsn(self, app, raven_module, raven_aiohttp, sentry_sdk):
        sdk, _ = sentry_sdk
        loghandlers = list(app.conf.loghandlers)
        sentry.setup(app, dsn=None)
        sdk.init.assert_not_called()
        assert app.conf.loghandlers == loghandlers

    def test_no_sentry_sdk(self, app, raven_module, raven_aiohttp):
        with patch.object(sentry, 'sentry_sdk', None):
            with patch.object(sentry, '_sdk_aiohttp', Mock()):
                with pytest.raises(ImproperlyConfigured):
                    sentry.setup(app, dsn='http://foo:bar@example.com/1')

    def test_no_sdk_aiohttp(self, app, raven_module, raven_aiohttp):
        with patch.object(sentry, 'sentry_sdk', Mock()):
            with patch.object(sentry, '_sdk_aiohttp', None):
                with pytest.raises(ImproperlyConfigured):
                    sentry.setup(app, dsn='http://foo:bar@example.com/1')

    def test_setup(self, app, raven_module, raven_aiohttp, sentry_sdk):
        sdk, aiohttp = sentry_sdk
        sentry.setup(
            app,
            dsn='http://foo:bar@example.com/1',
            workers=8,
            max_queue_size=100,
            loglevel=logging.ERROR,
        )
        sdk.init.assert_called_once_with(
            dsn='http://foo:bar@example.com/1',
            integrations=[aiohttp.AioHttpIntegration()],
        )
        handler = app.conf.loghandlers[-1]
        assert isinstance(handler, FakeSentryHandler)
        assert handler.level == logging.ERROR
        _, kwargs = raven_module.Client.call_args
        assert kwargs['transport'].keywords == {'workers': 8, 'qsize': 100}
