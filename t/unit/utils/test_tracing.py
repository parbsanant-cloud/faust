import asyncio

import opentracing
import pytest
from mode.utils.mocks import MagicMock, Mock

from faust.utils import tracing


@pytest.fixture(autouse=True)
def clean_current_span():
    tracing._current_span.set(None)
    yield
    tracing._current_span.set(None)


def new_span(name='span'):
    span = MagicMock(name=name)
    span.__enter__ = Mock(name=f'{name}.__enter__')
    span.__exit__ = Mock(name=f'{name}.__exit__', return_value=None)
    return span


def plain_fun():
    ...


class Obj:

    def method(self):
        ...


class Other:
    ...


SEEN = {}


def sample_fun(x, *, kw=None):
    SEEN['span'] = tracing.current_span()
    return x, kw


async def sample_coro(x):
    SEEN['span'] = tracing.current_span()
    return x * 2


async def raising_coro():
    raise KeyError('foo')


def new_parent(child=None):
    parent = new_span('parent')
    parent.tracer = Mock(name='tracer')
    parent.tracer.start_span.return_value = child or new_span('child')
    return parent


class test_current_span:

    def test_when_not_set(self):
        assert tracing.current_span() is None

    def test_set_current_span(self):
        span = new_span()
        tracing.set_current_span(span)
        assert tracing.current_span() is span
        tracing.set_current_span(None)
        assert tracing.current_span() is None


def test_noop_span():
    span = tracing.noop_span()
    assert isinstance(span, opentracing.Span)
    # noop span does nothing, but can be used as a context manager.
    with span:
        span.set_tag('foo', 'bar')
    span.finish()


class test_finish_span:

    def test_when_none(self):
        # does not crash
        tracing.finish_span(None)
        tracing.finish_span(None, error=KeyError('foo'))

    def test_no_error(self):
        span = new_span()
        tracing.finish_span(span)
        span.finish.assert_called_once_with()
        span.__exit__.assert_not_called()

    def test_with_error(self):
        span = new_span()
        exc = KeyError('foo')
        try:
            raise exc
        except KeyError:
            pass
        tracing.finish_span(span, error=exc)
        span.finish.assert_not_called()
        span.__exit__.assert_called_once_with(
            KeyError, exc, exc.__traceback__)


class test_operation_name_from_fun:

    def test_function(self):
        assert tracing.operation_name_from_fun(plain_fun) == 'plain_fun'

    def test_method__label_prefixed_by_obj(self):
        # the object label is stripped from the function label.
        assert tracing.operation_name_from_fun(Obj().method) == 'Obj-.method'

    def test_method__label_not_prefixed_by_obj(self):
        bound = Obj.method.__get__(Other())
        assert tracing.operation_name_from_fun(bound) == 'Other-Obj.method'


class test_traced_from_parent_span:

    def test_no_parent_span__calls_directly(self):
        fun = Mock(name='fun')
        fun.__name__ = 'fun'
        traced = tracing.traced_from_parent_span()(fun)
        assert traced(1, kw=2) is fun.return_value
        fun.assert_called_once_with(1, kw=2)
        assert tracing.current_span() is None

    def test_explicit_parent_span(self):
        child = new_span('child')
        parent = new_parent(child)
        callback = Mock(name='callback')

        traced = tracing.traced_from_parent_span(
            parent, callback=callback, foo=1)(sample_fun)
        assert traced(30, kw=40) == (30, 40)
        # while executing, the child span was the current span.
        assert SEEN['span'] is child

        parent.tracer.start_span.assert_called_once_with(
            operation_name='sample_fun',
            child_of=parent,
            tags={'foo': 1},
        )
        callback.assert_called_once_with(child)
        child.__enter__.assert_called_once_with()
        child.__exit__.assert_called_once_with(None, None, None)
        # current span restored to the parent span.
        assert tracing.current_span() is parent

    def test_uses_current_span_as_parent(self):
        child = new_span('child')
        parent = new_parent(child)
        tracing.set_current_span(parent)

        fun = Mock(name='fun')
        fun.__name__ = 'fun'
        traced = tracing.traced_from_parent_span()(fun)
        assert traced() is fun.return_value
        assert parent.tracer.start_span.call_args[1]['child_of'] is parent
        assert tracing.current_span() is parent

    @pytest.mark.asyncio
    async def test_coroutine(self):
        child = new_span('child')
        parent = new_parent(child)

        traced = tracing.traced_from_parent_span(parent)(sample_coro)
        coro = traced(10)
        # span is not exited until the coroutine is awaited.
        child.__exit__.assert_not_called()
        assert await coro == 20
        assert SEEN['span'] is child
        child.__exit__.assert_called_once_with(None, None, None)
        assert tracing.current_span() is parent

    @pytest.mark.asyncio
    async def test_coroutine__raises(self):
        child = new_span('child')
        parent = new_parent(child)

        traced = tracing.traced_from_parent_span(parent)(raising_coro)
        with pytest.raises(KeyError):
            await traced()
        assert child.__exit__.call_count == 1
        assert child.__exit__.call_args[0][0] is KeyError
        assert tracing.current_span() is parent


class test_call_with_trace:

    def test_sync(self):
        span = new_span()
        cb = Mock(name='cb')
        ret = tracing.call_with_trace(
            span, lambda x, kw=None: (x, kw), (cb, (1, 2)), 30, kw=40)
        assert ret == (30, 40)
        span.__enter__.assert_called_once_with()
        span.__exit__.assert_called_once_with(None, None, None)
        cb.assert_called_once_with(1, 2)

    def test_sync__no_callback(self):
        span = new_span()
        assert tracing.call_with_trace(span, lambda: 42, None) == 42
        span.__exit__.assert_called_once_with(None, None, None)

    def test_sync__raises(self):
        span = new_span()
        cb = Mock(name='cb')

        def fun():
            raise KeyError('foo')

        with pytest.raises(KeyError):
            tracing.call_with_trace(span, fun, (cb, ()))
        assert span.__exit__.call_args[0][0] is KeyError
        # NOTE: the callback is not called when a non-async function
        # raises (current behavior).
        cb.assert_not_called()

    @pytest.mark.asyncio
    async def test_coroutine(self):
        span = new_span()
        cb = Mock(name='cb')

        async def fun(x):
            await asyncio.sleep(0)
            return x

        ret = tracing.call_with_trace(span, fun, (cb, (1,)), 42)
        assert asyncio.iscoroutine(ret)
        cb.assert_not_called()
        assert await ret == 42
        cb.assert_called_once_with(1)
        span.__exit__.assert_called_once_with(None, None, None)

    @pytest.mark.asyncio
    async def test_coroutine__no_callback(self):
        span = new_span()

        async def fun():
            return 42

        assert await tracing.call_with_trace(span, fun, None) == 42
        span.__exit__.assert_called_once_with(None, None, None)

    @pytest.mark.asyncio
    async def test_coroutine__no_callback__raises(self):
        span = new_span()

        async def fun():
            raise ValueError('foo')

        with pytest.raises(ValueError):
            await tracing.call_with_trace(span, fun, None)
        assert span.__exit__.call_args[0][0] is ValueError

    @pytest.mark.asyncio
    async def test_coroutine__raises(self):
        span = new_span()
        cb = Mock(name='cb')

        async def fun():
            raise ValueError('foo')

        with pytest.raises(ValueError):
            await tracing.call_with_trace(span, fun, (cb, (1,)))
        cb.assert_called_once_with(1)
        assert span.__exit__.call_args[0][0] is ValueError


class test_restore_span:

    def test_restores_span(self):
        parent = new_span('parent')
        child = new_span('child')
        tracing.set_current_span(child)
        tracing._restore_span(parent, child)
        assert tracing.current_span() is parent

    def test_asserts_expected_current_span(self):
        tracing.set_current_span(new_span('other'))
        with pytest.raises(AssertionError):
            tracing._restore_span(new_span('parent'), new_span('child'))
