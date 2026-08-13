import asyncio
import opentracing
import pytest
from faust.utils import tracing
from mode.utils.mocks import Mock


class FakeSpan:

    def __init__(self, tracer=None, *,
                 operation_name=None,
                 child_of=None,
                 tags=None):
        self.tracer = tracer
        self.operation_name = operation_name
        self.child_of = child_of
        self.tags = tags
        self.entered = 0
        self.exit_args = []
        self.finished = 0

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, typ=None, val=None, tb=None):
        self.exit_args.append((typ, val, tb))
        return None

    def finish(self):
        self.finished += 1


class FakeTracer:

    def __init__(self):
        self.spans = []

    def start_span(self, operation_name=None, child_of=None, tags=None):
        span = FakeSpan(
            self,
            operation_name=operation_name,
            child_of=child_of,
            tags=tags,
        )
        self.spans.append(span)
        return span


@pytest.fixture()
def tracer():
    return FakeTracer()


@pytest.fixture()
def parent_span(tracer):
    return FakeSpan(tracer, operation_name='parent')


@pytest.yield_fixture(autouse=True)
def reset_current_span():
    try:
        yield
    finally:
        tracing.set_current_span(None)


class SomeObject:

    def method(self):
        return 42


class LabeledObject:

    @property
    def shortlabel(self):
        return 'labeled'

    def method(self):
        return 42


def some_function():
    return 42


def test_current_span__default_is_None():
    assert tracing.current_span() is None


def test_set_current_span():
    span = FakeSpan()
    tracing.set_current_span(span)
    assert tracing.current_span() is span
    tracing.set_current_span(None)
    assert tracing.current_span() is None


def test_noop_span():
    span = tracing.noop_span()
    assert isinstance(span, opentracing.Span)
    with span:
        pass  # noop span can be used as a context manager.


def test_finish_span__no_span():
    tracing.finish_span(None)  # does not raise


def test_finish_span():
    span = FakeSpan()
    tracing.finish_span(span)
    assert span.finished == 1
    assert not span.exit_args


def test_finish_span__error():
    span = FakeSpan()
    exc = KeyError('foo')
    try:
        raise exc
    except KeyError as raised:
        tracing.finish_span(span, error=raised)
    assert span.finished == 0
    typ, val, tb = span.exit_args[0]
    assert typ is KeyError
    assert val is exc
    assert tb is exc.__traceback__


def test_finish_span__error_is_None():
    span = FakeSpan()
    tracing.finish_span(span, error=None)
    assert span.finished == 1


def test_operation_name_from_fun__function():
    assert tracing.operation_name_from_fun(some_function) == 'some_function'


def test_operation_name_from_fun__method():
    # the object name is removed from the function label.
    assert tracing.operation_name_from_fun(
        SomeObject().method) == 'SomeObject-.method'


def test_operation_name_from_fun__method_no_common_prefix():
    # object label is kept in full when the function label
    # does not start with it.
    assert tracing.operation_name_from_fun(
        LabeledObject().method) == 'labeled-LabeledObject.method'


def test_traced_from_parent_span__no_parent_no_current(tracer):
    fun = tracing.traced_from_parent_span()(some_function)
    assert fun() == 42
    assert not tracer.spans


def test_traced_from_parent_span__explicit_parent(parent_span, tracer):
    callback = Mock(name='callback')
    seen = []

    def fun(arg, kw=None):
        seen.append((arg, kw, tracing.current_span()))
        return 'ret'

    traced = tracing.traced_from_parent_span(
        parent_span, callback=callback, foo=1)(fun, bar=2)

    assert traced(303, kw='K') == 'ret'

    child, = tracer.spans
    assert child.operation_name == tracing.operation_name_from_fun(fun)
    assert child.child_of is parent_span
    assert child.tags == {'foo': 1, 'bar': 2}
    callback.assert_called_once_with(child)
    assert child.entered == 1
    assert child.exit_args == [(None, None, None)]
    # the child span is current while the function is executing,
    # and the parent span is restored afterwards.
    assert seen == [(303, 'K', child)]
    assert tracing.current_span() is parent_span


def test_traced_from_parent_span__uses_current_span(parent_span, tracer):
    tracing.set_current_span(parent_span)
    traced = tracing.traced_from_parent_span()(some_function)
    assert traced() == 42
    child, = tracer.spans
    assert child.child_of is parent_span
    assert tracing.current_span() is parent_span


def test_traced_from_parent_span__error(parent_span, tracer):
    exc = KeyError('foo')

    def raising():
        raise exc

    traced = tracing.traced_from_parent_span(parent_span)(raising)
    with pytest.raises(KeyError):
        traced()
    child, = tracer.spans
    typ, val, tb = child.exit_args[0]
    assert typ is KeyError
    assert val is exc
    # XXX the current span is not restored when the traced function
    # raises: call_with_trace re-raises without calling the on_exit
    # callback (see suspected bug in faust/utils/tracing.py).
    assert tracing.current_span() is child


@pytest.mark.asyncio
async def test_traced_from_parent_span__async(parent_span, tracer):
    async def fun():
        return 'ret'

    traced = tracing.traced_from_parent_span(parent_span)(fun)
    coro = traced()
    child, = tracer.spans
    assert child.exit_args == []
    assert await coro == 'ret'
    assert child.exit_args == [(None, None, None)]
    assert tracing.current_span() is parent_span


@pytest.mark.asyncio
async def test_traced_from_parent_span__async_error(parent_span, tracer):
    exc = ValueError('foo')

    async def fun():
        raise exc

    traced = tracing.traced_from_parent_span(parent_span)(fun)
    with pytest.raises(ValueError):
        await traced()
    child, = tracer.spans
    typ, val, tb = child.exit_args[0]
    assert typ is ValueError
    assert val is exc
    assert tracing.current_span() is parent_span


def test_call_with_trace__sync():
    span = FakeSpan()
    callback = Mock(name='callback')

    assert tracing.call_with_trace(
        span, lambda x, y=None: (x, y), (callback, (1, 2)),
        303, y='K') == (303, 'K')
    assert span.entered == 1
    assert span.exit_args == [(None, None, None)]
    callback.assert_called_once_with(1, 2)


def test_call_with_trace__sync_no_callback():
    span = FakeSpan()
    assert tracing.call_with_trace(span, lambda: 42, None) == 42
    assert span.exit_args == [(None, None, None)]


def test_call_with_trace__sync_raises():
    span = FakeSpan()
    callback = Mock(name='callback')
    exc = RuntimeError('foo')

    def raising():
        raise exc

    with pytest.raises(RuntimeError):
        tracing.call_with_trace(span, raising, (callback, ()))
    typ, val, tb = span.exit_args[0]
    assert typ is RuntimeError
    assert val is exc
    callback.assert_not_called()


@pytest.mark.asyncio
async def test_call_with_trace__async():
    span = FakeSpan()
    callback = Mock(name='callback')

    async def fun(arg):
        await asyncio.sleep(0)
        return arg

    ret = tracing.call_with_trace(span, fun, (callback, ('cb',)), 303)
    assert span.exit_args == []
    callback.assert_not_called()
    assert await ret == 303
    assert span.exit_args == [(None, None, None)]
    callback.assert_called_once_with('cb')


@pytest.mark.asyncio
async def test_call_with_trace__async_raises():
    span = FakeSpan()
    callback = Mock(name='callback')
    exc = RuntimeError('foo')

    async def fun():
        raise exc

    with pytest.raises(RuntimeError):
        await tracing.call_with_trace(span, fun, (callback, ('cb',)))
    typ, val, tb = span.exit_args[0]
    assert typ is RuntimeError
    assert val is exc
    callback.assert_called_once_with('cb')


@pytest.mark.asyncio
async def test_call_with_trace__async_raises_no_callback():
    span = FakeSpan()
    exc = RuntimeError('foo')

    async def fun():
        raise exc

    with pytest.raises(RuntimeError):
        await tracing.call_with_trace(span, fun, None)
    typ, val, tb = span.exit_args[0]
    assert typ is RuntimeError
    assert val is exc


@pytest.mark.asyncio
async def test_call_with_trace__async_no_callback():
    span = FakeSpan()

    async def fun():
        return 42

    assert await tracing.call_with_trace(span, fun, None) == 42
    assert span.exit_args == [(None, None, None)]
