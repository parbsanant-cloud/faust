import asyncio
import pytest
from faust.utils import tracing


class FakeSpan:
    """Span recording enter/exit/finish, without an opentracing backend."""

    def __init__(self, tracer=None, operation_name=None,
                 child_of=None, tags=None):
        self.tracer = tracer
        self.operation_name = operation_name
        self.child_of = child_of
        self.tags = tags if tags is not None else {}
        self.entered = 0
        self.exits = []
        self.finished = 0

    def __enter__(self):
        self.entered += 1
        return self

    def __exit__(self, typ=None, val=None, tb=None):
        self.exits.append((typ, val, tb))
        return None

    def finish(self):
        self.finished += 1

    @property
    def errors(self):
        return [val for _, val, _ in self.exits if val is not None]


class FakeTracer:

    def __init__(self):
        self.spans = []

    def start_span(self, operation_name=None, child_of=None, tags=None):
        span = FakeSpan(self, operation_name, child_of, tags)
        self.spans.append(span)
        return span


@pytest.fixture()
def tracer():
    return FakeTracer()


@pytest.fixture(autouse=True)
def clean_current_span():
    tracing.set_current_span(None)
    yield
    tracing.set_current_span(None)


class Service:

    def method(self):
        return 42


def some_function():
    return 42


class test_current_span:

    def test_no_span_set(self):
        assert tracing.current_span() is None

    def test_set_current_span(self, *, tracer):
        span = tracer.start_span(operation_name='foo')
        tracing.set_current_span(span)
        assert tracing.current_span() is span
        tracing.set_current_span(None)
        assert tracing.current_span() is None


class test_noop_span:

    def test_is_reusable_noop(self):
        span = tracing.noop_span()
        with span:
            pass
        span.finish()
        span.set_tag('foo', 'bar')
        assert tracing.noop_span() is not None


class test_finish_span:

    def test_no_span(self):
        tracing.finish_span(None)
        tracing.finish_span(None, error=KeyError('foo'))

    def test_finish(self, *, tracer):
        span = tracer.start_span()
        tracing.finish_span(span)
        assert span.finished == 1
        assert not span.exits

    def test_finish__error(self, *, tracer):
        span = tracer.start_span()
        exc = KeyError('foo')
        tracing.finish_span(span, error=exc)
        assert span.finished == 0
        assert span.errors == [exc]


class test_operation_name_from_fun:

    def test_function(self):
        assert tracing.operation_name_from_fun(
            some_function) == 'some_function'

    def test_bound_method(self):
        service = Service()
        name = tracing.operation_name_from_fun(service.method)
        assert name.startswith('Service-')
        assert name.endswith('method')

    def test_lambda(self):
        assert tracing.operation_name_from_fun(lambda: None)


class test_call_with_trace:

    def test_sync(self, *, tracer):
        span = tracer.start_span()
        assert tracing.call_with_trace(
            span, lambda x, y: x + y, None, 2, y=3) == 5
        assert span.entered == 1
        assert span.exits == [(None, None, None)]

    def test_sync__callback(self, *, tracer):
        span = tracer.start_span()
        called = []
        callback = (lambda *args: called.append(args), (1, 2))
        tracing.call_with_trace(span, lambda: 'x', callback)
        assert called == [(1, 2)]

    def test_sync__raises(self, *, tracer):
        span = tracer.start_span()
        called = []

        def raising():
            raise KeyError('foo')

        with pytest.raises(KeyError):
            tracing.call_with_trace(
                span, raising, (lambda: called.append(1), ()))
        assert isinstance(span.exits[0][1], KeyError)
        # callback is not called when the function raises synchronously
        assert called == []

    @pytest.mark.asyncio
    async def test_async(self, *, tracer):
        span = tracer.start_span()
        called = []

        async def fun(x):
            return x * 2

        ret = tracing.call_with_trace(
            span, fun, (lambda: called.append(1), ()), 4)
        assert asyncio.iscoroutine(ret)
        assert span.entered == 1
        assert not span.exits
        assert await ret == 8
        assert span.exits == [(None, None, None)]
        assert called == [1]

    @pytest.mark.asyncio
    async def test_async__raises(self, *, tracer):
        span = tracer.start_span()
        called = []

        async def fun():
            raise KeyError('foo')

        with pytest.raises(KeyError):
            await tracing.call_with_trace(
                span, fun, (lambda: called.append(1), ()))
        assert isinstance(span.exits[0][1], KeyError)
        assert called == [1]


class test_traced_from_parent_span:

    def test_no_parent_span(self):
        fun = tracing.traced_from_parent_span()(lambda x: x + 1)
        assert fun(1) == 2
        assert tracing.current_span() is None

    def test_explicit_parent_span(self, *, tracer):
        parent = tracer.start_span(operation_name='parent')
        callbacks = []
        fun = tracing.traced_from_parent_span(
            parent, callback=callbacks.append, foo=1)(some_function)
        assert fun() == 42
        child = tracer.spans[-1]
        assert child is not parent
        assert child.operation_name == 'some_function'
        assert child.child_of is parent
        assert child.tags == {'foo': 1}
        assert callbacks == [child]
        assert child.entered == 1
        assert child.exits == [(None, None, None)]
        # current span restored to the parent span afterwards
        assert tracing.current_span() is parent

    def test_current_span_used_as_parent(self, *, tracer):
        parent = tracer.start_span(operation_name='parent')
        tracing.set_current_span(parent)
        fun = tracing.traced_from_parent_span()(some_function)
        assert fun() == 42
        assert tracer.spans[-1].child_of is parent
        assert tracing.current_span() is parent

    def test_traced__raises(self, *, tracer):
        parent = tracer.start_span(operation_name='parent')

        def raising():
            raise ValueError('foo')

        fun = tracing.traced_from_parent_span(parent)(raising)
        with pytest.raises(ValueError):
            fun()
        child = tracer.spans[-1]
        assert isinstance(child.exits[0][1], ValueError)

    def test_keeps_function_metadata(self, *, tracer):
        fun = tracing.traced_from_parent_span()(some_function)
        assert fun.__name__ == 'some_function'

    @pytest.mark.asyncio
    async def test_traced_coroutine(self, *, tracer):
        parent = tracer.start_span(operation_name='parent')

        async def fun(x):
            return x + 1

        traced = tracing.traced_from_parent_span(parent)(fun)
        assert await traced(1) == 2
        child = tracer.spans[-1]
        assert child.exits == [(None, None, None)]
        assert tracing.current_span() is parent
