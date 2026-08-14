import pytest
from faust.utils.codegen import (
    EqMethod,
    Function,
    GeMethod,
    GtMethod,
    HashMethod,
    InitMethod,
    LeMethod,
    LtMethod,
    Method,
    NeMethod,
    build_closure,
    build_closure_source,
    build_function,
    build_function_source,
    obj_attrs_tuple,
    reprcall,
    reprkwargs,
)


@pytest.mark.parametrize('input,expected', [
    ({}, ''),
    ({'foo': 'bar'}, "foo='bar'"),
    ({'foo': 'bar', 'xaz': 300.3}, "foo='bar', xaz=300.3"),
])
def test_reprkwargs(input, expected):
    assert reprkwargs(input) == expected


def test_reprkwargs__custom_sep_and_fmt():
    assert reprkwargs(
        {'foo': 'bar', 'x': 3}, sep=';', fmt='{0}->{1}') == "foo->'bar';x->3"


@pytest.mark.parametrize('name,args,kwargs,expected', [
    ('NAME', (), {}, 'NAME()'),
    ('NAME', (1, 2.3, 3), {}, 'NAME(1, 2.3, 3)'),
    ('NAME', (1, 2.3, 3), {'foo': 'bar'}, "NAME(1, 2.3, 3, foo='bar')"),
    ('NAME', (1, 2.3, 3), {'foo': 'bar', 'xaz': 300.3},
     "NAME(1, 2.3, 3, foo='bar', xaz=300.3)"),
])
def test_reprcall(name, args, kwargs, expected):
    assert reprcall(name, args, kwargs) == expected


def test_reprcall__only_kwargs():
    # no separator is added when there are no positional arguments.
    assert reprcall('NAME', (), {'foo': 1}) == 'NAME(foo=1)'


@pytest.mark.parametrize('obj_name,attrs,expected', [
    ('self', [], '()'),
    ('self', ['x'], '(self.x,)'),
    ('other', ['x', 'y'], '(other.x,other.y,)'),
])
def test_obj_attrs_tuple(obj_name, attrs, expected):
    assert obj_attrs_tuple(obj_name, attrs) == expected


class test_build_function_source:

    def test_no_return_type(self):
        assert build_function_source('foo', ['x', 'y'], ['return x']) == (
            'def foo(x, y):\n    return x')

    def test_with_return_type(self):
        assert build_function_source(
            'foo', ['x'], ['return x'], return_type=int) == (
            'def foo(x)->_return_type:\n    return x')

    def test_indentlevel_and_argsep(self):
        assert build_function_source(
            'foo', ['x', 'y'], ['return x', 'return y'],
            indentlevel=1, indentspaces=2, argsep=',') == (
            '  def foo(x,y):\n    return x\n    return y')


class test_build_function:

    def test_returns_callable(self):
        locals = {}
        source = 'def foo(x):\n    return x * 2'
        fun = build_function('foo', source, locals=locals)
        assert fun(2) == 4
        assert fun.__sourcecode__ == source

    def test_return_type_added_to_locals(self):
        locals = {}
        fun = build_function(
            'foo', 'def foo(x)->_return_type:\n    return x',
            return_type=int, locals=locals)
        assert locals['_return_type'] is int
        assert fun.__annotations__['return'] is int

    def test_globals(self):
        globals = {'MULTIPLIER': 3}
        locals = {}
        fun = build_function(
            'foo', 'def foo(x):\n    return x * MULTIPLIER',
            globals=globals, locals=locals)
        assert fun(3) == 9

    def test_requires_locals(self):
        with pytest.raises(AssertionError):
            build_function('foo', 'def foo(): pass')


class test_build_closure:

    def test_closure(self):
        source = build_closure_source(
            'inner', ['x'], ['return x + outer_arg + CONST'],
            outer_name='outer',
            outer_args=['outer_arg'],
            closures={'CONST': 'GLOBAL_CONST'},
        )
        locals = {}
        fun = build_closure(
            'outer', source, 10,
            globals={'GLOBAL_CONST': 100}, locals=locals)
        assert fun(1) == 111
        assert fun.__sourcecode__ == source

    def test_return_type_added_to_locals(self):
        source = build_closure_source(
            'inner', [], ['return 1'],
            outer_name='outer',
            closures={},
            return_type=int,
        )
        assert '->_return_type' in source
        locals = {}
        # NOTE: build_closure adds ``_return_type`` to locals, but the
        # inner ``def`` is executed inside the body of the outer function,
        # where names are resolved from globals: so the annotation cannot
        # be resolved (current behavior).
        with pytest.raises(NameError):
            build_closure('outer', source, return_type=int, locals=locals)
        assert locals['_return_type'] is int

        # passing the return type in globals does work.
        fun = build_closure(
            'outer', source, return_type=int,
            globals={'_return_type': int}, locals={})
        assert fun() == 1
        assert fun.__annotations__['return'] is int

    def test_requires_locals(self):
        with pytest.raises(AssertionError):
            build_closure('outer', 'def outer(): pass')


class test_Function:

    def test_compiles_function(self):
        fun = Function('foo', ['x', 'y'], ['return x + y'], locals={})
        assert fun(1, 2) == 3
        assert fun.__name__ == 'foo'

    def test_return_type(self):
        fun = Function(
            'foo', ['x'], ['return x'], return_type=int, locals={})
        assert fun.__annotations__['return'] is int

    def test_globals(self):
        fun = Function(
            'foo', [], ['return VALUE'], globals={'VALUE': 42}, locals={})
        assert fun() == 42

    def test_argsep(self):
        fun = Function(
            'foo', ['x', 'y'], ['return (x, y)'], argsep=',', locals={})
        assert 'def foo(x,y):' in fun.__sourcecode__


class test_Method:

    def test_adds_self_argument(self):
        method = Method('foo', ['x'], ['return (self, x)'], locals={})

        class X:
            foo = method

        obj = X()
        assert obj.foo(3) == (obj, 3)


class test_InitMethod:

    def test_generates_init(self):
        init = InitMethod(['x', 'y'], ['self.x = x', 'self.y = y'], locals={})

        class X:
            __init__ = init

        obj = X(1, y=2)
        assert (obj.x, obj.y) == (1, 2)
        assert init.__name__ == '__init__'
        assert init.__annotations__['return'] == 'None'


class test_HashMethod:

    def test_hash_of_attributes(self):
        class X:
            __hash__ = HashMethod(['x', 'y'], locals={})

            def __init__(self, x, y):
                self.x, self.y = x, y

        assert hash(X(1, 2)) == hash((1, 2))
        assert hash(X(1, 2)) == hash(X(1, 2))
        assert hash(X(1, 2)) != hash(X(1, 3))

    def test_no_attributes(self):
        class X:
            __hash__ = HashMethod([], locals={})

        assert hash(X()) == hash(())


class test_CompareMethod:

    def _type(self, name, method):
        class X:

            def __init__(self, x, y):
                self.x, self.y = x, y

        setattr(X, name, method(['x', 'y'], locals={}))
        return X

    def test_eq(self):
        X = self._type('__eq__', EqMethod)
        assert X(1, 2) == X(1, 2)
        assert not (X(1, 2) == X(1, 3))

    def test_eq__different_class(self):
        X = self._type('__eq__', EqMethod)
        Y = self._type('__eq__', EqMethod)
        # returns NotImplemented for other classes, so falls back to
        # identity comparison.
        assert X(1, 2) != Y(1, 2)
        assert X.__eq__(X(1, 2), Y(1, 2)) is NotImplemented

    def test_ne(self):
        X = self._type('__ne__', NeMethod)
        assert X(1, 2) != X(1, 3)
        assert not (X(1, 2) != X(1, 2))

    def test_le(self):
        X = self._type('__le__', LeMethod)
        assert X(1, 2) <= X(1, 2)
        assert X(1, 2) <= X(1, 3)
        assert not (X(1, 3) <= X(1, 2))

    def test_lt(self):
        X = self._type('__lt__', LtMethod)
        assert X(1, 2) < X(1, 3)
        assert not (X(1, 2) < X(1, 2))

    def test_ge(self):
        X = self._type('__ge__', GeMethod)
        assert X(1, 3) >= X(1, 2)
        assert not (X(1, 2) >= X(1, 3))

    def test_gt(self):
        X = self._type('__gt__', GtMethod)
        assert X(1, 3) > X(1, 2)
        assert not (X(1, 2) > X(1, 2))
