import pytest
from faust.utils.codegen import (
    CompareMethod,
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


@pytest.mark.parametrize('name,args,kwargs,expected', [
    ('NAME', (), {}, 'NAME()'),
    ('NAME', (1, 2.3, 3), {}, 'NAME(1, 2.3, 3)'),
    ('NAME', (1, 2.3, 3), {'foo': 'bar'}, "NAME(1, 2.3, 3, foo='bar')"),
    ('NAME', (1, 2.3, 3), {'foo': 'bar', 'xaz': 300.3},
     "NAME(1, 2.3, 3, foo='bar', xaz=300.3)"),
])
def test_reprcall(name, args, kwargs, expected):
    assert reprcall(name, args, kwargs) == expected


def test_Function__with_return_type():
    fun = Function('add', ['a', 'b'], ['return a + b'],
                   return_type=int, globals={}, locals={})
    assert fun(2, 3) == 5
    assert fun.__annotations__['return'] is int
    assert fun.__sourcecode__ == (
        'def add(a, b)->_return_type:\n    return a + b')


def test_Function__without_return_type():
    fun = Function('add', ['a', 'b'], ['return a + b'],
                   globals={}, locals={})
    assert fun(2, 3) == 5
    assert 'return' not in fun.__annotations__
    assert '->' not in fun.__sourcecode__


def test_Function__argsep():
    fun = Function('add', ['a', 'b'], ['return a + b'],
                   argsep=',', globals={}, locals={})
    assert fun.__sourcecode__.startswith('def add(a,b)')


def test_build_function__no_locals():
    with pytest.raises(AssertionError):
        build_function('foo', 'def foo(): return 1')


def test_Method():
    method = Method('mul', ['a'], ['return self.x * a'],
                    globals={}, locals={})

    class Obj:
        x = 3
        mul = method

    assert Obj().mul(4) == 12
    assert method.__code__.co_varnames[0] == 'self'


def test_InitMethod():
    init = InitMethod(['x', 'y=2'], ['self.x = x', 'self.y = y'],
                      globals={}, locals={})

    class Obj:
        __init__ = init

    obj = Obj(1)
    assert (obj.x, obj.y) == (1, 2)
    assert init.__annotations__['return'] == 'None'


def test_HashMethod():
    hasher = HashMethod(['x', 'y'], globals={}, locals={})

    class Obj:
        x = 1
        y = 2
        __hash__ = hasher

    assert hash(Obj()) == hash((1, 2))


def test_HashMethod__no_attrs():
    hasher = HashMethod([], globals={}, locals={})

    class Obj:
        __hash__ = hasher

    assert hash(Obj()) == hash(())


def test_CompareMethod__not_implemented_for_other_type():
    eq = EqMethod(['x'], globals={}, locals={})

    class Obj:
        x = 1
        __eq__ = eq

    class Other:
        x = 1

    assert Obj() == Obj()
    assert Obj().__eq__(Other()) is NotImplemented


def test_CompareMethod():
    lt = CompareMethod(name='__lt__', op='<', fields=['x'],
                       globals={}, locals={})

    class Obj:
        def __init__(self, x):
            self.x = x
        __lt__ = lt

    assert Obj(1) < Obj(2)
    assert not Obj(2) < Obj(1)


@pytest.mark.parametrize('obj_name,attrs,expected', [
    ('self', [], '()'),
    ('self', ['x'], '(self.x,)'),
    ('other', ['x', 'y'], '(other.x,other.y,)'),
])
def test_obj_attrs_tuple(obj_name, attrs, expected):
    assert obj_attrs_tuple(obj_name, attrs) == expected


@pytest.mark.parametrize('kwargs,expected', [
    ({}, 'def foo(a, b):\n    return a'),
    ({'indentlevel': 1}, '    def foo(a, b):\n        return a'),
    ({'indentspaces': 2}, 'def foo(a, b):\n  return a'),
    ({'argsep': ','}, 'def foo(a,b):\n    return a'),
])
def test_build_function_source(kwargs, expected):
    assert build_function_source(
        'foo', ['a', 'b'], ['return a'], **kwargs) == expected


def test_build_closure_source():
    assert build_closure_source(
        'inner', ['a'], ['return a + offset'],
        closures={'offset': 'OFFSET'},
        outer_args=['start'],
    ) == ('def __outer__(start):\n'
          '    offset = OFFSET\n'
          '    def inner(a):\n'
          '        return a + offset\n'
          '    return inner')


def test_build_closure():
    source = build_closure_source(
        'inner', ['a'], ['return a + offset'],
        closures={'offset': 'OFFSET'},
        outer_args=[],
        return_type=int,
    )
    namespace = {'OFFSET': 10}
    fun = build_closure(
        '__outer__', source, return_type=int,
        globals=namespace, locals=namespace)
    assert fun(2) == 12
    assert fun.__annotations__['return'] is int
    assert fun.__sourcecode__ == source


@pytest.mark.parametrize('Generator,op', [
    (NeMethod, '!='),
    (GeMethod, '>='),
    (GtMethod, '>'),
    (LeMethod, '<='),
    (LtMethod, '<'),
])
def test_compare_method_generators(Generator, op):
    method = Generator(['x'], globals={}, locals={})

    class Obj:
        def __init__(self, x):
            self.x = x

    for left, right in [(1, 1), (1, 2), (2, 1)]:
        expected = eval(f'{left} {op} {right}')  # noqa: S307
        assert method(Obj(left), Obj(right)) is expected


def test_build_closure__without_return_type():
    source = build_closure_source(
        'inner', ['a'], ['return a * 2'],
        closures={}, outer_args=[],
    )
    namespace = {}
    fun = build_closure(
        '__outer__', source, globals=namespace, locals=namespace)
    assert fun(3) == 6
    assert 'return' not in fun.__annotations__


def test_build_closure__no_locals():
    with pytest.raises(AssertionError):
        build_closure('__outer__', 'def __outer__(): pass')
