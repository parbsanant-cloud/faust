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


@pytest.mark.parametrize('name,args,kwargs,expected', [
    ('NAME', (), {}, 'NAME()'),
    ('NAME', (1, 2.3, 3), {}, 'NAME(1, 2.3, 3)'),
    ('NAME', (1, 2.3, 3), {'foo': 'bar'}, "NAME(1, 2.3, 3, foo='bar')"),
    ('NAME', (1, 2.3, 3), {'foo': 'bar', 'xaz': 300.3},
     "NAME(1, 2.3, 3, foo='bar', xaz=300.3)"),
])
def test_reprcall(name, args, kwargs, expected):
    assert reprcall(name, args, kwargs) == expected


class test_Function:

    def test_generates_callable(self):
        fun = Function('addup', ['x', 'y'], ['return x + y'],
                       globals={}, locals={})
        assert fun(2, 3) == 5
        assert fun.__name__ == 'addup'
        assert fun.__sourcecode__ == 'def addup(x, y):\n    return x + y'

    def test_return_type(self):
        fun = Function('one', [], ['return 1'],
                       globals={}, locals={}, return_type=int)
        assert fun.__annotations__['return'] is int
        assert '->_return_type' in fun.__sourcecode__
        assert fun() == 1

    def test_globals_are_available_to_body(self):
        fun = Function('double', ['x'], ['return MULTIPLIER * x'],
                       globals={'MULTIPLIER': 2}, locals={})
        assert fun(3) == 6

    def test_custom_argsep(self):
        fun = Function('addup', ['x', 'y'], ['return x + y'],
                       globals={}, locals={}, argsep=',')
        assert fun.__sourcecode__.startswith('def addup(x,y)')

    def test_requires_locals(self):
        with pytest.raises(AssertionError):
            Function('foo', [], ['return 1'])


class test_Method:

    def test_adds_self_argument(self):
        method = Method('add_to_x', ['y'], ['return self.x + y'],
                        globals={}, locals={})
        assert method.__sourcecode__.startswith('def add_to_x(self, y):')

        class X:
            x = 10
            add_to_x = method

        assert X().add_to_x(5) == 15


class test_InitMethod:

    def test_init(self):
        init = InitMethod(['x', 'y'], ['self.x = x', 'self.y = y'],
                          globals={}, locals={})
        assert init.__name__ == '__init__'
        assert init.__annotations__['return'] == 'None'

        class X:
            __init__ = init

        x = X(1, y=2)
        assert (x.x, x.y) == (1, 2)


class test_HashMethod:

    def test_hash(self):
        class X:
            __hash__ = HashMethod(['x', 'y'], globals={}, locals={})

            def __init__(self, x, y):
                self.x, self.y = x, y

        assert hash(X(1, 2)) == hash((1, 2))
        assert hash(X(1, 2)) == hash(X(1, 2))
        assert hash(X(1, 2)) != hash(X(2, 1))

    def test_hash__no_attrs(self):
        class X:
            __hash__ = HashMethod([], globals={}, locals={})

        assert hash(X()) == hash(())


class test_CompareMethod:

    @pytest.fixture()
    def Point(self):
        class Point:
            __eq__ = EqMethod(['x', 'y'], globals={}, locals={})
            __ne__ = NeMethod(['x', 'y'], globals={}, locals={})
            __le__ = LeMethod(['x', 'y'], globals={}, locals={})
            __lt__ = LtMethod(['x', 'y'], globals={}, locals={})
            __ge__ = GeMethod(['x', 'y'], globals={}, locals={})
            __gt__ = GtMethod(['x', 'y'], globals={}, locals={})

            def __init__(self, x, y):
                self.x, self.y = x, y

        return Point

    def test_eq(self, Point):
        assert Point(1, 2) == Point(1, 2)
        assert not Point(1, 2) == Point(1, 3)

    def test_ne(self, Point):
        assert Point(1, 2) != Point(1, 3)
        assert not Point(1, 2) != Point(1, 2)

    def test_lt_le_gt_ge(self, Point):
        assert Point(1, 2) < Point(1, 3)
        assert Point(1, 2) <= Point(1, 2)
        assert Point(1, 3) > Point(1, 2)
        assert Point(1, 2) >= Point(1, 2)

    def test_other_class_is_not_equal(self, Point):
        class Other:
            x, y = 1, 2

        # returning NotImplemented makes Python fall back to identity
        assert Point(1, 2).__eq__(Other()) is NotImplemented
        assert Point(1, 2) != Other()

    def test_other_class_is_unorderable(self, Point):
        class Other:
            x, y = 1, 2

        assert Point(1, 2).__lt__(Other()) is NotImplemented
        with pytest.raises(TypeError):
            Point(1, 2) < Other()


class test_build_function_source:

    def test_no_return_type(self):
        assert build_function_source('foo', ['x'], ['return x']) == (
            'def foo(x):\n    return x')

    def test_return_type(self):
        assert build_function_source(
            'foo', ['x'], ['return x'], return_type=int) == (
            'def foo(x)->_return_type:\n    return x')

    def test_indentlevel_and_indentspaces(self):
        assert build_function_source(
            'foo', [], ['pass'], indentlevel=1, indentspaces=2) == (
            '  def foo():\n    pass')

    def test_multiple_body_lines(self):
        assert build_function_source('foo', [], ['x = 1', 'return x']) == (
            'def foo():\n    x = 1\n    return x')


class test_build_function:

    def test_return_type_added_to_locals(self):
        locals = {}
        fun = build_function(
            'foo',
            build_function_source('foo', [], ['return 1'], return_type=int),
            return_type=int,
            globals={},
            locals=locals,
        )
        assert locals['_return_type'] is int
        assert fun.__annotations__['return'] is int

    def test_requires_locals(self):
        with pytest.raises(AssertionError):
            build_function('foo', 'def foo(): return 1', locals=None)


class test_build_closure:

    def test_closure_source(self):
        assert build_closure_source(
            'inner', ['x'], ['return x + offset'],
            closures={'offset': 'OFFSET'}) == (
            'def __outer__():\n'
            '    offset = OFFSET\n'
            '    def inner(x):\n'
            '        return x + offset\n'
            '    return inner')

    def test_closure_source__custom_outer(self):
        source = build_closure_source(
            'inner', [], ['return 1'],
            outer_name='__mkinner__', outer_args=['a', 'b'],
            closures={})
        assert source.startswith('def __mkinner__(a, b):')

    def test_build_closure(self):
        source = build_closure_source(
            'add_offset', ['x'], ['return x + offset'],
            closures={'offset': 'OFFSET'})
        namespace = {'OFFSET': 10}
        fun = build_closure(
            '__outer__', source, globals=namespace, locals=namespace)
        assert fun(5) == 15
        assert fun.__sourcecode__ == source

    def test_build_closure__with_args_and_return_type(self):
        source = build_closure_source(
            'add_offset', ['x'], ['return x + offset'],
            outer_args=['offset'],
            closures={},
            return_type=int)
        namespace = {}
        fun = build_closure(
            '__outer__', source, 30,
            return_type=int, globals=namespace, locals=namespace)
        assert namespace['_return_type'] is int
        assert fun.__annotations__['return'] is int
        assert fun(2) == 32

    def test_requires_locals(self):
        with pytest.raises(AssertionError):
            build_closure('__outer__', 'def __outer__(): pass', locals=None)


@pytest.mark.parametrize('obj_name,attrs,expected', [
    ('self', [], '()'),
    ('self', ['x'], '(self.x,)'),
    ('other', ['x', 'y'], '(other.x,other.y,)'),
])
def test_obj_attrs_tuple(obj_name, attrs, expected):
    assert obj_attrs_tuple(obj_name, attrs) == expected
