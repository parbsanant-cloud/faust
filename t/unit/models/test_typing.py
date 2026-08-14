from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
from typing import (
    Any,
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Union,
)
import pytest
from mode.utils.mocks import Mock, patch
from faust.models import Record
from faust.models.typing import (
    NodeType,
    RootNode,
    TypeExpression,
    TypeInfo,
    UnionNode,
    Variable,
    _is_NoneType,
    qualname_to_identifier,
)
from faust.types import ModelT


class X(Record, namespace='t.unit.models.test_typing.X'):
    val: int


class Y(Record, namespace='t.unit.models.test_typing.Y'):
    val: str


class NT(NamedTuple):
    foo: X
    bar: int


class NotANamedTuple(tuple):
    ...


class MyUserType:

    def __init__(self, value):
        self.value = value

    def __eq__(self, other):
        return type(other) is type(self) and other.value == self.value

    def __hash__(self):
        return hash(self.value)


def coerce_user_type(value):
    return MyUserType(value)


def compile_expr(typ, **kwargs):
    expr = TypeExpression(typ, **kwargs)
    return expr, expr.as_function(globals=globals())


def _py39_is_union(typ):
    return getattr(typ, '__origin__', None) is Union


def _py39_is_optional(typ):
    return (_py39_is_union(typ) and
            type(None) in getattr(typ, '__args__', ()))


@contextmanager
def fixed_union_detection():
    """Make Union/Optional detection work on Python 3.9+.

    ``mode.utils.objects.is_union``/``is_optional`` compare
    ``typ.__class__.__name__`` to ``'_GenericAlias'``, but in Python 3.9
    ``Union[x, y]`` is a ``_UnionGenericAlias``, so unions and optionals
    are not detected at all (see :class:`test_optional_regression`).

    This patches in working implementations so that the union/optional
    code generation in :mod:`faust.models.typing` can be tested.
    """
    with patch('faust.models.typing.is_union', new=_py39_is_union):
        with patch('faust.models.typing.is_optional', new=_py39_is_optional):
            yield


class test_qualname_to_identifier:

    @pytest.mark.parametrize('input,expected', [
        ('foo.bar.Baz', 'foo__bar__Baz'),
        ('foo.<locals>.Baz', 'foo__locals__Baz'),
        ('foo@bar', 'foo__bar'),
        ('already_ok', 'already_ok'),
    ])
    def test_translate(self, input, expected):
        assert qualname_to_identifier(input) == expected


class test_Variable:

    def test_str__no_getitem(self):
        assert str(Variable('a')) == 'a'

    def test_str__with_getitem(self):
        assert str(Variable('a')[3]) == 'a[3]'

    def test_repr(self):
        assert repr(Variable('a')[1]) == '<Variable: a[1]>'

    def test_getitem_returns_new_variable(self):
        a = Variable('a')
        b = a[0]
        assert b is not a
        assert a.getitem is None
        assert b.getitem == 0
        assert b.name == 'a'

    def test_clone__keeps_getitem_by_default(self):
        a = Variable('a', getitem=2)
        assert str(a.clone()) == 'a[2]'
        assert str(a.clone(name='b')) == 'b[2]'
        assert str(a.clone(getitem=None)) == 'a'

    def test_next_identifier(self):
        a = Variable('a', getitem=1)
        b = a.next_identifier()
        # getitem is dropped for the new variable.
        assert str(b) == 'b'
        assert str(b.next_identifier()) == 'c'

    def test_next_identifier__after_z(self):
        # SUSPECTED BUG (not fixed here): the intention is clearly to grow
        # the name to 'za' when running out of letters, but the appended
        # character is immediately overwritten by chr(ord('z') + 1),
        # producing the invalid identifier 'z{'.
        # This only affects type expressions nested more than 25 levels deep.
        assert str(Variable('z').next_identifier()) == 'z{'

    @pytest.mark.xfail(strict=True, reason='Variable.next_identifier is buggy')
    def test_next_identifier__wraps_after_z(self):
        assert str(Variable('z').next_identifier()) == 'za'


class test_TypeInfo:

    def test_inspect_type__not_optional(self):
        info = TypeExpression.inspect_type(List[int])
        assert info == TypeInfo(
            type=List[int], args=(int,), is_optional=False)

    def test_inspect_type__no_args(self):
        assert TypeExpression.inspect_type(str) == TypeInfo(
            type=str, args=(), is_optional=False)

    def test_inspect_type__optional_single_arg(self):
        with fixed_union_detection():
            info = TypeExpression.inspect_type(Optional[int])
        # Optional[int] is unrolled to int + is_optional=True
        assert info == TypeInfo(type=int, args=(), is_optional=True)

    def test_inspect_type__optional_union_of_many(self):
        typ = Union[int, str, None]
        with fixed_union_detection():
            info = TypeExpression.inspect_type(typ)
        # cannot be unrolled: the union is kept as is.
        assert info.type is typ
        assert info.is_optional
        assert set(info.args) == {int, str, type(None)}


class test_optional_regression:

    def test_union_detection_is_broken_on_this_python(self):
        """Document that Union/Optional are not detected on Python 3.9+.

        ``mode.utils.objects.is_optional``/``is_union`` match on
        ``typ.__class__.__name__ == '_GenericAlias'``, but in Python 3.9
        ``Union[x, y]`` is a ``_UnionGenericAlias`` instance, so unions
        and optional types are not detected anymore.

        This is the root cause of the pre-existing failures in
        ``t/functional/models/test_typing.py`` and
        ``t/functional/test_models.py``, and it is not fixed here.
        """
        expr = TypeExpression(Dict[str, Optional[Set[X]]])
        # the Optional[Set[X]] value type is treated as a scalar,
        # so nested models are never deserialized.
        assert expr.as_comprehension() == '{b: c for b, c in a.items()}'
        assert not expr.found_types[NodeType.MODEL]

    def test_optional_when_detected(self):
        """The generated code for optional fields when detection works."""
        with fixed_union_detection():
            expr = TypeExpression(List[Optional[int]])
            comprehension = expr.as_comprehension()
        assert comprehension == '[(b if b is not None else None) for b in a]'

    def test_optional_model_when_detected(self):
        with fixed_union_detection():
            expr = TypeExpression(Dict[str, Optional[Set[X]]])
            comprehension = expr.as_comprehension()
            fun = expr.as_function(globals=globals())
        assert comprehension == (
            '{b: ({t__unit__models__test_typing__X._from_data_field(d) '
            'for d in c} if c is not None else None) for b, c in a.items()}')
        assert expr.found_types[NodeType.MODEL] == {X}
        assert fun({'a': [X(1).dumps()], 'b': None}) == {
            'a': {X(1)}, 'b': None}


class test_AnyNode:

    def test_any_is_passed_through(self):
        expr, fun = compile_expr(Any)
        assert expr.as_comprehension() == 'a'
        obj = object()
        assert fun(obj) is obj

    def test_nested_any(self):
        expr, fun = compile_expr(List[Any])
        assert fun([1, 'a', None]) == [1, 'a', None]


class test_UnionNode:

    def test_unroll__all_models(self):
        with fixed_union_detection():
            info = TypeExpression.inspect_type(Union[X, Y])
            assert UnionNode._maybe_unroll_union(info).type is ModelT

    def test_unroll__all_literals(self):
        with fixed_union_detection():
            info = TypeExpression.inspect_type(Union[str, int, float])
            assert UnionNode._maybe_unroll_union(info).type is str

    def test_unroll__not_a_union(self):
        info = TypeExpression.inspect_type(List[int])
        assert UnionNode._maybe_unroll_union(info) is info

    def test_unroll__mixed_union_is_kept(self):
        typ = Union[X, int]
        with fixed_union_detection():
            info = TypeExpression.inspect_type(typ)
            assert UnionNode._maybe_unroll_union(info).type is typ

    def test_all_types_match__ignores_NoneType(self):
        assert UnionNode._all_types_match(str, (str, type(None)))
        assert not UnionNode._all_types_match(str, (str, int))

    def test_union_of_models_deserializes(self):
        with fixed_union_detection():
            expr, fun = compile_expr(Union[X, Y])
            assert expr.as_comprehension() == '_Model_._from_data_field(a)'
            assert fun(Y('foo').dumps()) == Y('foo')

    def test_union_of_literals_uses_first_type(self):
        with fixed_union_detection():
            expr, fun = compile_expr(Union[str, int, float])
            assert expr.as_comprehension() == 'a'
            assert fun('foo') == 'foo'

    def test_unsupported_union_raises(self):
        # A union that is neither all-models nor all-literals cannot
        # be deserialized, and must raise NotImplementedError.
        with fixed_union_detection():
            expr = TypeExpression(Union[X, int])
            with pytest.raises(NotImplementedError) as excinfo:
                expr.as_comprehension()
        assert 'not supported' in str(excinfo.value)

    def test_unsupported_union__nested(self):
        with fixed_union_detection():
            expr = TypeExpression(List[Union[X, int]])
            with pytest.raises(NotImplementedError):
                expr.as_comprehension()


class test_DecimalNode:

    def test_comprehension(self):
        expr, fun = compile_expr(Decimal)
        assert expr.as_comprehension() == '_Decimal_(a)'
        assert expr.found_types[NodeType.DECIMAL] == {Decimal}
        assert expr.has_custom_types
        assert not expr.has_generic_types

    @pytest.mark.parametrize('value,expected', [
        ('1.25', Decimal('1.25')),
        (Decimal('1.25'), Decimal('1.25')),
        (None, None),
    ])
    def test_coercion(self, value, expected):
        _, fun = compile_expr(Decimal)
        assert fun(value) == expected

    def test_nested_in_dict(self):
        _, fun = compile_expr(Dict[str, List[Decimal]])
        assert fun({'a': ['1.1', '2.2']}) == {
            'a': [Decimal('1.1'), Decimal('2.2')]}


class test_DatetimeNode:

    def test_comprehension(self):
        expr, fun = compile_expr(datetime)
        assert expr.as_comprehension() == '_iso8601_parse_(a)'
        assert expr.found_types[NodeType.DATETIME] == {datetime}

    def test_coercion__from_string(self):
        now = datetime(2020, 3, 4, 5, 6, 7, 890)
        _, fun = compile_expr(datetime)
        assert fun(now.isoformat()) == now

    def test_coercion__already_datetime(self):
        now = datetime(2020, 3, 4, 5, 6, 7, 890)
        _, fun = compile_expr(datetime)
        assert fun(now) is now

    def test_coercion__none(self):
        _, fun = compile_expr(datetime)
        assert fun(None) is None

    def test_custom_date_parser(self):
        parser = Mock(name='date_parser')
        _, fun = compile_expr(datetime, date_parser=parser)
        assert fun('2020-01-01') is parser.return_value
        parser.assert_called_once_with('2020-01-01')

    def test_default_date_parser_used(self):
        from faust.utils.iso8601 import parse
        assert TypeExpression(datetime).date_parser is parse

    def test_nested_in_mapping(self):
        d1 = datetime(2019, 1, 1, 1, 1, 1)
        d2 = datetime(2019, 2, 2, 2, 2, 2)
        _, fun = compile_expr(Mapping[datetime, datetime])
        assert fun({d1.isoformat(): d2.isoformat()}) == {d1: d2}


class test_NamedTupleNode:

    def test_comprehension(self):
        expr = TypeExpression(NT)
        comprehension = expr.as_comprehension()
        assert comprehension.startswith('namedtuple_')
        assert 'foo=' in comprehension
        assert 'bar=a[1]' in comprehension
        assert expr.has_nonfield_types
        assert expr.has_generic_types

    def test_deserialize(self):
        _, fun = compile_expr(NT)
        assert fun([X(30).dumps(), 42]) == NT(X(30), 42)

    def test_nested_in_list(self):
        _, fun = compile_expr(List[NT])
        assert fun([[X(1).dumps(), 2], [X(3).dumps(), 4]]) == [
            NT(X(1), 2), NT(X(3), 4)]

    def test_local_and_global_name(self):
        expr = TypeExpression(NT)
        expr.as_comprehension()
        (name,), = [(k,) for k in expr.closures if k.startswith('namedtuple')]
        assert name.endswith('_NT')
        assert expr.closures[name] == '_' + name + '_'
        assert expr.globals[expr.closures[name]] is NT

    def test_local_name_is_unique(self):
        assert (TypeExpression(NT).as_comprehension() !=
                TypeExpression(NT).as_comprehension())

    def test_plain_tuple_subclass_is_not_a_namedtuple(self):
        # missing _asdict/_make/_fields so must not be treated
        # as a NamedTuple.
        expr = TypeExpression(NotANamedTuple)
        assert expr.as_comprehension() == 'tuple(a)'


class test_TupleNode:

    @pytest.mark.parametrize('typ,expected', [
        (tuple, 'tuple(a)'),
        (Tuple, 'tuple(a)'),
        (Tuple[int], '(a[0],)'),
        (Tuple[int, str], '(a[0], a[1])'),
        (Tuple[int, ...], 'tuple(b for b in a)'),
    ])
    def test_comprehension(self, typ, expected):
        assert TypeExpression(typ).as_comprehension() == expected

    @pytest.mark.parametrize('typ,data,expected', [
        (tuple, [1, 2, 3], (1, 2, 3)),
        (Tuple[int], [1, 2, 3], (1,)),
        (Tuple[int, str], [1, 'foo'], (1, 'foo')),
        (Tuple[int, ...], [1, 2, 3], (1, 2, 3)),
    ])
    def test_deserialize(self, typ, data, expected):
        _, fun = compile_expr(typ)
        assert fun(data) == expected

    def test_vararg_tuple_of_models(self):
        _, fun = compile_expr(Tuple[X, ...])
        assert fun([X(1).dumps(), X(2).dumps()]) == (X(1), X(2))


class test_SetNode:

    @pytest.mark.parametrize('typ,expected', [
        (set, 'set(a)'),
        (Set, 'set(a)'),
        (Set[int], '{b for b in a}'),
    ])
    def test_comprehension(self, typ, expected):
        assert TypeExpression(typ).as_comprehension() == expected

    def test_deserialize__no_args(self):
        _, fun = compile_expr(set)
        assert fun([1, 2, 2, 3]) == {1, 2, 3}

    def test_deserialize__models(self):
        _, fun = compile_expr(Set[X])
        assert fun([X(1).dumps(), X(2).dumps()]) == {X(1), X(2)}


class test_DictNode:

    @pytest.mark.parametrize('typ,expected', [
        (dict, 'dict(a)'),
        (Dict, 'dict(a)'),
        (Dict[str, int], '{b: c for b, c in a.items()}'),
    ])
    def test_comprehension(self, typ, expected):
        assert TypeExpression(typ).as_comprehension() == expected

    def test_deserialize__no_args(self):
        _, fun = compile_expr(dict)
        assert fun({'a': 1}) == {'a': 1}

    def test_deserialize__model_keys_and_values(self):
        _, fun = compile_expr(Dict[int, X])
        assert fun({1: X(1).dumps()}) == {1: X(1)}


class test_ListNode:

    @pytest.mark.parametrize('typ,expected', [
        (list, 'list(a)'),
        (List, 'list(a)'),
        (List[int], '[b for b in a]'),
        (List[List[int]], '[[c for c in b] for b in a]'),
    ])
    def test_comprehension(self, typ, expected):
        assert TypeExpression(typ).as_comprehension() == expected

    def test_deserialize__no_args(self):
        _, fun = compile_expr(list)
        assert fun((1, 2)) == [1, 2]


class test_ModelNode:

    def test_concrete_model(self):
        expr, fun = compile_expr(X)
        assert expr.as_comprehension() == (
            't__unit__models__test_typing__X._from_data_field(a)')
        assert expr.has_models
        assert expr.found_types[NodeType.MODEL] == {X}
        assert fun(X(3).dumps()) == X(3)

    def test_abstract_model(self):
        from faust.models.base import Model
        expr, fun = compile_expr(ModelT)
        assert expr.as_comprehension() == '_Model_._from_data_field(a)'
        assert expr.globals['__Model__'] is Model
        assert fun(X(3).dumps()) == X(3)

    def test_none_is_passed_through(self):
        _, fun = compile_expr(X)
        assert fun(None) is None


class test_UserNode:

    def test_comprehension(self):
        expr = TypeExpression(
            MyUserType, user_types={MyUserType: coerce_user_type})
        assert expr.as_comprehension().endswith('(a)')
        assert expr.found_types[NodeType.USER] == {MyUserType}
        assert expr.has_custom_types

    def test_coercion(self):
        expr, fun = compile_expr(
            MyUserType, user_types={MyUserType: coerce_user_type})
        assert fun('foo') == MyUserType('foo')

    def test_coercion__none_is_passed_through(self):
        _, fun = compile_expr(
            MyUserType, user_types={MyUserType: coerce_user_type})
        assert fun(None) is None

    def test_coercion__non_json_value_passed_through(self):
        # values that are not JSON native are assumed to be
        # deserialized already.
        _, fun = compile_expr(
            MyUserType, user_types={MyUserType: coerce_user_type})
        already = MyUserType('foo')
        assert fun(already) is already

    def test_nested_in_generic(self):
        _, fun = compile_expr(
            List[MyUserType], user_types={MyUserType: coerce_user_type})
        assert fun(['a', 'b']) == [MyUserType('a'), MyUserType('b')]

    def test_user_types_take_precedence_over_builtin(self):
        _, fun = compile_expr(Decimal, user_types={Decimal: lambda v: 'user'})
        assert fun('1.0') == 'user'


class test_RootNode:

    def test_no_default_node(self):
        class NoDefaultRoot(RootNode):
            type = NodeType.ROOT
            compatible_types = ()

            def build(self, var, *args):
                return str(var)

        root = NoDefaultRoot(object)
        assert root.DEFAULT_NODE is None
        with pytest.raises(NotImplementedError):
            root.find_compatible_node_or_default(
                TypeExpression.inspect_type(object))

    def test_root_nodes_are_not_registered(self):
        assert TypeExpression not in RootNode.BUILTIN_TYPES.values()

    def test_type_stats(self):
        expr = TypeExpression(List[List[X]])
        expr.as_comprehension()
        assert expr.type_stats[NodeType.ROOT] == 1
        assert expr.type_stats[NodeType.LIST] == 2
        assert expr.type_stats[NodeType.MODEL] == 1

    def test_find_compatible_node__unknown_type_returns_None(self):
        expr = TypeExpression(str)
        info = TypeExpression.inspect_type(MyUserType)
        assert expr.find_compatible_node(info) is None

    def test_add_closure(self):
        expr = TypeExpression(str)
        obj = object()
        expr.add_closure('local', 'global_', obj)
        assert expr.globals['global_'] is obj
        assert expr.closures['local'] == 'global_'


class test_TypeExpression:

    def test_as_string(self):
        source = TypeExpression(List[int]).as_string()
        assert 'def expr(a):' in source
        assert 'return [b for b in a]' in source

    def test_as_string__custom_names(self):
        source = TypeExpression(List[int]).as_string(
            name='deserialize', argument_name='value')
        assert 'def deserialize(value):' in source
        # member variable names are derived from the argument name.
        assert 'return [valuf for valuf in value]' in source

    def test_as_comprehension__custom_argument_name(self):
        assert TypeExpression(List[int]).as_comprehension('x') == (
            '[y for y in x]')

    def test_as_function__uses_calling_frame_globals(self):
        # no globals/locals passed: taken from the caller's frame.
        fun = TypeExpression(X).as_function()
        assert fun(X(1).dumps()) == X(1)

    def test_as_function__explicit_locals_and_globals(self):
        fun = TypeExpression(List[int]).as_function(locals={}, globals={})
        assert fun([1, 2]) == [1, 2]

    def test_as_function__name(self):
        fun = TypeExpression(List[int]).as_function(name='mydeserializer')
        assert fun.__name__ == 'mydeserializer'

    @pytest.mark.parametrize('typ,models,custom,generic,nonfield', [
        (str, False, False, False, False),
        (List[int], False, False, True, False),
        (X, True, True, False, True),
        (Decimal, False, True, False, False),
        (datetime, False, True, False, False),
        (List[X], True, True, True, True),
        (NT, True, True, True, True),
    ])
    def test_type_predicates(self, typ, models, custom, generic, nonfield):
        expr = TypeExpression(typ)
        expr.as_comprehension()
        assert expr.has_models == models
        assert expr.has_custom_types == custom
        assert expr.has_generic_types == generic
        assert expr.has_nonfield_types == nonfield

    def test_repr(self):
        assert repr(TypeExpression(List[int])) == (
            f'<TypeExpression: {List[int]!r}>')

    def test_random_identifier(self):
        expr = TypeExpression(str)
        assert len(expr.random_identifier(4)) == 4
        assert expr.random_identifier().isalpha()

    def test_debug_output(self, capsys):
        with patch('faust.models.typing.DEBUG', True):
            expr = TypeExpression(List[X])
            expr.as_function(globals=globals())
        out = capsys.readouterr().out
        assert 'NODE ' in out
        assert 'SOURCE FOR ' in out

    def test_deeply_nested(self):
        typ = List[Dict[str, Tuple[Set[X], List[Decimal]]]]
        _, fun = compile_expr(typ)
        assert fun([{'a': [[X(1).dumps()], ['1.5']]}]) == [
            {'a': ({X(1)}, [Decimal('1.5')])}]


class test_is_NoneType:

    @pytest.mark.parametrize('value,expected', [
        (type(None), True),
        (None, True),
        (int, False),
        (str, False),
        (List[int], False),
    ])
    def test_is_NoneType(self, value, expected):
        assert _is_NoneType(value) == expected
