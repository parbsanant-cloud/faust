from datetime import datetime
from decimal import Decimal
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    Set,
    Tuple,
    Union,
    get_args,
    get_origin,
)

import pytest
from mode.utils.mocks import Mock, patch

import faust
from faust.models.typing import (
    NodeType,
    RootNode,
    TypeExpression,
    UnionNode,
    Variable,
    _is_NoneType,
    qualname_to_identifier,
)
from faust.types.models import ModelT


def _is_optional(typ):
    return get_origin(typ) is Union and type(None) in get_args(typ)


def _is_union(typ):
    return get_origin(typ) is Union


@pytest.fixture()
def optional_support():
    """Make ``Optional``/``Union`` detection work on Python 3.9.

    ``mode.utils.objects.is_optional``/``is_union`` (mode 4.4.0) only
    recognize ``typing._GenericAlias``, so on Python 3.9 -- where
    ``Optional[x].__class__.__name__`` is ``_UnionGenericAlias`` -- they
    always return :const:`False` and the union/optional branches in
    :mod:`faust.models.typing` are never taken.

    Patching in working versions lets us exercise Faust's own logic.
    """
    with patch('faust.models.typing.is_optional', _is_optional), \
            patch('faust.models.typing.is_union', _is_union):
        yield


class Account(faust.Record):
    id: str
    name: str


class OtherAccount(faust.Record):
    id: str


def upper(value):
    return value.upper()


class Point(NamedTuple):
    x: int
    y: int


class test_Variable:

    def test_str(self):
        assert str(Variable('a')) == 'a'
        assert str(Variable('a', getitem=3)) == 'a[3]'

    def test_repr(self):
        assert repr(Variable('a')) == '<Variable: a>'
        assert repr(Variable('a')[2]) == '<Variable: a[2]>'

    def test_getitem_clones(self):
        a = Variable('a')
        b = a[1]
        assert b is not a
        assert a.getitem is None
        assert b.getitem == 1

    def test_clone(self):
        a = Variable('a', getitem=1)
        assert a.clone().getitem == 1
        assert a.clone(name='b').name == 'b'
        assert a.clone(getitem=None).getitem is None

    @pytest.mark.parametrize('name,expected', [
        ('a', 'b'),
        ('y', 'z'),
        # XXX suspected bug: names are supposed to grow a new character
        # when passing 'z', but chr(123) ('{') is used instead,
        # so the generated variable name is not an identifier.
        ('z', 'z{'),
    ])
    def test_next_identifier(self, name, expected):
        var = Variable(name, getitem=3)
        nxt = var.next_identifier()
        assert nxt.name == expected
        assert nxt.getitem is None


@pytest.mark.parametrize('typ,expected', [
    (type(None), True),
    (None, True),
    (str, False),
    (int, False),
])
def test_is_NoneType(typ, expected):
    assert _is_NoneType(typ) is expected


def test_qualname_to_identifier():
    assert qualname_to_identifier('t.unit.models.<locals>.Foo@1') == (
        't__unit__models__locals__Foo__1')


class test_inspect_type:

    def test_not_optional(self):
        info = TypeExpression.inspect_type(str)
        assert info.type is str
        assert not info.is_optional
        assert info.args == ()

    def test_optional_unwraps_single_argument(self, *, optional_support):
        info = TypeExpression.inspect_type(Optional[List[str]])
        assert info.type == List[str]
        assert info.is_optional
        assert info.args == (str,)

    def test_optional_union_of_many_is_kept(self, *, optional_support):
        typ = Optional[Union[str, int]]
        info = TypeExpression.inspect_type(typ)
        assert info.type is typ
        assert info.is_optional
        assert set(info.args) == {str, int, type(None)}


class test_UnionNode:

    def test_maybe_unroll_union__models(self, *, optional_support):
        info = TypeExpression.inspect_type(Union[Account, OtherAccount])
        new_info = UnionNode._maybe_unroll_union(info)
        assert new_info.type is ModelT
        assert not new_info.is_optional

    def test_maybe_unroll_union__literals(self, *, optional_support):
        info = TypeExpression.inspect_type(Optional[Union[str, bytes]])
        new_info = UnionNode._maybe_unroll_union(info)
        assert new_info.type is str
        assert new_info.is_optional

    def test_maybe_unroll_union__mixed_is_kept(self, *, optional_support):
        info = TypeExpression.inspect_type(Union[str, Account])
        assert UnionNode._maybe_unroll_union(info) is info

    def test_maybe_unroll_union__not_a_union(self):
        info = TypeExpression.inspect_type(str)
        assert UnionNode._maybe_unroll_union(info) is info

    def test_all_types_match__ignores_NoneType(self):
        assert UnionNode._all_types_match(str, (str, type(None)))
        assert not UnionNode._all_types_match(str, (str, int))

    def test_filter_NoneType(self):
        assert list(UnionNode._filter_NoneType((str, type(None), int))) == [
            str, int]

    def test_build__not_supported(self, *, optional_support):
        expr = TypeExpression(Union[str, Account])
        with pytest.raises(NotImplementedError):
            expr.as_comprehension()


class test_TypeExpression:

    def _compile(self, typ, **kwargs):
        expr = TypeExpression(typ, **kwargs)
        return expr, expr.as_function(locals={}, globals={})

    def test_literal(self):
        expr, fun = self._compile(str)
        assert fun('foo') == 'foo'
        assert not expr.has_models
        assert not expr.has_custom_types
        assert not expr.has_generic_types

    def test_any(self):
        expr, fun = self._compile(Any)
        obj = object()
        assert fun(obj) is obj

    def test_unknown_type_uses_default_node(self):
        class Unknown:
            ...

        expr, fun = self._compile(Unknown)
        obj = Unknown()
        assert fun(obj) is obj

    def test_optional(self, *, optional_support):
        expr, fun = self._compile(Optional[Account])
        assert fun(None) is None
        assert fun({'id': '1', 'name': 'n'}) == Account(id='1', name='n')

    def test_decimal(self):
        expr, fun = self._compile(Decimal)
        assert fun('1.25') == Decimal('1.25')
        assert fun(Decimal('1.25')) == Decimal('1.25')
        assert fun(None) is None
        assert expr.has_custom_types
        assert expr.found_types[NodeType.DECIMAL] == {Decimal}

    def test_datetime(self):
        expr, fun = self._compile(datetime)
        assert fun('2020-03-04T10:00:00') == datetime(2020, 3, 4, 10, 0)
        date = datetime(2020, 3, 4)
        assert fun(date) is date
        assert fun(None) is None

    def test_datetime__custom_date_parser(self):
        parser = Mock(return_value=datetime(2021, 1, 1))
        expr, fun = self._compile(datetime, date_parser=parser)
        assert fun('whatever') == datetime(2021, 1, 1)
        parser.assert_called_once_with('whatever')

    def test_model(self):
        expr, fun = self._compile(Account)
        assert fun({'id': '1', 'name': 'n'}) == Account(id='1', name='n')
        assert expr.has_models
        assert expr.has_nonfield_types

    def test_abstract_model(self):
        expr, fun = self._compile(ModelT)
        account = Account(id='1', name='n')
        assert fun(account.to_representation()) == account

    def test_namedtuple(self):
        expr, fun = self._compile(Point)
        assert fun(['1', '2']) == Point(x='1', y='2')
        assert expr.has_generic_types
        assert expr.has_nonfield_types

    def test_tuple__untyped(self):
        expr, fun = self._compile(Tuple)
        assert fun([1, 2]) == (1, 2)

    def test_tuple__single_member(self):
        expr, fun = self._compile(Tuple[Account])
        account = Account(id='1', name='n')
        assert fun([account.to_representation()]) == (account,)

    def test_tuple__literal(self):
        expr, fun = self._compile(Tuple[str, int])
        assert fun(['a', 2]) == ('a', 2)

    def test_tuple__vararg(self):
        expr, fun = self._compile(Tuple[Account, ...])
        account = Account(id='1', name='n')
        assert fun([account.to_representation()] * 2) == (account, account)

    def test_set(self):
        expr, fun = self._compile(Set[str])
        assert fun(['a', 'b']) == {'a', 'b'}

    def test_set__untyped(self):
        expr, fun = self._compile(Set)
        assert fun(['a', 'a']) == {'a'}

    def test_mapping_of_models(self):
        expr, fun = self._compile(Mapping[str, Account])
        account = Account(id='1', name='n')
        assert fun({'a': account.to_representation()}) == {'a': account}
        assert expr.has_generic_types
        assert expr.has_models

    def test_dict__untyped(self):
        expr, fun = self._compile(Dict)
        assert fun({'a': 1}) == {'a': 1}

    def test_sequence_of_models(self):
        expr, fun = self._compile(Sequence[Account])
        account = Account(id='1', name='n')
        assert fun([account.to_representation()]) == [account]

    def test_list__untyped(self):
        expr, fun = self._compile(List)
        assert fun(('a',)) == ['a']

    def test_nested_optional_generics(self, *, optional_support):
        expr, fun = self._compile(
            Optional[List[Optional[Mapping[str, Optional[Account]]]]])
        account = Account(id='1', name='n')
        assert fun(None) is None
        assert fun([None, {'a': None, 'b': account.to_representation()}]) == [
            None, {'a': None, 'b': account}]

    def test_user_coercion(self):
        expr, fun = self._compile(List[str], user_types={str: upper})
        assert fun(['a', 'b']) == ['A', 'B']
        assert expr.found_types[NodeType.USER] == {str}

    def test_user_coercion__None(self):
        expr, fun = self._compile(str, user_types={str: upper})
        assert fun(None) is None
        assert fun('a') == 'A'

    def test_type_that_cannot_be_used_with_issubclass(self):
        expr, fun = self._compile(Callable[[int], int])
        assert fun(upper) is upper

    def test_user_coercion__non_json_type_kept_as_is(self):
        sentinel = object()
        expr, fun = self._compile(
            Account, user_types={Account: lambda value: 'coerced'})
        assert fun(None) is None
        assert fun(sentinel) is sentinel
        assert fun({'id': '1'}) == 'coerced'

    def test_as_string(self):
        expr = TypeExpression(List[str])
        assert expr.as_string(name='foo', argument_name='x') == (
            'def __outer__():\n'
            '    def foo(x):\n'
            '        return [y for y in x]\n'
            '    return foo')

    def test_as_function__uses_calling_frame(self):
        expr = TypeExpression(Account)
        fun = expr.as_function()
        account = Account(id='1', name='n')
        assert fun(account.to_representation()) == account

    def test_as_function__debug(self, capsys):
        with patch('faust.models.typing.DEBUG', True):
            expr = TypeExpression(List[str])
            fun = expr.as_function(locals={}, globals={})
        assert fun(['a']) == ['a']
        stdout = capsys.readouterr().out
        assert 'NODE' in stdout
        assert 'SOURCE FOR' in stdout

    def test_random_identifier(self):
        expr = TypeExpression(str)
        assert len(expr.random_identifier()) == 8
        assert len(expr.random_identifier(4)) == 4
        assert expr.random_identifier() != expr.random_identifier()


class test_RootNode:

    def test_no_default_node(self):
        class MyRoot(RootNode):
            type = NodeType.ROOT
            compatible_types = ()

            def build(self, var, *args):
                return str(var)

        root = MyRoot(str)
        assert MyRoot.DEFAULT_NODE is None
        with pytest.raises(NotImplementedError):
            root.new_default_node(str)
