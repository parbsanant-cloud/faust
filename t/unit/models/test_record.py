from datetime import datetime
from decimal import Decimal
from typing import Any, List, Optional, Set, Union, get_args, get_origin

import pytest
from mode.utils.mocks import patch

import faust
from faust.models.fields import FieldDescriptor, IntegerField, StringField
from faust.models.record import Record, _kvrepr
from faust.models.tags import Personal, Secret, Sensitive


def _is_optional(typ):
    return get_origin(typ) is Union and type(None) in get_args(typ)


def _remove_optional(typ):
    if _is_optional(typ):
        args = [a for a in get_args(typ) if a is not type(None)]  # noqa: E721
        if len(args) == 1:
            return args[0]
    return typ


@pytest.fixture()
def optional_support():
    """Make ``Optional`` detection work on Python 3.9.

    ``mode.utils.objects.is_optional``/``remove_optional`` (mode 4.4.0)
    only recognize ``typing._GenericAlias``, so on Python 3.9 they never
    detect ``Optional[x]`` and the optional-field branches in
    :mod:`faust.models.record` are never taken.
    """
    with patch('faust.models.record.is_optional', _is_optional), \
            patch('faust.models.record.remove_optional', _remove_optional):
        yield


class test_contribute_to_options:

    def test_optional_field_defaults_to_None(self, *, optional_support):
        class OptionalFields(Record):
            id: str
            name: Optional[str]

        assert OptionalFields._options.defaults == {'name': None}
        assert OptionalFields._options.optionalset == {'name'}
        assert OptionalFields(id='1').name is None

    def test_optional_field_uses_concrete_descriptor(
            self, *, optional_support):
        class OptionalString(Record, coerce=True):
            value: Optional[str]

        descr = OptionalString._options.descriptors['value']
        assert isinstance(descr, StringField)
        assert OptionalString(value=30).value == '30'

    def test_explicit_default_takes_precedence(self, *, optional_support):
        class WithDefault(Record):
            value: Optional[str] = 'default'

        assert WithDefault._options.defaults == {'value': 'default'}
        assert WithDefault().value == 'default'

    def test_field_descriptor_default(self):
        class WithDescriptor(Record):
            id: str
            value: int = FieldDescriptor(default=30, required=False)

        assert WithDescriptor._options.defaults == {'value': 30}
        assert WithDescriptor(id='1').value == 30

    def test_required_field_descriptor_is_not_a_default(self):
        class RequiredDescriptor(Record):
            id: str = FieldDescriptor(required=True)
            value: int

        assert RequiredDescriptor._options.defaults == {}
        assert RequiredDescriptor._options.optionalset == frozenset()
        assert RequiredDescriptor(id='1', value=2).value == 2

    def test_non_default_cannot_follow_default(self):
        with pytest.raises(TypeError) as einfo:
            class Broken(Record):
                id: str = 'default'
                value: int
        assert 'cannot' in str(einfo.value)
        assert 'id' in str(einfo.value)

    def test_non_default_can_follow_required_descriptor(self):
        class NotBroken(Record):
            id: str = FieldDescriptor(required=True)
            value: int

        assert NotBroken(id='1', value=2).value == 2

    def test_classvar_is_not_a_field(self):
        class WithClassVar(Record):
            id: str

        WithClassVar.NOT_A_FIELD = 30
        assert set(WithClassVar._options.fields) == {'id'}


class test_contribute_methods:

    def test_cannot_override_asdict(self):
        with pytest.raises(RuntimeError):
            class OverridingAsdict(Record):
                def asdict(self):
                    return {'foo': 1}

    def test_asdict_excludes_excluded_fields(self):
        class WithExcluded(Record):
            id: str
            internal: str = FieldDescriptor(
                type=str, exclude=True, required=False, default='x')

        assert WithExcluded(id='1').asdict() == {'id': '1'}

    def test_input_translate_fields(self):
        class Translated(Record):
            id: str = FieldDescriptor(type=str, input_name='ID')

        assert Translated.loads(
            b'{"ID": "1"}', serializer='json').id == '1'

    def test_prepare_dict(self):
        class Prepared(Record):
            id: str

            def _prepare_dict(self, payload):
                return {k: v for k, v in payload.items() if v is not None}

        assert Prepared(id=None).asdict() == {}


class test_tagged_fields:

    def test_secret_field(self):
        class HasSecret(Record):
            id: str
            password: Secret[str]

        options = HasSecret._options
        assert options.has_secret_fields
        assert not options.has_personal_fields
        assert options.secret_fields == {'password'}
        assert options.tagged_fields == {'password'}
        assert str(HasSecret(id='1', password='pw').password) == Secret.mask

    def test_sensitive_field(self):
        class HasSensitive(Record):
            id: str
            ssn: Sensitive[str]

        options = HasSensitive._options
        assert options.has_sensitive_fields
        assert options.sensitive_fields == {'ssn'}
        assert options.tagged_fields == {'ssn'}

    def test_personal_field(self):
        class HasPersonal(Record):
            id: str
            address: Personal[str]

        options = HasPersonal._options
        assert options.has_personal_fields
        assert not options.has_secret_fields
        assert options.personal_fields == {'address'}
        assert options.tagged_fields == {'address'}

    def test_related_model_with_tagged_fields(self):
        class Inner(Record):
            secret: Secret[str]
            ssn: Sensitive[str]
            address: Personal[str]

        class Outer(Record):
            id: str
            inner: Inner

        options = Outer._options
        assert options.has_secret_fields
        assert options.has_sensitive_fields
        assert options.has_personal_fields
        assert options.has_tagged_fields
        assert options.secret_fields == {'inner'}
        assert options.sensitive_fields == {'inner'}
        assert options.personal_fields == {'inner'}
        assert options.tagged_fields == {'inner'}

    def test_related_model_without_tagged_fields(self):
        class Inner(Record):
            value: str

        class Outer(Record):
            inner: Inner

        options = Outer._options
        assert not options.has_tagged_fields
        assert options.tagged_fields == frozenset()

    def test_related_models_that_are_not_models(self):
        class WeirdField(FieldDescriptor):

            @property
            def related_models(self):
                return {None, object()}

        class Outer(Record):
            value: str = WeirdField(type=str, required=True)

        assert Outer._options.tagged_fields == frozenset()
        assert Outer(value='foo').value == 'foo'


class test_from_data:

    def test_blessed_key(self):
        class Blessed(Record):
            id: str

        class Other(Record, namespace='test.record.Other'):
            id: str

        model = Blessed(id='1')
        # already a model: returned as-is.
        assert Blessed.from_data(model) is model

    def test_polymorphic_namespace(self):
        class Base(Record, namespace='t.test_record.Base',
                   polymorphic_fields=True, include_metadata=True):
            id: str

        class Child(Base, namespace='t.test_record.Child',
                    polymorphic_fields=True, include_metadata=True):
            id: str

        payload = Child(id='1').to_representation()
        assert Base.from_data(payload) == Child(id='1')

    def test_extra_fields_are_kept_when_not_strict(self):
        class Simple(Record):
            id: str

        model = Simple.from_data({'id': '1', 'extra': 2})
        assert model.id == '1'
        assert model.extra == 2

    def test_extra_fields_raise_when_strict(self):
        class Simple(Record):
            id: str

        with pytest.raises(TypeError):
            Simple(id='1', extra=2)


class test_isodates_and_decimals:

    def test_isodates(self):
        class WithDate(Record, isodates=True):
            date: datetime

        model = WithDate.from_data({'date': '2020-03-04T10:00:00'})
        assert model.date == datetime(2020, 3, 4, 10, 0)

    def test_isodates_disabled(self):
        class WithoutDate(Record, isodates=False):
            date: datetime

        model = WithoutDate.from_data({'date': '2020-03-04T10:00:00'})
        assert model.date == '2020-03-04T10:00:00'

    def test_decimals(self):
        class WithDecimal(Record, decimals=True):
            value: Decimal

        model = WithDecimal.from_data({'value': '1.25'})
        assert model.value == Decimal('1.25')

    def test_decimals_disabled(self):
        class WithoutDecimal(Record, decimals=False):
            value: Decimal

        assert WithoutDecimal.from_data({'value': '1.25'}).value == '1.25'

    def test_generic_dates_are_always_coerced(self):
        class WithDates(Record, isodates=True):
            dates: List[datetime]

        model = WithDates.from_data({'dates': ['2020-03-04T10:00:00']})
        assert model.dates == [datetime(2020, 3, 4, 10, 0)]


class test_repr_and_derive:

    def test_humanize_includes_defaults(self):
        class Humanized(Record):
            id: str
            value: int = 30

        assert 'id=' in repr(Humanized(id='1'))
        assert 'value=30' in repr(Humanized(id='1'))

    def test_humanize_hides_private_attributes(self):
        class Humanized(Record):
            id: str

        model = Humanized(id='1')
        model.__dict__['__private'] = 'secret'
        assert '__private' not in repr(model)

    def test_derive(self):
        class Derived(Record):
            id: str
            value: int

        model = Derived(id='1', value=2)
        assert model.derive(value=3) == Derived(id='1', value=3)

    def test_derive_from_other_model(self):
        class Derived(Record):
            id: str
            value: int

        a = Derived(id='1', value=2)
        b = Derived(id='2', value=3)
        assert a.derive(b, value=4) == Derived(id='2', value=4)

    def test_include_metadata(self):
        class Meta(Record, include_metadata=True,
                   namespace='t.test_record.Meta'):
            id: str

        assert Meta(id='1').to_representation()['__faust'] == {
            'ns': 't.test_record.Meta'}

    def test_no_metadata(self):
        class NoMeta(Record, include_metadata=False):
            id: str

        assert NoMeta(id='1').to_representation() == {'id': '1'}

    def test_json(self):
        class Jsonable(Record, include_metadata=False):
            id: str

        assert Jsonable(id='1').__json__() == {'id': '1'}


class test_unusual_field_declarations:

    def test_alias_field_types(self):
        class Aliased(Record):
            mapping: dict
            members: set
            items: list
            pair: tuple

        model = Aliased.from_data({
            'mapping': {'a': 1},
            'members': ['a', 'a'],
            'items': ('a',),
            'pair': ['a', 'b'],
        })
        assert model.mapping == {'a': 1}
        # bare collection aliases are stored as given: values are not
        # coerced into the annotated collection type.
        assert model.members == ['a', 'a']
        assert model.items == ('a',)
        assert model.pair == ['a', 'b']

    def test_any_field(self):
        class WithAny(Record):
            value: Any

        obj = object()
        assert WithAny.from_data({'value': obj}).value is obj

    def test_set_field_is_not_coerced(self):
        class Node(Record):
            id: str
            children: Set[str]

        model = Node.from_data({'id': '1', 'children': ['a']})
        assert model.children == ['a']

    def test_post_init_and_validation(self):
        class Validated(Record, validation=True):
            number: int = IntegerField(required=True, max_value=10)

            def __post_init__(self):
                self.called = True

        model = Validated(number=1)
        assert model.called

        with pytest.raises(faust.exceptions.ValidationError):
            Validated(number=30)

    def test_no_fields(self):
        class Empty(Record):
            ...

        assert Empty().asdict() == {}
        assert Empty() == Empty()


def test_kvrepr():
    assert _kvrepr({'a': 1, 'b': 'x'}) == "a=1, b='x'"
    assert _kvrepr({}) == ''
