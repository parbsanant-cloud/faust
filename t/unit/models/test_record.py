from datetime import datetime
from typing import Dict, List, Optional
import pytest
from mode.utils.mocks import patch
from faust.exceptions import ValidationError
from faust.models import Record
from faust.models.fields import IntegerField, StringField
from faust.models.record import _kvrepr
from faust.models.tags import Personal, Secret, Sensitive


class Account(Record, namespace='t.unit.models.test_record.Account'):
    id: str
    name: str = 'name'


class User(Record, namespace='t.unit.models.test_record.User'):
    id: str
    account: Account


class test_field_ordering:

    def test_non_default_after_default_raises(self):
        with pytest.raises(TypeError) as excinfo:
            class X(Record):
                a: int = 1
                b: int
        assert 'Non-default' in str(excinfo.value)
        assert 'field a' in str(excinfo.value)

    def test_non_default_after_two_defaults(self):
        with pytest.raises(TypeError) as excinfo:
            class X(Record):
                a: int = 1
                b: int = 2
                c: int
        # pluralized, and lists all preceding default fields.
        assert 'default fields a, b' in str(excinfo.value)

    def test_optional_field_descriptor_counts_as_default(self):
        with pytest.raises(TypeError):
            class X(Record):
                a: int = IntegerField(required=False, default=1)
                b: int

    def test_required_field_descriptor_is_not_a_default(self):
        class X(Record):
            a: int = IntegerField(required=True)
            b: int

        assert 'a' not in X._options.defaults
        assert X(1, 2).a == 1

    def test_defaults(self):
        class X(Record):
            a: int
            b: int = 2
            c: str = StringField(required=False, default='c')

        assert X._options.defaults == {'b': 2, 'c': 'c'}
        assert X._options.optionalset == frozenset({'b', 'c'})
        assert X._options.fieldpos == {0: 'a', 1: 'b', 2: 'c'}
        assert X._options.fieldset == frozenset({'a', 'b', 'c'})


class test_optional_fields:

    def test_optional_field_has_no_default_on_this_python(self):
        """Optional[x] fields do not default to None on Python 3.9+.

        ``mode.utils.objects.is_optional`` does not recognize
        ``Optional[x]`` in Python 3.9, so the field is not added to
        ``options.defaults``.  This is the pre-existing bug also
        responsible for the failures in ``t/functional/test_models.py``,
        and is not fixed here.
        """
        class X(Record):
            a: Optional[str]

        assert 'a' not in X._options.defaults
        with pytest.raises(TypeError):
            X()

    def test_optional_field_when_detected(self):
        with patch('faust.models.record.is_optional', return_value=True), \
                patch('faust.models.record.remove_optional',
                      return_value=str):
            class X(Record):
                a: Optional[str]

        assert X._options.defaults == {'a': None}
        assert X._options.optionalset == frozenset({'a'})
        assert X().a is None
        assert X('foo').a == 'foo'


class test_contribute_methods:

    def test_cannot_override_asdict(self):
        with pytest.raises(RuntimeError) as excinfo:
            class X(Record):
                a: int

                def asdict(self):
                    return {'a': self.a}
        assert 'asdict()' in str(excinfo.value)

    def test_input_translate_fields(self):
        class X(Record):
            a: int = IntegerField(required=True, input_name='A')

        assert X.from_data({'A': 30}).a == 30

    def test_input_translate_fields__missing_input_is_None(self):
        class X(Record):
            a: int = IntegerField(required=True, input_name='A')

        assert X.from_data({}).a is None


class test_tagged_fields:

    def test_secret_field(self):
        class X(Record):
            password: Secret[str]

        assert X._options.has_secret_fields
        assert not X._options.has_sensitive_fields
        assert not X._options.has_personal_fields
        assert X._options.has_tagged_fields
        assert X._options.secret_fields == frozenset({'password'})
        assert X._options.tagged_fields == frozenset({'password'})

    def test_sensitive_field(self):
        class X(Record):
            ssn: Sensitive[str]

        assert X._options.has_sensitive_fields
        assert not X._options.has_secret_fields
        assert X._options.sensitive_fields == frozenset({'ssn'})
        assert X._options.tagged_fields == frozenset({'ssn'})

    def test_personal_field(self):
        class X(Record):
            address: Personal[str]

        assert X._options.has_personal_fields
        assert X._options.personal_fields == frozenset({'address'})
        assert X._options.tagged_fields == frozenset({'address'})

    def test_untagged_model(self):
        assert not Account._options.has_tagged_fields
        assert Account._options.tagged_fields == frozenset()
        assert Account._options.secret_fields == frozenset()
        assert Account._options.sensitive_fields == frozenset()
        assert Account._options.personal_fields == frozenset()

    def test_tags_are_inherited_from_related_models(self):
        class Inner(Record):
            password: Secret[str]
            ssn: Sensitive[str]
            address: Personal[str]

        class Outer(Record):
            inner: Inner
            other: int

        assert Outer._options.has_secret_fields
        assert Outer._options.has_sensitive_fields
        assert Outer._options.has_personal_fields
        assert Outer._options.has_tagged_fields
        assert Outer._options.secret_fields == frozenset({'inner'})
        assert Outer._options.sensitive_fields == frozenset({'inner'})
        assert Outer._options.personal_fields == frozenset({'inner'})
        assert Outer._options.tagged_fields == frozenset({'inner'})

    def test_related_model_without_tags(self):
        class Outer(Record):
            inner: Account

        assert not Outer._options.has_tagged_fields
        assert Outer._options.tagged_fields == frozenset()

    def test_related_model_in_generic_type(self):
        class Inner(Record):
            password: Secret[str]

        class Outer(Record):
            inners: List[Inner]

        assert Outer._options.secret_fields == frozenset({'inners'})

    def test_non_model_related_types_are_ignored(self):
        class X(Record):
            a: Dict[str, int]

        assert not X._options.has_tagged_fields


class test_from_data:

    def test_already_a_model(self):
        account = Account('1', 'foo')
        assert Account.from_data(account) is account

    def test_missing_optional_field_uses_default(self):
        assert Account.from_data({'id': '1'}).name == 'name'

    def test_missing_required_field_raises(self):
        # required fields are required even when deserializing.
        with pytest.raises(TypeError):
            Account.from_data({'name': 'foo'})

    def test_extra_fields_are_kept(self):
        account = Account.from_data({'id': '1', 'name': 'n', 'extra': 30})
        assert account.extra == 30
        # but are not part of the serialized structure
        assert 'extra' not in account.asdict()

    def test_extra_fields_raise_when_strict(self):
        with pytest.raises(TypeError) as excinfo:
            Account(id='1', name='n', extra=30, other=40)
        assert 'unexpected arguments: extra, other' in str(excinfo.value)

    def test_blessed_key(self):
        class Blessed(Record, allow_blessed_key=True,
                      namespace='t.unit.models.test_record.Blessed'):
            id: str

        payload = {'id': '1', '__faust': {'ns': Account._options.namespace}}
        assert isinstance(Blessed.from_data(payload), Account)

    def test_nested_model_reconstruction(self):
        user = User.from_data({
            'id': '1',
            'account': {'id': '2', 'name': 'foo'},
        })
        assert user.account == Account('2', 'foo')

    def test_nested_model_missing(self):
        with pytest.raises(TypeError):
            User.from_data({'id': '1'})

    def test_nested_model_None(self):
        user = User.from_data({'id': '1', 'account': None})
        assert user.account is None


class test_representation:

    def test_to_representation(self):
        # metadata is included by default
        assert Account('1', 'n').to_representation() == {
            'id': '1',
            'name': 'n',
            '__faust': {'ns': 't.unit.models.test_record.Account'},
        }

    def test_to_representation__include_metadata(self):
        class X(Record, include_metadata=True,
                namespace='t.unit.models.test_record.metaX'):
            a: int

        assert X(1).to_representation() == {
            'a': 1,
            '__faust': {'ns': 't.unit.models.test_record.metaX'},
        }

    def test_to_representation__no_metadata(self):
        class X(Record, include_metadata=False):
            a: int

        assert X(1).to_representation() == {'a': 1}

    def test_json(self):
        account = Account('1', 'n')
        assert account.__json__() == account.to_representation()

    def test_asdict_excludes_excluded_fields(self):
        class X(Record):
            a: int
            b: int = IntegerField(required=False, default=2, exclude=True)

        assert X(1).asdict() == {'a': 1}

    def test_asdict_uses_output_name(self):
        class X(Record):
            a: int = IntegerField(required=True, output_name='A')

        assert X(1).asdict() == {'A': 1}

    def test_prepare_dict_can_be_overridden(self):
        class X(Record):
            a: int

            def _prepare_dict(self, payload):
                return {k: v for k, v in payload.items() if v is not None}

        assert X.from_data({'a': None}).asdict() == {}
        assert X(1).asdict() == {'a': 1}


class test_humanize:

    def test_repr(self):
        assert repr(Account('1', 'n')) == (
            "<Account: id='1', name='n'>")

    def test_repr__includes_defaults_missing_from_dict(self):
        # fields missing from __dict__ are filled in from defaults,
        # in field declaration order.
        account = Account.from_data({'id': '1'})
        del account.__dict__['name']
        assert repr(account) == "<Account: id='1', name='name'>"

    def test_humanize__hides_dunder_attributes(self):
        account = Account('1', 'n')
        account.__dict__['__secret'] = 'x'
        assert '__secret' not in account._humanize()

    def test_repr__nested(self):
        assert repr(User('1', Account('2', 'n'))) == (
            "<User: id='1', account=<Account: id='2', name='n'>>")

    def test_kvrepr(self):
        assert _kvrepr({'a': 1, 'b': 'foo'}) == "a=1, b='foo'"
        assert _kvrepr({'a': 1, 'b': 2}, sep=';') == 'a=1;b=2'
        assert _kvrepr({}) == ''


class test_derive:

    def test_derive__fields(self):
        account = Account('1', 'n')
        assert account.derive(name='n2') == Account('1', 'n2')

    def test_derive__from_other_models(self):
        account = Account('1', 'n')
        other = Account('2', 'n2')
        assert account.derive(other) == other
        assert account.derive(other, name='n3') == Account('2', 'n3')

    def test_derive__does_not_modify_original(self):
        account = Account('1', 'n')
        account.derive(Account('2', 'n2'), name='n3')
        assert account == Account('1', 'n')


class test_validation:

    def test_validation_on_init(self):
        class X(Record, validation=True):
            a: int = IntegerField(required=True, max_value=10)

        assert X(3).a == 3
        with pytest.raises(ValidationError):
            X(30)

    def test_validation_not_enabled(self):
        class X(Record):
            a: int = IntegerField(required=True, max_value=10)

        assert X(30).validation_errors

    def test_validation_on_deserialization(self):
        class X(Record, validation=True):
            a: int = IntegerField(required=True, max_value=10)

        with pytest.raises(ValidationError):
            X.from_data({'a': 30})


class test_post_init:

    def test_post_init_is_called(self):
        class X(Record):
            a: int

            def __post_init__(self):
                self.b = self.a * 2

        assert X(2).b == 4
        assert X.from_data({'a': 3}).b == 6


class test_coercion:

    def test_datetime_field__isodates(self):
        class X(Record, isodates=True):
            date: datetime

        d = datetime(2020, 1, 2, 3, 4, 5)
        assert X.from_data({'date': d.isoformat()}).date == d
        # already a datetime: passed through
        assert X.from_data({'date': d}).date is d

    def test_datetime_field__no_isodates(self):
        class X(Record, isodates=False):
            date: datetime

        assert X.from_data({'date': '2020-01-02'}).date == '2020-01-02'

    def test_nested_model_lazily_coerced(self):
        user = User.from_data({'id': '1', 'account': {'id': '2'}})
        assert '__evaluated_fields__' in user.__dict__
        assert 'account' not in user.__evaluated_fields__
        assert user.account == Account('2', 'name')
        assert 'account' in user.__evaluated_fields__
        # second access returns the same object (only coerced once)
        assert user.account is user.account
