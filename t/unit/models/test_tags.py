import pytest
from faust.exceptions import SecurityError
from faust.models.tags import (
    OpaqueTag,
    Personal,
    Secret,
    Sensitive,
    Tag,
    TransparentTag,
    _FrameLocal,
    allow_protected_vars,
)


class test_Sensitive:

    @pytest.fixture
    def typ(self):
        return Sensitive[str]

    @pytest.fixture
    def v(self, *, typ):
        return typ('value')

    def test_repr(self, *, v):
        assert repr(v)
        assert 'value' not in repr(v)

    def test_str(self, *, v):
        with pytest.raises(SecurityError):
            str(v)

    def test_nested(self, *, v, typ):
        with pytest.raises(SecurityError):
            typ(v)


class test_Secret(test_Sensitive):

    @pytest.fixture
    def typ(self):
        return Secret[str]

    def test_str(self, *, v):
        assert str(v) == v.mask


class test_Tag:

    def test_repr__includes_type_and_field(self):
        tag = Secret('value', field='password')
        assert 'Secret' in repr(tag)
        assert 'password' in repr(tag)
        assert 'value' not in repr(tag)

    def test_set_name__sets_field(self):
        class Model:
            password = Secret('value')

        assert Model.__dict__['password'].field == 'password'

    def test_field_defaults_to_None(self):
        assert Secret('value').field is None

    def test_get_value(self):
        tag = Secret('value')
        assert tag.get_value() == 'value'

    def test_cannot_wrap_tagged_value(self):
        with pytest.raises(SecurityError):
            Sensitive(Secret('value'))

    def test_name(self):
        assert Secret('value')._name == 'Secret'
        assert Sensitive('value')._name == 'Sensitive'

    @pytest.mark.parametrize('tag_type,secret,sensitive,personal', [
        (Tag, False, False, False),
        (Secret, True, False, False),
        (Sensitive, False, True, False),
        (Personal, False, False, True),
    ])
    def test_tag_flags(self, tag_type, secret, sensitive, personal):
        assert tag_type.is_secret == secret
        assert tag_type.is_sensitive == sensitive
        assert tag_type.is_personal == personal


class test_OpaqueTag:

    @pytest.fixture
    def tag(self):
        class MyOpaque(OpaqueTag[str]):
            ...
        return MyOpaque('value', field='foo')

    def test_str_raises(self, *, tag):
        with pytest.raises(SecurityError) as excinfo:
            str(tag)
        assert 'MyOpaque' in str(excinfo.value)

    def test_format_raises(self, *, tag):
        with pytest.raises(SecurityError):
            format(tag)
        with pytest.raises(SecurityError):
            f'{tag}'  # noqa: B018


class test_TransparentTag:

    @pytest.fixture
    def tag(self):
        class MyTransparent(TransparentTag[str]):
            ...
        return MyTransparent('value', field='foo')

    def test_str(self, *, tag):
        assert str(tag) == 'value'

    def test_prepare_value(self, *, tag):
        assert tag._prepare_value() == 'value'

    def test_format(self, *, tag):
        assert f'{tag:>10}' == '     value'


class test_Secret_value:

    def test_format__uses_mask(self):
        tag = Secret('very secret')
        assert format(tag) == tag.mask
        assert f'{tag}' == tag.mask
        assert 'very secret' not in f'the password is {tag}'

    def test_prepare_value(self):
        tag = Secret('very secret')
        assert tag._prepare_value() == tag.mask

    def test_get_value__returns_real_value(self):
        # Secret values are readable, only their string
        # representation is masked.
        assert Secret('very secret').get_value() == 'very secret'

    def test_int_secret(self):
        assert format(Secret[int](303)) == Secret.mask


def _leak_personal(value='value', field='ssn'):
    # returns the frame-local value out of the frame that created it.
    return Personal(value, field=field).get_value()


def _leak_sensitive(value='value', field='ssn'):
    return Sensitive(value, field=field).get_value()


class test_FrameLocal:

    def test_access_in_origin_frame(self):
        value = Personal('value', field='ssn').get_value()
        assert isinstance(value, _FrameLocal)
        # accessed from the same frame that called get_value()
        assert str(value) == 'value'

    def test_access_outside_origin_frame(self):
        value = _leak_personal()
        with pytest.raises(SecurityError) as excinfo:
            str(value)
        assert 'ssn' in str(excinfo.value)
        assert 'personal' in str(excinfo.value)

    def test_access_outside_origin_frame__sensitive(self):
        value = _leak_sensitive()
        with pytest.raises(SecurityError) as excinfo:
            str(value)
        assert 'sensitive' in str(excinfo.value)

    def test_access_outside_origin_frame__allowed(self):
        value = _leak_personal()
        with allow_protected_vars():
            assert str(value) == 'value'

    def test_unknown_field_name(self):
        value = Personal('value').get_value()
        assert value._field_name == '<unknown field>'

    def test_unknown_field_name_in_error(self):
        value = _leak_personal(field=None)
        with pytest.raises(SecurityError) as excinfo:
            str(value)
        assert '<unknown field>' in str(excinfo.value)

    def test_repr__hides_nothing_but_is_explicit(self):
        # NOTE repr() does not go through the access guard,
        # so it exposes the protected value.
        value = _leak_personal()
        assert 'Protected' in repr(value)

    def test_default_field_name_and_tag_type(self):
        local = _FrameLocal('value')
        assert local._field_name == '<unknown field>'
        assert local._tag_type == '<unknown tag>'


class test_allow_protected_vars:

    def test_context(self):
        from faust.models.tags import AllowedStack
        assert AllowedStack.top is None
        with allow_protected_vars():
            assert AllowedStack.top is True
        assert AllowedStack.top is None

    def test_personal_get_value__when_allowed(self):
        tag = Personal('value', field='ssn')
        with allow_protected_vars():
            assert tag.get_value() == 'value'
            assert not isinstance(tag.get_value(), _FrameLocal)

    def test_sensitive_get_value__is_always_protected(self):
        # unlike Personal, Sensitive does not honor allow_protected_vars.
        tag = Sensitive('value', field='ssn')
        with allow_protected_vars():
            assert isinstance(tag.get_value(), _FrameLocal)


class test_class_getitem:

    @pytest.mark.parametrize('tag_type', [Personal, Sensitive])
    @pytest.mark.parametrize('member_type', [str, bytes])
    def test_supported_types(self, tag_type, member_type):
        assert tag_type[member_type]

    @pytest.mark.parametrize('tag_type', [Personal, Sensitive])
    @pytest.mark.parametrize('member_type', [int, float, object])
    def test_unsupported_types(self, tag_type, member_type):
        with pytest.raises(TypeError) as excinfo:
            tag_type[member_type]
        assert 'only supports str/bytes' in str(excinfo.value)

    def test_Secret_supports_any_type(self):
        assert Secret[int]
