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

    def test_field_argument(self):
        tag = Secret('v', field='password')
        assert tag.field == 'password'

    def test_field_default_is_none(self):
        assert Secret('v').field is None

    def test_set_name_sets_field(self):
        class Model:
            password = Secret('v')

        assert Model.password.field == 'password'
        assert repr(Model.password).startswith('<Secret: password@')

    def test_get_value(self):
        assert Secret('v').get_value() == 'v'

    def test_name(self):
        assert Secret('v')._name == 'Secret'
        assert Sensitive('v')._name == 'Sensitive'
        assert Personal('v')._name == 'Personal'

    def test_flags(self):
        assert Secret('v').is_secret
        assert not Secret('v').is_sensitive
        assert not Secret('v').is_personal

        assert Sensitive('v').is_sensitive
        assert not Sensitive('v').is_secret

        assert Personal('v').is_personal
        assert not Personal('v').is_secret

        assert not Tag.is_secret
        assert not Tag.is_sensitive
        assert not Tag.is_personal

    def test_cannot_wrap_tag(self):
        with pytest.raises(SecurityError):
            Secret(Sensitive('v'))


class test_OpaqueTag:

    def test_str(self):
        with pytest.raises(SecurityError):
            str(OpaqueTag('v'))

    def test_format(self):
        with pytest.raises(SecurityError):
            f'{Sensitive("v")}'


class test_TransparentTag:

    def test_default_prepare_value_is_identity(self):
        class MyTag(TransparentTag):
            ...

        assert str(MyTag(303)) == '303'
        assert f'{MyTag(303):04d}' == '0303'

    def test_secret_format_uses_mask(self):
        v = Secret('v')
        assert f'{v}' == v.mask
        assert f'{v:>20}' == v.mask.rjust(20)

    def test_get_value_returns_original(self):
        assert Secret('v').get_value() == 'v'


class test_Secret_class_getitem:

    def test_supports_any_type(self):
        # Secret is a TransparentTag: it has no __class_getitem__ check.
        assert Secret[int]
        assert Secret[str]


class test_Sensitive_class_getitem:

    def test_str_and_bytes(self):
        assert Sensitive[str]
        assert Sensitive[bytes]

    def test_other_types_raises(self):
        with pytest.raises(TypeError):
            Sensitive[int]


class test_Personal_class_getitem:

    def test_str_and_bytes(self):
        assert Personal[str]
        assert Personal[bytes]

    def test_other_types_raises(self):
        with pytest.raises(TypeError):
            Personal[float]


class test_Personal:

    def test_get_value__protected(self):
        tag = Personal('v', field='name')
        value = tag.get_value()
        assert isinstance(value, _FrameLocal)
        assert value._field_name == 'name'
        assert value._tag_type == 'personal'

    def test_get_value__unknown_field(self):
        assert Personal('v').get_value()._field_name == '<unknown field>'

    def test_get_value__allowed(self):
        tag = Personal('v')
        with allow_protected_vars():
            assert tag.get_value() == 'v'
            assert not isinstance(tag.get_value(), _FrameLocal)


class test_Sensitive_get_value:

    def test_always_protected(self):
        tag = Sensitive('v', field='ssn')
        value = tag.get_value()
        assert isinstance(value, _FrameLocal)
        assert value._field_name == 'ssn'
        assert value._tag_type == 'sensitive'

    def test_protected_even_when_allowed(self):
        tag = Sensitive('v')
        with allow_protected_vars():
            assert isinstance(tag.get_value(), _FrameLocal)


class test_FrameLocal:

    def test_repr_includes_value(self):
        # the protected wrapper repr is only for debugging.
        assert 'v' in repr(_FrameLocal('v', field_name='x'))

    def test_access_outside_origin_frame(self):
        val = Sensitive('v', field='ssn').get_value()
        with pytest.raises(SecurityError):
            val.data

    def test_access_allowed(self):
        val = Sensitive('v', field='ssn').get_value()
        with allow_protected_vars():
            assert val.data == 'v'

    def test_access_in_same_frame_as_get_value(self):
        # NOTE: the frame that called get_value() cannot access the value
        # directly: _FrameLocal counts one frame too many when accessing
        # (current behavior).
        val = Sensitive('v').get_value()
        with pytest.raises(SecurityError):
            val.data

    def test_access_inside_origin_frame(self):
        # accessing the value from a function called by the frame that
        # called get_value() is allowed.
        def accessor(v):
            return v.data

        val = Sensitive('v').get_value()
        assert accessor(val) == 'v'
