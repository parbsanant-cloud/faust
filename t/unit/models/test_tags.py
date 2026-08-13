import pytest
from mode.utils.mocks import patch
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


def test_Tag__set_name():

    class Holder:
        x = Secret('secret value')

    assert Holder.x.field == 'x'
    assert Holder.x.get_value() == 'secret value'


def test_Tag__field_argument():
    assert Secret('v', field='foo').field == 'foo'
    assert Secret('v').field is None


def test_Tag__is_abstract():
    with pytest.raises(TypeError):
        str(Tag('v'))


@pytest.mark.parametrize('tag,is_secret,is_sensitive,is_personal', [
    (Secret, True, False, False),
    (Sensitive, False, True, False),
    (Personal, False, False, True),
])
def test_tag_flags(tag, is_secret, is_sensitive, is_personal):
    assert tag.is_secret is is_secret
    assert tag.is_sensitive is is_sensitive
    assert tag.is_personal is is_personal


class test_TransparentTag:

    def test_str__returns_value(self):
        assert str(TransparentTag[str]('value')) == 'value'

    def test_format__uses_value(self):
        assert f'{TransparentTag[str]("value"):>8}' == '   value'

    def test_Secret_masks_value(self):
        v = Secret[str]('value')
        assert str(v) == Secret.mask
        assert f'{v}' == Secret.mask
        assert 'value' not in repr(v)


class test_OpaqueTag:

    def test_str(self):
        with pytest.raises(SecurityError):
            str(OpaqueTag[str]('value'))

    def test_format(self):
        with pytest.raises(SecurityError):
            f'{OpaqueTag[str]("value")}'


class test_Personal:

    def test_get_value__protected(self):
        value = Personal[str]('value', field='pii').get_value()
        assert isinstance(value, _FrameLocal)
        # accessed from the frame that created it: allowed.
        assert str(value) == 'value'

    def test_get_value__allowed_returns_raw_value(self):
        with allow_protected_vars():
            value = Personal[str]('value', field='pii').get_value()
        assert value == 'value'
        assert not isinstance(value, _FrameLocal)

    def test_get_value__unknown_field(self):
        value = Personal[str]('value').get_value()
        assert value._field_name == '<unknown field>'
        assert value._tag_type == 'personal'

    def test_class_getitem__only_str_or_bytes(self):
        assert Personal[str]
        assert Personal[bytes]
        with pytest.raises(TypeError):
            Personal[int]


class test_Sensitive_get_value:

    def _extract(self, tag):
        # returns the frame local from a frame that then goes away,
        # so that accessing it later is an access outside origin frame.
        return tag.get_value()

    def test_access_outside_origin_frame(self):
        value = self._extract(Sensitive[str]('value', field='pii'))
        assert isinstance(value, _FrameLocal)
        with pytest.raises(SecurityError):
            str(value)

    def test_access_when_allowed(self):
        value = self._extract(Sensitive[str]('value', field='pii'))
        with allow_protected_vars():
            assert str(value) == 'value'

    def test_class_getitem__only_str_or_bytes(self):
        assert Sensitive[str]
        assert Sensitive[bytes]
        with pytest.raises(TypeError):
            Sensitive[int]


class test_FrameLocal:

    def test_repr(self):
        with patch('traceback.print_stack'):
            value = Sensitive[str]('value', field='pii').get_value()
            # XXX repr of the frame local exposes the protected value.
            assert 'value' in repr(value)
            assert 'Protected' in repr(value)
