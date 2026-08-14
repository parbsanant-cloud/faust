import pytest
from kafka.protocol import types

from faust.utils.kafka.protocol.api import Request, Response


class MyResponse(Response):
    API_KEY = 1234
    API_VERSION = 0
    SCHEMA = types.Schema(
        ('error_code', types.Int16),
    )


class MyRequest(Request):
    API_KEY = 1234
    API_VERSION = 0
    RESPONSE_TYPE = MyResponse
    SCHEMA = types.Schema(
        ('topic', types.String('utf-8')),
        ('timeout', types.Int32),
    )


class MyRequestNoResponse(MyRequest):

    def expect_response(self) -> bool:
        return False


class test_Response:

    def test_abstract(self):
        class Incomplete(Response):
            ...

        with pytest.raises(TypeError):
            Incomplete()

    def test_encode_decode(self):
        response = MyResponse(error_code=13)
        assert response.error_code == 13
        payload = response.encode()
        assert MyResponse.decode(payload) == response

    def test_repr(self):
        assert 'error_code=13' in repr(MyResponse(error_code=13))


class test_Request:

    def test_abstract__missing_response_type(self):
        class Incomplete(Request):
            API_KEY = 1
            API_VERSION = 0
            SCHEMA = types.Schema()

        with pytest.raises(TypeError):
            Incomplete()

    def test_api_key_and_version(self):
        assert MyRequest.API_KEY == 1234
        assert MyRequest.API_VERSION == 0
        assert MyRequest.RESPONSE_TYPE is MyResponse

    def test_expect_response(self):
        assert MyRequest(topic='foo', timeout=30).expect_response()
        assert not MyRequestNoResponse(
            topic='foo', timeout=30).expect_response()

    def test_positional_args(self):
        req = MyRequest('foo', 30)
        assert (req.topic, req.timeout) == ('foo', 30)

    def test_args_must_mirror_schema(self):
        with pytest.raises(ValueError):
            MyRequest('foo')

    def test_unknown_keyword_argument(self):
        with pytest.raises(ValueError):
            MyRequest(topic='foo', timeout=30, unknown=1)

    def test_encode_decode(self):
        req = MyRequest(topic='foo', timeout=30)
        payload = req.encode()
        assert payload == (
            types.String('utf-8').encode('foo') +
            types.Int32.encode(30)
        )
        assert MyRequest.decode(payload) == req

    def test_hash_and_eq(self):
        req = MyRequest(topic='foo', timeout=30)
        assert hash(req) == hash(MyRequest(topic='foo', timeout=30))
        assert req == MyRequest(topic='foo', timeout=30)
        assert req != MyRequest(topic='foo', timeout=31)
        assert req != MyResponse(error_code=1)
