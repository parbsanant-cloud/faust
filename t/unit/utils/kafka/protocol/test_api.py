import io
import pytest
from kafka.protocol.types import Int16, Schema, String
from faust.utils.kafka.protocol.admin import (
    CreateTopicsRequest_v0,
    CreateTopicsRequest_v1,
    CreateTopicsResponse_v0,
    CreateTopicsResponse_v1,
)
from faust.utils.kafka.protocol.api import Request, Response


class MyResponse(Response):
    API_KEY = 999
    API_VERSION = 0
    SCHEMA = Schema(
        ('error_code', Int16),
    )


class MyRequest(Request):
    API_KEY = 999
    API_VERSION = 0
    RESPONSE_TYPE = MyResponse
    SCHEMA = Schema(
        ('topic', String('utf-8')),
    )


class test_Request:

    def test_cannot_instantiate_abstract(self):
        with pytest.raises(TypeError):
            Request()
        with pytest.raises(TypeError):
            Response()

    def test_expect_response(self):
        assert MyRequest(topic='foo').expect_response()

    def test_encode_decode(self):
        request = MyRequest(topic='foo')
        assert request.topic == 'foo'
        decoded = MyRequest.decode(io.BytesIO(request.encode()))
        assert decoded.topic == 'foo'
        assert decoded == request

    def test_response_encode_decode(self):
        response = MyResponse(error_code=3)
        decoded = MyResponse.decode(io.BytesIO(response.encode()))
        assert decoded.error_code == 3


class test_CreateTopics:

    def create_request(self, cls, **kwargs):
        return cls(
            create_topic_requests=[
                ('foo', 3, 1, [(0, [1, 2])], [('cleanup.policy', 'compact')]),
            ],
            timeout=30000,
            **kwargs,
        )

    def test_request_v0_encode_decode(self):
        request = self.create_request(CreateTopicsRequest_v0)
        decoded = CreateTopicsRequest_v0.decode(io.BytesIO(request.encode()))
        topic, partitions, replication, assignment, configs = (
            decoded.create_topic_requests[0])
        assert topic == 'foo'
        assert partitions == 3
        assert replication == 1
        assert assignment == [(0, [1, 2])]
        assert configs == [('cleanup.policy', 'compact')]
        assert decoded.timeout == 30000

    def test_request_v1_validate_only(self):
        request = self.create_request(
            CreateTopicsRequest_v1, validate_only=True)
        decoded = CreateTopicsRequest_v1.decode(io.BytesIO(request.encode()))
        assert decoded.validate_only is True
        assert decoded.timeout == 30000

    def test_api_key_and_version(self):
        assert CreateTopicsRequest_v0.API_KEY == 19
        assert CreateTopicsRequest_v0.API_VERSION == 0
        assert CreateTopicsRequest_v1.API_VERSION == 1
        assert CreateTopicsRequest_v0.RESPONSE_TYPE is CreateTopicsResponse_v0
        assert CreateTopicsRequest_v1.RESPONSE_TYPE is CreateTopicsResponse_v1

    def test_response_v0_encode_decode(self):
        response = CreateTopicsResponse_v0(
            topic_error_codes=[('foo', 0), ('bar', 41)])
        decoded = CreateTopicsResponse_v0.decode(
            io.BytesIO(response.encode()))
        assert decoded.topic_error_codes == [('foo', 0), ('bar', 41)]

    def test_response_v1_has_error_message(self):
        response = CreateTopicsResponse_v1(
            topic_error_codes=[('foo', 41, 'not controller')])
        decoded = CreateTopicsResponse_v1.decode(
            io.BytesIO(response.encode()))
        assert decoded.topic_error_codes == [('foo', 41, 'not controller')]
