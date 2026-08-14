import pytest
from mode.utils.mocks import Mock
from faust.web import Request, Web


@pytest.fixture()
def web():
    """Web driver returning the payload passed to it.

    This makes it possible to assert on the payload the views
    generate, instead of asserting on mock calls.
    """
    web = Mock(name='web', autospec=Web)
    web.json = Mock(side_effect=lambda value, **kwargs: value)
    web.text = Mock(side_effect=lambda value, **kwargs: value)
    web.bytes = Mock(side_effect=lambda value, **kwargs: value)
    return web


@pytest.fixture()
def request_():
    request = Mock(name='request', autospec=Request)
    request.method = 'GET'
    request.match_info = {}
    return request
