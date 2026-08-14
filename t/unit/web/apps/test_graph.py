import sys
import pytest
from mode.utils.mocks import Mock, patch
from faust.web.apps import graph


@pytest.fixture()
def view(*, app, web):
    return graph.Graph(app, web)


@pytest.fixture()
def pydot():
    """Fake :pypi:`pydot` module, so no image is actually rendered."""
    pydot = Mock(name='pydot')
    graph_obj = Mock(name='graph')
    graph_obj.create_png.return_value = b'PNG'
    pydot.graph_from_dot_data.return_value = [graph_obj]
    with patch.dict(sys.modules, pydot=pydot):
        yield pydot


class test_Graph:

    @pytest.mark.asyncio
    async def test_get(self, *, view, web, request_, pydot):
        assert await view.get(request_) == b'PNG'
        assert web.bytes.call_args[0] == (b'PNG',)
        assert web.bytes.call_args[1]['content_type'] == 'image/png'

    @pytest.mark.asyncio
    async def test_get__renders_dependency_graph(
            self, *, app, view, request_, pydot):
        await view.get(request_)
        dot_data, = pydot.graph_from_dot_data.call_args[0]
        assert app.beacon.root is None
        assert dot_data.startswith('digraph dependencies {')

    @pytest.mark.asyncio
    async def test_get__uses_root_beacon(
            self, *, app, view, request_, pydot):
        root = Mock(name='root_beacon')
        app.beacon.root = root
        await view.get(request_)
        root.as_graph.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_get__pydot_not_installed(self, *, view, web, request_):
        with patch.dict(sys.modules, pydot=None):
            assert await view.get(request_) == (
                'Please install pydot: pip install pydot')
        assert web.text.call_args[1]['status'] == 500


def test_blueprint_routes():
    route, = graph.blueprint.routes
    assert route.name == 'detail'
    assert route.uri == '/'
    assert route.handler is graph.Graph
