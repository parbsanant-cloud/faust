import sys
import pytest
from mode.utils.mocks import Mock

pytestmark = pytest.mark.app(debug=True)

PNG = b'\x89PNG\r\n\x1a\n-imagedata-'


@pytest.fixture()
def fake_pydot(monkeypatch):
    graph = Mock(name='graph')
    graph.create_png.return_value = PNG
    pydot = Mock(name='pydot')
    pydot.graph_from_dot_data.return_value = [graph]
    monkeypatch.setitem(sys.modules, 'pydot', pydot)
    return pydot


@pytest.fixture()
def no_pydot(monkeypatch):
    monkeypatch.setitem(sys.modules, 'pydot', None)


async def test_graph(web_client, fake_pydot):
    async with await web_client as client:
        resp = await client.get('/graph/')
        assert resp.status == 200
        assert resp.content_type == 'image/png'
        assert await resp.read() == PNG
        dot_data = fake_pydot.graph_from_dot_data.call_args[0][0]
        assert dot_data.startswith('digraph')


async def test_graph__pydot_not_installed(web_client, no_pydot):
    async with await web_client as client:
        resp = await client.get('/graph/')
        assert resp.status == 500
        assert resp.content_type == 'text/plain'
        assert await resp.text() == 'Please install pydot: pip install pydot'
