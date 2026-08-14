import pytest
from mode.utils.mocks import AsyncMock, Mock
from faust.exceptions import SameNode
from faust.web.apps import tables
from faust.web.exceptions import NotFound


@pytest.fixture()
def table(*, app):
    table = app.Table('foo')
    table.data['k'] = 42
    return table


class test_TableView:

    @pytest.fixture()
    def view(self, *, app, web):
        return tables.TableView(app, web)

    def test_table_json(self, *, view, table):
        assert view.table_json(table) == {
            'name': 'foo',
            'help': table.help,
        }

    def test_get_table_or_404(self, *, view, table):
        assert view.get_table_or_404('foo') is table

    def test_get_table_or_404__unknown_table(self, *, view, table):
        with pytest.raises(NotFound) as excinfo:
            view.get_table_or_404('bar')
        assert excinfo.value.code == 404
        assert excinfo.value.extra_context == {'name': 'bar'}

    def test_get_table_value_or_404(self, *, view, table):
        assert view.get_table_value_or_404(table, 'k') == 42

    def test_get_table_value_or_404__missing_key(self, *, view, table):
        with pytest.raises(NotFound) as excinfo:
            view.get_table_value_or_404(table, 'missing')
        assert excinfo.value.code == 404
        assert excinfo.value.extra_context == {
            'key': 'missing',
            'table': 'foo',
        }


class test_TableList:

    @pytest.fixture()
    def view(self, *, app, web):
        return tables.TableList(app, web)

    @pytest.mark.asyncio
    async def test_get__no_tables(self, *, view, request_):
        assert await view.get(request_) == []

    @pytest.mark.asyncio
    async def test_get(self, *, app, view, request_, table):
        app.Table('bar')
        payload = await view.get(request_)
        assert sorted(info['name'] for info in payload) == ['bar', 'foo']
        assert all(set(info) == {'name', 'help'} for info in payload)


class test_TableDetail:

    @pytest.fixture()
    def view(self, *, app, web):
        return tables.TableDetail(app, web)

    @pytest.mark.asyncio
    async def test_get(self, *, view, request_, table):
        assert await view.get(request_, 'foo') == {
            'name': 'foo',
            'help': table.help,
        }

    @pytest.mark.asyncio
    async def test_get__unknown_table(self, *, view, request_, table):
        with pytest.raises(NotFound):
            await view.get(request_, 'bar')

    @pytest.mark.asyncio
    async def test_dispatch__unknown_table(self, *, view, request_, table):
        request_.match_info = {'name': 'bar'}
        assert await view.dispatch(request_) == {
            'error': 'unknown table',
            'name': 'bar',
        }


class test_TableKeyDetail:

    @pytest.fixture()
    def view(self, *, app, web):
        return tables.TableKeyDetail(app, web)

    @pytest.mark.asyncio
    async def test_get__same_node(self, *, app, view, request_, table):
        app.router = Mock(route_req=AsyncMock(side_effect=SameNode()))
        assert await view.get(request_, 'foo', 'k') == 42

    @pytest.mark.asyncio
    async def test_get__routed_to_other_node(self, *, app, view,
                                             request_, table):
        response = Mock(name='response')
        app.router = Mock(route_req=AsyncMock(return_value=response))
        assert await view.get(request_, 'foo', 'k') is response
        app.router.route_req.assert_called_once_with(
            'foo', 'k', view.web, request_)

    @pytest.mark.asyncio
    async def test_get__missing_key(self, *, app, view, request_, table):
        app.router = Mock(route_req=AsyncMock(side_effect=SameNode()))
        with pytest.raises(NotFound):
            await view.get(request_, 'foo', 'nope')

    @pytest.mark.asyncio
    async def test_get__unknown_table(self, *, app, view, request_, table):
        app.router = Mock(route_req=AsyncMock(side_effect=SameNode()))
        with pytest.raises(NotFound):
            await view.get(request_, 'bar', 'k')

    @pytest.mark.asyncio
    async def test_dispatch__missing_key(self, *, app, view,
                                         request_, table):
        app.router = Mock(route_req=AsyncMock(side_effect=SameNode()))
        request_.match_info = {'name': 'foo', 'key': 'nope'}
        assert await view.dispatch(request_) == {
            'error': 'key not found',
            'key': 'nope',
            'table': 'foo',
        }


def test_blueprint_routes():
    routes = {route.name: route for route in tables.blueprint.routes}
    assert routes['list'].uri == '/'
    assert routes['list'].handler is tables.TableList
    assert routes['detail'].uri == '/{name}/'
    assert routes['detail'].handler is tables.TableDetail
    assert routes['key-detail'].uri == '/{name}/{key}/'
    assert routes['key-detail'].handler is tables.TableKeyDetail
