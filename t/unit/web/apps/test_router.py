import pytest
from mode.utils.mocks import Mock
from yarl import URL
from faust.web.apps import router
from faust.web.exceptions import ServiceUnavailable


@pytest.fixture()
def table(*, app):
    return app.Table('foo', default=int)


@pytest.fixture()
def assignor(*, app):
    app.router._assignor = app.assignor = Mock(name='assignor')
    return app.assignor


class test_TableList:

    @pytest.fixture()
    def view(self, *, app, web):
        return router.TableList(app, web)

    @pytest.mark.asyncio
    async def test_get(self, *, view, request_, assignor):
        metadata = {'foo': {'localhost:6066': [0, 1]}}
        assignor.tables_metadata.return_value = metadata
        assert await view.get(request_) == metadata


class test_TableDetail:

    @pytest.fixture()
    def view(self, *, app, web):
        return router.TableDetail(app, web)

    @pytest.mark.asyncio
    async def test_get(self, *, view, request_, table, assignor):
        metadata = {'localhost:6066': [0, 1]}
        assignor.table_metadata.return_value = metadata
        assert await view.get(request_, 'foo') == metadata
        assignor.table_metadata.assert_called_once_with(
            table.changelog_topic.get_topic_name())

    @pytest.mark.asyncio
    async def test_get__unknown_table(
            self, *, view, request_, table, assignor):
        with pytest.raises(KeyError):
            await view.get(request_, 'bar')


class test_TableKeyDetail:

    @pytest.fixture()
    def view(self, *, app, web):
        return router.TableKeyDetail(app, web)

    @pytest.mark.asyncio
    async def test_get(self, *, view, request_, table, assignor):
        assignor.key_store.return_value = URL('http://ba:6066')
        assert await view.get(request_, 'foo', 'k') == 'http://ba:6066'

    @pytest.mark.asyncio
    async def test_get__unknown_table(self, *, view, request_,
                                      table, assignor):
        with pytest.raises(ServiceUnavailable):
            await view.get(request_, 'bar', 'k')

    @pytest.mark.asyncio
    async def test_get__no_metadata_yet(self, *, view, request_,
                                        table, assignor):
        assignor.key_store.side_effect = KeyError()
        with pytest.raises(ServiceUnavailable):
            await view.get(request_, 'foo', 'k')

    @pytest.mark.asyncio
    async def test_dispatch__no_metadata_yet(self, *, view, request_,
                                             table, assignor):
        assignor.key_store.side_effect = KeyError()
        request_.match_info = {'name': 'foo', 'key': 'k'}
        assert await view.dispatch(request_) == {
            'error': 'Service unavailable. Try again later.',
        }


def test_blueprint_routes():
    routes = {route.name: route for route in router.blueprint.routes}
    assert routes['list'].uri == '/'
    assert routes['list'].handler is router.TableList
    assert routes['detail'].uri == '/{name}/'
    assert routes['detail'].handler is router.TableDetail
    assert routes['key-detail'].uri == '/{name}/{key}/'
    assert routes['key-detail'].handler is router.TableKeyDetail
