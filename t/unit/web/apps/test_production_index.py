import pytest
from faust.web.apps import production_index


class test_Index:

    @pytest.fixture()
    def view(self, *, app, web):
        return production_index.Index(app, web)

    @pytest.mark.asyncio
    async def test_get(self, *, view, request_):
        assert await view.get(request_) == {'status': 'OK'}

    @pytest.mark.asyncio
    async def test_dispatch(self, *, view, request_):
        assert await view.dispatch(request_) == {'status': 'OK'}


def test_blueprint_routes():
    assert production_index.blueprint.name == 'production_index'
    route, = production_index.blueprint.routes
    assert route.name == 'index'
    assert route.uri == '/'
    assert route.handler is production_index.Index
