import pytest

pytestmark = pytest.mark.app(debug=False)


async def test_index(web_client):
    async with await web_client as client:
        resp = await client.get('/')
        assert resp.status == 200
        assert resp.content_type == 'application/json'
        assert await resp.json() == {'status': 'OK'}


async def test_index__head(web_client):
    async with await web_client as client:
        resp = await client.head('/')
        assert resp.status == 200
        assert resp.content_type == 'application/json'
