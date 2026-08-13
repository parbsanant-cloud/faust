import pytest
from mode.utils.mocks import Mock
from yarl import URL

ML0 = 'http://ml0.example.com:6066'
ML1 = 'http://ml1.example.com:6066'


@pytest.fixture()
def table_foo(app):
    return app.Table('foo-table', help='First table.')


@pytest.fixture()
def table_bar(app):
    return app.Table('bar-table', help='Second table.')


@pytest.fixture()
def foo_changelog(table_foo):
    return table_foo.changelog_topic.get_topic_name()


@pytest.fixture()
def bar_changelog(table_bar):
    return table_bar.changelog_topic.get_topic_name()


@pytest.fixture()
def distribution(app, foo_changelog, bar_changelog):
    distribution = {
        ML0: {foo_changelog: [0, 1], bar_changelog: [3]},
        ML1: {foo_changelog: [2]},
    }
    app.assignor.changelog_distribution = distribution
    return distribution


async def test_list_routes(web_client, distribution):
    async with await web_client as client:
        resp = await client.get('/router/')
        assert resp.status == 200
        assert resp.content_type == 'application/json'
        assert await resp.json() == distribution


async def test_table_detail(web_client, distribution, foo_changelog):
    async with await web_client as client:
        resp = await client.get('/router/foo-table/')
        assert resp.status == 200
        assert await resp.json() == {
            ML0: {foo_changelog: [0, 1]},
            ML1: {foo_changelog: [2]},
        }


async def test_table_detail__unknown_table(web_client, distribution):
    # XXX Looking up an unknown table raises KeyError out of the view,
    # so the server returns 500 instead of 404
    # (see suspected bug in faust/web/apps/router.py).
    async with await web_client as client:
        resp = await client.get('/router/XUZZY-table/')
        assert resp.status == 500


async def test_key_detail(web_client, app, distribution):
    dest = URL(ML1)
    app.router.key_store = Mock(return_value=dest)
    async with await web_client as client:
        resp = await client.get('/router/foo-table/KEY/')
        assert resp.status == 200
        assert await resp.json() == str(dest)
        assert app.router.key_store.call_args[0] == ('foo-table', 'KEY')


async def test_key_detail__no_metadata(web_client, app, distribution):
    app.router.key_store = Mock(side_effect=KeyError('no metadata'))
    async with await web_client as client:
        resp = await client.get('/router/foo-table/KEY/')
        assert resp.status == 503
        assert await resp.json() == {
            'error': 'Service unavailable. Try again later.',
        }
