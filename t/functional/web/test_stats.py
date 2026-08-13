import pytest
from faust.sensors import Monitor
from faust.types.tuples import TP
from mode.utils.mocks import Mock

pytestmark = pytest.mark.app(debug=True)


@pytest.fixture()
def monitor(app):
    monitor = Monitor()
    app.sensors.add(monitor)
    return monitor


async def test_stats(web_client, app, monitor):
    async with await web_client as client:
        resp = await client.get('/')
        assert resp.status == 200
        assert resp.content_type == 'application/json'
        payload = await resp.json()
        assert len(payload) == len(list(app.sensors))
        sensor = payload['Sensor0']
        assert sensor['messages_active'] == monitor.messages_active
        assert sensor['events_total'] == monitor.events_total
        assert 'commit_latency' in sensor


async def test_stats__no_sensors(web_client, app):
    for sensor in list(app.sensors):
        app.sensors.remove(sensor)
    async with await web_client as client:
        resp = await client.get('/')
        assert resp.status == 200
        assert await resp.json() == {}


async def test_assignment(web_client, app):
    app.assignor.assigned_actives = Mock(return_value={
        TP('foo', 3),
        TP('foo', 0),
        TP('bar', 1),
    })
    app.assignor.assigned_standbys = Mock(return_value={
        TP('foo', 1),
    })
    async with await web_client as client:
        resp = await client.get('/assignment/')
        assert resp.status == 200
        payload = await resp.json()
        assert payload == {
            'actives': {'bar': [1], 'foo': [0, 3]},
            'standbys': {'foo': [1]},
        }


async def test_assignment__empty(web_client, app):
    app.assignor.assigned_actives = Mock(return_value=set())
    app.assignor.assigned_standbys = Mock(return_value=set())
    async with await web_client as client:
        resp = await client.get('/assignment/')
        assert resp.status == 200
        assert await resp.json() == {'actives': {}, 'standbys': {}}
