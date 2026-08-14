import pytest
from mode.utils.mocks import Mock
from faust.types.tuples import TP
from faust.web.apps import stats


class test_Stats:

    @pytest.fixture()
    def view(self, *, app, web):
        return stats.Stats(app, web)

    @pytest.mark.asyncio
    async def test_get__no_sensors(self, *, view, request_):
        assert await view.get(request_) == {}

    @pytest.mark.asyncio
    async def test_get(self, *, app, view, request_):
        app.sensors.add(app.monitor)
        payload = await view.get(request_)
        assert list(payload) == ['Sensor0']
        assert payload['Sensor0'] == app.monitor.asdict()
        assert payload['Sensor0']['messages_sent'] == 0

    @pytest.mark.asyncio
    async def test_get__multiple_sensors(self, *, app, view, request_):
        sensor = Mock(name='sensor')
        sensor.asdict.return_value = {'foo': 'bar'}
        app.sensors.add(app.monitor)
        app.sensors.add(sensor)
        payload = await view.get(request_)
        # sensors are stored in a set, so the order is not defined.
        assert sorted(payload) == ['Sensor0', 'Sensor1']
        assert {'foo': 'bar'} in payload.values()
        assert app.monitor.asdict() in payload.values()


class test_Assignment:

    @pytest.fixture()
    def view(self, *, app, web):
        return stats.Assignment(app, web)

    def test_topic_grouped(self):
        assert stats.Assignment._topic_grouped({
            TP('foo', 3),
            TP('foo', 1),
            TP('bar', 0),
        }) == {'bar': [0], 'foo': [1, 3]}

    def test_topic_grouped__empty(self):
        assert stats.Assignment._topic_grouped(set()) == {}

    @pytest.mark.asyncio
    async def test_get(self, *, app, view, request_):
        app.assignor = Mock(name='assignor')
        app.assignor.assigned_actives.return_value = {
            TP('foo', 0), TP('foo', 1), TP('bar', 3),
        }
        app.assignor.assigned_standbys.return_value = {TP('foo', 2)}
        assert await view.get(request_) == {
            'actives': {'bar': [3], 'foo': [0, 1]},
            'standbys': {'foo': [2]},
        }


def test_blueprint_routes():
    routes = {route.name: route for route in stats.blueprint.routes}
    assert routes['index'].uri == '/'
    assert routes['index'].handler is stats.Stats
    assert routes['assignment'].uri == '/assignment/'
    assert routes['assignment'].handler is stats.Assignment
