import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture()
    def consumer(self, *, app):
        consumer = app.consumer = Mock(
            name='consumer',
            randomly_assigned_topics=set(),
        )
        consumer.assignment.return_value = set()
        return consumer

    @pytest.fixture()
    def assignor(self, *, app, consumer):
        return LeaderAssignor(app=app)

    def test_constructor(self, *, assignor, app):
        assert assignor.app is app

    def test_leader_topic_name(self, *, assignor, app):
        assert assignor._leader_topic_name == \
            f'{app.conf.id}-__assignor-__leader'

    def test_leader_tp(self, *, assignor):
        assert assignor._leader_tp == TP(assignor._leader_topic_name, 0)

    def test_leader_topic(self, *, assignor):
        topic = assignor._leader_topic
        assert topic.get_topic_name() == assignor._leader_topic_name
        assert topic.partitions == 1
        assert topic.internal
        assert not topic.acks
        # cached
        assert assignor._leader_topic is topic

    @pytest.mark.asyncio
    async def test_on_start(self, *, assignor, app, consumer):
        assignor._leader_topic.maybe_declare = AsyncMock()
        await assignor.on_start()
        assignor._leader_topic.maybe_declare.assert_called_once_with()
        assert assignor._leader_topic in app.topics
        assert assignor._leader_topic_name in \
            consumer.randomly_assigned_topics

    @pytest.mark.asyncio
    @pytest.mark.conf(topic_disable_leader=True)
    async def test_on_start__leader_disabled(self, *, assignor, app, consumer):
        assignor._enable_leader_topic = AsyncMock()
        await assignor.on_start()
        assignor._enable_leader_topic.assert_not_called()
        assert not consumer.randomly_assigned_topics

    def test_is_leader(self, *, assignor, consumer):
        assert not assignor.is_leader()
        consumer.assignment.return_value = {TP('other', 0)}
        assert not assignor.is_leader()
        consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()
