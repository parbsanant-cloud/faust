import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return LeaderAssignor(app)

    def test_leader_topic_name(self, *, assignor, app):
        assert assignor._leader_topic_name == (
            f'{app.conf.id}-__assignor-__leader')
        assert assignor._leader_tp == TP(assignor._leader_topic_name, 0)

    def test_leader_topic(self, *, assignor):
        topic = assignor._leader_topic
        assert topic.get_topic_name() == assignor._leader_topic_name
        assert topic.partitions == 1
        assert not topic.acks
        assert topic.internal

    @pytest.mark.asyncio
    async def test_on_start(self, *, assignor, app):
        app.consumer = Mock(name='consumer')
        topic = assignor._leader_topic = Mock(name='topic')
        topic.maybe_declare = AsyncMock()
        topic.get_topic_name.return_value = 'leader-topic'

        await assignor.on_start()

        topic.maybe_declare.assert_called_once_with()
        assert topic in app.topics
        app.consumer.randomly_assigned_topics.add.assert_called_once_with(
            'leader-topic')

    @pytest.mark.asyncio
    async def test_on_start__leader_topic_disabled(self, *, app):
        app.conf.topic_disable_leader = True
        assignor = LeaderAssignor(app)
        assignor._enable_leader_topic = AsyncMock()
        await assignor.on_start()
        assignor._enable_leader_topic.assert_not_called()

    def test_is_leader(self, *, assignor, app):
        app.consumer = Mock(name='consumer')
        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()

        app.consumer.assignment.return_value = set()
        assert not assignor.is_leader()
