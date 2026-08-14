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
    async def test_on_start(self, *, assignor, app):
        assignor._enable_leader_topic = AsyncMock(name='_enable_leader_topic')
        await assignor.on_start()
        assignor._enable_leader_topic.assert_called_once_with()

    @pytest.mark.asyncio
    @pytest.mark.conf(topic_disable_leader=True)
    async def test_on_start__leader_disabled(self, *, assignor, app):
        assignor._enable_leader_topic = AsyncMock(name='_enable_leader_topic')
        await assignor.on_start()
        assignor._enable_leader_topic.assert_not_called()

    @pytest.mark.asyncio
    async def test_enable_leader_topic(self, *, assignor, app):
        app.consumer = Mock(name='consumer')
        app.consumer.randomly_assigned_topics = set()
        topic = assignor._leader_topic
        topic.maybe_declare = AsyncMock(name='maybe_declare')

        await assignor._enable_leader_topic()

        topic.maybe_declare.assert_called_once_with()
        assert topic in app.topics
        assert assignor._leader_topic_name in (
            app.consumer.randomly_assigned_topics)

    def test_is_leader(self, *, assignor, app):
        app.consumer = Mock(name='consumer')
        app.consumer.assignment.return_value = set()
        assert not assignor.is_leader()

        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()
