import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return LeaderAssignor(app)

    def test_leader_topic(self, *, assignor, app):
        topic = assignor._leader_topic

        assert topic.get_topic_name() == f'{app.conf.id}-__assignor-__leader'
        assert topic.partitions == 1
        assert not topic.acks
        assert topic.internal

    def test_leader_tp(self, *, assignor):
        assert assignor._leader_tp == TP(assignor._leader_topic_name, 0)

    @pytest.mark.asyncio
    async def test_on_start(self, *, assignor, app):
        app.consumer = Mock(name='consumer', randomly_assigned_topics=set())
        assignor._leader_topic.maybe_declare = AsyncMock()

        await assignor.on_start()

        assignor._leader_topic.maybe_declare.assert_called_once_with()
        assert assignor._leader_topic in app.topics
        assert (assignor._leader_topic_name in
                app.consumer.randomly_assigned_topics)

    @pytest.mark.asyncio
    @pytest.mark.conf(topic_disable_leader=True)
    async def test_on_start__leader_disabled(self, *, assignor, app):
        assignor._enable_leader_topic = AsyncMock()

        await assignor.on_start()

        assignor._enable_leader_topic.assert_not_called()

    def test_is_leader(self, *, assignor, app):
        app.consumer = Mock(name='consumer')
        app.consumer.assignment.return_value = set()
        assert not assignor.is_leader()

        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()
