import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        app.consumer = Mock(
            assignment=Mock(return_value=set()),
            randomly_assigned_topics=set(),
        )
        return LeaderAssignor(app)

    def test_leader_topic_name(self, *, assignor, app):
        assert assignor._leader_topic_name == (
            f'{app.conf.id}-__assignor-__leader')

    def test_leader_topic(self, *, assignor):
        topic = assignor._leader_topic

        assert topic.partitions == 1
        assert not topic.acks
        assert topic.internal
        assert assignor._leader_topic is topic

    def test_leader_tp(self, *, assignor):
        assert assignor._leader_tp == TP(assignor._leader_topic_name, 0)

    @pytest.mark.asyncio
    async def test_on_start(self, *, assignor, app):
        topic = assignor._leader_topic
        topic.maybe_declare = AsyncMock()

        await assignor.on_start()

        topic.maybe_declare.assert_called_once_with()
        assert topic in app.topics
        assert assignor._leader_topic_name in (
            app.consumer.randomly_assigned_topics)

    @pytest.mark.asyncio
    async def test_on_start__leader_topic_disabled(self, *, assignor, app):
        app.conf.topic_disable_leader = True
        topic = assignor._leader_topic
        topic.maybe_declare = AsyncMock()

        await assignor.on_start()

        topic.maybe_declare.assert_not_called()
        assert topic not in app.topics
        assert not app.consumer.randomly_assigned_topics

    def test_is_leader(self, *, assignor, app):
        assert not assignor.is_leader()

        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()

    def test_is_leader__other_partitions_assigned(self, *, assignor, app):
        app.consumer.assignment.return_value = {TP('foo', 0)}

        assert not assignor.is_leader()
