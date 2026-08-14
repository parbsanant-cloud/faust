import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        app.consumer = Mock(
            name='consumer',
            randomly_assigned_topics=set(),
            assignment=Mock(return_value=set()),
        )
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
        # cached_property, so the same topic is reused.
        assert assignor._leader_topic is topic

    @pytest.mark.asyncio
    async def test_on_start(self, *, assignor, app):
        assignor._leader_topic.maybe_declare = AsyncMock()

        await assignor.on_start()

        assignor._leader_topic.maybe_declare.assert_called_once_with()
        assert assignor._leader_topic in app.topics
        assert app.consumer.randomly_assigned_topics == {
            assignor._leader_topic_name,
        }

    @pytest.mark.asyncio
    async def test_on_start__leader_topic_disabled(self, *, assignor, app):
        app.conf.topic_disable_leader = True
        assignor._enable_leader_topic = AsyncMock()

        await assignor.on_start()

        assignor._enable_leader_topic.assert_not_called()

    def test_is_leader(self, *, assignor, app):
        assert not assignor.is_leader()

        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()

    def test_is_leader__other_partitions_assigned(self, *, assignor, app):
        app.consumer.assignment.return_value = {TP('foo', 0)}

        assert not assignor.is_leader()
