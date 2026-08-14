import pytest
from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP
from mode.utils.mocks import AsyncMock, Mock


class test_LeaderAssignor:

    @pytest.fixture
    def assignor(self, *, app):
        app.consumer = Mock(
            name='consumer',
            randomly_assigned_topics=set(),
            assignment=Mock(return_value=set()),
        )
        return LeaderAssignor(app=app)

    def test_leader_topic(self, *, assignor, app):
        topic = assignor._leader_topic
        assert topic.get_topic_name() == f'{app.conf.id}-__assignor-__leader'
        assert assignor._leader_topic is topic
        assert assignor._leader_tp == TP(
            f'{app.conf.id}-__assignor-__leader', 0)

    @pytest.mark.asyncio
    async def test_on_start_declares_leader_topic(self, *, assignor, app):
        assignor._leader_topic.maybe_declare = AsyncMock()
        await assignor.on_start()

        topic = assignor._leader_topic
        assert topic in app.topics
        assert topic.get_topic_name() in (
            app.consumer.randomly_assigned_topics)

    @pytest.mark.asyncio
    async def test_on_start_leader_disabled(self, *, assignor, app):
        app.conf.topic_disable_leader = True
        assignor._leader_topic.maybe_declare = AsyncMock()
        await assignor.on_start()

        assert not app.consumer.randomly_assigned_topics
        assert assignor._leader_topic not in app.topics

    def test_is_leader(self, *, assignor, app):
        assert not assignor.is_leader()
        app.consumer.assignment.return_value = {assignor._leader_tp}
        assert assignor.is_leader()

    def test_only_one_leader_partition(self, *, assignor, app):
        # the leader topic has a single partition, so at most one worker
        # can be assigned it and consider itself the leader
        assert assignor._leader_topic.partitions == 1
        app.consumer.assignment.return_value = {
            TP(assignor._leader_topic_name, 1),
        }
        assert not assignor.is_leader()
