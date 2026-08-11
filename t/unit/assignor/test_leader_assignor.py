import pytest
from mode.utils.mocks import AsyncMock, Mock

from faust.assignor.leader_assignor import LeaderAssignor
from faust.types import TP


class test_LeaderAssignor:

    @pytest.fixture()
    def assignor(self, *, app):
        return LeaderAssignor(app)

    @pytest.fixture()
    def topic(self, *, app):
        topic = Mock(
            name='leader_topic',
            maybe_declare=AsyncMock(),
            get_topic_name=Mock(return_value='testid-__assignor-__leader'),
        )
        app.topic = Mock(name='topic', return_value=topic)
        app.topics = Mock(name='topics')
        app.consumer = Mock(name='consumer')
        return topic

    def test_leader_topic_name(self, *, app, assignor):
        assert assignor._leader_topic_name == (
            f'{app.conf.id}-__assignor-__leader')
        assert assignor._leader_tp == TP(assignor._leader_topic_name, 0)

    @pytest.mark.asyncio
    async def test_on_start(self, *, app, assignor, topic):
        await assignor.on_start()

        app.topic.assert_called_once_with(
            assignor._leader_topic_name,
            partitions=1,
            acks=False,
            internal=True,
        )
        topic.maybe_declare.assert_called_once_with()
        app.topics.add.assert_called_once_with(topic)
        app.consumer.randomly_assigned_topics.add.assert_called_once_with(
            topic.get_topic_name())

    @pytest.mark.asyncio
    @pytest.mark.conf(topic_disable_leader=True)
    async def test_on_start__disabled(self, *, app, assignor, topic):
        await assignor.on_start()

        app.topic.assert_not_called()
        topic.maybe_declare.assert_not_called()
        app.topics.add.assert_not_called()

    def test_is_leader(self, *, app, assignor):
        app.consumer = Mock(
            name='consumer',
            assignment=Mock(return_value={assignor._leader_tp}),
        )

        assert assignor.is_leader()

    def test_is_leader__not_assigned(self, *, app, assignor):
        app.consumer = Mock(
            name='consumer',
            assignment=Mock(return_value={TP('foo', 0)}),
        )

        assert not assignor.is_leader()
