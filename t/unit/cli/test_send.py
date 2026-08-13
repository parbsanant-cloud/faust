import faust
import pytest
from click.testing import CliRunner
from faust.cli.send import send
from mode.utils.mocks import AsyncMock, Mock, patch


class Point(faust.Record):
    x: int
    y: int


class FakeSendFuture:
    """Awaitable resolving to record metadata.

    ``topic.send()`` returns an awaitable that resolves when the message
    is delivered, so awaiting it twice is part of the protocol.
    """

    def __init__(self, meta):
        self.meta = meta

    def __await__(self):
        async def _resolve():
            return self.meta
        return _resolve().__await__()


class FakeTopic:
    """Minimal topic/agent stand-in recording ``send`` keyword arguments."""

    def __init__(self, **meta_fields):
        self.meta = Mock(name='RecordMetadata')
        self.meta._asdict.return_value = dict(meta_fields)
        self.send_calls = []

    async def send(self, **kwargs):
        self.send_calls.append(kwargs)
        return FakeSendFuture(self.meta)


#: Used to test sending to an agent (``faust send @agent``).
mock_agent = FakeTopic(topic='agent-topic')


class test_send:

    @pytest.fixture()
    def command(self, *, context):
        command = send(context)
        command.debug = False
        command.app.producer.stop = AsyncMock()
        return command

    @pytest.fixture()
    def topic(self, *, command):
        topic = FakeTopic(topic='foo', partition=1)
        command.app.topic = Mock(return_value=topic)
        return topic

    @pytest.mark.asyncio
    async def test_run__to_topic(self, *, command, topic):
        command.say = Mock()
        await command.run('foo', 'the value')

        command.app.topic.assert_called_once_with('foo')
        assert topic.send_calls == [{
            'key': None,
            'value': b'the value',
            'partition': 1,
            'timestamp': None,
            'key_serializer': None,
            'value_serializer': None,
        }]
        command.say.assert_called_once_with(
            command.dumps({'topic': 'foo', 'partition': 1}))
        command.app.producer.stop.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_run__key_and_value_models(self, *, context):
        command = send(context, key_serializer='json')
        command.app.producer.stop = AsyncMock()
        topic = FakeTopic(topic='foo')
        command.app.topic = Mock(return_value=topic)

        await command.run(
            'foo', '{"x": 1, "y": 2}',
            key='{"x": 3, "y": 4}',
            key_type='t.unit.cli.test_send.Point',
            value_type='t.unit.cli.test_send.Point',
            key_serializer='json',
            value_serializer='json',
            partition=3,
            timestamp=301.3,
        )

        kwargs = topic.send_calls[0]
        assert kwargs['key'] == Point(x=3, y=4)
        assert kwargs['value'] == Point(x=1, y=2)
        assert kwargs['partition'] == 3
        assert kwargs['timestamp'] == 301.3
        assert kwargs['key_serializer'] == 'json'
        assert kwargs['value_serializer'] == 'json'

    @pytest.mark.asyncio
    async def test_run__no_value(self, *, command, topic):
        await command.run('foo', None)
        assert topic.send_calls[0]['value'] is None

    @pytest.mark.asyncio
    async def test_run__to_agent(self, *, command):
        del mock_agent.send_calls[:]
        command.app.topic = Mock(name='app.topic')
        await command.run('@t.unit.cli.test_send.mock_agent', 'v')
        command.app.topic.assert_not_called()
        assert mock_agent.send_calls[0]['value'] == b'v'

    @pytest.mark.asyncio
    async def test_run__missing_entity(self, *, command):
        with pytest.raises(command.UsageError):
            await command.run('', 'v')

    @pytest.mark.asyncio
    async def test_run__repeat(self, *, command, topic):
        command.say = Mock()
        with patch('faust.cli.send.asyncio.sleep', AsyncMock()) as sleep:
            await command.run('foo', 'v', repeat=3)
        assert len(topic.send_calls) == 3
        assert command.say.call_count == 3
        # max_latency is zero: never sleeps.
        sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_run__repeat_with_latency(self, *, command, topic):
        with patch('faust.cli.send.asyncio.sleep', AsyncMock()) as sleep:
            await command.run(
                'foo', 'v', repeat=3, min_latency=0.1, max_latency=0.2)
        # first iteration does not sleep (i == 0).
        assert sleep.call_count == 2
        for call_ in sleep.call_args_list:
            assert 0.1 <= call_[0][0] <= 0.2

    @pytest.mark.asyncio
    async def test_run__latency_without_repeat(self, *, command, topic):
        with patch('faust.cli.send.asyncio.sleep', AsyncMock()) as sleep:
            await command.run('foo', 'v', min_latency=0.1, max_latency=0.2)
        sleep.assert_not_called()


class test_send_arguments:

    def test_help(self):
        result = CliRunner().invoke(send._click, ['--help'])
        assert result.exit_code == 0
        assert 'ENTITY' in result.output
        assert '--repeat' in result.output
        assert '--min-latency' in result.output
        assert '--max-latency' in result.output

    def test_entity_is_required(self):
        result = CliRunner().invoke(send._click, [])
        assert result.exit_code == 2
        assert "Missing argument 'ENTITY'" in result.output

    def test_repeat_must_be_integer(self):
        result = CliRunner().invoke(send._click, ['foo', '--repeat', 'x'])
        assert result.exit_code == 2
