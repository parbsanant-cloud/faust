import asyncio

import pytest
from faust.cli.send import send
from faust.types import RecordMetadata, TP
from faust.utils import json
from mode.utils.mocks import AsyncMock, Mock, patch


class RecordingChannel:
    """Channel that records the messages sent to it."""

    def __init__(self, name='sink'):
        self.name = name
        self.sent = []

    async def send(self, **kwargs):
        self.sent.append(kwargs)
        offset = len(self.sent) - 1
        fut = asyncio.get_event_loop().create_future()
        fut.set_result(RecordMetadata(
            topic=self.name,
            partition=kwargs.get('partition') or 0,
            topic_partition=TP(self.name, kwargs.get('partition') or 0),
            offset=offset,
            timestamp=None,
            timestamp_type=None,
        ))
        return fut

    def __repr__(self):
        return f'<RecordingChannel: {self.name}>'


class test_send:

    @pytest.fixture()
    def command(self, *, app, context):
        command = send(context)
        command.debug = False
        app.producer.stop = AsyncMock()
        return command

    @pytest.fixture()
    def channel(self):
        return RecordingChannel()

    @pytest.fixture()
    def said(self, *, command):
        said = []
        command.say = said.append
        return said

    @pytest.mark.asyncio
    async def test_run__sends_to_topic(self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)

        await command.run('orders', '{"id": 1}')

        app.topic.assert_called_once_with('orders')
        assert len(channel.sent) == 1
        assert channel.sent[0]['value'] == b'{"id": 1}'
        assert channel.sent[0]['key'] is None
        # a JSON summary of the message metadata is printed for every
        # message sent.
        assert json.loads(said[0]) == {
            'topic': 'sink',
            'partition': 1,
            'topic_partition': ['sink', 1],
            'offset': 0,
            'timestamp': None,
            'timestamp_type': None,
        }
        app.producer.stop.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_run__sends_to_agent(self, *, command, channel, said):
        with patch('faust.cli.base.symbol_by_name') as symbol_by_name:
            symbol_by_name.return_value = channel

            await command.run('@myagent', 'v')

            symbol_by_name.assert_called_once_with('myagent')
        assert [m['value'] for m in channel.sent] == [b'v']

    @pytest.mark.asyncio
    async def test_run__missing_entity(self, *, command):
        with pytest.raises(command.UsageError):
            await command.run(None, 'v')

    @pytest.mark.asyncio
    async def test_run__key_and_serializers(
            self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)

        await command.run(
            'orders', 'value',
            key='mykey',
            key_serializer='raw',
            value_serializer='json',
            partition=3,
        )

        message, = channel.sent
        assert message['key'] == b'mykey'
        assert message['value'] == b'value'
        assert message['key_serializer'] == 'raw'
        assert message['value_serializer'] == 'json'
        assert message['partition'] == 3

    @pytest.mark.asyncio
    async def test_run__key_and_value_types(
            self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)
        Key = Mock(name='Key')
        Value = Mock(name='Value')
        command.import_relative_to_app = Mock(side_effect=[Key, Value])

        await command.run(
            'orders', '{"x": 1}', key='{"y": 2}',
            key_type='Key', value_type='Value')

        message, = channel.sent
        assert message['key'] is Key.loads.return_value
        assert message['value'] is Value.loads.return_value
        Key.loads.assert_called_once_with(
            b'{"y": 2}', serializer=command.key_serializer)
        Value.loads.assert_called_once_with(
            b'{"x": 1}', serializer=command.value_serializer)

    @pytest.mark.asyncio
    async def test_run__no_value(self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)

        await command.run('orders', None)

        assert channel.sent[0]['value'] is None

    @pytest.mark.asyncio
    async def test_run__repeat(self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)

        await command.run('orders', 'v', repeat=3)

        assert len(channel.sent) == 3
        assert [m['value'] for m in channel.sent] == [b'v'] * 3
        assert [json.loads(s)['offset'] for s in said] == [0, 1, 2]

    @pytest.mark.asyncio
    async def test_run__repeat_with_latency(
            self, *, app, command, channel, said):
        app.topic = Mock(return_value=channel)

        with patch('asyncio.sleep', AsyncMock()) as sleep:
            await command.run(
                'orders', 'v',
                repeat=3, min_latency=0.03, max_latency=0.06)

            # sleeps between messages, but not before the first one.
            assert sleep.call_count == 2
            for call in sleep.call_args_list:
                assert 0.03 <= call[0][0] <= 0.06
        assert len(channel.sent) == 3
