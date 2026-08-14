import pytest
from faust.cli.send import send
from mode.utils.mocks import AsyncMock, Mock, call, patch


class MetadataMock:

    def __init__(self, **fields):
        self.fields = fields

    def _asdict(self):
        return self.fields


class FutureMock:
    """Awaitable that is not a coroutine (like the future send() returns)."""

    def __init__(self, result):
        self.result = result

    def __await__(self):
        async def _await():
            return self.result
        return _await().__await__()


def send_result(meta):
    """Mimic ``await channel.send()`` returning a future for the metadata."""
    return FutureMock(FutureMock(meta))


class test_send:

    @pytest.fixture()
    def command(self, *, context):
        command = send(context)
        command.say = Mock(name='say')
        command.carp = Mock(name='carp')
        return command

    @pytest.fixture()
    def topic(self):
        meta = MetadataMock(topic='foo', partition=3, offset=41)
        return Mock(
            name='topic',
            send=Mock(return_value=send_result(meta)),
        )

    def test_options(self):
        flags = {flag for opt in send.options for flag in opt.args}
        for expected in ('--key-type', '-K', '--key-serializer',
                         '--value-type', '-V', '--value-serializer',
                         '--key', '-k', '--partition',
                         '--repeat', '-r',
                         '--min-latency', '--max-latency',
                         'entity', 'value'):
            assert expected in flags

    @pytest.mark.asyncio
    async def test_run__topic(self, *, command, app, topic):
        command.to_topic = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        await command.run('foo', 'value', key='key')

        command.to_topic.assert_called_once_with('foo')
        topic.send.assert_called_once_with(
            key=b'key',
            value=b'value',
            partition=1,
            timestamp=None,
            key_serializer=None,
            value_serializer=None,
        )
        command.say.assert_called_once_with(command.dumps({
            'topic': 'foo', 'partition': 3, 'offset': 41,
        }))
        app.producer.stop.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_run__agent(self, *, command, app, topic):
        # `faust send @agent` resolves the agent relative to the app
        # and sends to its channel instead of a topic.
        command.import_relative_to_app = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        await command.run('@myagent', 'value')

        command.import_relative_to_app.assert_called_once_with('myagent')
        assert topic.send.call_args[1]['value'] == b'value'

    @pytest.mark.asyncio
    async def test_run__no_key_no_value(self, *, command, app, topic):
        command.to_topic = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        await command.run('foo', None)

        _, kwargs = topic.send.call_args
        assert kwargs['key'] is None
        assert kwargs['value'] is None

    @pytest.mark.asyncio
    async def test_run__key_and_value_types(self, *, command, app, topic):
        command.to_topic = Mock(return_value=topic)
        command.to_key = Mock(return_value='K')
        command.to_value = Mock(return_value='V')
        app.producer.stop = AsyncMock()

        await command.run(
            'foo', 'value',
            key='key',
            key_type='mymod.Key',
            value_type='mymod.Value',
            key_serializer='raw',
            value_serializer='json',
            partition=9,
            timestamp=3.03,
        )

        command.to_key.assert_called_once_with('mymod.Key', 'key')
        command.to_value.assert_called_once_with('mymod.Value', 'value')
        topic.send.assert_called_once_with(
            key='K',
            value='V',
            partition=9,
            timestamp=3.03,
            key_serializer='raw',
            value_serializer='json',
        )

    @pytest.mark.asyncio
    async def test_run__repeat(self, *, command, app):
        metas = [MetadataMock(offset=i) for i in range(3)]
        topic = Mock(name='topic', send=Mock(
            side_effect=[send_result(meta) for meta in metas]))
        command.to_topic = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        await command.run('foo', 'value', repeat=3)

        assert command.say.call_count == 3
        assert command.carp.call_count == 3
        assert topic.send.call_count == 3
        assert command.say.call_args_list == [
            call(command.dumps(meta._asdict())) for meta in metas
        ]

    @pytest.mark.asyncio
    async def test_run__latency_only_after_first(self, *, command, app, topic):
        command.to_topic = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        with patch('faust.cli.send.asyncio.sleep', AsyncMock()) as sleep:
            with patch('faust.cli.send.random.uniform') as uniform:
                uniform.return_value = 0.1
                await command.run(
                    'foo', 'value',
                    repeat=3, min_latency=0.1, max_latency=0.3)
                # sleeps between messages, but not before the first one.
                assert sleep.call_count == 2
                uniform.assert_has_calls([call(0.1, 0.3), call(0.1, 0.3)])

    @pytest.mark.asyncio
    async def test_run__no_sleep_without_max_latency(self, *, command, app,
                                                     topic):
        command.to_topic = Mock(return_value=topic)
        app.producer.stop = AsyncMock()

        with patch('faust.cli.send.asyncio.sleep', AsyncMock()) as sleep:
            await command.run('foo', 'value', repeat=2, min_latency=1.0)
            sleep.assert_not_called()

    @pytest.mark.asyncio
    async def test_run__missing_entity(self, *, command, app):
        app.producer.stop = AsyncMock()
        with pytest.raises(command.UsageError):
            await command.run(None, 'value')
