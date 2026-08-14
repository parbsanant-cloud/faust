import pytest
from faust.cli.agents import agents as agents_command
from mode.utils.mocks import Mock


def mock_agent(name, *, topic='topic', help=None):
    agent = Mock(name=name)
    agent.name = name
    agent.help = help
    if topic is None:
        agent.channel.get_topic_name.side_effect = NotImplementedError()
    else:
        agent.channel.get_topic_name.return_value = topic
    return agent


class test_agents:

    @pytest.fixture()
    def command(self, *, context):
        command = agents_command(context)
        command.say = Mock(name='say')
        return command

    @pytest.fixture()
    def foo(self):
        return mock_agent('proj.agents.foo', topic='foo-topic', help='Foo.')

    @pytest.fixture()
    def bar(self):
        return mock_agent('proj.agents.bar', topic='bar-topic')

    @pytest.fixture()
    def local(self):
        return mock_agent('proj.agents.local', topic=None, help='Local.')

    @pytest.fixture()
    def registered(self, *, app, foo, bar, local):
        app.agents.data.clear()
        app.agents.data.update({
            'foo': foo,
            'bar': bar,
            'local': local,
        })
        return app.agents

    def test_class_attributes(self):
        assert agents_command.title == 'Agents'
        assert agents_command.headers == ['name', 'topic', 'help']

    def test_options(self):
        assert [
            flag for opt in agents_command.options for flag in opt.args
        ] == ['--local/--no-local']

    @pytest.mark.asyncio
    async def test_run(self, *, command, registered, foo, bar):
        command.tabulate = Mock(name='tabulate')

        await command.run(local=False)

        command.say.assert_called_once_with(command.tabulate.return_value)
        data, = command.tabulate.call_args[0]
        assert data == [
            command.agent_to_row(bar),
            command.agent_to_row(foo),
        ]
        kwargs = command.tabulate.call_args[1]
        assert kwargs['headers'] == command.headers
        assert kwargs['title'] == command.title

    @pytest.mark.asyncio
    async def test_run__local(self, *, command, registered, local):
        command.tabulate = Mock(name='tabulate')

        await command.run(local=True)

        data, = command.tabulate.call_args[0]
        assert len(data) == 3
        assert command.agent_to_row(local) in data

    def test_agents__sorted_by_name(self, *, command, registered, foo, bar):
        assert command.agents() == [bar, foo]

    def test_agents__local_channels_hidden(self, *, command, registered,
                                           local):
        assert local not in command.agents()
        assert local in command.agents(local=True)

    def test_agents__empty(self, *, command, app):
        app.agents.data.clear()
        assert command.agents(local=True) == []

    def test_agent_to_row(self, *, command, app, foo):
        app.conf.origin = 'proj'
        name, topic, help = command.agent_to_row(foo)
        assert name.startswith('@')
        assert 'foo' in name
        assert topic == 'foo-topic'
        assert help == command.dark('Foo.')

    def test_agent_to_row__no_help(self, *, command, app, bar):
        app.conf.origin = 'proj'
        _, _, help = command.agent_to_row(bar)
        assert help == command.dark('<N/A>')

    def test_name(self, *, command, app, foo):
        app.conf.origin = 'proj'
        assert command._name(foo) == '@' + command.abbreviate_fqdn(foo.name)

    def test_maybe_topic(self, *, command, foo, local):
        assert command._maybe_topic(foo) == 'foo-topic'
        assert command._maybe_topic(local) is None

    def test_topic(self, *, command, foo, local):
        assert command._topic(foo) == 'foo-topic'
        assert command._topic(local) == '<LOCAL>'

    def test_help(self, *, command, foo, bar):
        assert command._help(foo) == 'Foo.'
        assert command._help(bar) == '<N/A>'
