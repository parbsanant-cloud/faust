import re

import pytest
from click.testing import CliRunner
from faust.cli.agents import agents
from faust.utils import json
from mode.utils.mocks import Mock


ANSI_RE = re.compile(r'\x1b\[[0-9;]*m')


def strip_ansi(s):
    return ANSI_RE.sub('', s)


def mock_agent(name, *, topic=None, help=None):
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
    def agent_foo(self):
        return mock_agent(
            'examples.simple.foo', topic='foo-topic', help='Foo agent.')

    @pytest.fixture()
    def agent_bar(self):
        return mock_agent('examples.simple.bar', topic='bar-topic')

    @pytest.fixture()
    def agent_local(self):
        return mock_agent('examples.simple.local')

    @pytest.fixture()
    def command(self, *, context, agent_foo, agent_bar, agent_local):
        command = agents(context)
        command.no_color = True
        command.json = False
        command.app.agents = {
            'foo': agent_foo,
            'bar': agent_bar,
            'local': agent_local,
        }
        return command

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        command.say = Mock()
        await command.run(local=False)
        table = strip_ansi(command.say.call_args[0][0])
        for header in command.headers:
            assert header in table
        assert '@examples.simple.foo' in table
        assert 'foo-topic' in table
        assert 'Foo agent.' in table
        # agent without help renders <N/A>
        assert '<N/A>' in table
        # local agents are hidden unless --local
        assert 'examples.simple.local' not in table

    @pytest.mark.asyncio
    async def test_run__local(self, *, command):
        command.say = Mock()
        await command.run(local=True)
        table = strip_ansi(command.say.call_args[0][0])
        assert 'examples.simple.local' in table
        assert '<LOCAL>' in table

    @pytest.mark.asyncio
    async def test_run__json(self, *, command):
        command.json = True
        command.say = Mock()
        await command.run(local=True)
        payload = json.loads(command.say.call_args[0][0])
        assert [row['topic'] for row in payload] == [
            'bar-topic', 'foo-topic', '<LOCAL>']

    def test_agents__sorted_by_name(self, *, command,
                                    agent_foo, agent_bar, agent_local):
        assert command.agents() == [agent_bar, agent_foo]
        assert command.agents(local=True) == [
            agent_bar, agent_foo, agent_local]

    def test_agent_to_row(self, *, command, agent_foo):
        name, topic, help = command.agent_to_row(agent_foo)
        assert 'foo' in name
        assert topic == 'foo-topic'
        assert 'Foo agent.' in help

    def test_name(self, *, command, agent_foo):
        command.app.conf.origin = 'examples.simple'
        assert command._name(agent_foo) == '@foo'

    def test_topic__local_channel(self, *, command, agent_local):
        assert command._maybe_topic(agent_local) is None
        assert command._topic(agent_local) == '<LOCAL>'

    def test_help__missing(self, *, command, agent_bar):
        assert command._help(agent_bar) == '<N/A>'


class test_agents_arguments:

    def test_help(self):
        result = CliRunner().invoke(agents._click, ['--help'])
        assert result.exit_code == 0
        assert '--local' in result.output
        assert '--no-local' in result.output
