import pytest
from faust.cli.agents import agents
from faust.utils import json


class test_agents:

    @pytest.fixture()
    def command(self, *, context):
        command = agents(context)
        command.json = True
        return command

    @pytest.fixture()
    def topic_agent(self, *, app):

        @app.agent(app.topic('orders'), name='t.agents.zzz_orders')
        async def zzz_orders(stream):
            async for event in stream:  # pragma: no cover
                yield event

        return zzz_orders

    @pytest.fixture()
    def local_agent(self, *, app):

        @app.agent(app.channel(), name='t.agents.aaa_local')
        async def aaa_local(stream):
            """Local agent help."""
            async for event in stream:  # pragma: no cover
                yield event

        return aaa_local

    def test_agents__excludes_local_by_default(
            self, *, command, topic_agent, local_agent):
        assert command.agents() == [topic_agent]

    def test_agents__local_includes_all(
            self, *, command, topic_agent, local_agent):
        assert command.agents(local=True) == [local_agent, topic_agent]

    def test_agents__sorted_by_name(self, *, app, command):

        @app.agent(app.topic('t2'), name='t.agents.b')
        async def b(stream):
            async for event in stream:  # pragma: no cover
                yield event

        @app.agent(app.topic('t1'), name='t.agents.a')
        async def a(stream):
            async for event in stream:  # pragma: no cover
                yield event

        assert command.agents() == [a, b]

    def test_agent_to_row__topic_agent(self, *, command, topic_agent):
        name, topic, help = command.agent_to_row(topic_agent)
        assert name.startswith('@')
        assert 'zzz_orders' in name
        assert topic == 'orders'
        assert '<N/A>' in help

    def test_agent_to_row__local_agent(self, *, command, local_agent):
        name, topic, help = command.agent_to_row(local_agent)
        assert name.startswith('@')
        assert 'aaa_local' in name
        assert topic == '<LOCAL>'
        assert 'Local agent help' in help

    @pytest.mark.asyncio
    async def test_run(self, *, command, topic_agent, local_agent):
        rows = await self.execute(command, local=False)
        assert len(rows) == 1
        assert rows[0]['topic'] == 'orders'
        assert set(rows[0]) == {'name', 'topic', 'help'}

    @pytest.mark.asyncio
    async def test_run__local(self, *, command, topic_agent, local_agent):
        rows = await self.execute(command, local=True)
        assert [row['topic'] for row in rows] == ['<LOCAL>', 'orders']

    async def execute(self, command, **kwargs):
        said = []
        command.say = said.append
        await command.run(**kwargs)
        assert len(said) == 1
        return json.loads(said[0])
