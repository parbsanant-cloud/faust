import pytest
from faust.cli.tables import DEFAULT_TABLE_HELP, tables
from faust.utils import json


class test_tables:

    @pytest.fixture()
    def command(self, *, context):
        command = tables(context)
        command.json = True
        return command

    @pytest.mark.asyncio
    async def test_run(self, *, app, command):
        app.Table('orders', help='Orders by account')
        app.Table('users')
        said = []
        command.say = said.append

        await command.run()

        rows = json.loads(said[0])
        assert len(rows) == 2
        by_name = {}
        for row in rows:
            assert set(row) == {'name', 'help'}
            for name in ('orders', 'users'):
                if name in row['name']:
                    by_name[name] = row['help']
        assert 'Orders by account' in by_name['orders']
        assert DEFAULT_TABLE_HELP in by_name['users']

    @pytest.mark.asyncio
    async def test_run__no_tables(self, *, command):
        said = []
        command.say = said.append
        await command.run()
        assert json.loads(said[0]) == []
