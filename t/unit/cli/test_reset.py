import pytest
from faust.cli.reset import reset
from mode.utils.mocks import AsyncMock, Mock, call


class test_reset:

    @pytest.fixture()
    def command(self, *, context):
        command = reset(context)
        command.say = Mock(name='say')
        return command

    @pytest.fixture()
    def tables(self, *, app):
        tables = {}
        for name in ('foo', 'bar'):
            table = Mock(name=name)
            table.name = name
            tables[name] = table
        app.tables.data.clear()
        app.tables.data.update(tables)
        return tables

    @pytest.mark.asyncio
    async def test_run(self, *, command, tables):
        command.reset_tables = AsyncMock(name='reset_tables')
        await command.run()
        command.reset_tables.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_reset_tables(self, *, command, tables):
        await command.reset_tables()

        for table in tables.values():
            table.reset_state.assert_called_once_with()
        command.say.assert_has_calls([
            call(f'Removing database for table {name}...')
            for name in tables
        ])

    @pytest.mark.asyncio
    async def test_reset_tables__no_tables(self, *, command, app):
        app.tables.data.clear()
        await command.reset_tables()
        command.say.assert_not_called()

    @pytest.mark.asyncio
    async def test_reset_tables__error_propagates(self, *, command, tables):
        tables['foo'].reset_state.side_effect = OSError('cannot remove')
        with pytest.raises(OSError):
            await command.reset_tables()
