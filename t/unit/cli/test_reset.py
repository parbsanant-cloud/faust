import pytest
from click.testing import CliRunner
from faust.cli.reset import reset
from mode.utils.mocks import AsyncMock, Mock


def mock_table(name):
    table = Mock(name=name)
    table.name = name
    return table


class test_reset:

    @pytest.fixture()
    def tables(self):
        return {name: mock_table(name) for name in ('foo', 'bar')}

    @pytest.fixture()
    def command(self, *, context, tables):
        command = reset(context)
        command.app.tables = tables
        return command

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        command.reset_tables = AsyncMock()
        await command.run()
        command.reset_tables.assert_called_once_with()

    @pytest.mark.asyncio
    async def test_reset_tables(self, *, command, tables):
        command.say = Mock()
        await command.reset_tables()
        for table in tables.values():
            table.reset_state.assert_called_once_with()
        assert command.say.call_count == len(tables)
        said = [call_[0][0] for call_ in command.say.call_args_list]
        assert 'Removing database for table foo...' in said
        assert 'Removing database for table bar...' in said

    @pytest.mark.asyncio
    async def test_reset_tables__no_tables(self, *, command):
        command.app.tables = {}
        command.say = Mock()
        await command.reset_tables()
        command.say.assert_not_called()

    @pytest.mark.asyncio
    async def test_reset__does_not_delete_topics(self, *, command, tables):
        # reset only removes local table state: it never deletes
        # the changelog topics backing the tables.
        await command.run()
        for table in tables.values():
            table.reset_state.assert_called_once_with()
            assert not table.changelog_topic.method_calls


class test_reset_arguments:

    def test_help(self):
        result = CliRunner().invoke(reset._click, ['--help'])
        assert result.exit_code == 0
        assert 'Delete local table state' in result.output
