import pytest
from faust.cli.tables import DEFAULT_TABLE_HELP, tables as tables_command
from mode.utils.mocks import Mock


class test_tables:

    @pytest.fixture()
    def command(self, *, context):
        command = tables_command(context)
        command.say = Mock(name='say')
        return command

    @pytest.fixture()
    def registered(self, *, app):
        registered = {}
        for name, help in [('foo', 'Foo table.'), ('bar', None)]:
            table = Mock(name=name)
            table.name = name
            table.help = help
            registered[name] = table
        app.tables.data.clear()
        app.tables.data.update(registered)
        return registered

    def test_title(self):
        assert tables_command.title == 'Tables'

    @pytest.mark.asyncio
    async def test_run(self, *, command, registered):
        command.tabulate = Mock(name='tabulate')

        await command.run()

        command.say.assert_called_once_with(command.tabulate.return_value)
        data, = command.tabulate.call_args[0]
        assert data == [
            (command.bold('foo'), command.dark('Foo table.')),
            (command.bold('bar'), command.dark(DEFAULT_TABLE_HELP)),
        ]
        kwargs = command.tabulate.call_args[1]
        assert kwargs['title'] == command.title
        assert kwargs['headers'] == ['name', 'help']

    @pytest.mark.asyncio
    async def test_run__no_tables(self, *, command, app):
        app.tables.data.clear()
        command.tabulate = Mock(name='tabulate')

        await command.run()

        data, = command.tabulate.call_args[0]
        assert data == []

    @pytest.mark.asyncio
    async def test_run__real_table_output(self, *, command, registered):
        await command.run()
        output, = command.say.call_args[0]
        assert 'foo' in output
        assert 'Foo table.' in output
        assert 'bar' in output
