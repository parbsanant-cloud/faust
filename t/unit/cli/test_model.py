from datetime import datetime

import faust
import pytest
from click.testing import CliRunner
from faust.cli.model import model
from mode.utils.mocks import Mock, patch


class Point(faust.Record):
    """Point in 2d space."""

    x: int
    y: int = 3


class Meeting(faust.Record):
    when: datetime
    where: str
    tags: list


REGISTRY = {
    't.unit.cli.test_model.Point': Point,
    't.unit.cli.test_model.Meeting': Meeting,
}


class test_model:

    @pytest.fixture()
    def command(self, *, context):
        command = model(context)
        command.no_color = True
        command.json = False
        return command

    @pytest.fixture(autouse=True)
    def registry(self):
        with patch('faust.cli.model.registry', REGISTRY) as registry:
            yield registry

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        command.say = Mock()
        await command.run('t.unit.cli.test_model.Point')
        table = command.say.call_args[0][0]
        assert 'field' in table
        assert 'x' in table
        assert 'int' in table
        # required fields are shown as '*', defaults using repr()
        assert '*' in table
        assert '3' in table

    @pytest.mark.asyncio
    async def test_run__relative_to_origin(self, *, command):
        command.app.conf.origin = 't.unit.cli.test_model'
        command.say = Mock()
        await command.run('Point')
        assert command.say.call_count == 1

    @pytest.mark.asyncio
    async def test_run__unknown_name(self, *, command):
        command.app.conf.origin = 't.unit.cli.test_model'
        with pytest.raises(command.UsageError) as excinfo:
            await command.run('Foo')
        assert "No model 'Foo'" in str(excinfo.value)

    @pytest.mark.asyncio
    async def test_run__unknown_fqdn(self, *, command):
        with pytest.raises(command.UsageError) as excinfo:
            await command.run('foo.bar.Baz')
        assert "No model 'foo.bar.Baz'" in str(excinfo.value)
        assert 'models' in str(excinfo.value)

    @pytest.mark.asyncio
    async def test_run__unknown_name_no_origin(self, *, command):
        command.app.conf.origin = None
        with pytest.raises(command.UsageError):
            await command.run('Foo')

    def test_unknown_model__suggests_alternative(self, *, command):
        exc = command._unknown_model('t.unit.cli.test_model.Poimt')
        assert 't.unit.cli.test_model.Point' in str(exc)

    def test_model_fields(self, *, command):
        assert command.model_fields(Point) == [
            ['x', 'int', command.dark('*')],
            ['y', 'int', command.dark('3')],
        ]

    def test_field(self, *, command):
        assert command.field(Point.x) == ['x', 'int', command.dark('*')]
        assert command.field(Point.y) == ['y', 'int', command.dark('3')]

    def test_type__builtins_use_name(self, *, command):
        for typ in (int, float, str, bytes, datetime):
            assert command._type(typ) == typ.__name__

    def test_type__other_types_use_repr(self, *, command):
        assert command._type(Point) == repr(Point)

    def test_model_to_row(self, *, command):
        name, help = command.model_to_row(Point)
        assert 'Point' in name
        assert 'Point in 2d space.' in help

    def test_name(self, *, command):
        command.app.conf.origin = 't.unit.cli.test_model'
        assert 'Point' in command._name(Point)

    def test_help__no_docstring(self, *, command):
        assert command._help(Meeting) == '<N/A>'


class test_model_arguments:

    def test_help(self):
        result = CliRunner().invoke(model._click, ['--help'])
        assert result.exit_code == 0
        assert 'NAME' in result.output

    def test_name_is_required(self):
        result = CliRunner().invoke(model._click, [])
        assert result.exit_code == 2
        assert "Missing argument 'NAME'" in result.output
