import faust
import pytest
from click.testing import CliRunner
from faust.cli.models import models
from faust.utils import json
from mode.utils.mocks import Mock, patch


class Point(faust.Record):
    """Point in 2d space."""

    x: int
    y: int


class Arena(faust.Record):
    x: int


BUILTIN = Mock(name='builtin_model')
BUILTIN._options.namespace = '@Builtin'
BUILTIN.__doc__ = None

REGISTRY = {
    't.unit.cli.test_models.Point': Point,
    't.unit.cli.test_models.Arena': Arena,
    '@Builtin': BUILTIN,
}


class test_models:

    @pytest.fixture()
    def command(self, *, context):
        command = models(context)
        command.no_color = True
        command.json = False
        return command

    @pytest.fixture(autouse=True)
    def registry(self):
        with patch('faust.cli.models.registry', REGISTRY) as registry:
            yield registry

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        command.say = Mock()
        await command.run(builtins=False)
        table = command.say.call_args[0][0]
        assert 'name' in table
        assert 'help' in table
        assert 'Point' in table
        assert 'Point in 2d space.' in table
        assert 'Builtin' not in table

    @pytest.mark.asyncio
    async def test_run__builtins(self, *, command):
        command.say = Mock()
        await command.run(builtins=True)
        assert 'Builtin' in command.say.call_args[0][0]

    @pytest.mark.asyncio
    async def test_run__json(self, *, command):
        command.json = True
        command.say = Mock()
        await command.run(builtins=False)
        payload = json.loads(command.say.call_args[0][0])
        assert [row['name'] for row in payload] == [
            command.bold_tail(command._name(Arena)),
            command.bold_tail(command._name(Point)),
        ]

    def test_models__sorted_by_namespace(self, *, command):
        assert command.models(builtins=False) == [Arena, Point]

    def test_models__builtins_included(self, *, command):
        assert command.models(builtins=True) == [BUILTIN, Arena, Point]

    def test_model_to_row(self, *, command):
        name, help = command.model_to_row(Point)
        assert 'Point' in name
        assert 'Point in 2d space.' in help

    def test_name__abbreviated_using_origin(self, *, command):
        command.app.conf.origin = 't.unit.cli.test_models'
        assert command._name(Point) == 'Point'

    def test_name__no_origin(self, *, command):
        command.app.conf.origin = None
        assert command._name(Point) == ''

    def test_help__missing_docstring(self, *, command):
        assert command._help(BUILTIN) == '<N/A>'


class test_models_arguments:

    def test_help(self):
        result = CliRunner().invoke(models._click, ['--help'])
        assert result.exit_code == 0
        assert '--builtins' in result.output
        assert '--no-builtins' in result.output
