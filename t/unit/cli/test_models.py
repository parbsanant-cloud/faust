import faust
import pytest
from faust.cli.models import models
from faust.models import registry
from faust.utils import json


class Zebra(faust.Record):
    """The zebra model."""

    name: str


class Aardvark(faust.Record, namespace='@builtin_aardvark'):
    """The aardvark model."""

    name: str


class test_models:

    @pytest.fixture()
    def command(self, *, context):
        command = models(context)
        command.json = True
        return command

    def test_models__excludes_builtins(self, *, command):
        found = command.models(builtins=False)
        assert Zebra in found
        assert Aardvark not in found

    def test_models__with_builtins(self, *, command):
        found = command.models(builtins=True)
        assert Zebra in found
        assert Aardvark in found

    def test_models__sorted_by_namespace(self, *, command):
        found = command.models(builtins=True)
        namespaces = [model._options.namespace for model in found]
        assert namespaces == sorted(namespaces)
        assert set(namespaces) == {
            model._options.namespace for model in registry.values()
        }

    def test_model_to_row(self, *, command):
        name, help = command.model_to_row(Zebra)
        assert 'Zebra' in name
        assert 'The zebra model.' in help

    def test_model_to_row__no_help(self, *, command):
        class NoDocs(faust.Record):
            ...
        NoDocs.__doc__ = None
        name, help = command.model_to_row(NoDocs)
        assert '<N/A>' in help

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        said = []
        command.say = said.append
        await command.run(builtins=False)
        rows = json.loads(said[0])
        assert all(set(row) == {'name', 'help'} for row in rows)
        assert any('Zebra' in row['name'] for row in rows)
        assert not any('builtin_aardvark' in row['name'] for row in rows)

    @pytest.mark.asyncio
    async def test_run__builtins(self, *, command):
        said = []
        command.say = said.append
        await command.run(builtins=True)
        rows = json.loads(said[0])
        assert any('builtin_aardvark' in row['name'] for row in rows)
