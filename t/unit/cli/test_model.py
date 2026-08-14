from datetime import datetime
from typing import Optional

import click
import pytest
from faust import Record
from faust.cli.model import BUILTIN_TYPES, model as model_command
from mode.utils.mocks import Mock, patch


class Point(Record):
    """Point in 2d space."""

    x: int
    y: int = 0


class Undocumented(Record):
    when: datetime
    label: Optional[str] = None


class test_model:

    @pytest.fixture()
    def command(self, *, context):
        command = model_command(context)
        command.say = Mock(name='say')
        return command

    @pytest.fixture()
    def registry(self):
        registry = {
            Point._options.namespace: Point,
            Undocumented._options.namespace: Undocumented,
        }
        with patch('faust.cli.model.registry', registry):
            yield registry

    def test_headers(self):
        assert model_command.headers == ['field', 'type', 'default']

    def test_options(self):
        assert [
            flag for opt in model_command.options for flag in opt.args
        ] == ['name']

    @pytest.mark.asyncio
    async def test_run(self, *, command, registry):
        command.tabulate = Mock(name='tabulate')
        await command.run(Point._options.namespace)

        command.say.assert_called_once_with(command.tabulate.return_value)
        data, = command.tabulate.call_args[0]
        assert data == command.model_fields(Point)
        kwargs = command.tabulate.call_args[1]
        assert kwargs['title'] == command._name(Point)
        assert kwargs['wrap_last_row'] is False
        assert kwargs['headers'] == [
            command.bold(h) for h in command.headers
        ]

    @pytest.mark.asyncio
    async def test_run__relative_to_origin(self, *, command, registry, app):
        app.conf.origin = __name__
        command.tabulate = Mock(name='tabulate')

        await command.run('Point')

        data, = command.tabulate.call_args[0]
        assert data == command.model_fields(Point)

    @pytest.mark.asyncio
    async def test_run__unknown_name(self, *, command, registry):
        with pytest.raises(click.UsageError) as excinfo:
            await command.run('Foo')
        assert "No model 'Foo'" in str(excinfo.value)

    @pytest.mark.asyncio
    async def test_run__unknown_fqdn(self, *, command, registry, app):
        # names with a period are never looked up relative to origin.
        app.conf.origin = __name__
        with pytest.raises(click.UsageError):
            await command.run('foo.Bar')

    @pytest.mark.asyncio
    async def test_run__unknown_name_no_origin(self, *, command, registry,
                                               app):
        app.conf.origin = None
        with pytest.raises(click.UsageError):
            await command.run('Foo')

    def test_unknown_model(self, *, command, registry):
        exc = command._unknown_model('Poinnt')
        assert isinstance(exc, click.UsageError)
        assert 'Poinnt' in str(exc)

    def test_unknown_model__lookup(self, *, command, registry):
        exc = command._unknown_model(
            'Foo', lookup='t.unit.cli.test_model.Foo')
        assert 'Foo' in str(exc)

    def test_model_fields(self, *, command):
        assert command.model_fields(Point) == [
            command.field(Point.x),
            command.field(Point.y),
        ]

    def test_field__required(self, *, command):
        field, typ, default = command.field(Point.x)
        assert field == 'x'
        assert typ == 'int'
        assert default == command.dark('*')

    def test_field__with_default(self, *, command):
        field, typ, default = command.field(Point.y)
        assert field == 'y'
        assert typ == 'int'
        assert default == command.dark(repr(0))

    def test_type__builtin(self, *, command):
        for typ in BUILTIN_TYPES:
            assert command._type(typ) == typ.__name__

    def test_type__custom(self, *, command):
        assert command._type(Point) == repr(Point)

    def test_model_to_row(self, *, command, app):
        app.conf.origin = __name__
        name, help = command.model_to_row(Point)
        assert 'Point' in name
        assert help == command.dark('Point in 2d space.')

    def test_name(self, *, command, app):
        app.conf.origin = __name__
        assert 'Point' in command._name(Point)

    def test_help(self, *, command):
        assert command._help(Point) == 'Point in 2d space.'

    def test_help__missing(self, *, command):
        Undocumented.__doc__ = None
        try:
            assert command._help(Undocumented) == '<N/A>'
        finally:
            Undocumented.__doc__ = 'Undocumented'
