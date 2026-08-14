import pytest
from faust import Record
from faust.cli.models import models as models_command
from mode.utils.mocks import Mock, patch


class Zeta(Record):
    """The last one."""

    x: int


class Alpha(Record):
    """The first one."""

    y: int


class Builtin(Record):
    """Internally generated model."""

    z: int


class test_models:

    @pytest.fixture()
    def command(self, *, context):
        command = models_command(context)
        command.say = Mock(name='say')
        return command

    @pytest.fixture()
    def registry(self):
        # anonymous/builtin models have namespaces starting with '@'
        registry = {
            Zeta._options.namespace: Zeta,
            Alpha._options.namespace: Alpha,
            '@Builtin': Builtin,
        }
        with patch('faust.cli.models.registry', registry):
            with patch.object(
                    Builtin._options, 'namespace', '@Builtin'):
                yield registry

    def test_class_attributes(self):
        assert models_command.title == 'Models'
        assert models_command.headers == ['name', 'help']

    def test_options(self):
        assert [
            flag for opt in models_command.options for flag in opt.args
        ] == ['--builtins/--no-builtins']

    @pytest.mark.asyncio
    async def test_run(self, *, command, registry):
        command.tabulate = Mock(name='tabulate')

        await command.run(builtins=False)

        command.say.assert_called_once_with(command.tabulate.return_value)
        data, = command.tabulate.call_args[0]
        assert data == [
            command.model_to_row(Alpha),
            command.model_to_row(Zeta),
        ]
        kwargs = command.tabulate.call_args[1]
        assert kwargs['headers'] == command.headers
        assert kwargs['title'] == command.title

    @pytest.mark.asyncio
    async def test_run__builtins(self, *, command, registry):
        command.tabulate = Mock(name='tabulate')

        await command.run(builtins=True)

        data, = command.tabulate.call_args[0]
        assert len(data) == 3

    def test_models__sorted_by_namespace(self, *, command, registry):
        assert command.models(builtins=False) == [Alpha, Zeta]

    def test_models__builtins_excluded_by_default(self, *, command, registry):
        assert Builtin not in command.models(builtins=False)
        assert Builtin in command.models(builtins=True)

    def test_models__empty_registry(self, *, command):
        with patch('faust.cli.models.registry', {}):
            assert command.models(builtins=True) == []

    def test_model_to_row(self, *, command, app):
        app.conf.origin = __name__
        name, help = command.model_to_row(Alpha)
        assert 'Alpha' in name
        assert help == command.dark('The first one.')

    def test_name(self, *, command, app):
        app.conf.origin = __name__
        assert 'Alpha' in command._name(Alpha)

    def test_name__no_origin(self, *, command, app):
        app.conf.origin = None
        assert command._name(Alpha) == ''

    def test_help(self, *, command):
        assert command._help(Zeta) == 'The last one.'

    def test_help__missing(self, *, command):
        Zeta.__doc__ = None
        try:
            assert command._help(Zeta) == '<N/A>'
        finally:
            Zeta.__doc__ = 'The last one.'
