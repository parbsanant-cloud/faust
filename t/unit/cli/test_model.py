from datetime import datetime
from typing import List

import click
import faust
import pytest
from faust.cli.model import model
from faust.utils import json


class Order(faust.Record):
    """An order."""

    id: str
    quantity: int
    price: float
    created: datetime
    tags: List[str] = None
    active: bool = True


class test_model:

    @pytest.fixture()
    def command(self, *, context):
        command = model(context)
        command.json = True
        return command

    def test_model_fields(self, *, command):
        fields = {row[0]: row for row in command.model_fields(Order)}
        assert list(fields) == [
            'id', 'quantity', 'price', 'created', 'tags', 'active',
        ]
        assert fields['id'][1] == 'str'
        assert fields['quantity'][1] == 'int'
        assert fields['price'][1] == 'float'
        assert fields['created'][1] == 'datetime'
        # required fields have no default, and are marked with a star.
        assert '*' in fields['id'][2]
        assert '*' in fields['created'][2]
        # optional fields show the repr of their default value.
        assert 'None' in fields['tags'][2]
        assert 'True' in fields['active'][2]

    def test_field__non_builtin_type_uses_repr(self, *, command):
        field, typ, default = command.field(Order.tags)
        assert field == 'tags'
        assert typ == repr(Order.tags.type)

    def test_model_to_row(self, *, command):
        name, help = command.model_to_row(Order)
        assert 'Order' in name
        assert 'An order.' in help

    @pytest.mark.asyncio
    async def test_run(self, *, command):
        said = []
        command.say = said.append
        await command.run(Order._options.namespace)
        rows = json.loads(said[0])
        # NOTE: in JSON mode the headers keeps their ANSI bold escapes,
        # so the field name is looked up by position instead.
        assert [list(row.values())[0] for row in rows] == [
            'id', 'quantity', 'price', 'created', 'tags', 'active',
        ]

    @pytest.mark.asyncio
    async def test_run__relative_to_origin(self, *, app, command):
        app.conf.origin = __name__
        said = []
        command.say = said.append
        await command.run('Order')
        assert len(json.loads(said[0])) == len(Order._options.fields)

    @pytest.mark.asyncio
    async def test_run__unknown_model(self, *, command):
        with pytest.raises(click.UsageError):
            await command.run('foo.bar.Baz')

    @pytest.mark.asyncio
    async def test_run__unknown_model_no_dots(self, *, app, command):
        app.conf.origin = 't.unit.cli'
        with pytest.raises(click.UsageError):
            await command.run('NoSuchModelHere')

    @pytest.mark.asyncio
    async def test_run__unknown_model_no_origin(self, *, app, command):
        app.conf.origin = None
        with pytest.raises(click.UsageError):
            await command.run('NoSuchModelHere')

    def test_unknown_model__message(self, *, command):
        exc = command._unknown_model('Foo')
        assert isinstance(exc, click.UsageError)
        assert "No model 'Foo'" in str(exc)
