import pytest
from faust.cli.reset import reset
from faust.stores.base import SerializedStore


class RecordingStore(SerializedStore):
    """Store that records the number of times state was reset."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.reset_count = 0
        self.storage = {}

    def reset_state(self) -> None:
        self.reset_count += 1
        self.storage.clear()

    def _get(self, key):
        return self.storage.get(key)

    def _set(self, key, value) -> None:
        self.storage[key] = value

    def _del(self, key) -> None:
        self.storage.pop(key, None)

    def _iterkeys(self):
        return iter(list(self.storage))

    def _itervalues(self):
        return iter(list(self.storage.values()))

    def _iteritems(self):
        return iter(list(self.storage.items()))

    def _size(self) -> int:
        return len(self.storage)

    def _contains(self, key) -> bool:
        return key in self.storage

    def _clear(self) -> None:
        self.storage.clear()


class test_reset:

    @pytest.fixture()
    def command(self, *, context):
        return reset(context)

    @pytest.fixture()
    def tables(self, *, app):
        created = []
        for name in ('foo', 'bar'):
            table = app.Table(name)
            table._data = RecordingStore(
                url='memory://', app=app, table=table, loop=app.loop)
            created.append(table)
        return created

    @pytest.mark.asyncio
    async def test_run(self, *, command, tables):
        said = []
        command.say = said.append

        await command.run()

        assert all(table._data.reset_count == 1 for table in tables)
        assert len(said) == len(tables)
        for table in tables:
            assert any(table.name in message for message in said)

    @pytest.mark.asyncio
    async def test_reset_tables__deletes_state_but_keeps_topics(
            self, *, app, command, tables):
        command.say = lambda message: None
        for table in tables:
            table._data.storage[b'k'] = b'v'
        changelog_topics = {
            table.name: table.changelog_topic.get_topic_name()
            for table in tables
        }

        await command.reset_tables()

        for table in tables:
            assert not table._data.storage
            # the changelog topic is left in place.
            assert (table.changelog_topic.get_topic_name() ==
                    changelog_topics[table.name])
        # source topics are still registered with the app.
        assert set(app.tables) == {table.name for table in tables}

    @pytest.mark.asyncio
    async def test_reset_tables__no_tables(self, *, command):
        said = []
        command.say = said.append
        await command.reset_tables()
        assert said == []
