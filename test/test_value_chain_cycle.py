"""
A value chain links each record to an older one, so every link points to a
lower position in the store file. A link that does not is damage (a release
up to 4.0.3 could write a record that links to itself: see
test_ls_use.TestGraphsBehindOneHandleStayApart), and following it would
never end. The reader has to stop there and keep what it has.
"""
import shutil

import pytest

from cog.config import CogConfig
from cog.core import Record
from cog.database import hash_predicate, out_nodes
from cog.torque import Graph

HOME = "/tmp/ValueChainCycleTest"


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def open_graph(memory_view=True):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    return Graph("g", config=config, use_memory_view=memory_view)


def write_a_record_linked_to(g, link_to_itself):
    """Append a list record for alice whose value link is its own position,
    or a position past the end of the file, and point the index at it."""
    table = g.cog.get_table(hash_predicate("follows"), g.graph_name)
    store = table.store
    store.store_file.seek(0, 2)
    position = store.store_file.tell()
    record = Record(out_nodes("alice"), "carol", value_type='l')
    record.set_value_link(position if link_to_itself else position + 10 ** 6)
    assert store.save(record) == position
    table.indexer.put(record.key, position, store)


@pytest.mark.parametrize("link_to_itself", [True, False], ids=["to-itself", "past-the-end"])
def test_a_value_link_that_does_not_point_back_ends_the_chain(link_to_itself, monkeypatch):
    g = open_graph()
    g.put("alice", "follows", "bob")
    g.put("zed", "follows", "wim")
    write_a_record_linked_to(g, link_to_itself)
    g.close()

    # A reader that followed the link would never stop: fail fast instead.
    reads = []
    read = Record.load_from_store.__func__

    def counted(cls, position, store):
        reads.append(position)
        assert len(reads) < 10000, "the value chain is being followed in a circle"
        return read(cls, position, store)

    monkeypatch.setattr(Record, "load_from_store", classmethod(counted))
    import cog.core
    store_read = cog.core.Store.read

    def counted_read(self, position):
        reads.append(position)
        assert len(reads) < 10000, "the value chain is being followed in a circle"
        return store_read(self, position)

    monkeypatch.setattr(cog.core.Store, "read", counted_read)

    for memory_view in (True, False):
        del reads[:]
        g = open_graph(memory_view)  # used to hang here, in the scan every open makes
        assert sorted(r["id"] for r in g.v("alice").out("follows").all()["result"]) == ["carol"]
        assert sorted(r["id"] for r in g.v("zed").out("follows").all()["result"]) == ["wim"]
        g.close()
