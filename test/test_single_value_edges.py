"""
Regression tests for single-value edge records.

put(s, p, o, update=True, create_new_edge=True) stores the edge as a bare
string instead of a one-element list. Traversals iterate whatever the record
holds, so the target "bob" used to come back as the neighbors "b" and "o".

These tests do not need rdflib.
"""
import shutil

import pytest

from cog.config import CogConfig
from cog.torque import Graph

HOME = "/tmp/SingleValueEdgeTest"

MODES = pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])


def open_graph(memory_view):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    # Other test modules set the module-level CUSTOM_COG_DB_PATH and leave it set;
    # a CogConfig copies it at construction and it overrides the path given here.
    config.CUSTOM_COG_DB_PATH = None
    return Graph("g", config=config, use_memory_view=memory_view)


def ids(result):
    return sorted(r["id"] for r in result["result"])


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def write_edges(g):
    g.put("alice", "manager", "bob", update=True, create_new_edge=True)
    g.put("carol", "manager", "dave", update=True, create_new_edge=True)
    g.put("alice", "follows", "erin")  # an ordinary multi-value record alongside


def assert_whole_ids(g):
    assert ids(g.v("alice").out("manager").all()) == ["bob"]
    assert ids(g.v("bob").inc("manager").all()) == ["alice"]
    assert ids(g.v("dave").inc("manager").all()) == ["carol"]
    assert ids(g.v("alice").out().all()) == ["bob", "erin"]
    assert ids(g.v("alice").both("manager").all()) == ["bob"]
    assert ids(g.v("alice").out("manager").inc("manager").all()) == ["alice"]
    assert ids(g.v("alice").bfs("manager").all()) == ["bob"]
    assert ids(g.v("alice").dfs("manager").all()) == ["bob"]
    assert ("alice", "manager", "bob") in g.triples()


@MODES
def test_traversal_in_the_writing_session(memory_view):
    g = open_graph(memory_view)
    write_edges(g)
    assert_whole_ids(g)
    g.close()


@MODES
def test_traversal_after_reopen(memory_view):
    """A cold open reads the records back from disk (memory view: through a
    page scan; disk mode: one lookup per hop)."""
    g = open_graph(memory_view)
    write_edges(g)
    g.close()
    g = open_graph(memory_view)
    assert_whole_ids(g)
    g.close()


def test_memory_view_demand_load(monkeypatch):
    """With a page smaller than the table, a vertex the first page missed is
    read on demand; that path builds its adjacency separately."""
    import cog.memory_view
    g = open_graph(True)
    write_edges(g)
    for i in range(20):
        g.put("filler%d" % i, "manager", "boss%d" % i, update=True, create_new_edge=True)
    g.close()
    monkeypatch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", 1)
    g = open_graph(True)
    assert_whole_ids(g)
    assert ids(g.v("filler7").out("manager").all()) == ["boss7"]
    assert ids(g.v("boss13").inc("manager").all()) == ["filler13"]
    g.close()


# ---------------------------------------------------------------- adding to a single-value record
#
# An ordinary put on a vertex whose edge is a single-value record used to
# link a list record onto it. Nothing could read that chain back: after a
# reopen the whole predicate failed to load.

MANAGER_EDGES = [("alice", "manager", "bob"), ("alice", "manager", "frank"),
                 ("carol", "manager", "dave"), ("gina", "manager", "dave")]


def chain_types(g, predicate, key):
    """value_type of every record in the value chain of one adjacency key, head first."""
    from cog.core import Record
    from cog.database import hash_predicate
    table = g.cog.get_table(hash_predicate(predicate), g.graph_name)
    record, _ = table.indexer.get_head_only(key, table.store)
    types = [record.value_type]
    while record.value_type in ("l", "u") and record.value_link != Record.VALUE_LINK_NULL:
        record = table.store.read(record.value_link)
        types.append(record.value_type)
    return types


@MODES
def test_a_second_value_can_be_added_to_a_single_value_edge(memory_view):
    g = open_graph(memory_view)
    write_edges(g)
    g.close()
    g = open_graph(memory_view)          # a new session: the put finds the record on disk
    g.put("alice", "manager", "frank")   # a second target for alice
    g.put("gina", "manager", "dave")     # a second source for dave
    assert ids(g.v("alice").out("manager").all()) == ["bob", "frank"]
    assert ids(g.v("dave").inc("manager").all()) == ["carol", "gina"]
    # Both chains are made of list records only. A list record linked onto
    # the single-value record would read back here, but not in 4.0.3.
    from cog.database import in_nodes, out_nodes
    assert chain_types(g, "manager", out_nodes("alice")) == ["l", "l"]
    assert chain_types(g, "manager", in_nodes("dave")) == ["l", "l"]
    g.close()
    for view in (True, False):
        g = open_graph(view)
        assert sorted(t for t in g.triples() if t[1] == "manager") == MANAGER_EDGES
        assert ids(g.v("alice").out("manager").all()) == ["bob", "frank"]
        assert ids(g.v("bob").inc("manager").all()) == ["alice"]
        assert ids(g.v("dave").inc("manager").all()) == ["carol", "gina"]
        assert ids(g.v("carol").out("manager").all()) == ["dave"]
        g.close()


@MODES
def test_putting_a_single_value_edge_again_changes_nothing(memory_view):
    g = open_graph(memory_view)
    write_edges(g)
    g.close()
    g = open_graph(memory_view)
    g.put("alice", "manager", "bob")
    g.put_batch([("carol", "manager", "dave")])
    g.close()
    g = open_graph(memory_view)
    assert_whole_ids(g)
    g.close()


def test_a_single_value_is_compared_whole_not_by_its_characters():
    """"1" is not already there because the record holds "12"."""
    g = open_graph(True)
    g.put("n", "next", "12", update=True, create_new_edge=True)
    g.close()
    g = open_graph(True)
    g.put("n", "next", "1")
    g.close()
    for view in (True, False):
        g = open_graph(view)
        assert ids(g.v("n").out("next").all()) == ["1", "12"]
        assert ids(g.v("1").inc("next").all()) == ["n"]
        g.close()


def test_a_put_after_a_single_value_edge_in_the_same_session():
    """create_new_edge=True replaces a's record. A later put has to add to
    the new record, not to the one the dedupe cache still remembered."""
    g = open_graph(False)
    g.put("a", "p", "b")
    g.put("a", "p", "c", update=True, create_new_edge=True)
    g.put("a", "p", "d")
    assert ids(g.v("a").out("p").all()) == ["c", "d"]
    g.close()
    for view in (True, False):
        g = open_graph(view)
        assert ids(g.v("a").out("p").all()) == ["c", "d"]
        assert ids(g.v("c").inc("p").all()) == ["a"]
        g.close()


def test_a_put_to_the_target_of_a_single_value_edge_in_the_same_session():
    """The same for the incoming side: create_new_edge=True replaces c's
    record of sources with a alone, and a later source is added to that."""
    g = open_graph(False)
    g.put("x", "p", "c")
    g.put("a", "p", "c", update=True, create_new_edge=True)
    g.put("y", "p", "c")
    assert ids(g.v("c").inc("p").all()) == ["a", "y"]
    g.close()
    for view in (True, False):
        g = open_graph(view)
        assert ids(g.v("c").inc("p").all()) == ["a", "y"]
        assert ids(g.v("a").out("p").all()) == ["c"]
        g.close()


def test_a_chain_that_ends_in_a_single_value_record_is_readable():
    """Releases up to 4.0.3 wrote such chains when a value was added to a
    single-value record. They are still on disk in graphs those releases
    wrote, and have to read as their values instead of raising."""
    from cog.core import Record
    from cog.database import hash_predicate, out_nodes
    g = open_graph(False)
    g.put("alice", "manager", "bob", update=True, create_new_edge=True)
    g.put("zed", "manager", "wim")
    table = g.cog.get_table(hash_predicate("manager"), g.graph_name)
    key = out_nodes("alice")
    _, head = table.indexer.get_head_only(key, table.store)
    linked = Record(key, "carol", value_type='l')
    linked.set_value_link(head)
    table.indexer.put(key, table.store.save(linked), table.store)  # what those releases wrote
    g.close()
    for view in (True, False):
        g = open_graph(view)
        assert ids(g.v("alice").out("manager").all()) == ["bob", "carol"]
        assert ids(g.v("zed").out("manager").all()) == ["wim"]
        assert ("alice", "manager", "carol") in g.triples()
        g.close()
