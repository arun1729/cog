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
