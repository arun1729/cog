"""
Regression tests for a partly loaded memory view.

The memory view loads a predicate table one page at a time (50,000 records by
default) and reads single vertices on demand until the table is fully loaded.
Two things went wrong while it was only partly loaded:

1. put() on a vertex the view had not loaded created an entry holding just
   the new edge. From then on traversals returned only that edge and the
   vertex's existing edges were hidden, although disk was correct. With
   default settings this needs a predicate with more than 50,000 distinct
   vertices.

2. A page load resumes an index scan that was paused inside a hash-collision
   chain. A write that relinked that chain in the meantime made the scan skip
   a record or ingest a stale one.

The tests shrink the page and the index so both happen on a small graph.
They do not need rdflib.
"""
import random
import shutil

import pytest

import cog.memory_view
from cog.config import CogConfig
from cog.database import hash_predicate
from cog.torque import Graph

HOME = "/tmp/MemoryViewPagingTest"


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def open_graph(index_capacity=None, memory_view=True):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    # Other test modules set the module-level CUSTOM_COG_DB_PATH and leave it set;
    # a CogConfig copies it at construction and it overrides the path given here.
    config.CUSTOM_COG_DB_PATH = None
    if index_capacity is not None:
        config.INDEX_CAPACITY = index_capacity
    return Graph("g", config=config, use_memory_view=memory_view)


def out_ids(g, vertex, predicate="p"):
    return sorted(r["id"] for r in g.v(vertex).out(predicate).all()["result"])


def in_ids(g, vertex, predicate="p"):
    return sorted(r["id"] for r in g.v(vertex).inc(predicate).all()["result"])


class Model:
    """What the graph should hold, kept as plain sets."""

    def __init__(self, edges):
        self.out, self.inc = {}, {}
        for s, o in edges:
            self.add(s, o)

    def add(self, s, o):
        self.out.setdefault(s, set()).add(o)
        self.inc.setdefault(o, set()).add(s)

    def remove(self, s, o):
        self.out.get(s, set()).discard(o)
        self.inc.get(o, set()).discard(s)

    def replace(self, s, o):
        for old in list(self.out.get(s, ())):
            self.remove(s, old)
        self.add(s, o)

    def assert_vertex(self, g, vertex):
        assert out_ids(g, vertex) == sorted(self.out.get(vertex, ())), "out(%s)" % vertex
        assert in_ids(g, vertex) == sorted(self.inc.get(vertex, ())), "inc(%s)" % vertex

    def assert_all(self, g):
        for vertex in sorted(set(self.out) | set(self.inc)):
            self.assert_vertex(g, vertex)


def seed_graph(index_capacity, count=120):
    edges = [("s%d" % i, "o%d" % (i % 30)) for i in range(count)]
    g = open_graph(index_capacity)
    g.put_batch([(s, "p", o) for s, o in edges])
    g.close()
    return edges


@pytest.mark.parametrize("page_size", [1, 10, 50])
def test_put_on_a_vertex_the_view_has_not_loaded(monkeypatch, page_size):
    edges = seed_graph(None)
    model = Model(edges)
    monkeypatch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", page_size)
    g = open_graph()
    assert out_ids(g, "s0") == ["o0"]  # builds the view: one page of the table
    assert not g._get_mg(hash_predicate("p")).fully_loaded
    for i in range(120):
        g.put("s%d" % i, "p", "extra")
        model.add("s%d" % i, "extra")
        model.assert_vertex(g, "s%d" % i)  # the existing edge is still there
    model.assert_vertex(g, "extra")
    model.assert_all(g)
    g.close()


@pytest.mark.parametrize("page_size", [1, 10])
def test_delete_and_update_on_vertices_the_view_has_not_loaded(monkeypatch, page_size):
    edges = seed_graph(None)
    model = Model(edges)
    monkeypatch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", page_size)
    g = open_graph()
    assert in_ids(g, "o0") == ["s0", "s30", "s60", "s90"]  # o0's in-entry is now loaded
    g.delete("s30", "p", "o0")
    model.remove("s30", "o0")
    model.assert_vertex(g, "o0")
    model.assert_vertex(g, "s30")
    # update() replaces every target of s60, a vertex whose out-entry was never loaded
    g.put("s60", "p", "moved", update=True)
    model.replace("s60", "moved")
    model.assert_vertex(g, "s60")
    model.assert_vertex(g, "o0")  # the loaded in-entry no longer lists s60
    model.assert_vertex(g, "moved")
    model.assert_all(g)
    g.close()


@pytest.mark.parametrize("index_capacity,page_size", [(8, 1), (8, 7), (64, 5), (None, 10)])
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_random_writes_between_page_loads(monkeypatch, index_capacity, page_size, seed):
    """Writes, single-vertex reads and page loads interleaved at random; the
    view must agree with the model after every step and once fully loaded."""
    rnd = random.Random(seed)
    edges = seed_graph(index_capacity)
    model = Model(edges)
    subjects = ["s%d" % i for i in range(120)] + ["new%d" % i for i in range(10)]
    objects = ["o%d" % i for i in range(30)] + ["extra%d" % i for i in range(6)]
    monkeypatch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", page_size)
    g = open_graph(index_capacity)
    out_ids(g, "s0")
    view = g._get_mg(hash_predicate("p"))
    for _ in range(300):
        roll = rnd.random()
        s, o = rnd.choice(subjects), rnd.choice(objects)
        if roll < 0.45:
            g.put(s, "p", o)
            model.add(s, o)
        elif roll < 0.65:
            if model.out.get(s):
                o = rnd.choice(sorted(model.out[s]))
            g.delete(s, "p", o)
            model.remove(s, o)
        elif roll < 0.75:
            g.put(s, "p", o, update=True)
            model.replace(s, o)
        else:
            view.load_more()  # the next page, resuming the paused scan
        model.assert_vertex(g, s)
        model.assert_vertex(g, o)
        model.assert_vertex(g, rnd.choice(subjects))
    while not view.fully_loaded:
        view.load_more()
    model.assert_all(g)
    assert {s: set(t) for s, t in view.out_edges()} == {s: t for s, t in model.out.items() if t}
    g.close()
    # and disk agrees, read without any memory view
    g = open_graph(index_capacity, memory_view=False)
    model.assert_all(g)
    g.close()
