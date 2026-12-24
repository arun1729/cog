"""
Tests for Graph.delete_batch() / Cog.delete_edges().

delete() rewrites the whole adjacency record of both endpoints for every edge
it removes, so removing many edges that share a vertex one at a time costs
quadratic writes. delete_batch() must leave the graph in exactly the state the
equivalent sequence of delete() calls would, while rewriting each record once.

These tests do not need rdflib.
"""
import os
import random
import shutil

import pytest

from cog.config import CogConfig
from cog.torque import Graph

HOME = "/tmp/DeleteBatchTest"

MODES = pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])
# 8 buckets forces every key into a hash-collision chain; the default leaves
# almost every key alone in its bucket.
CAPACITIES = pytest.mark.parametrize("index_capacity", [None, 8], ids=["default-index", "colliding-index"])


def open_graph(home, memory_view, index_capacity=None):
    """Open (or reopen) the graph stored under HOME/home."""
    config = CogConfig(COG_HOME=home, COG_PATH_PREFIX=HOME)
    # Other test modules set the module-level CUSTOM_COG_DB_PATH and leave it set;
    # a CogConfig copies it at construction and it overrides the path given here.
    config.CUSTOM_COG_DB_PATH = None
    if index_capacity is not None:
        config.INDEX_CAPACITY = index_capacity
    return Graph("g", config=config, use_memory_view=memory_view)


def graph_dir(home):
    return os.path.join(HOME, home, "g")


def dir_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name)) for name in os.listdir(path))


def out_ids(g, vertex, predicate):
    return sorted(r["id"] for r in g.v(vertex).out(predicate).all()["result"])


def in_ids(g, vertex, predicate):
    return sorted(r["id"] for r in g.v(vertex).inc(predicate).all()["result"])


def assert_matches(g, expected):
    """The graph holds exactly `expected`, as seen by a scan and by
    traversals in both directions."""
    assert set(g.triples()) == expected
    out_index, in_index = {}, {}
    for s, p, o in expected:
        out_index.setdefault((s, p), set()).add(o)
        in_index.setdefault((o, p), set()).add(s)
    for (s, p), objects in out_index.items():
        assert out_ids(g, s, p) == sorted(objects)
    for (o, p), subjects in in_index.items():
        assert in_ids(g, o, p) == sorted(subjects)


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def random_triples(rnd, count):
    subjects = ["s%d" % i for i in range(40)]
    predicates = ["knows", "likes", "type", "label with space"]
    objects = ["o%d" % i for i in range(25)] + subjects[:10]
    triples = set()
    while len(triples) < count:
        triples.add((rnd.choice(subjects), rnd.choice(predicates), rnd.choice(objects)))
    return triples


@MODES
@CAPACITIES
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_matches_sequential_delete(memory_view, index_capacity, seed):
    rnd = random.Random(seed)
    triples = random_triples(rnd, 400)
    doomed = set(rnd.sample(sorted(triples), 170))
    # also ask for edges that were never there
    doomed_plus_missing = sorted(doomed | {("s1", "knows", "nobody"), ("nobody", "likes", "o1")})
    rnd.shuffle(doomed_plus_missing)

    batched = open_graph("batched", memory_view, index_capacity)
    one_by_one = open_graph("one_by_one", memory_view, index_capacity)
    for g in (batched, one_by_one):
        g.put_batch(sorted(triples))
        # warm the memory view so the delete has cached adjacency to keep in step
        assert set(g.triples()) == triples
        for s, p, o in sorted(triples)[:40]:
            g.v(s).out(p).all()
            g.v(o).inc(p).all()

    batched.delete_batch(doomed_plus_missing)
    for triple in doomed_plus_missing:
        one_by_one.delete(*triple)

    expected = triples - doomed
    assert_matches(batched, expected)
    assert_matches(one_by_one, expected)

    # the result is durable, and still correct on a cold open
    batched.close()
    one_by_one.close()
    reopened = open_graph("batched", memory_view, index_capacity)
    assert_matches(reopened, expected)
    reopened.close()
    reopened = open_graph("one_by_one", memory_view, index_capacity)
    assert_matches(reopened, expected)
    reopened.close()


@MODES
def test_deleted_edges_can_be_put_again(memory_view):
    g = open_graph("reput", memory_view)
    g.put_batch([("a", "p", "b"), ("a", "p", "c"), ("d", "p", "b")])
    g.delete_batch([("a", "p", "b"), ("d", "p", "b")])
    assert set(g.triples()) == {("a", "p", "c")}
    # put_set() dedupes through a cache of each record's values; a stale
    # entry would make these puts silent no-ops.
    g.put("a", "p", "b")
    g.put("d", "p", "b")
    expected = {("a", "p", "b"), ("a", "p", "c"), ("d", "p", "b")}
    assert_matches(g, expected)
    g.close()
    g = open_graph("reput", memory_view)
    assert_matches(g, expected)
    g.close()


@MODES
def test_empty_and_duplicate_input(memory_view):
    g = open_graph("dups", memory_view)
    g.put_batch([("a", "p", "b"), ("a", "p", "c")])
    assert g.delete_batch([]) is g
    g.delete_batch([("a", "p", "b"), ("a", "p", "b"), ("a", "p", "b")])
    assert_matches(g, {("a", "p", "c")})
    g.close()


@MODES
def test_accepts_any_iterable(memory_view):
    g = open_graph("iter", memory_view)
    g.put_batch([("a", "p", "b"), ("a", "q", "c")])
    g.delete_batch(t for t in [("a", "p", "b")])
    assert_matches(g, {("a", "q", "c")})
    g.close()


@MODES
def test_unknown_predicate_creates_no_table(memory_view):
    g = open_graph("nopred", memory_view)
    g.put("a", "p", "b")
    files_before = sorted(os.listdir(graph_dir("nopred")))
    g.delete_batch([("a", "never_written", "b"), ("x", "never_written", "y")])
    assert sorted(os.listdir(graph_dir("nopred"))) == files_before
    assert_matches(g, {("a", "p", "b")})
    g.close()


@MODES
def test_single_value_records(memory_view):
    """Edges written by put(update=True, create_new_edge=True) are stored as
    a bare value, not a list."""
    g = open_graph("scalar", memory_view)
    g.put("a", "p", "bob", update=True, create_new_edge=True)
    g.put("c", "p", "dan", update=True, create_new_edge=True)
    # a different object for the same subject must not take the edge with it
    g.delete_batch([("a", "p", "somebody_else")])
    assert out_ids(g, "a", "p") == ["bob"]
    g.delete_batch([("a", "p", "bob")])
    assert out_ids(g, "a", "p") == []
    assert in_ids(g, "bob", "p") == []
    assert out_ids(g, "c", "p") == ["dan"]
    g.close()


@MODES
def test_removing_every_edge_of_a_hub_does_not_grow_the_store(memory_view):
    """2000 edges into one vertex. Deleted one at a time, each delete rewrites
    the hub's whole in-record (hundreds of MB appended to the store). Deleted
    as a batch, the record is dropped once."""
    edges = [("s%d" % i, "type", "Person") for i in range(2000)]
    g = open_graph("hub", memory_view)
    g.put_batch(edges)
    g.sync()
    before = dir_bytes(graph_dir("hub"))
    g.delete_batch(edges)
    g.sync()
    assert dir_bytes(graph_dir("hub")) - before < 64 * 1024
    assert g.triples() == []
    g.close()


@MODES
def test_removing_half_of_a_hub_rewrites_it_once(memory_view):
    edges = [("s%d" % i, "type", "Person") for i in range(2000)]
    g = open_graph("halfhub", memory_view)
    g.put_batch(edges)
    g.sync()
    before = dir_bytes(graph_dir("halfhub"))
    g.delete_batch(edges[::2])
    g.sync()
    # one rewrite of the 1000 surviving in-edges; one at a time this is ~1000 rewrites
    assert dir_bytes(graph_dir("halfhub")) - before < 1024 * 1024
    assert_matches(g, set(edges[1::2]))
    g.close()
    g = open_graph("halfhub", memory_view)
    assert_matches(g, set(edges[1::2]))
    g.close()
