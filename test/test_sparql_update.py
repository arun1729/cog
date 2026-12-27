"""
SPARQL Update and write-path tests for the CogDB rdflib store.

Every change is applied to a CogDB graph and to rdflib's in-memory store, and
the two must hold the same triples afterwards. Each scenario runs with the
memory view on and off, with an 8-bucket index (every key in a hash-collision
chain), and with the update buffer flushing after every single write, so the
buffered and unbuffered write paths are both held to the same result.
"""
import os
import random
import shutil
from unittest import mock

import pytest

rdflib = pytest.importorskip("rdflib", reason="SPARQL tests require rdflib")

from rdflib import BNode, Literal, URIRef
from rdflib.namespace import XSD

import cog.rdf_store
from cog.config import CogConfig
from cog.rdf_terms import encode_term
from cog.torque import Graph

HOME = "/tmp/SparqlUpdateTest"
PREFIXES = "PREFIX ex: <http://example.org/>\nPREFIX xsd: <http://www.w3.org/2001/XMLSchema#>\n"
EX = rdflib.Namespace("http://example.org/")

CONFIGS = {
    "memview": dict(memory_view=True),
    "disk": dict(memory_view=False),
    "memview-flush-every-write": dict(memory_view=True, pending_limit=1),
    "disk-flush-every-write": dict(memory_view=False, pending_limit=1),
    "memview-colliding-index": dict(memory_view=True, index_capacity=8),
    "disk-colliding-index": dict(memory_view=False, index_capacity=8),
}


def term_key(term):
    if isinstance(term, BNode):
        return "_:b"  # blank nodes minted by an update get different labels in each store
    return encode_term(term) if isinstance(term, Literal) else "<%s>" % term


def contents(graph, exact_bnodes=False):
    if exact_bnodes:
        return sorted((type(s).__name__, encode_term(s), encode_term(p), type(o).__name__, encode_term(o))
                      for s, p, o in graph)
    return sorted(tuple(term_key(x) for x in t) for t in graph)


class Pair:
    """A CogDB graph and an rdflib in-memory graph that receive the same writes."""

    def __init__(self, name, memory_view=True, index_capacity=None, pending_limit=None):
        self.home = HOME + "/" + name
        self.memory_view = memory_view
        self.index_capacity = index_capacity
        # Without a memory view, reading a whole predicate sweeps all 100,003
        # buckets of its index: comparing full contents costs ~30 ms here.
        self.scans_are_cheap = memory_view or index_capacity is not None
        shutil.rmtree(self.home, ignore_errors=True)
        self.reference = rdflib.Graph()
        self.graph = self._open()
        self.view = self.graph.rdf()

    def _open(self):
        config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=self.home)
        config.CUSTOM_COG_DB_PATH = None  # a leftover global from other test modules would override the path
        if self.index_capacity is not None:
            config.INDEX_CAPACITY = self.index_capacity
        return Graph("g", config=config, use_memory_view=self.memory_view)

    def reopen(self):
        self.graph.close()
        self.graph = self._open()
        self.view = self.graph.rdf()

    def add(self, triple):
        self.view.add(triple)
        self.reference.add(triple)

    def remove(self, pattern):
        self.view.remove(pattern)
        self.reference.remove(pattern)

    def update(self, text, bindings=None):
        self.reference.update(PREFIXES + text, initBindings=bindings or {})
        self.graph.sparql_update(PREFIXES + text, init_bindings=bindings)

    def check(self, context="", exact_bnodes=False):
        assert contents(self.view, exact_bnodes) == contents(self.reference, exact_bnodes), context
        assert len(self.view) == len(self.reference), context

    def graph_dir(self):
        return os.path.join(self.home, "home", "g")

    def close(self):
        self.graph.close()
        shutil.rmtree(self.home, ignore_errors=True)


@pytest.fixture(params=sorted(CONFIGS))
def pair(request, monkeypatch):
    options = dict(CONFIGS[request.param])
    limit = options.pop("pending_limit", None)
    if limit is not None:
        monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", limit)
    p = Pair(request.param, **options)
    yield p
    p.close()


@pytest.fixture(params=[True, False], ids=["memview", "disk"])
def graph(request):
    home = HOME + "/single"
    shutil.rmtree(home, ignore_errors=True)
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=home)
    config.CUSTOM_COG_DB_PATH = None
    g = Graph("g", config=config, use_memory_view=request.param)
    yield g
    g.close()
    shutil.rmtree(home, ignore_errors=True)


def dir_bytes(path):
    return sum(os.path.getsize(os.path.join(path, name)) for name in os.listdir(path))


SEED = """
    ex:alice ex:knows ex:bob, ex:carol ; ex:age 30 ; ex:name "Alice" ; ex:label "chat"@fr .
    ex:bob ex:knows ex:carol, ex:alice ; ex:age 41 ; ex:name "Bob" .
    ex:carol ex:knows ex:dave ; ex:age 52 ; ex:name "Carol" .
    ex:dave ex:knows ex:dave ; ex:age 63 .
    ex:alice ex:address ex:addr1 . ex:addr1 ex:city "Paris" ; ex:zip "75001" .
    ex:bob ex:address ex:addr2 . ex:addr2 ex:city "Berlin" .
"""

# (name, request). Applied in order; the stores are compared after each one.
UPDATES = [
    ("insert data", "INSERT DATA { ex:zed ex:name 'Zed' ; ex:age 99 ; ex:knows ex:alice }"),
    ("insert what is already there", "INSERT DATA { ex:zed ex:name 'Zed' . ex:alice ex:knows ex:bob }"),
    ("delete data", "DELETE DATA { ex:alice ex:knows ex:bob }"),
    ("delete what is not there", "DELETE DATA { ex:alice ex:knows ex:nobody . ex:nobody ex:never ex:alice }"),
    ("delete a tagged literal", "DELETE DATA { ex:alice ex:label 'chat'@fr }"),
    ("the untagged literal is a different triple", "DELETE DATA { ex:alice ex:name 'Alice'@en }"),
    ("delete where, subject bound", "DELETE WHERE { ex:dave ?p ?o }"),
    ("delete where, object bound", "DELETE WHERE { ?s ?p ex:carol }"),
    ("delete where, predicate scan", "DELETE WHERE { ?s ex:zip ?o }"),
    ("delete where over a join", "DELETE WHERE { ?p ex:address ?a . ?a ex:city ?c }"),
    ("modify with a computed value",
     "DELETE { ?p ex:age ?a } INSERT { ?p ex:age ?b } WHERE { ?p ex:age ?a BIND(?a + 1 AS ?b) }"),
    ("insert from a pattern", "INSERT { ?b ex:knownBy ?a } WHERE { ?a ex:knows ?b }"),
    ("reverse every edge of a predicate",
     "DELETE { ?a ex:knownBy ?b } INSERT { ?b ex:knownBy ?a } WHERE { ?a ex:knownBy ?b }"),
    ("rename a predicate", "DELETE { ?s ex:name ?o } INSERT { ?s ex:fullName ?o } WHERE { ?s ex:name ?o }"),
    ("insert then delete in one request",
     "INSERT DATA { ex:q1 ex:p ex:q2 } ; DELETE DATA { ex:q1 ex:p ex:q2 } ; INSERT DATA { ex:q3 ex:p 'v' }"),
    ("delete then insert in one request", "DELETE DATA { ex:q3 ex:p 'v' } ; INSERT DATA { ex:q3 ex:p 'v' }"),
    ("a later operation reads an earlier one's writes",
     "INSERT DATA { ex:m ex:step1 ex:n } ; INSERT { ?o ex:step2 ?s } WHERE { ?s ex:step1 ?o } ;"
     " INSERT { ?s ex:step3 ?o } WHERE { ?s ex:step2 ?o }"),
    ("literals that need escaping",
     "INSERT DATA { ex:doc ex:text 'line one\\nline \"two\" \\\\ end' ; ex:title 'na\u00efve caf\u00e9 \u65e5\u672c\u8a9e'@fr ;"
     " ex:n '007'^^xsd:integer ; ex:when '2020-02-29T12:00:00Z'^^xsd:dateTime }"),
    ("blank nodes", "INSERT DATA { ex:zed ex:address [ ex:city 'Oslo' ; ex:zip '0150' ] }"),
    ("delete through a blank node", "DELETE { ?a ex:zip ?z } WHERE { ex:zed ex:address ?a . ?a ex:zip ?z }"),
    ("a condition that matches nothing", "DELETE { ?s ?p ?o } WHERE { ?s ?p ?o FILTER(false) }"),
    ("delete everything about one subject, both directions",
     "DELETE { ?s ?p ex:alice } WHERE { ?s ?p ex:alice } ; DELETE WHERE { ex:alice ?p ?o }"),
    ("clear", "CLEAR DEFAULT"),
    ("insert after clear", "INSERT DATA { ex:a ex:b ex:c , 'c' , 3 }"),
    ("delete everything by pattern", "DELETE WHERE { ?s ?p ?o }"),
    ("clear an empty graph", "CLEAR DEFAULT"),
]


def test_update_battery(pair):
    pair.update("INSERT DATA { %s }" % SEED)
    pair.check("seed")
    assert len(pair.view) == 19
    for name, request in UPDATES:
        pair.update(request)
        pair.check(name)
        if name in ("delete where over a join", "blank nodes", "insert after clear"):
            # what an update wrote is on disk, not only in this process
            pair.reopen()
            pair.check(name + ", reopened")
    assert len(pair.view) == 0


def test_load_operation(pair, tmp_path):
    """LOAD parses a document into the graph; the store receives it as one addN()."""
    document = tmp_path / "people.ttl"
    document.write_text("@prefix ex: <http://example.org/> .\n" + SEED, encoding="utf-8")
    pair.update("INSERT DATA { ex:before ex:load ex:it }")
    pair.update("LOAD <%s>" % document.as_uri())
    pair.check("load")
    assert len(pair.view) == 20
    pair.reopen()
    pair.check("load, reopened")


# ---------------------------------------------------------------- random operations

SUBJECTS = ([EX["s%d" % i] for i in range(8)]
            + [URIRef("alice"), URIRef("The Matrix"), BNode("b1"), BNode("b2")])
PREDICATES = [EX.p0, EX.p1, EX.p2, URIRef("follows"), URIRef("directed by")]
OBJECTS = SUBJECTS + [
    Literal(1), Literal(2), Literal("1"), Literal("x"), Literal("x", lang="en"), Literal("x", lang="fr"),
    Literal('two\nlines "quoted" \\ back'), Literal("1", datatype=XSD.string), Literal(True),
    Literal(1.5), Literal("")]
# Terms that can be written inline in SPARQL text.
INLINE_SUBJECTS = SUBJECTS[:8]
INLINE_PREDICATES = PREDICATES[:3]
INLINE_OBJECTS = INLINE_SUBJECTS + [Literal(1), Literal(2), Literal("x"), Literal("x", lang="en"), Literal(True)]


def inline(term):
    return term.n3()


def random_step(rnd, pair):
    """Apply one random write to both stores. Returns a description of it."""
    roll = rnd.random()
    existing = sorted(pair.reference, key=lambda t: tuple(map(encode_term, t)))
    triple = (rnd.choice(SUBJECTS), rnd.choice(PREDICATES), rnd.choice(OBJECTS))
    if existing and rnd.random() < 0.7:
        present = rnd.choice(existing)
    else:
        present = triple
    if roll < 0.34:
        pair.add(triple)
        return "add %r" % (triple,)
    if roll < 0.42:  # written by Torque, bypassing the store
        pair.graph.put(*map(encode_term, triple))
        pair.reference.add(triple)
        return "torque put %r" % (triple,)
    if roll < 0.54:
        pair.remove(present)
        return "remove %r" % (present,)
    if roll < 0.59:
        pair.graph.delete(*map(encode_term, present))
        pair.reference.remove(present)
        return "torque delete %r" % (present,)
    if roll < 0.69:
        s, p, o = present
        pattern = rnd.choice([(s, None, None), (None, p, None), (None, None, o),
                              (s, p, None), (None, p, o), (s, None, o)])
        pair.remove(pattern)
        return "remove pattern %r" % (pattern,)
    if roll < 0.77:
        triples = [(rnd.choice(INLINE_SUBJECTS), rnd.choice(INLINE_PREDICATES), rnd.choice(INLINE_OBJECTS))
                   for _ in range(rnd.randint(1, 6))]
        verb = rnd.choice(["INSERT", "INSERT", "DELETE"])
        text = "%s DATA { %s }" % (verb, " . ".join(" ".join(map(inline, t)) for t in triples))
        pair.update(text)
        return text
    if roll < 0.82:
        text = "DELETE WHERE { %s ?p ?o }" % inline(rnd.choice(INLINE_SUBJECTS))
        pair.update(text)
        return text
    if roll < 0.86:
        text = "DELETE WHERE { ?s %s ?o }" % inline(rnd.choice(INLINE_PREDICATES))
        pair.update(text)
        return text
    if roll < 0.92:
        a, b = rnd.sample(PREDICATES[:3], 2)
        text = "DELETE { ?s %s ?o } INSERT { ?o %s ?s } WHERE { ?s %s ?o FILTER(isIRI(?o)) }" % (
            inline(a), inline(b), inline(a))
        pair.update(text)
        return text
    if roll < 0.96:  # terms that cannot be written inline go in as bindings
        text = "INSERT { ?s ?p ?o } WHERE {}"
        pair.update(text, bindings=dict(zip("spo", triple)))
        return "%s with %r" % (text, triple)
    pair.reopen()
    return "reopen"


@pytest.mark.parametrize("seed", [11, 12, 13, 14])
def test_random_operations_match_reference(pair, seed):
    rnd = random.Random(seed)
    history = []
    for step in range(160):
        history.append(random_step(rnd, pair))
        if pair.scans_are_cheap or step % 8 == 7:
            try:
                pair.check(exact_bnodes=True)
            except AssertionError:
                raise AssertionError("stores diverged by step %d (seed %d). Last operations:\n  %s" % (
                    step, seed, "\n  ".join(history[-8:])))
        if step % 20 == 0:
            s, p, o = rnd.choice(SUBJECTS), rnd.choice(PREDICATES), rnd.choice(OBJECTS)
            for pattern in [(s, None, None), (None, p, None), (None, None, o), (s, p, None), (None, p, o)]:
                assert set(pair.view.triples(pattern)) == set(pair.reference.triples(pattern)), pattern
    pair.reopen()
    pair.check("final reopen", exact_bnodes=True)


# ---------------------------------------------------------------- Graph.sparql_update

def out_ids(g, vertex, predicate):
    return sorted(r["id"] for r in g.v(vertex).out(predicate).all()["result"])


def test_returns_self_and_torque_sees_the_result(graph):
    g = graph
    assert g.sparql_update("INSERT DATA { <alice> <follows> <bob> , <carol> }") is g
    assert out_ids(g, "alice", "follows") == ["bob", "carol"]
    g.put("dave", "follows", "alice")
    g.sparql_update("DELETE { ?x <follows> <alice> } INSERT { <alice> <follows> ?x } WHERE { ?x <follows> <alice> }")
    assert out_ids(g, "alice", "follows") == ["bob", "carol", "dave"]
    assert out_ids(g, "dave", "follows") == []
    g.sparql_update("DELETE WHERE { <alice> <follows> ?x }").sparql_update("INSERT DATA { <alice> <is> <alone> }")
    assert sorted(g.triples()) == [("alice", "is", "alone")]


def test_plain_strings_as_bindings(graph):
    """Vertex ids that are not valid IRIs cannot be written inline; they are
    passed as bindings, in the same form Torque uses."""
    g = graph
    g.put("The Matrix", "directed by", "Lana Wachowski")
    integer_five = '"5"^^<http://www.w3.org/2001/XMLSchema#integer>'
    g.sparql_update("INSERT { ?film <rated> ?stars } WHERE { ?film ?by ?who }",
                    init_bindings={"who": "Lana Wachowski", "stars": integer_five})
    assert out_ids(g, "The Matrix", "rated") == [integer_five]
    stars = g.sparql("SELECT ?n WHERE { ?film <rated> ?n FILTER(?n > 4) }",
                     init_bindings={"film": "The Matrix"})["results"]["bindings"]
    assert [b["n"]["value"] for b in stars] == ["5"]
    g.sparql_update("DELETE WHERE { ?film ?p ?o }", init_bindings={"film": "The Matrix"})
    assert g.triples() == []


def test_init_ns(graph):
    graph.sparql_update("INSERT DATA { e:a e:p e:b }", init_ns={"e": "http://example.org/"})
    assert graph.triples() == [("http://example.org/a", "http://example.org/p", "http://example.org/b")]


def test_a_failed_request_keeps_what_ran_before_it(graph):
    """Not atomic, by documented design: operations before the failing one stay."""
    g = graph
    with pytest.raises(Exception):
        g.sparql_update("INSERT DATA { <a> <p> <b> } ; CREATE GRAPH <urn:g> ; INSERT DATA { <c> <p> <d> }")
    assert g.triples() == [("a", "p", "b")]
    store = g.rdf().store
    assert store._pending == {} and store._buffering == 0
    # and the store is still usable
    g.sparql_update("INSERT DATA { <c> <p> <d> }")
    assert sorted(g.triples()) == [("a", "p", "b"), ("c", "p", "d")]


def test_a_request_that_does_not_parse_changes_nothing(graph):
    g = graph
    g.put("a", "p", "b")
    with pytest.raises(Exception):
        g.sparql_update("INSERT DATA { <c> <p> <d> } ; DELETE WHERE { <a> <p> ")
    assert g.triples() == [("a", "p", "b")]


def test_sparql_refuses_updates_and_sparql_update_refuses_queries(graph):
    g = graph
    g.put("a", "p", "b")
    with pytest.raises(Exception):
        g.sparql("INSERT DATA { <c> <p> <d> }")
    with pytest.raises(Exception):
        g.sparql("DELETE WHERE { ?s ?p ?o }")
    with pytest.raises(Exception):
        g.sparql_update("SELECT ?s WHERE { ?s ?p ?o }")
    assert g.triples() == [("a", "p", "b")]


@pytest.mark.parametrize("request_text", [
    "INSERT DATA { GRAPH <urn:g> { <a> <p> <b> } }",
    "WITH <urn:g> DELETE { ?s ?p ?o } WHERE { ?s ?p ?o }",
    "CLEAR ALL",
    "CLEAR GRAPH <urn:g>",
    "DROP DEFAULT",
    "CREATE GRAPH <urn:g>",
    "COPY DEFAULT TO <urn:g>",
])
def test_limit_named_graph_operations_are_refused(graph, request_text):
    """A CogDB graph is exposed as a single RDF graph, so operations that
    address a dataset are refused (by rdflib) and change nothing."""
    g = graph
    g.put("x", "y", "z")
    with pytest.raises(Exception, match="dataset"):
        g.sparql_update(request_text)
    assert g.triples() == [("x", "y", "z")]


# ---------------------------------------------------------------- write buffering

def test_bulk_delete_is_applied_as_one_batch(graph):
    """rdflib removes the matches of a DELETE one triple at a time. Applied
    that way, 500 edges into one vertex rewrite its in-record 500 times."""
    g = graph
    g.put_batch([("s%d" % i, "type", "Person") for i in range(500)] + [("keep", "type", "Robot")])
    with mock.patch.object(g, "delete_batch", wraps=g.delete_batch) as delete_batch, \
            mock.patch.object(g, "delete", wraps=g.delete) as delete:
        g.sparql_update("DELETE WHERE { ?s <type> <Person> }")
    assert delete_batch.call_count == 1 and delete.call_count == 0
    assert len(delete_batch.call_args[0][0]) == 500
    assert g.triples() == [("keep", "type", "Robot")]


def test_bulk_insert_is_applied_as_one_batch(graph):
    g = graph
    triples = " . ".join("<s%d> <p> <o%d>" % (i, i % 7) for i in range(300))
    with mock.patch.object(g, "put_batch", wraps=g.put_batch) as put_batch, \
            mock.patch.object(g, "put", wraps=g.put) as put:
        g.sparql_update("INSERT DATA { %s }" % triples)
    assert put_batch.call_count == 1 and put.call_count == 0
    assert len(g.triples()) == 300


def test_modify_is_one_delete_batch_and_one_insert_batch(graph):
    g = graph
    g.put_batch([("s%d" % i, "type", "Person") for i in range(200)])
    with mock.patch.object(g, "delete_batch", wraps=g.delete_batch) as delete_batch, \
            mock.patch.object(g, "put_batch", wraps=g.put_batch) as put_batch:
        g.sparql_update("DELETE { ?s <type> <Person> } INSERT { ?s <type> <Human> } WHERE { ?s <type> <Person> }")
    assert (delete_batch.call_count, put_batch.call_count) == (1, 1)
    assert sorted(set(o for _, _, o in g.triples())) == ["Human"]
    assert len(g.triples()) == 200


# ---------------------------------------------------------------- a write that fails or is cut short
#
# Storage failures are injected by making Graph.put_batch / Graph.delete_batch
# raise, which is what a full disk, an exhausted descriptor limit or an
# interrupt looks like to the store.

MOVE = "DELETE { ?s <name> ?o } INSERT { ?s <label> ?o } WHERE { ?s <name> ?o }"
MOVE_TO_TWO = "DELETE { ?s <name> ?o } INSERT { ?s <label> ?o . ?s <seen> ?o } WHERE { ?s <name> ?o }"


def named(g, predicate):
    return sorted((s, o) for s, p, o in g.triples() if p == predicate)


def test_a_write_error_in_the_middle_of_a_request_is_raised(graph):
    """Buffered writes are applied when the next read needs them. When that
    read is made by the join planner (a WHERE clause of two or more
    patterns) and the write fails, the request must fail: a planning failure
    may be worked around, a lost write may not."""
    g = graph
    g.put("a", "p", "b")
    with mock.patch.object(g, "put_batch", side_effect=OSError(28, "No space left on device")):
        with pytest.raises(OSError):
            g.sparql_update("INSERT DATA { <c> <p> <d> } ; "
                            "INSERT { ?s <q> ?z } WHERE { ?s <p> ?y . ?y <p> ?z }")
    store = g.rdf().store
    assert store._pending == {} and store._buffering == 0
    assert g.triples() == [("a", "p", "b")]
    # the same request succeeds once the storage does, so nothing was left half done
    g.sparql_update("INSERT DATA { <c> <p> <d> } ; INSERT { ?s <q> ?z } WHERE { ?s <p> ?y . ?y <p> ?z }")
    assert sorted(g.triples()) == [("a", "p", "b"), ("c", "p", "d")]


def test_a_write_error_while_a_query_is_planned_is_raised(graph):
    """The same through a query issued inside an update's evaluation: the
    planner applies pending writes before it reads fan-outs."""
    g = graph
    g.put_batch([("a", "p", "b"), ("b", "p", "c")])
    store = g.rdf().store
    store._buffer(("x", "p", "y"), True)
    with mock.patch.object(g, "put_batch", side_effect=OSError(24, "Too many open files")):
        with pytest.raises(OSError):
            g.sparql("SELECT ?z WHERE { ?s <p> ?y . ?y <p> ?z }")
    assert store._pending == {}


def test_a_modify_writes_the_new_triples_before_it_removes_the_old(graph):
    """DELETE/INSERT moves values. Written in this order, a request that is
    cut short leaves a value under the old predicate, the new one or both,
    never under neither."""
    g = graph
    g.put_batch([("s%d" % i, "name", "n%d" % i) for i in range(40)])
    order = []
    put_batch, delete_batch = g.put_batch, g.delete_batch
    with mock.patch.object(g, "put_batch", side_effect=lambda t: (order.append("put"), put_batch(t))[1]), \
            mock.patch.object(g, "delete_batch", side_effect=lambda t: (order.append("delete"), delete_batch(t))[1]):
        g.sparql_update(MOVE)
    assert order == ["put", "delete"]
    assert named(g, "name") == [] and len(named(g, "label")) == 40


def test_a_modify_cut_short_while_inserting_loses_no_value(graph):
    g = graph
    rows = [("s%d" % i, "n%d" % i) for i in range(40)]
    g.put_batch([(s, "name", o) for s, o in rows])
    with mock.patch.object(g, "put_batch", side_effect=OSError(28, "No space left on device")):
        with pytest.raises(OSError):
            g.sparql_update(MOVE)
    assert named(g, "name") == sorted(rows) and named(g, "label") == []
    g.sparql_update(MOVE)  # running the request again completes it
    assert named(g, "name") == [] and named(g, "label") == sorted(rows)


def test_a_modify_cut_short_while_deleting_loses_no_value(graph):
    g = graph
    rows = [("s%d" % i, "n%d" % i) for i in range(40)]
    g.put_batch([(s, "name", o) for s, o in rows])
    with mock.patch.object(g, "delete_batch", side_effect=OSError(28, "No space left on device")):
        with pytest.raises(OSError):
            g.sparql_update(MOVE)
    assert named(g, "name") == sorted(rows) and named(g, "label") == sorted(rows)
    g.sparql_update(MOVE)
    assert named(g, "name") == [] and named(g, "label") == sorted(rows)


@pytest.mark.parametrize("limit", [5, 7, 8])
@pytest.mark.parametrize("request_text,replacements", [(MOVE, 1), (MOVE_TO_TWO, 2)], ids=["one-insert", "two-inserts"])
def test_an_early_flush_keeps_a_removal_with_its_replacement(graph, monkeypatch, request_text, replacements, limit):
    """A request larger than the buffer is applied in several batches. No
    batch may remove a value before everything that replaces it has been
    written, wherever the buffer happens to fill."""
    monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", limit)
    g = graph
    g.put_batch([("s%d" % i, "name", "n%d" % i) for i in range(40)])
    written, removed_too_early = {}, []
    put_batch, delete_batch = g.put_batch, g.delete_batch

    def put(triples):
        for s, _, o in triples:
            written[(s, o)] = written.get((s, o), 0) + 1
        return put_batch(triples)

    def delete(triples):
        removed_too_early.extend(t for t in triples if written.get((t[0], t[2]), 0) < replacements)
        return delete_batch(triples)

    with mock.patch.object(g, "put_batch", side_effect=put) as puts, \
            mock.patch.object(g, "delete_batch", side_effect=delete):
        g.sparql_update(request_text)
    assert puts.call_count > 1  # the request really was split
    assert removed_too_early == []
    assert named(g, "name") == [] and len(named(g, "label")) == 40


@pytest.mark.parametrize("deletes_before", [3, 9, 10, 11, 23])
def test_an_early_flush_after_many_deletes_keeps_the_next_replacement_whole(graph, monkeypatch, deletes_before):
    """Solutions that only remove give the buffer no point between two
    solutions to flush at, so it is flushed when it reaches twice its limit.
    That flush must not fall between the removal and the additions of the
    first solution that does insert."""
    monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", 5)
    g = graph
    rows = deletes_before + 6
    g.put_batch([("s%d" % i, "name", "n%d" % i) for i in range(rows)])
    written, removed_too_early = {}, []
    put_batch, delete_batch = g.put_batch, g.delete_batch

    def put(triples):
        for s, _, o in triples:
            written[(s, o)] = written.get((s, o), 0) + 1
        return put_batch(triples)

    def delete(triples):
        removed_too_early.extend((s, p, o) for s, p, o in triples
                                 if int(s[1:]) >= deletes_before and written.get((s, o), 0) < 2)
        return delete_batch(triples)

    store = g.rdf().store
    with mock.patch.object(g, "put_batch", side_effect=put), mock.patch.object(g, "delete_batch", side_effect=delete):
        # the writes rdflib makes for DELETE { ?s <name> ?o } INSERT { ?s <label> ?o . ?s <seen> ?o },
        # where the first solutions have nothing to insert
        for i in range(rows):
            store._buffer(("s%d" % i, "name", "n%d" % i), False)
            if i >= deletes_before:
                store._buffer(("s%d" % i, "label", "n%d" % i), True)
                store._buffer(("s%d" % i, "seen", "n%d" % i), True)
            assert len(store._pending) <= 15  # three times the limit at most
        store._flush()
    assert removed_too_early == []
    assert named(g, "name") == [] and len(named(g, "label")) == len(named(g, "seen")) == 6


def test_a_long_run_of_additions_after_a_removal_is_still_flushed(graph, monkeypatch):
    """One removal followed by many additions (DELETE DATA ; INSERT DATA in
    one request) must not hold every addition in memory."""
    monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", 10)
    g = graph
    g.put("old", "p", "o")
    inserts = " . ".join("<s%d> <p> <o>" % i for i in range(95))
    largest = []
    store = g.rdf().store
    buffer = store._buffer

    def watched(triple, add):
        largest.append(len(store._pending))
        return buffer(triple, add)

    with mock.patch.object(store, "_buffer", side_effect=watched):
        g.sparql_update("DELETE DATA { <old> <p> <o> } ; INSERT DATA { %s }" % inserts)
    assert max(largest) <= 30
    assert len(g.triples()) == 95 and ("old", "p", "o") not in g.triples()


def test_a_write_error_inside_a_silent_operation_is_raised(graph):
    """rdflib discards every exception raised while it evaluates an
    operation marked SILENT. A buffered write of an earlier operation that
    fails there is still a failed write, and the request must say so."""
    g = graph
    g.put("a", "p", "b")
    with mock.patch.object(g, "put_batch", side_effect=OSError(28, "No space left on device")):
        with pytest.raises(OSError):
            g.sparql_update("INSERT DATA { <c> <p> <d> } ; CLEAR SILENT DEFAULT")
    store = g.rdf().store
    assert store._pending == {} and store._buffering == 0 and store._write_error is None
    g.sparql_update("INSERT DATA { <e> <p> <f> }")  # the failure does not follow into the next request
    assert sorted(g.triples()) == [("a", "p", "b"), ("e", "p", "f")]


@pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])
def test_replacing_the_value_of_a_single_value_edge(memory_view):
    """put(..., update=True, create_new_edge=True) stores an edge as a
    single-value record. A DELETE/INSERT that replaces its value writes the
    new value first, next to the old one, and has to leave only the new one
    behind, on either end of the edge."""
    home = HOME + "/single-value"
    shutil.rmtree(home, ignore_errors=True)

    def open_graph(view):
        config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=home)
        config.CUSTOM_COG_DB_PATH = None
        return Graph("g", config=config, use_memory_view=view)

    g = open_graph(memory_view)
    g.put("alice", "manager", "bob", update=True, create_new_edge=True)
    g.put("zed", "manager", "wim", update=True, create_new_edge=True)
    g.sparql_update("DELETE { <alice> <manager> ?o } INSERT { <alice> <manager> <carol> } "
                    "WHERE { <alice> <manager> ?o }")
    assert out_ids(g, "alice", "manager") == ["carol"]
    g.sparql_update("DELETE { ?s <manager> <wim> } INSERT { <yan> <manager> <wim> } WHERE { ?s <manager> <wim> }")
    g.close()
    expected = [("alice", "manager", "carol"), ("yan", "manager", "wim")]
    for view in (True, False):
        g = open_graph(view)
        assert sorted(g.triples()) == expected
        found = g.sparql("SELECT ?s ?o WHERE { ?s <manager> ?o }")["results"]["bindings"]
        assert sorted((b["s"]["value"], b["o"]["value"]) for b in found) == [("alice", "carol"), ("yan", "wim")]
        assert out_ids(g, "zed", "manager") == []
        g.close()
    shutil.rmtree(home, ignore_errors=True)


def test_a_large_delete_is_still_applied_in_bounded_batches(graph, monkeypatch):
    """Removals alone never complete a pair, so they are flushed when the
    buffer reaches twice its limit: memory stays bounded."""
    monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", 10)
    g = graph
    g.put_batch([("s%d" % i, "p", "o%d" % i) for i in range(65)])
    removes = " . ".join("<s%d> <p> <o%d>" % (i, i) for i in range(65))
    with mock.patch.object(g, "delete_batch", wraps=g.delete_batch) as delete_batch:
        g.sparql_update("DELETE DATA { %s }" % removes)
    assert [len(call[0][0]) for call in delete_batch.call_args_list] == [20, 20, 20, 5]
    assert g.triples() == []


@pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])
def test_inserting_next_to_a_single_value_edge(memory_view):
    """INSERT DATA on a vertex whose edge is a single-value record adds to
    it; it used to leave the whole predicate unreadable after a reopen."""
    home = HOME + "/single-value-insert"
    shutil.rmtree(home, ignore_errors=True)

    def open_graph(view):
        config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=home)
        config.CUSTOM_COG_DB_PATH = None
        return Graph("g", config=config, use_memory_view=view)

    g = open_graph(memory_view)
    g.put("alice", "manager", "bob", update=True, create_new_edge=True)
    g.close()
    g = open_graph(memory_view)
    g.sparql_update("INSERT DATA { <alice> <manager> <carol> . <dan> <manager> <bob> }")
    g.close()
    expected = [("alice", "bob"), ("alice", "carol"), ("dan", "bob")]
    for view in (True, False):
        g = open_graph(view)
        found = g.sparql("SELECT ?s ?o WHERE { ?s <manager> ?o }")["results"]["bindings"]
        assert sorted((b["s"]["value"], b["o"]["value"]) for b in found) == expected
        assert out_ids(g, "alice", "manager") == ["bob", "carol"]
        assert sorted(r["id"] for r in g.v("bob").inc("manager").all()["result"]) == ["alice", "dan"]
        g.close()
    shutil.rmtree(home, ignore_errors=True)


def test_buffer_is_flushed_when_it_fills(graph, monkeypatch):
    monkeypatch.setattr(cog.rdf_store, "PENDING_WRITES_LIMIT", 10)
    g = graph
    triples = " . ".join("<s%d> <p> <o>" % i for i in range(35))
    with mock.patch.object(g, "put_batch", wraps=g.put_batch) as put_batch:
        g.sparql_update("INSERT DATA { %s }" % triples)
    assert put_batch.call_count == 4  # 10 + 10 + 10 + 5
    assert len(g.triples()) == 35


def test_update_through_the_rdflib_view_is_buffered_too(graph):
    g = graph
    g.put_batch([("s%d" % i, "type", "Person") for i in range(50)])
    with mock.patch.object(g, "delete_batch", wraps=g.delete_batch) as delete_batch:
        g.rdf().update("DELETE WHERE { ?s <type> <Person> }")
    assert delete_batch.call_count == 1
    assert g.triples() == []


def test_writes_outside_an_update_are_immediate(graph):
    g = graph
    view = g.rdf()
    view.add((URIRef("a"), URIRef("p"), URIRef("b")))
    assert view.store._pending == {}
    assert g.triples() == [("a", "p", "b")]
    view.remove((URIRef("a"), URIRef("p"), URIRef("b")))
    assert g.triples() == []


def test_deleting_a_hub_through_sparql_does_not_grow_the_store(graph):
    """Applied one triple at a time, this appends ~85 MB to the store."""
    g = graph
    g.put_batch([("s%d" % i, "type", "Person") for i in range(2000)])
    g.sync()
    graph_dir = g.config.cog_data_dir(g.graph_name)
    before = dir_bytes(graph_dir)
    g.sparql_update("DELETE WHERE { ?s <type> <Person> }")
    g.sync()
    assert dir_bytes(graph_dir) - before < 64 * 1024
    assert g.triples() == []


# ---------------------------------------------------------------- reads are snapshots

def test_removing_while_iterating_neighbors(pair):
    """rdflib's DELETE WHERE does exactly this; the memory view used to hand
    out its own dict and fail with 'dictionary changed size during iteration'."""
    subject, predicate = EX.hub, EX.p
    for i in range(30):
        pair.add((subject, predicate, EX["o%d" % i]))
        pair.add((EX["s%d" % i], predicate, EX.sink))
    seen = 0
    for triple in pair.view.triples((subject, None, None)):
        pair.view.remove(triple)
        seen += 1
    for triple in pair.view.triples((None, predicate, EX.sink)):
        pair.view.remove(triple)
        seen += 1
    assert seen == 60
    assert len(pair.view) == 0


def test_a_scan_is_not_disturbed_by_writes_to_the_same_table(pair):
    """Adding edges for subjects the scan has not reached yet rewrites their
    index buckets. A live scan then lost existing triples (and saw the new
    ones); a snapshot sees exactly what was there when it started."""
    predicate = EX.p
    count = 200
    original = {(EX["s%d" % i], predicate, EX["o%d" % i]) for i in range(count)}
    pair.graph.put_batch([tuple(map(encode_term, t)) for t in sorted(original)])
    seen = []
    for step, triple in enumerate(pair.view.triples((None, predicate, None))):
        seen.append(triple)
        for jump in (7, 31, 113):
            pair.view.add((EX["s%d" % ((step + jump) % count)], predicate, EX["new_%d_%d" % (step, jump)]))
        assert step < count, "the scan is following its own writes"
    assert len(seen) == count and set(seen) == original
    assert len(pair.view) == count * 4


def test_remove_by_pattern_matches_reference(pair):
    shapes = [lambda s, p, o: (s, p, o), lambda s, p, o: (s, p, None), lambda s, p, o: (s, None, o),
              lambda s, p, o: (None, p, o), lambda s, p, o: (s, None, None),
              lambda s, p, o: (None, p, None), lambda s, p, o: (None, None, o),
              lambda s, p, o: (None, None, None)]
    rnd = random.Random(5)
    for shape in shapes:
        for _ in range(40):
            pair.add((rnd.choice(SUBJECTS), rnd.choice(PREDICATES), rnd.choice(OBJECTS)))
        pair.check("refill", exact_bnodes=True)
        target = rnd.choice(sorted(pair.reference, key=lambda t: tuple(map(encode_term, t))))
        pair.remove(shape(*target))
        pair.check("remove %r" % (shape(*target),), exact_bnodes=True)
    assert len(pair.view) == 0
    pair.remove((EX.nobody, None, None))  # nothing to remove, nothing happens
    pair.check()
