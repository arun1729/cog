"""
The HTTP server evaluates Torque query strings. Only a chain of read-only
traversal calls on the graph, with literal arguments, may get that far:
whatever else a string can spell (another method, a second expression, a
call inside an argument) is refused before anything is evaluated.
"""
import shutil

import pytest

from cog.config import CogConfig
from cog.server import CogDBRequestHandler
from cog.torque import Graph

HOME = "/tmp/ServerQueryValidationTest"


@pytest.fixture
def graph():
    shutil.rmtree(HOME, ignore_errors=True)
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    g = Graph("g", config=config)
    g.put_batch([("alice", "knows", "bob"), ("bob", "knows", "carol"), ("alice", "score", "7"),
                 ("carol", "knows", "alice")])
    yield g
    g.close()
    shutil.rmtree(HOME, ignore_errors=True)


def run(graph, query):
    return CogDBRequestHandler._execute_query(None, graph, query)


def ids(result):
    return sorted(r["id"] for r in result["result"])


ALLOWED = [
    ("v('alice').out('knows').all()", ["bob"]),
    ('v("alice").out("knows").out("knows").all()', ["carol"]),
    ("v().out(['knows', 'score']).unique().all()", ["7", "alice", "bob", "carol"]),
    ("v('alice').out().limit(1).skip(0).count()", 1),
    ("v( 'alice' )\n  .out( 'knows' )\n  .all()", ["bob"]),
    ("v('bob').inc('knows').tag('who').out('knows').back('who').all()", ["alice"]),
    ("v().has('knows', 'bob').all()", ["alice"]),
    ("v('alice').bfs(predicates='knows', max_depth=2).all()", ["bob", "carol"]),
    ("v('alice').out('score').filter(lambda x: x > '5').all()", ["7"]),
    ("v('alice').out('score').filter(func=lambda x: x == '7' or x in ('8', '9')).all()", ["7"]),
    ("v().is_('alice', 'nobody').all()", ["alice"]),
    ("scan(2)", None),
    ("scan(limit=3, scan_type='v')", None),
]


@pytest.mark.parametrize("query,expected", ALLOWED, ids=[q[:40] for q, _ in ALLOWED])
def test_traversal_queries_run(graph, query, expected):
    result = run(graph, query)
    if expected is None:
        assert isinstance(result, dict) and "result" in result
    elif isinstance(expected, int):
        assert result == {"result": expected}
    else:
        assert ids(result) == expected


REFUSED = [
    # a method that is not a traversal, however it is spelled
    "v().put('x', 'y', 'z')",
    "v().put\\\n('x', 'y', 'z')",
    "v().put#\n('x', 'y', 'z')",
    "v().truncate\\\n()",
    "v().drop()",
    "v().sparql\\\n('ASK { ?s ?p ?o }')",
    "v().sparql_update\\\n('INSERT DATA { <x> <y> <z> }')",
    "v().load_rdf\\\n('/etc/hosts')",
    # more than one chain of calls on the graph
    "v().all(), (graph.truncate)()",
    "v().all() if graph.truncate() else 0",
    "v().all() or graph.truncate()",
    "[graph.truncate() for _ in (1,)]",
    "v().count() + graph.put('x', 'y', 'z').v().count()",
    # something evaluated inside an argument
    "v(graph.truncate()).all()",
    "v().all(options=graph.truncate())",
    "v().filter(lambda x: graph.truncate()).all()",
    "v().filter(lambda x: x.startswith('a') or graph.truncate()).all()",
    "v().filter(lambda x, g=graph: g.truncate()).all()",
    "v().out(*[graph.truncate()]).all()",
    "v().out(**{'predicates': 'knows'}).all()",
    "v('%s' % graph.truncate()).all()",
    "v(f'{graph.truncate()}').all()",
    # not a call chain at all
    "v().cog",
    "v",
    "v().all",
    "v().all()[0]",
    "(lambda: graph.truncate())()",
]


@pytest.mark.parametrize("query", REFUSED, ids=[repr(q)[:44] for q in REFUSED])
def test_anything_else_is_refused_and_changes_nothing(graph, query):
    before = sorted(graph.triples())
    with pytest.raises(ValueError):
        run(graph, query)
    assert sorted(graph.triples()) == before
    assert ids(run(graph, "v('alice').out('knows').all()")) == ["bob"]


def test_the_refusal_names_the_method(graph):
    with pytest.raises(ValueError, match="put"):
        run(graph, "v().put\\\n('x', 'y', 'z')")
    with pytest.raises(ValueError, match="must start with"):
        run(graph, "truncate()")
    with pytest.raises(ValueError, match="__"):
        run(graph, "v().__class__")


# ------------------------------------------------------------ filter functions
#
# A filter function may look at its argument, or at an item or slice of it,
# and compare that with constants.

FILTERS = [
    ("v().filter(lambda x: x[0] == 'a').all()", ["alice"]),
    ("v().filter(lambda x: x[:2] == 'al').all()", ["alice"]),
    ("v().filter(lambda x: x[-1] in 'eb').all()", ["alice", "bob"]),
    ("v().filter(lambda x: x[0] in 'abc' and x[-1] != 'e').all()", ["bob", "carol"]),
    ("v().filter(lambda x: x is not None).all()", ["7", "alice", "bob", "carol"]),
    ("v().filter(lambda x: x > 'b' if x else False).all()", ["bob", "carol"]),
    ("v().filter(lambda x: x[1:3][:1] == 'l').all()", ["alice"]),
]


@pytest.mark.parametrize("query,expected", FILTERS, ids=[q[9:44] for q, _ in FILTERS])
def test_filter_functions_run(graph, query, expected):
    assert ids(run(graph, query)) == expected


FILTERS_REFUSED = [
    "v().filter(lambda x: x[graph.truncate()] == 'a').all()",
    "v().filter(lambda x: x[0:graph.truncate()] == 'a').all()",
    "v().filter(lambda x: graph[0] == 'a').all()",
    "v().filter(lambda x: 'abc'[0] == x).all()",
    "v().filter(lambda x: x[0]() == 'a').all()",
    "v().filter(lambda x: x[0].upper() == 'A').all()",
    "v().filter(lambda x: x + 'x' == 'ax').all()",
    "v().filter(lambda x: x if graph.truncate() else x).all()",
    "v().filter(lambda x: x is graph).all()",
    "v().limit(1 + 1).all()",
    "v(9**9**9**9).all()",
]


@pytest.mark.parametrize("query", FILTERS_REFUSED, ids=[repr(q)[:44] for q in FILTERS_REFUSED])
def test_a_filter_function_cannot_reach_past_its_argument(graph, query):
    before = sorted(graph.triples())
    with pytest.raises(ValueError):
        run(graph, query)
    assert sorted(graph.triples()) == before


# ------------------------------------------------- queries that would not return

UNBOUNDED = [
    "v('alice').bfs(unique=False).count()",
    "v('alice').dfs(unique=False).count()",
    "v('alice').bfs('knows', None, 0, 'out', None, False).count()",
    "v('alice').dfs(predicates='knows', unique=0, max_depth=None).count()",
    "v('alice', track_paths=False).bfs(unique=False).count()",
    "v('alice').out('knows').bfs(direction='both', unique=False).all()",
]


@pytest.mark.parametrize("query", UNBOUNDED, ids=[q[11:50] for q in UNBOUNDED])
def test_a_search_that_revisits_vertices_needs_a_depth_limit(graph, query):
    """The graph has a cycle, so these would never return."""
    with pytest.raises(ValueError, match="max_depth"):
        run(graph, query)


def test_a_search_that_revisits_vertices_runs_with_a_depth_limit(graph):
    assert run(graph, "v('alice').bfs('knows', unique=False, max_depth=4).count()") == {"result": 4}
    assert run(graph, "v('alice').dfs('knows', 4, 0, 'out', None, False).count()") == {"result": 4}
    assert ids(run(graph, "v('alice').bfs('knows').all()")) == ["bob", "carol"]
    assert ids(run(graph, "v('alice').dfs(predicates='knows', unique=True).all()")) == ["bob", "carol"]


def test_a_query_longer_than_the_limit_is_refused(graph):
    from cog.server import MAX_QUERY_LENGTH
    head, tail = "v([", "]).count()"
    filler = "'alice'," * ((MAX_QUERY_LENGTH - len(head) - len(tail)) // len("'alice',"))
    query = head + filler + tail
    query += " " * (MAX_QUERY_LENGTH - len(query))
    assert len(query) == MAX_QUERY_LENGTH
    assert run(graph, query)["result"] > 0
    with pytest.raises(ValueError, match="too long"):
        run(graph, query + " ")


def test_a_long_chain_of_calls_runs_and_a_longer_one_is_refused(graph):
    """What limits a query is how deeply it nests, counted before it is
    parsed: a query nested deeply enough would end the process."""
    assert run(graph, "v()" + ".unique()" * 200 + ".count()") == {"result": 4}
    with pytest.raises(ValueError, match="nested too deeply"):
        run(graph, "v()" + ".unique()" * 300 + ".count()")
    assert run(graph, "v(" + "[" * 40 + "'alice'" + "]" * 40 + ").count()")["result"] >= 0
    with pytest.raises(ValueError, match="nested too deeply"):
        run(graph, "v(" + "[" * 60 + "'alice'" + "]" * 60 + ").count()")


def test_an_f_string_is_refused_before_it_is_parsed(graph):
    """Before Python 3.12 an f-string is a single token, so what nests
    inside its braces is not counted: it has to be refused as a token."""
    from cog.server import _nesting_bound
    for text in ("f'{x}'", "F'{x}'", "rf'{x}'", 'fR"{x}"', "f'''{x}'''", "f'plain'"):
        with pytest.raises(ValueError, match="literal"):
            _nesting_bound("(graph.v(" + text + ")\n)")
    assert _nesting_bound("(graph.v('f{x}', b'f', r'f', \"it's f'{x}'\", u'f')\n)") == (3, 2)
    for inside in ("-" * 90000 + "1", "not " * 20000 + "x", "x" + ".a" * 45000):
        with pytest.raises(ValueError, match="literal"):
            run(graph, "v(f'{" + inside + "}').all()")
    assert ids(run(graph, "v().is_('f{alice}', 'alice').all()")) == ["alice"]


def test_text_inside_strings_does_not_count_as_nesting(graph):
    names = ["http://example.org/a.b(c)[%d].lambda.not" % i for i in range(2000)]
    assert run(graph, "v(%r).count()" % (names + ["alice"])) == {"result": 2001}
    assert ids(run(graph, "v().is_(%s).all()" % ", ".join(repr(name) for name in names + ["alice"]))) == ["alice"]


@pytest.mark.parametrize("query", [
    "v()" + ".unique()" * 9000 + ".count()",
    "v()" + ".v()" * 20000 + ".count()",
    "v(" + "[" * 5000 + "]" * 5000 + ").all()",
    "v().limit(" + "-" * 50000 + "1).all()",
    "v().filter(lambda x: " + "not " * 20000 + "x).all()",
], ids=["calls", "short-calls", "brackets", "minus", "not"])
def test_a_deeply_nested_query_is_refused_or_answered(graph, query):
    """Whatever the interpreter makes of it, the server answers: with a
    result, or with the error it gives for any query it will not run."""
    try:
        result = run(graph, query)
    except ValueError:
        pass
    else:
        assert "result" in result
    assert ids(run(graph, "v('alice').out('knows').all()")) == ["bob"]


# ------------------------------------------------------- a query writes nothing

def files(directory):
    import os
    return sorted((name, os.path.getsize(os.path.join(directory, name))) for name in os.listdir(directory))


NO_SUCH_PREDICATE = [
    "v('alice').out('made_up').all()",
    "v('alice').inc('made_up').all()",
    "v('alice').both('made_up').all()",
    "v().out(['knows', 'made_up_too']).count()",
    "v().has('made_up', 'bob').all()",
    "v().hasr('made_up', 'alice').all()",
    "v('alice').bfs('made_up').all()",
    "v('alice').dfs(predicates=['made_up'], direction='both').all()",
    "v('alice').out('knows').out('made_up').inc('made_up').count()",
    "v().sim('alice', '>', 0.5).all()",
    "v().k_nearest('alice', k=2).all()",
    "v().sim('alice', '>', 0.5, strict=True).all()",
]


@pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])
@pytest.mark.parametrize("query", NO_SUCH_PREDICATE, ids=[q[:44] for q in NO_SUCH_PREDICATE])
def test_a_query_creates_no_files(query, memory_view):
    import os
    shutil.rmtree(HOME, ignore_errors=True)
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    g = Graph("g", config=config, use_memory_view=memory_view)
    g.put_batch([("alice", "knows", "bob"), ("bob", "knows", "carol"), ("carol", "knows", "alice")])
    g.sync()
    directory = os.path.join(HOME, "home", "g")
    before = files(directory)
    try:
        try:
            result = run(g, query)
        except ValueError:
            assert "strict" in query  # no embedding for the text, and strict asks for an error
        else:
            if isinstance(result["result"], int):
                assert result["result"] == (3 if "'knows', 'made_up_too'" in query else 0)
            else:
                assert result["result"] == []
        assert files(directory) == before
        # a predicate that is written later is found
        g.put("alice", "made_up", "zed")
        assert ids(run(g, "v('alice').out('made_up').all()")) == ["zed"]
        assert ids(run(g, "v('zed').inc('made_up').all()")) == ["alice"]
        assert ids(run(g, "v().has('made_up', 'zed').all()")) == ["alice"]
        assert ids(run(g, "v('alice').out('knows').all()")) == ["bob"]
    finally:
        g.close()
        shutil.rmtree(HOME, ignore_errors=True)


def test_a_query_does_not_fetch_or_store_embeddings(graph):
    """After vectorize(), sim() and k_nearest() fetch an embedding for a text
    that has none and store it. A query that arrives over HTTP does neither:
    it compares with what is stored."""
    from cog.embedding_providers import EMBEDDING_PROVIDERS
    asked = []

    def provider(texts, **kwargs):
        asked.extend(texts)
        return [(text, [1.0, 0.0, 0.5]) for text in texts]

    EMBEDDING_PROVIDERS["recording"] = provider
    try:
        graph.vectorize(["alice", "bob"], provider="recording")
        assert sorted(asked) == ["alice", "bob"]
        del asked[:]
        assert ids(run(graph, "v().sim('alice', '>', 0.5).all()")) == ["alice", "bob"]
        assert run(graph, "v().sim('text from a client', '>', 0.5).all()")["result"] == []
        assert run(graph, "v().k_nearest('more text from a client', k=2).all()")["result"] == []
        assert asked == []
        assert graph.get_embedding("text from a client") is None
        assert graph.get_embedding("more text from a client") is None
        # the same calls made by the program that owns the graph still do
        graph.v().k_nearest("text from the owner", k=2).all()
        assert asked == ["text from the owner"]
        assert graph.get_embedding("text from the owner") is not None
    finally:
        del EMBEDDING_PROVIDERS["recording"]
