"""
SPARQL conformance battery for the CogDB rdflib store.

The same triples go into rdflib's own in-memory store and into a CogDB graph,
and every query must give the same answer on both. Query evaluation is
rdflib's in both cases, so a difference is a bug in the adapter (cog.rdf_store)
or the term codec (cog.rdf_terms), not in the engine.

The battery runs against several configurations of the same graph, because
the adapter reads through different code paths depending on how the graph was
opened:

    memview / disk      memory view on or off, graph written in this process
    *-reopened          closed and opened again, so nothing is served from
                        write-time caches
    *-slow-paths        reopened with an 8-bucket index (every key sits in a
                        hash-collision chain) and, for the memory view, a
                        3-record page (almost every lookup is a demand load)

Agreement with the reference says nothing about whether the reference is
right, so a sample of results is also pinned to hand-computed values, and the
limits of rdflib's engine that we know about are pinned at the end.
"""
import shutil

import pytest

rdflib = pytest.importorskip("rdflib", reason="SPARQL tests require rdflib")

from rdflib import BNode, Literal, Namespace, URIRef
from rdflib.namespace import FOAF, RDF, RDFS, XSD

import cog.memory_view
from cog.config import CogConfig
from cog.rdf_terms import encode_term
from cog.torque import Graph

HOME = "/tmp/SparqlConformanceTest"
EX = Namespace("http://example.org/")

PEOPLE = ["alice", "bob", "carol", "dave", "erin", "frank"]
KNOWS = [("alice", "bob"), ("bob", "carol"), ("carol", "dave"), ("dave", "erin"),
         ("alice", "carol"), ("erin", "alice"), ("frank", "frank")]


def dataset():
    """62 triples covering every term kind the codec has to carry."""
    t = []
    for i, person in enumerate(PEOPLE):
        s = EX[person]
        t.append((s, RDF.type, FOAF.Person))
        t.append((s, FOAF.name, Literal(person.capitalize())))
        t.append((s, EX.age, Literal(20 + 7 * i)))
        t.append((s, EX.score, Literal(1.5 * i)))
        t.append((s, EX.active, Literal(i % 2 == 0)))
    for a, b in KNOWS:
        t.append((EX[a], FOAF.knows, EX[b]))
    t.append((EX.alice, RDFS.label, Literal("chat", lang="fr")))
    t.append((EX.alice, RDFS.label, Literal("cat", lang="en")))
    t.append((EX.alice, RDFS.label, Literal("cat")))
    t.append((EX.bob, RDFS.label, Literal('he said "hi"\nbye \\ end')))
    t.append((EX.bob, EX.born, Literal("1990-05-17T10:00:00Z", datatype=XSD.dateTime)))
    t.append((EX.carol, EX.born, Literal("1985-01-02", datatype=XSD.date)))
    t.append((EX.carol, EX.height, Literal("1.72", datatype=XSD.decimal)))
    t.append((EX.dave, EX.note, Literal("na\u00efve caf\u00e9 \u2615 \u65e5\u672c\u8a9e")))
    t.append((EX.dave, EX.homepage, URIRef("http://example.org/~dave?q=1&r=2#frag")))
    addr1, addr2 = BNode("addr1"), BNode("addr2")
    t.append((EX.alice, EX.address, addr1))
    t.append((addr1, EX.city, Literal("Paris")))
    t.append((addr1, EX.zip, Literal("75001")))
    t.append((EX.bob, EX.address, addr2))
    t.append((addr2, EX.city, Literal("Berlin")))
    # an RDF collection: erin langs ("en" "de" "fr")
    l1, l2, l3 = BNode("l1"), BNode("l2"), BNode("l3")
    t.append((EX.erin, EX.langs, l1))
    t += [(l1, RDF.first, Literal("en")), (l1, RDF.rest, l2),
          (l2, RDF.first, Literal("de")), (l2, RDF.rest, l3),
          (l3, RDF.first, Literal("fr")), (l3, RDF.rest, RDF.nil)]
    return t


# Written through Torque's put(), not through rdflib: bare ids, a cycle.
TORQUE_TRIPLES = [("x1", "follows", "x2"), ("x2", "follows", "x3"),
                  ("x3", "follows", "x1"), ("x1", "status", "cool_person")]

PREFIXES = """
PREFIX ex: <http://example.org/>
PREFIX foaf: <http://xmlns.com/foaf/0.1/>
PREFIX rdf: <http://www.w3.org/1999/02/22-rdf-syntax-ns#>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
PREFIX xsd: <http://www.w3.org/2001/XMLSchema#>
"""

QUERIES = {
    # --- basic graph patterns, one per lookup shape
    "bgp_join": "SELECT ?a ?c WHERE { ?a foaf:knows ?b . ?b foaf:knows ?c }",
    "all_triples": "SELECT ?s ?p ?o WHERE { ?s ?p ?o }",
    "var_pred": "SELECT ?p ?o WHERE { ex:alice ?p ?o }",
    "bound_o": "SELECT ?s ?p WHERE { ?s ?p ex:carol }",
    "spo_bound": "ASK { ex:alice foaf:knows ex:bob }",
    "spo_bound_false": "ASK { ex:alice foaf:knows ex:dave }",
    "no_match_pred": "SELECT ?s WHERE { ?s ex:nope ?o }",
    "self_loop": "SELECT ?p WHERE { ?p foaf:knows ?p }",
    "same_var_twice": "SELECT ?x ?p WHERE { ?x ?p ?x }",
    "star_join": "SELECT ?p ?n ?a WHERE { ?p a foaf:Person ; foaf:name ?n ; ex:age ?a ; ex:active true }",
    "bare_iris": "SELECT ?y WHERE { <x1> <follows> ?y }",
    "bare_iri_obj": "SELECT ?s WHERE { ?s <status> <cool_person> }",
    # --- OPTIONAL / UNION / MINUS / EXISTS
    "optional": "SELECT ?p ?b WHERE { ?p a foaf:Person OPTIONAL { ?p ex:born ?b } }",
    "nested_optional": "SELECT ?p ?c ?z WHERE { ?p a foaf:Person OPTIONAL { ?p ex:address ?a . ?a ex:city ?c OPTIONAL { ?a ex:zip ?z } } }",
    "optional_filter": "SELECT ?p ?a WHERE { ?p a foaf:Person OPTIONAL { ?p ex:age ?a FILTER(?a > 40) } }",
    "union": "SELECT ?x WHERE { { ex:alice foaf:knows ?x } UNION { ?x foaf:knows ex:alice } }",
    "minus": "SELECT ?p WHERE { ?p a foaf:Person MINUS { ?p ex:born ?b } }",
    "filter_exists": "SELECT ?p WHERE { ?p a foaf:Person FILTER EXISTS { ?p ex:address ?a } }",
    "filter_not_exists": "SELECT ?p WHERE { ?p a foaf:Person FILTER NOT EXISTS { ?p ex:address ?a } }",
    # --- FILTER and term tests
    "filter_num": "SELECT ?p WHERE { ?p ex:age ?a FILTER(?a > 30 && ?a <= 48) }",
    "filter_regex": "SELECT ?p WHERE { ?p foaf:name ?n FILTER regex(?n, '^[A-C]', 'i') }",
    "filter_lang": "SELECT ?l WHERE { ex:alice rdfs:label ?l FILTER(lang(?l) = 'fr') }",
    "filter_langmatches": "SELECT ?l WHERE { ex:alice rdfs:label ?l FILTER langMatches(lang(?l), '*') }",
    "filter_datatype": "SELECT ?o WHERE { ?s ?p ?o FILTER(datatype(?o) = xsd:decimal) }",
    "filter_isiri": "SELECT ?o WHERE { ex:dave ?p ?o FILTER isIRI(?o) }",
    "filter_isblank": "SELECT ?s WHERE { ?s ex:city ?c FILTER isBlank(?s) }",
    "filter_isliteral": "SELECT ?o WHERE { ex:carol ?p ?o FILTER isLiteral(?o) }",
    "filter_isnumeric": "SELECT ?o WHERE { ex:carol ?p ?o FILTER isNumeric(?o) }",
    "filter_in": "SELECT ?p WHERE { ?p ex:age ?a FILTER(?a IN (20, 27, 99)) }",
    "filter_notin": "SELECT ?p WHERE { ?p ex:age ?a FILTER(?a NOT IN (20, 27)) }",
    "filter_bound": "SELECT ?p WHERE { ?p a foaf:Person OPTIONAL { ?p ex:height ?h } FILTER(!bound(?h)) }",
    "filter_sameterm": "SELECT ?a ?b WHERE { ?a foaf:knows ?b FILTER sameTerm(?a, ?b) }",
    "filter_bool_or": "SELECT ?p WHERE { ?p ex:age ?a ; ex:active ?x FILTER(?x || ?a > 50) }",
    "date_cmp": "SELECT ?p WHERE { ?p ex:born ?d FILTER(?d < '1988-01-01'^^xsd:date) }",
    # --- literals matched as terms
    "literal_exact_int": "SELECT ?p WHERE { ?p ex:age 27 }",
    "literal_exact_str": "SELECT ?p WHERE { ?p foaf:name 'Bob' }",
    "literal_exact_lang": "SELECT ?p WHERE { ?p rdfs:label 'chat'@fr }",
    "literal_exact_bool": "SELECT ?p WHERE { ?p ex:active true }",
    "literal_plain_vs_lang": "SELECT ?p WHERE { ?p rdfs:label 'cat' }",
    "literal_escapes": "SELECT ?l WHERE { ex:bob rdfs:label ?l }",
    "literal_escapes_bound": "SELECT ?s WHERE { ?s rdfs:label 'he said \"hi\"\\nbye \\\\ end' }",
    "unicode": "SELECT ?n WHERE { ex:dave ex:note ?n }",
    "iri_with_query_and_fragment": "SELECT ?s WHERE { ?s ex:homepage <http://example.org/~dave?q=1&r=2#frag> }",
    # --- BIND / VALUES / subqueries
    "bind": "SELECT ?p ?d WHERE { ?p ex:age ?a BIND(?a * 2 AS ?d) }",
    "values_inline": "SELECT ?p ?a WHERE { VALUES ?p { ex:alice ex:bob ex:nobody } ?p ex:age ?a }",
    "values_post": "SELECT ?p ?a WHERE { ?p ex:age ?a } VALUES ?a { 20 34 }",
    "values_two_vars": "SELECT ?p ?q WHERE { VALUES (?p ?q) { (ex:alice ex:bob) (ex:bob ex:alice) } ?p foaf:knows ?q }",
    "subquery": "SELECT ?p ?a WHERE { ?p ex:age ?a { SELECT (MAX(?x) AS ?a) WHERE { ?q ex:age ?x } } }",
    "subquery_limit": "SELECT ?p ?f WHERE { { SELECT ?p WHERE { ?p ex:age ?a } ORDER BY ?a LIMIT 2 } ?p foaf:knows ?f }",
    # --- aggregates
    "agg_count": "SELECT (COUNT(*) AS ?n) WHERE { ?s ?p ?o }",
    "agg_count_distinct": "SELECT (COUNT(DISTINCT ?p) AS ?n) WHERE { ?s ?p ?o }",
    "agg_group": "SELECT ?s (COUNT(?o) AS ?n) WHERE { ?s foaf:knows ?o } GROUP BY ?s",
    "agg_having": "SELECT ?s (COUNT(?o) AS ?n) WHERE { ?s foaf:knows ?o } GROUP BY ?s HAVING (COUNT(?o) > 1)",
    "agg_sum_avg": "SELECT (SUM(?a) AS ?s) (AVG(?a) AS ?v) (MIN(?a) AS ?mn) (MAX(?a) AS ?mx) WHERE { ?p ex:age ?a }",
    "agg_group_concat": "SELECT (GROUP_CONCAT(?n; separator='|') AS ?all) WHERE { { SELECT ?n WHERE { ?p foaf:name ?n } ORDER BY ?n } }",
    "agg_sample": "SELECT (COUNT(?x) AS ?c) WHERE { SELECT (SAMPLE(?n) AS ?x) WHERE { ?p foaf:name ?n } }",
    "agg_group_by_expr": "SELECT ?decade (COUNT(?p) AS ?n) WHERE { ?p ex:age ?a BIND(FLOOR(?a / 10) AS ?decade) } GROUP BY ?decade",
    # --- solution modifiers
    "order_limit": "SELECT ?p ?a WHERE { ?p ex:age ?a } ORDER BY DESC(?a) LIMIT 3",
    "order_offset": "SELECT ?p WHERE { ?p ex:age ?a } ORDER BY ?a LIMIT 2 OFFSET 2",
    "expr_order": "SELECT ?p WHERE { ?p ex:age ?a ; ex:score ?s } ORDER BY DESC(?a + ?s)",
    "distinct": "SELECT DISTINCT ?p WHERE { ?s ?p ?o }",
    "reduced": "SELECT REDUCED ?p WHERE { ?s ?p ?o } ORDER BY ?p",
    "projection_expr": "SELECT (?a + 1 AS ?next) WHERE { ex:alice ex:age ?a }",
    # --- property paths
    "path_seq": "SELECT ?c WHERE { ex:alice foaf:knows/foaf:knows ?c }",
    "path_alt": "SELECT ?o WHERE { ex:alice (foaf:knows|ex:address) ?o }",
    "path_inv": "SELECT ?s WHERE { ex:carol ^foaf:knows ?s }",
    "path_plus": "SELECT ?x WHERE { ex:alice foaf:knows+ ?x }",
    "path_star": "SELECT ?x WHERE { ex:alice foaf:knows* ?x }",
    "path_opt": "SELECT ?x WHERE { ex:alice foaf:knows? ?x }",
    "path_neg": "SELECT ?o WHERE { ex:alice !(foaf:knows|rdf:type) ?o }",
    "path_plus_cycle": "SELECT ?x WHERE { <x1> <follows>+ ?x }",
    "path_star_unbound": "SELECT ?a ?b WHERE { ?a <follows>* ?b }",
    "path_plus_into_bound": "SELECT ?x WHERE { ?x foaf:knows+ ex:erin }",
    "path_list": "SELECT ?m WHERE { ex:erin ex:langs/rdf:rest*/rdf:first ?m }",
    "path_seq_inv_unbound": "SELECT ?a ?b WHERE { ?a foaf:knows/^foaf:knows ?b }",
    # --- blank nodes and collections in patterns
    "bnode_pattern": "SELECT ?p ?c WHERE { ?p ex:address [ ex:city ?c ] }",
    "bnode_two_props": "SELECT ?p WHERE { ?p ex:address [ ex:city 'Paris' ; ex:zip '75001' ] }",
    "collection_syntax": "SELECT ?p WHERE { ?p ex:langs ('en' 'de' 'fr') }",
    # --- functions
    "fn_str": "SELECT (STR(?p) AS ?s) (STRLEN(?n) AS ?l) (UCASE(?n) AS ?u) (CONCAT(?n, '!') AS ?c) WHERE { ?p foaf:name ?n }",
    "fn_substr": "SELECT (SUBSTR(?n, 2, 3) AS ?s) (STRSTARTS(?n,'A') AS ?a) (CONTAINS(?n,'o') AS ?c) (REPLACE(?n,'a','4') AS ?r) WHERE { ?p foaf:name ?n }",
    "fn_if_coalesce": "SELECT ?p (IF(?a > 30, 'old', 'young') AS ?g) (COALESCE(?b, 'none') AS ?bb) WHERE { ?p ex:age ?a OPTIONAL { ?p ex:born ?b } }",
    "fn_hash": "SELECT (MD5(?n) AS ?m) (SHA1(?n) AS ?s) WHERE { ex:alice foaf:name ?n }",
    "fn_iri": "SELECT (IRI(CONCAT('http://example.org/', LCASE(?n))) AS ?i) WHERE { ?p foaf:name ?n }",
    "fn_strdt_strlang": "SELECT (STRDT('5', xsd:integer) AS ?i) (STRLANG(?n, 'en') AS ?l) WHERE { ex:alice foaf:name ?n }",
    "fn_math": "SELECT (ABS(?s - 3) AS ?a) (CEIL(?s) AS ?c) (FLOOR(?s) AS ?f) (ROUND(?s) AS ?r) WHERE { ?p ex:score ?s }",
    "fn_datetime": "SELECT (year(?d) AS ?y) (month(?d) AS ?m) (day(?d) AS ?dd) WHERE { ex:bob ex:born ?d }",
    "fn_cast": "SELECT (xsd:integer(?z) AS ?n) WHERE { ?a ex:zip ?z }",
    # --- CONSTRUCT / DESCRIBE / ASK
    "construct": "CONSTRUCT { ?b ex:knownBy ?a } WHERE { ?a foaf:knows ?b }",
    "construct_template_bnode": "CONSTRUCT { ?a ex:rel [ ex:to ?b ] } WHERE { ?a foaf:knows ?b }",
    "construct_where": "CONSTRUCT WHERE { ?a foaf:knows ?b }",
    "describe": "DESCRIBE ex:alice",
    "describe_var": "DESCRIBE ?p WHERE { ?p ex:age 27 }",
    "ask_join": "ASK { ?a foaf:knows ?b . ?b foaf:knows ?a }",
}

# Queries whose row order is part of the answer (no ties in the sort key).
ORDERED = {"order_limit", "order_offset", "expr_order"}

# Queries that are meant to find nothing.
EMPTY = {"no_match_pred", "spo_bound_false"}

CONFIGS = {
    "memview": dict(memory_view=True),
    "disk": dict(memory_view=False),
    "memview-reopened": dict(memory_view=True, reopen=True),
    "disk-reopened": dict(memory_view=False, reopen=True),
    "memview-slow-paths": dict(memory_view=True, reopen=True, index_capacity=8, page_size=3),
    "disk-slow-paths": dict(memory_view=False, reopen=True, index_capacity=8),
}


def term_key(term):
    if term is None:
        return "UNDEF"
    if isinstance(term, BNode):
        return "_:b"  # labels of query-created blank nodes differ between runs
    return encode_term(term) if isinstance(term, Literal) else "<%s>" % term


def canonical(result, ordered=False):
    """A result in a form that compares equal across stores."""
    if result.type == "ASK":
        return ("ASK", result.askAnswer)
    if result.type in ("CONSTRUCT", "DESCRIBE"):
        return (result.type, sorted(tuple(term_key(x) for x in t) for t in result.graph))
    rows = [tuple(term_key(x) for x in row) for row in result]
    return ("SELECT", [str(v) for v in result.vars], rows if ordered else sorted(rows))


def is_empty(canon):
    return canon[1] is False if canon[0] == "ASK" else not canon[-1]


@pytest.fixture(scope="module", params=sorted(CONFIGS))
def stores(request):
    """(rdflib view of the CogDB graph, rdflib in-memory reference graph)."""
    options = CONFIGS[request.param]
    home = HOME + "/" + request.param
    shutil.rmtree(home, ignore_errors=True)
    patch = pytest.MonkeyPatch()
    if "page_size" in options:
        patch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", options["page_size"])

    def open_graph():
        config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=home)
        config.CUSTOM_COG_DB_PATH = None  # a leftover global from other test modules would override the path
        if "index_capacity" in options:
            config.INDEX_CAPACITY = options["index_capacity"]
        return Graph("battery", config=config, use_memory_view=options["memory_view"])

    graph = open_graph()
    reference = rdflib.Graph()
    view = graph.rdf()
    for triple in dataset():
        reference.add(triple)
        view.add(triple)
    for s, p, o in TORQUE_TRIPLES:
        reference.add((URIRef(s), URIRef(p), URIRef(o)))
        graph.put(s, p, o)
    if options.get("reopen"):
        graph.close()
        graph = open_graph()
    yield graph.rdf(), reference
    graph.close()
    patch.undo()
    shutil.rmtree(home, ignore_errors=True)


@pytest.mark.parametrize("name", sorted(QUERIES))
def test_query_matches_reference(stores, name):
    view, reference = stores
    query = PREFIXES + QUERIES[name]
    ordered = name in ORDERED
    expected = canonical(reference.query(query), ordered)
    assert canonical(view.query(query), ordered) == expected
    # a battery that compares two empty results proves nothing
    assert is_empty(expected) == (name in EMPTY), name


def test_repeated_queries_give_the_same_answer(stores):
    """The store keeps the translated form of each query string; running it
    again must not depend on anything the first run left behind."""
    view, reference = stores
    for name in sorted(QUERIES):
        query = PREFIXES + QUERIES[name]
        expected = canonical(reference.query(query), name in ORDERED)
        for _ in range(2):
            assert canonical(view.query(query), name in ORDERED) == expected, name


def test_every_pattern_shape_matches_reference(stores):
    """All eight bound/unbound combinations, for every triple in the data."""
    view, reference = stores
    triples = list(reference)
    assert len(view) == len(reference) == len(dataset()) + len(TORQUE_TRIPLES)
    assert set(view) == set(triples)
    for s, p, o in triples:
        for pattern in [(s, p, o), (s, p, None), (s, None, o), (None, p, o),
                        (s, None, None), (None, p, None), (None, None, o)]:
            assert set(view.triples(pattern)) == set(reference.triples(pattern)), pattern
        assert (s, p, o) in view


def test_patterns_that_match_nothing(stores):
    view, _ = stores
    nobody, never = EX.nobody, EX.never
    for pattern in [(nobody, None, None), (None, never, None), (None, None, nobody),
                    (EX.alice, never, None), (None, never, EX.bob),
                    (EX.alice, FOAF.knows, EX.dave), (EX.alice, None, Literal("Bob")),
                    # same lexical form, different term
                    (None, FOAF.name, Literal("Alice", lang="en")),
                    (None, EX.age, Literal("20")), (None, EX.age, Literal(20.0)),
                    (None, None, URIRef("Alice"))]:
        assert list(view.triples(pattern)) == [], pattern
        assert pattern not in view or None in pattern


def test_terms_come_back_exactly(stores):
    """Not merely equal: same kind, same lexical form, same tag or datatype."""
    view, _ = stores
    by_key = {}
    for triple in view:
        for term in triple:
            by_key[(type(term), encode_term(term))] = term
    for triple in dataset():
        for term in triple:
            found = by_key[(type(term), encode_term(term))]
            assert type(found) is type(term) and str(found) == str(term)
            if isinstance(term, Literal):
                assert (found.language, found.datatype) == (term.language, term.datatype)


# ---------------------------------------------------------------- pinned results
#
# Hand-computed from dataset(): these hold whatever rdflib's reference store
# happens to return.

def values(view, query, var):
    return sorted(str(row[var]) for row in view.query(PREFIXES + query))


def test_pinned_transitive_closure(stores):
    view, _ = stores
    # alice -> bob -> carol -> dave -> erin -> alice (and alice -> carol)
    reached = ["http://example.org/" + p for p in ["alice", "bob", "carol", "dave", "erin"]]
    assert values(view, "SELECT ?x WHERE { ex:alice foaf:knows+ ?x }", "x") == reached
    assert values(view, "SELECT DISTINCT ?x WHERE { ex:alice foaf:knows* ?x }", "x") == reached
    assert values(view, "SELECT ?x WHERE { ex:frank foaf:knows+ ?x }", "x") == ["http://example.org/frank"]
    assert values(view, "SELECT ?x WHERE { <x1> <follows>+ ?x }", "x") == ["x1", "x2", "x3"]


def test_pinned_aggregates(stores):
    view, _ = stores
    row = list(view.query(PREFIXES + QUERIES["agg_sum_avg"]))[0]
    ages = [20, 27, 34, 41, 48, 55]
    assert [float(x) for x in row] == [sum(ages), sum(ages) / 6, 20, 55]
    counts = {str(s).rsplit("/", 1)[1]: int(n) for s, n in view.query(PREFIXES + QUERIES["agg_group"])}
    assert counts == {"alice": 2, "bob": 1, "carol": 1, "dave": 1, "erin": 1, "frank": 1}
    assert [int(n) for n, in view.query(PREFIXES + QUERIES["agg_count"])] == [62]
    names = "Alice|Bob|Carol|Dave|Erin|Frank"
    assert [str(x) for x, in view.query(PREFIXES + QUERIES["agg_group_concat"])] == [names]


def test_pinned_filters_and_modifiers(stores):
    view, _ = stores
    people = lambda *names: sorted("http://example.org/" + n for n in names)
    assert values(view, QUERIES["filter_num"], "p") == people("carol", "dave", "erin")
    assert values(view, QUERIES["minus"], "p") == people("alice", "dave", "erin", "frank")
    assert values(view, QUERIES["filter_exists"], "p") == people("alice", "bob")
    assert values(view, QUERIES["date_cmp"], "p") == people("carol")
    ordered = [str(p).rsplit("/", 1)[1] for p, _ in view.query(PREFIXES + QUERIES["order_limit"])]
    assert ordered == ["frank", "erin", "dave"]
    ordered = [str(p).rsplit("/", 1)[1] for p, in view.query(PREFIXES + QUERIES["order_offset"])]
    assert ordered == ["carol", "dave"]


def test_pinned_term_identity(stores):
    """"cat", "cat"@en and "chat"@fr are three terms; 20 the integer is not
    "20" the string."""
    view, _ = stores
    alice = ["http://example.org/alice"]
    assert values(view, "SELECT ?p WHERE { ?p rdfs:label 'cat' }", "p") == alice
    assert values(view, "SELECT ?p WHERE { ?p rdfs:label 'cat'@en }", "p") == alice
    assert values(view, "SELECT ?p WHERE { ?p rdfs:label 'cat'@fr }", "p") == []
    # language tags are case-insensitive (RDF 1.1 Concepts, section 3.3)
    assert values(view, "SELECT ?p WHERE { ?p rdfs:label 'cat'@EN }", "p") == alice
    assert values(view, "SELECT ?p WHERE { ?p rdfs:label 'chat'@Fr }", "p") == alice
    assert values(view, "SELECT ?p WHERE { ?p ex:age 20 }", "p") == alice
    assert values(view, "SELECT ?p WHERE { ?p ex:age '20' }", "p") == []
    labels = sorted((str(l), l.language or "") for l, in view.query(
        PREFIXES + "SELECT ?l WHERE { ex:alice rdfs:label ?l }"))
    assert labels == [("cat", ""), ("cat", "en"), ("chat", "fr")]
    multiline = [str(l) for l, in view.query(PREFIXES + QUERIES["literal_escapes"])]
    assert multiline == ['he said "hi"\nbye \\ end']


def test_pinned_paths_through_blank_nodes(stores):
    view, _ = stores
    assert values(view, QUERIES["path_list"], "m") == ["de", "en", "fr"]
    cities = sorted((str(p).rsplit("/", 1)[1], str(c)) for p, c in view.query(PREFIXES + QUERIES["bnode_pattern"]))
    assert cities == [("alice", "Paris"), ("bob", "Berlin")]
    assert values(view, QUERIES["collection_syntax"], "p") == ["http://example.org/erin"]


# ---------------------------------------------------------------- known limits
#
# Things that are valid SPARQL and do not work. Each is pinned so that the day
# it starts working, or starts failing differently, a test says so.

def test_limit_graph_keyword_needs_named_graphs(stores):
    view, _ = stores
    with pytest.raises(Exception, match="requiring a dataset"):
        list(view.query("SELECT ?g ?s WHERE { GRAPH ?g { ?s ?p ?o } }"))


def test_limit_from_clause_is_ignored_on_a_single_graph(stores):
    """FROM names a dataset; a CogDB graph is one graph, and rdflib evaluates
    the query against it regardless."""
    view, _ = stores
    plain = canonical(view.query(PREFIXES + "SELECT ?x WHERE { ex:alice foaf:knows ?x }"))
    with_from = canonical(view.query(
        PREFIXES + "SELECT ?x FROM <http://example.org/other> WHERE { ex:alice foaf:knows ?x }"))
    assert with_from == plain


def test_limit_zero_or_more_path_repeats_the_start_on_a_cycle(stores):
    """p* must yield each reachable node once (SPARQL 1.1, section 9.3).
    rdflib 7.6.0 yields the start node twice when a cycle leads back to it,
    on any store. SELECT DISTINCT is the workaround."""
    view, reference = stores
    query = PREFIXES + "SELECT ?x WHERE { ex:alice foaf:knows* ?x }"
    for graph in (view, reference):
        reached = [str(x).rsplit("/", 1)[1] for x, in graph.query(query)]
        assert sorted(reached) == ["alice", "alice", "bob", "carol", "dave", "erin"]


def test_limit_join_with_an_aggregate_subquery_depends_on_its_position(stores):
    """Joining ?a against a subquery that computes ?a = MAX(age) must keep
    only the oldest person, wherever the subquery is written. rdflib 7.6.0
    gets this right when the subquery comes first, and returns every person
    when it comes last, on any store."""
    view, reference = stores
    subquery = "{ SELECT (MAX(?x) AS ?a) WHERE { ?q ex:age ?x } }"
    first = PREFIXES + "SELECT ?p WHERE { %s ?p ex:age ?a }" % subquery
    last = PREFIXES + "SELECT ?p WHERE { ?p ex:age ?a %s }" % subquery
    for graph in (view, reference):
        assert [str(p) for p, in graph.query(first)] == ["http://example.org/frank"]
        assert len(list(graph.query(last))) == len(PEOPLE)


def test_limit_negated_inverse_path_is_rejected_by_rdflib(stores):
    """!(^p) is valid SPARQL 1.1; rdflib 7.6.0 cannot evaluate it, on any store."""
    view, reference = stores
    query = PREFIXES + "SELECT ?o WHERE { ex:carol !(^foaf:knows) ?o }"
    for graph in (view, reference):
        with pytest.raises(Exception, match="NegatedPath"):
            list(graph.query(query))
