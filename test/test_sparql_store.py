"""
Tests for the parts of the SPARQL support that sit between rdflib and CogDB:
the term codec (cog.rdf_terms), and the store adapter's lifecycle, join
planner, query cache and error handling (cog.rdf_store).
"""
import logging
import random
import shutil
import subprocess
import sys
from unittest import mock

import pytest

rdflib = pytest.importorskip("rdflib", reason="SPARQL tests require rdflib")

from rdflib import BNode, Literal, URIRef
from rdflib.namespace import RDF, XSD

import cog.memory_view
import cog.rdf_store
from cog.config import CogConfig
from cog.database import hash_predicate
from cog.rdf_store import CogStore
from cog.rdf_terms import decode_term, encode_term, term_to_n3, to_term
from cog.torque import Graph

HOME = "/tmp/SparqlStoreTest"
EX = rdflib.Namespace("http://example.org/")
PREFIX = "PREFIX ex: <http://example.org/>\n"
MODES = pytest.mark.parametrize("memory_view", [True, False], ids=["memview", "disk"])


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def open_graph(name="g", memory_view=True):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None  # a leftover global from other test modules would override the path
    return Graph(name, config=config, use_memory_view=memory_view)


def count_lookups(view):
    """Wrap the store's triples() so each call is tallied by pattern shape."""
    calls = {}
    original = view.store.triples

    def counted(pattern, context=None):
        shape = "".join("?" if term is None else letter for term, letter in zip(pattern, "spo"))
        calls[shape] = calls.get(shape, 0) + 1
        return original(pattern, context)
    view.store.triples = counted
    return calls


# ================================================================ term codec

CANONICAL = [
    (URIRef("alice"), "alice"),
    (URIRef("http://example.org/a?b=1#c"), "http://example.org/a?b=1#c"),
    (URIRef("The Matrix"), "The Matrix"),
    (URIRef(""), ""),
    (BNode("b0"), "_:b0"),
    (Literal("chat"), '"chat"'),
    (Literal(""), '""'),
    (Literal("chat", lang="fr"), '"chat"@fr'),
    (Literal("x", lang="zh-hant-tw"), '"x"@zh-hant-tw'),
    (Literal(42), '"42"^^<http://www.w3.org/2001/XMLSchema#integer>'),
    (Literal(True), '"true"^^<http://www.w3.org/2001/XMLSchema#boolean>'),
    (Literal("x", datatype=XSD.string), '"x"^^<http://www.w3.org/2001/XMLSchema#string>'),
    (Literal('say "hi"'), '"say \\"hi\\""'),
    (Literal("back\\slash"), '"back\\\\slash"'),
    (Literal("two\nlines"), '"two\\nlines"'),
    (Literal("cr\rlf\n"), '"cr\\rlf\\n"'),
    (Literal('\n\\"'), '"\\n\\\\\\""'),
    (Literal("tab\there \u2028 \u65e5\u672c \U0001F600"), '"tab\there \u2028 \u65e5\u672c \U0001F600"'),
]


@pytest.mark.parametrize("term,stored", CANONICAL, ids=[repr(s) for _, s in CANONICAL])
def test_codec_canonical_forms(term, stored):
    assert encode_term(term) == stored
    back = decode_term(stored)
    assert back == term and type(back) is type(term)
    assert "\n" not in stored  # a stored literal is always one line


def test_codec_keeps_distinct_terms_distinct():
    terms = [Literal("chat"), Literal("chat", lang="fr"), Literal("chat", lang="en"), URIRef("chat"),
             Literal("chat", datatype=XSD.string), BNode("chat"), Literal('"chat"'), URIRef("_chat")]
    assert len({encode_term(t) for t in terms}) == len(terms)


def test_limit_an_iri_spelled_like_a_literal_or_blank_node_collides():
    """IRIs are stored bare, so an IRI whose text is itself a literal or a
    blank-node label is the same stored string as that term. No real IRI
    looks like this (RFC 3987 forbids '"', and "_:" is not a scheme)."""
    assert encode_term(URIRef('"chat"')) == encode_term(Literal("chat"))
    assert encode_term(URIRef("_:b0")) == encode_term(BNode("b0"))
    assert decode_term(encode_term(URIRef('"chat"'))) == Literal("chat")


# Strings that start like a literal but are not what encode_term() writes.
NOT_CANONICAL = ['"tab\\there"', '"\\u0041"', '"unterminated', '"a"b"', '"x"@', '"x"@not a tag', '"x"@EN', '"x"^^<',
                 '"x"^^http://no/brackets', '"raw\nnewline"', '"x"suffix', '"', "'single'", '"x"@en^^<http://dt>']


@pytest.mark.parametrize("stored", NOT_CANONICAL, ids=repr)
def test_codec_reads_anything_else_as_an_iri(stored):
    """A vertex id that merely starts with a quote stays a vertex id, and
    still maps back to exactly the string it came from."""
    term = decode_term(stored)
    assert type(term) is URIRef
    assert encode_term(term) == stored


def test_codec_keeps_the_lexical_form_as_stored():
    """rdflib would rewrite "01"^^xsd:integer to "1"; the stored string is the term."""
    stored = '"01"^^<http://www.w3.org/2001/XMLSchema#integer>'
    term = decode_term(stored)
    assert isinstance(term, Literal) and str(term) == "01" and term.datatype == XSD.integer
    assert encode_term(term) == stored
    assert encode_term(decode_term('"1990-05-17T10:00:00Z"^^<%s>' % XSD.dateTime)).startswith('"1990-05-17T10:00:00Z"')


@pytest.mark.filterwarnings("ignore:Parsing weird boolean")
def test_codec_round_trips_random_terms():
    """Every literal, however awkward its text, comes back as the same
    literal. (rdflib's own n3()/from_n3() pair loses about 1 in 1500 of these:
    a multi-line string containing a backslash-quote comes back as an IRI.)"""
    rnd = random.Random(7)
    alphabet = ['a', 'Z', '0', ' ', '"', "'", '\\', '\n', '\r', '\t', '\x00', '\x07', '\x7f', '\u00e9', '\u65e5',
                '\U0001F600', '<', '>', '{', '^', '@', '_', ':', '#', '/', '%', '\u2028', '\ufeff', '\\u0041', '\\n']
    datatypes = [XSD.string, XSD.integer, XSD.decimal, XSD.double, XSD.boolean, XSD.dateTime, XSD.anyURI,
                 RDF.XMLLiteral, URIRef("http://example.org/dt#custom")]
    languages = ["en", "fr", "en-US", "zh-Hant-TW", "x-private"]

    def text():
        return "".join(rnd.choice(alphabet) for _ in range(rnd.randint(0, 12)))

    def check(term):
        stored = encode_term(term)
        back = decode_term(stored)
        assert type(back) is type(term) and back == term, (term, stored, back)
        if isinstance(term, Literal):
            # the tag comes back in lower case, its form in the value space (RDF 1.1 Concepts, 3.3)
            language = term.language.lower() if term.language else term.language
            assert (str(back), back.language, back.datatype) == (str(term), language, term.datatype)

    for _ in range(3000):
        check(Literal(text()))
        check(Literal(text(), lang=rnd.choice(languages)))
        check(Literal(text(), datatype=rnd.choice(datatypes)))
        check(BNode("b" + str(rnd.randint(0, 10 ** 9))))
        iri = text()
        if not iri.startswith(('"', "_:")):
            check(URIRef(iri))
    for value in [0, -1, 2 ** 70, 1.5, float("inf"), float("-inf"), 1e300, True, False]:
        check(Literal(value))


def test_codec_rejects_things_that_are_not_terms():
    for bad in ["plain str", 42, None, rdflib.Variable("x")]:
        with pytest.raises(TypeError):
            encode_term(bad)
    with pytest.raises(TypeError):
        to_term(42)


def test_decoding_a_vertex_id_logs_nothing(caplog):
    """rdflib warns about every URIRef that is not a well-formed IRI; a graph
    of Torque ids would log one warning per vertex."""
    with caplog.at_level(logging.WARNING):
        for stored in ["The Matrix (1999)", '"not a literal', "has <angle> brackets"]:
            term = decode_term(stored)
            assert type(term) is URIRef and str(term) == stored
    assert caplog.records == []


def test_language_tags_are_stored_in_lower_case():
    """Language tags are case-insensitive and their value space is lower
    case (RDF 1.1 Concepts, section 3.3), so "x"@EN and "x"@en are one term
    and must be one stored string."""
    assert encode_term(Literal("x", lang="EN")) == encode_term(Literal("x", lang="en")) == '"x"@en'
    assert encode_term(Literal("colour", lang="en-GB")) == '"colour"@en-gb'
    back = decode_term('"colour"@en-gb')
    assert back == Literal("colour", lang="en-GB") and back.language == "en-gb"
    # A vertex id written by hand with an upper-case tag is not a string
    # encode_term() writes, so, like every other look-alike, it is an IRI.
    assert type(decode_term('"x"@EN')) is URIRef and encode_term(decode_term('"x"@EN')) == '"x"@EN'
    # A query argument given in N-Triples form names the literal, whatever
    # the case of its tag.
    assert to_term('"x"@EN') == Literal("x", lang="en") and encode_term(to_term('"x"@EN')) == '"x"@en'
    assert to_term('"colour"@en-GB').language == "en-gb"
    assert to_term('"x"@en') == Literal("x", lang="en")


# Vertex ids that look like a tagged literal and are not one: a tag rdflib
# rejects, or text with an escape the codec never writes.
TAGGED_LOOK_ALIKES = ['"Great product"@JohnDoe42', '"x"@EN-', '"tab\\there"@EN', '"x"@EN--ltr']


@pytest.mark.parametrize("vertex", TAGGED_LOOK_ALIKES, ids=repr)
def test_a_vertex_id_that_only_looks_like_a_tagged_literal_is_left_alone(vertex):
    term = to_term(vertex)
    assert type(term) is URIRef and encode_term(term) == vertex
    g = open_graph()
    g.put(vertex, "said by", "someone")
    found = g.sparql("SELECT ?o WHERE { ?s ?p ?o }", init_bindings={"s": vertex})["results"]["bindings"]
    assert [b["o"]["value"] for b in found] == ["someone"]
    g.close()


def test_to_term_and_term_to_n3():
    assert to_term("The Matrix") == URIRef("The Matrix")
    assert to_term('"chat"@fr') == Literal("chat", lang="fr")
    assert to_term("_:b1") == BNode("b1")
    literal = Literal(5)
    assert to_term(literal) is literal
    assert term_to_n3(URIRef("The Matrix")) == "<The Matrix>"  # rdflib's n3() raises for this
    assert term_to_n3(Literal("two\nlines")) == '"two\\nlines"'
    assert term_to_n3(BNode("b1")) == "_:b1"


# ================================================================ store behavior

@MODES
def test_torque_ids_that_are_not_iris(memory_view, caplog):
    g = open_graph(memory_view=memory_view)
    g.put("The Matrix", "directed by", "Lana Wachowski")
    g.put("The Matrix", "released", "1999")
    with caplog.at_level(logging.WARNING, logger="rdflib.term"):
        rows = g.sparql("SELECT ?s ?p ?o WHERE { ?s ?p ?o }")["results"]["bindings"]
        assert sorted((b["s"]["value"], b["p"]["value"], b["o"]["value"]) for b in rows) == [
            ("The Matrix", "directed by", "Lana Wachowski"), ("The Matrix", "released", "1999")]
        assert all(b[v]["type"] == "uri" for b in rows for v in "spo")
        bound = g.sparql("SELECT ?who WHERE { ?film ?by ?who }",
                         init_bindings={"film": "The Matrix", "by": "directed by"})
        assert [b["who"]["value"] for b in bound["results"]["bindings"]] == ["Lana Wachowski"]
        assert g.sparql("CONSTRUCT { ?o <year_of> ?s } WHERE { ?s <released> ?o }") == [
            ("<1999>", "<year_of>", "<The Matrix>")]
        assert sorted(g.sparql("CONSTRUCT WHERE { ?s ?p ?o }")) == [
            ("<The Matrix>", "<directed by>", "<Lana Wachowski>"), ("<The Matrix>", "<released>", "<1999>")]
        cast = g.sparql("SELECT ?s WHERE { ?s <released> ?y FILTER(<http://www.w3.org/2001/XMLSchema#integer>(STR(?y)) > 1990) }")
        assert [b["s"]["value"] for b in cast["results"]["bindings"]] == ["The Matrix"]
    assert caplog.records == []
    g.close()


@MODES
def test_predicate_names_are_resolved_without_moving_the_current_table(memory_view):
    g = open_graph(memory_view=memory_view)
    g.put("a", "knows", "b")
    g.put("a", "likes", "c")
    g.close()
    g = open_graph(memory_view=memory_view)
    g._predicate_reverse_lookup_cache.clear()  # as if another handle had added the predicates
    current = g.cog.current_table
    rows = sorted((str(p), str(o)) for p, o in g.rdf().query("SELECT ?p ?o WHERE { <a> ?p ?o }"))
    assert rows == [("knows", "b"), ("likes", "c")]
    assert g.cog.current_table is current
    g.put("a", "knows", "d")  # Torque is still positioned correctly
    assert sorted(r["id"] for r in g.v("a").out("knows").all()["result"]) == ["b", "d"]
    g.close()


@MODES
def test_len_counts_every_kind_of_record(memory_view):
    g = open_graph(memory_view=memory_view)
    g.put_batch([("a", "p", "b"), ("a", "p", "c"), ("a", "p", "d"), ("b", "q", "a")])
    g.put("x", "single", "y", update=True, create_new_edge=True)
    view = g.rdf()
    assert len(view) == 5 == len(list(view))
    g.delete("a", "p", "c")
    assert len(view) == 4
    g.close()
    g = open_graph(memory_view=memory_view)
    assert len(g.rdf()) == 4
    g.close()


def test_addn_inserts_in_batches(monkeypatch):
    monkeypatch.setattr(cog.rdf_store, "ADD_BATCH_SIZE", 7)
    g = open_graph()
    quads = ((URIRef("s%d" % i), URIRef("p"), Literal(i), None) for i in range(50))
    with mock.patch.object(g, "put_batch", wraps=g.put_batch) as put_batch:
        g.rdf().store.addN(quads)
    assert [len(call[0][0]) for call in put_batch.call_args_list] == [7] * 7 + [1]
    assert len(g.rdf()) == 50
    g.close()


@MODES
def test_load_rdf_formats(memory_view, tmp_path):
    turtle = tmp_path / "data.ttl"
    turtle.write_text('@prefix ex: <http://example.org/> . ex:a ex:p ex:b ; ex:n 5 ; ex:l "hi"@en .', encoding="utf-8")
    ntriples = tmp_path / "data.nt"
    ntriples.write_text('<http://example.org/c> <http://example.org/p> "two\\nlines" .\n', encoding="utf-8")
    g = open_graph(memory_view=memory_view)
    assert g.load_rdf(str(turtle)).load_rdf(str(ntriples), format="nt") is g
    assert len(g.rdf()) == 4
    assert sorted(r["id"] for r in g.v("http://example.org/a").out("http://example.org/p").all()["result"]) == [
        "http://example.org/b"]
    assert g.sparql(PREFIX + "SELECT ?o WHERE { ex:c ex:p ?o }")["results"]["bindings"][0]["o"]["value"] == "two\nlines"
    g.close()


@MODES
def test_a_language_tag_matches_whatever_its_case(memory_view):
    """One literal, however its tag is written when it is stored, matched,
    joined on or deleted."""
    g = open_graph(memory_view=memory_view)
    g.sparql_update(PREFIX + 'INSERT DATA { ex:doc1 ex:label "colour"@en-GB . ex:doc2 ex:label "colour"@EN-gb . '
                             'ex:doc3 ex:label "x"@EN , "x"@en }')
    assert len(g.rdf()) == 3  # doc3 has one label, written twice

    def subjects(query, **kwargs):
        return sorted(b["s"]["value"].rsplit("/", 1)[1] for b in g.sparql(PREFIX + query, **kwargs)["results"]["bindings"])

    for tag in ("en-GB", "en-gb", "EN-GB"):
        assert subjects('SELECT ?s WHERE { ?s ex:label "colour"@%s }' % tag) == ["doc1", "doc2"]
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l }', init_bindings={"l": '"colour"@En-Gb'}) == ["doc1", "doc2"]
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l }', init_bindings={"l": Literal("colour", lang="EN-GB")}) == [
        "doc1", "doc2"]
    assert subjects("SELECT ?s WHERE { ex:doc1 ex:label ?l . ?s ex:label ?l FILTER(?s != ex:doc1) }") == ["doc2"]
    labels = g.sparql(PREFIX + "SELECT ?l WHERE { ex:doc1 ex:label ?l }")["results"]["bindings"]
    assert [(b["l"]["value"], b["l"]["xml:lang"]) for b in labels] == [("colour", "en-gb")]
    assert g.sparql(PREFIX + 'ASK { ex:doc3 ex:label "x"@En }')["boolean"] is True
    # LANG() gives the stored tag, which is lower case: an exact comparison
    # needs a lower-case string, and langMatches() takes either.
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l FILTER(LANG(?l) = "en-gb") }') == ["doc1", "doc2"]
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l FILTER(LANG(?l) = "en-GB") }') == []
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l FILTER(langMatches(LANG(?l), "en-GB")) }') == ["doc1", "doc2"]
    assert subjects('SELECT ?s WHERE { ?s ex:label ?l FILTER(langMatches(LANG(?l), "EN")) }') == ["doc1", "doc2", "doc3"]
    g.sparql_update(PREFIX + 'DELETE DATA { ex:doc1 ex:label "colour"@EN-GB }')
    assert subjects('SELECT ?s WHERE { ?s ex:label "colour"@en-gb }') == ["doc2"]
    g.rdf().remove((EX.doc2, EX.label, Literal("colour", lang="En-gB")))
    assert subjects('SELECT ?s WHERE { ?s ex:label "colour"@en-gb }') == []
    g.close()


NAMED_GRAPH_DOCUMENTS = {
    "data.nq": '<http://example.org/a> <http://example.org/p> <http://example.org/b> <http://example.org/g1> .\n'
               '<http://example.org/c> <http://example.org/p> <http://example.org/d> .\n',
    "data.trig": '@prefix ex: <http://example.org/> . ex:g1 { ex:a ex:p ex:b . } ex:c ex:p ex:d .',
    "data.jsonld": '{"@id": "http://example.org/g1", "@graph": [{"@id": "http://example.org/a", '
                   '"http://example.org/p": {"@id": "http://example.org/b"}}]}',
}


# rdflib 7.6.0's own quad parsers warn about their use of deprecated rdflib classes.
QUAD_PARSERS = pytest.mark.filterwarnings("ignore:Dataset.default_context is deprecated",
                                          "ignore:ConjunctiveGraph is deprecated")


@MODES
@QUAD_PARSERS
@pytest.mark.parametrize("name", sorted(NAMED_GRAPH_DOCUMENTS))
def test_load_rdf_refuses_a_document_with_named_graphs(memory_view, name, tmp_path):
    """A CogDB graph is one RDF graph. A statement in a named graph cannot be
    kept as such, and loading only the rest would drop it without a word, so
    the document is refused whole and nothing is written."""
    document = tmp_path / name
    document.write_text(NAMED_GRAPH_DOCUMENTS[name], encoding="utf-8")
    g = open_graph(memory_view=memory_view)
    g.put("x", "y", "z")
    with pytest.raises(ValueError, match="named graph") as refused:
        g.load_rdf(str(document))
    assert "http://example.org/g1" in str(refused.value)
    assert g.triples() == [("x", "y", "z")]
    g.close()


@QUAD_PARSERS
def test_the_advice_in_the_refusal_loads_every_graph_of_the_document(tmp_path):
    document = tmp_path / "data.nq"
    document.write_text(NAMED_GRAPH_DOCUMENTS["data.nq"], encoding="utf-8")
    g = open_graph()
    with pytest.raises(ValueError) as refused:
        g.load_rdf(str(document))
    assert "rg.addN((s, p, o, rg) for s, p, o, _ in ds.quads())" in str(refused.value)
    ds = rdflib.Dataset()
    ds.parse(str(document))
    rg = g.rdf()
    rg.addN((s, p, o, rg) for s, p, o, _ in ds.quads())
    assert sorted(g.triples()) == [("http://example.org/a", "http://example.org/p", "http://example.org/b"),
                                   ("http://example.org/c", "http://example.org/p", "http://example.org/d")]
    g.close()


@QUAD_PARSERS
def test_limit_load_rdf_refuses_every_trix_document(tmp_path):
    """rdflib 7.6.0 gives every graph of a TriX document a name, a blank
    node when the document gives none, so a TriX document that only has a
    default graph cannot be told from one with a named graph."""
    document = tmp_path / "data.trix"
    document.write_text('<TriX xmlns="http://www.w3.org/2004/03/trix/trix-1/"><graph><triple>'
                        '<uri>http://example.org/a</uri><uri>http://example.org/p</uri><uri>http://example.org/b</uri>'
                        '</triple></graph></TriX>', encoding="utf-8")
    g = open_graph()
    with pytest.raises(ValueError, match="named graph"):
        g.load_rdf(str(document))
    assert g.triples() == []
    g.close()


@QUAD_PARSERS
def test_load_rdf_takes_a_quad_format_that_only_uses_the_default_graph(tmp_path):
    quads = tmp_path / "plain.nq"
    quads.write_text('<http://example.org/a> <http://example.org/p> <http://example.org/b> .\n'
                     '<http://example.org/c> <http://example.org/p> "d"@EN .\n', encoding="utf-8")
    jsonld = tmp_path / "plain.jsonld"
    jsonld.write_text('{"@id": "http://example.org/e", "http://example.org/p": {"@id": "http://example.org/f"}}',
                      encoding="utf-8")
    g = open_graph()
    g.load_rdf(str(quads)).load_rdf(str(jsonld))
    assert sorted(g.triples()) == [
        ("http://example.org/a", "http://example.org/p", "http://example.org/b"),
        ("http://example.org/c", "http://example.org/p", '"d"@en'),
        ("http://example.org/e", "http://example.org/p", "http://example.org/f")]
    g.close()


def test_a_view_does_not_follow_use_to_another_graph():
    g = open_graph("one")
    g.put("a", "p", "b")
    view = g.rdf()
    g.use("two")
    g.put("x", "q", "y")
    with pytest.raises(RuntimeError, match="created for graph 'one'"):
        list(view)
    with pytest.raises(RuntimeError, match="created for graph 'one'"):
        view.add((URIRef("m"), URIRef("n"), URIRef("o")))
    assert g.triples() == [("x", "q", "y")]  # nothing leaked into the wrong graph
    assert g.rdf() is not view
    assert g.sparql("SELECT ?s WHERE { ?s ?p ?o }")["results"]["bindings"][0]["s"]["value"] == "x"
    g.use("one")
    assert sorted(view) == [(URIRef("a"), URIRef("p"), URIRef("b"))]  # valid again on its own graph
    g.close()


def test_cloud_graphs_are_refused():
    g = open_graph()
    g._cloud = True
    try:
        with pytest.raises(NotImplementedError):
            g.rdf()
        with pytest.raises(NotImplementedError):
            CogStore(g)
    finally:
        g._cloud = False
        g.close()


def test_a_store_opened_by_name_closes_its_graph():
    shutil.rmtree("/tmp/cog_home/sparql_store_owned", ignore_errors=True)
    store = CogStore()
    store.open("sparql_store_owned", create=True)
    try:
        view = rdflib.Graph(store=store)
        view.add((URIRef("a"), URIRef("p"), URIRef("b")))
        owned = store.cog_graph
        with mock.patch.object(owned, "close", wraps=owned.close) as close:
            view.close()
        assert close.call_count == 1 and store.cog_graph is None
        with pytest.raises(RuntimeError, match="not attached"):
            list(view)
    finally:
        shutil.rmtree("/tmp/cog_home/sparql_store_owned", ignore_errors=True)


# ------------------------------------------------- open(): create and paths
#
# rdflib.Graph(store="cogdb").open(location, create=...) is how an rdflib
# program reaches a store. create is False unless it is passed: a graph
# that is not there is then not created. The location is a graph name, in
# CogDB's default home, or the path of a graph's directory.

def default_home_dir(name):
    return CogConfig(COG_HOME="cog_home").cog_data_dir(name)


def test_open_does_not_create_a_graph_unless_asked():
    import os
    from rdflib.store import NO_STORE, VALID_STORE
    name = "sparql_store_create_flag"
    shutil.rmtree(default_home_dir(name), ignore_errors=True)
    try:
        view = rdflib.Graph(store=CogStore())
        assert view.open(name) == NO_STORE
        assert view.open(name, create=False) == NO_STORE
        assert not os.path.exists(default_home_dir(name))
        with pytest.raises(RuntimeError, match="not attached"):
            view.add((URIRef("a"), URIRef("p"), URIRef("b")))
        assert CogStore(name).cog_graph is None           # the constructor opens with create=False
        assert not os.path.exists(default_home_dir(name))

        assert view.open(name, create=True) == VALID_STORE
        view.add((URIRef("a"), URIRef("p"), URIRef("b")))
        view.close()
        assert os.path.isdir(default_home_dir(name))

        again = rdflib.Graph(store=CogStore())
        assert again.open(name) == VALID_STORE            # it exists now
        assert list(again) == [(URIRef("a"), URIRef("p"), URIRef("b"))]
        again.close()
        store = CogStore(name)                             # and so does the constructor
        assert list(rdflib.Graph(store=store)) == [(URIRef("a"), URIRef("p"), URIRef("b"))]
        store.close()
        assert rdflib.Graph(store=CogStore()).open(name, create=True) == VALID_STORE  # create on one that exists
    finally:
        shutil.rmtree(default_home_dir(name), ignore_errors=True)


def test_open_on_a_graph_that_is_not_there_keeps_the_open_one():
    from rdflib.store import NO_STORE
    names = ["sparql_store_kept", "sparql_store_never_made"]
    for name in names:
        shutil.rmtree(default_home_dir(name), ignore_errors=True)
    store = CogStore()
    try:
        store.open(names[0], create=True)
        view = rdflib.Graph(store=store)
        view.add((URIRef("a"), URIRef("p"), URIRef("b")))
        kept = store.cog_graph
        assert store.open(names[1]) == NO_STORE
        assert store.cog_graph is kept
        assert list(view) == [(URIRef("a"), URIRef("p"), URIRef("b"))]
    finally:
        store.close()
        for name in names:
            shutil.rmtree(default_home_dir(name), ignore_errors=True)


@pytest.mark.parametrize("spelling", ["str", "trailing-slash", "pathlib", "relative"])
def test_open_takes_the_path_of_a_graph_directory(spelling, monkeypatch):
    """/…/kb/people is the graph "people" in the CogDB home /…/kb: the same
    graph Graph("people", cog_home="kb", cog_path_prefix="/…") opens."""
    import os
    import pathlib
    from rdflib.store import NO_STORE, VALID_STORE
    directory = os.path.join(HOME, "kb", "people")
    if spelling == "relative":
        os.makedirs(HOME)
        monkeypatch.chdir(HOME)
    location = {"str": directory, "trailing-slash": directory + os.sep,
                "pathlib": pathlib.Path(directory), "relative": os.path.join("kb", "people")}[spelling]
    elsewhere = default_home_dir("people")
    there_before = os.path.exists(elsewhere)

    view = rdflib.Graph(store=CogStore())
    assert view.open(location) == NO_STORE
    assert not os.path.exists(os.path.join(HOME, "kb"))
    assert view.open(location, create=True) == VALID_STORE
    view.add((EX.alice, EX.knows, EX.bob))
    view.update("INSERT DATA { <http://example.org/bob> <http://example.org/knows> <http://example.org/carol> }")
    view.close()
    assert any("-store-" in name for name in os.listdir(directory))
    assert os.path.exists(elsewhere) == there_before     # nothing went to the default home

    config = CogConfig(COG_HOME="kb", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    g = Graph("people", config=config)
    assert sorted(g.triples()) == [
        ("http://example.org/alice", "http://example.org/knows", "http://example.org/bob"),
        ("http://example.org/bob", "http://example.org/knows", "http://example.org/carol")]
    g.put("http://example.org/carol", "http://example.org/knows", "http://example.org/dave")
    g.close()

    again = rdflib.Graph(store=CogStore())
    assert again.open(location) == VALID_STORE
    assert len(again) == 3
    assert (EX.carol, EX.knows, EX.dave) in again
    again.close()
    # a directory that is not a graph of a CogDB home is not opened, and not made into one
    os.makedirs(os.path.join(HOME, "plain", "folder"))
    assert rdflib.Graph(store=CogStore()).open(os.path.join(HOME, "plain", "folder")) == NO_STORE
    assert os.listdir(os.path.join(HOME, "plain")) == ["folder"]


def test_a_store_given_a_graph_leaves_it_open():
    g = open_graph()
    view = g.rdf()
    view.add((URIRef("a"), URIRef("p"), URIRef("b")))
    view.close()
    assert g.triples() == [("a", "p", "b")]  # still usable
    g.close()


def test_a_view_of_a_graph_refuses_to_open_another_graph():
    """The store behind g.rdf() belongs to g. Opened on another graph, it
    would leave g.sparql() reading and writing a different graph than g's
    Torque calls, without a word."""
    import os
    other = "/tmp/cog_home/sparql_view_must_not_open_this"
    shutil.rmtree(other, ignore_errors=True)
    g = open_graph()
    g.put("alice", "follows", "bob")
    view = g.rdf()
    with pytest.raises(RuntimeError, match="view of the Graph"):
        view.open("sparql_view_must_not_open_this")
    assert not os.path.exists(other)
    assert g.rdf() is view
    assert len(g.sparql("SELECT * WHERE { ?s ?p ?o }")["results"]["bindings"]) == 1
    g.sparql_update("INSERT DATA { <alice> <follows> <carol> }")
    assert sorted(r["id"] for r in g.v("alice").out("follows").all()["result"]) == ["bob", "carol"]
    view.close()  # closing the view leaves the graph, and its SPARQL, as they are
    assert g.sparql("ASK { <alice> <follows> <carol> }")["boolean"] is True
    g.close()


def test_a_store_opened_by_name_closes_its_graph_before_opening_another():
    names = ["sparql_store_first", "sparql_store_second"]
    for name in names:
        shutil.rmtree("/tmp/cog_home/" + name, ignore_errors=True)
    store = CogStore()
    store.open(names[0], create=True)
    try:
        first = store.cog_graph
        with mock.patch.object(first, "close", wraps=first.close) as close:
            store.open(names[1], create=True)
        assert close.call_count == 1
        assert store.cog_graph is not first and store.cog_graph.graph_name == names[1]
        store.close()
    finally:
        for name in names:
            shutil.rmtree("/tmp/cog_home/" + name, ignore_errors=True)


def test_a_typeerror_in_the_store_is_not_an_empty_result():
    """list(result) calls len(result) first, and CPython treats a TypeError
    from __len__ as 'no length'. A TypeError raised while matching would
    vanish and the query would return nothing."""
    g = open_graph()
    g.put("a", "p", "b")
    view = g.rdf()

    def broken(self, *pattern):
        raise TypeError("unsupported operand")
        yield
    with mock.patch.object(CogStore, "_match", broken):
        with pytest.raises(RuntimeError, match="CogStore failed to match"):
            list(view.query("SELECT ?o WHERE { <a> <p> ?o }"))
        with pytest.raises(RuntimeError, match="CogStore failed to match"):
            g.sparql("SELECT ?o WHERE { <a> <p> ?o }")
        with pytest.raises(RuntimeError, match="CogStore failed to match"):
            list(view.triples((None, None, None)))
    assert len(list(view.query("SELECT ?o WHERE { <a> <p> ?o }"))) == 1
    g.close()


def test_an_unbound_predicate_does_not_build_memory_views():
    """<s> ?p ?o asks every predicate table about one vertex. Building a
    memory view per table for that sweeps each table's whole index."""
    g = open_graph()
    g.put_batch([("s", "p%d" % i, "o%d" % i) for i in range(40)])
    g.close()
    g = open_graph()
    rows = list(g.rdf().query("SELECT ?p ?o WHERE { <s> ?p ?o }"))
    assert len(rows) == 40 and g._mg == {}
    assert len(list(g.rdf().query("SELECT ?s ?p WHERE { ?s ?p <o7> }"))) == 1 and g._mg == {}
    assert len(list(g.rdf().query("SELECT ?o WHERE { <s> <p3> ?o }"))) == 1
    assert len(g._mg) == 1  # a named predicate gets its view, as in Torque
    g.close()


def test_repeated_scans_are_served_by_the_memory_view():
    g = open_graph()
    g.put_batch([("s%d" % i, "p%d" % (i % 5), "o%d" % i) for i in range(50)])
    g.close()
    g = open_graph()
    view = g.rdf()
    assert len(view) == 50
    with mock.patch.object(g.cog, "get_table", side_effect=AssertionError("disk scan")):
        assert len(view) == 50
        assert len(list(view.triples((None, URIRef("p1"), None)))) == 10
    g.put("new", "p1", "edge")
    g.delete("s1", "p1", "o1")
    assert len(view) == 50 and len(list(view.triples((None, URIRef("p1"), None)))) == 10
    assert (URIRef("new"), URIRef("p1"), URIRef("edge")) in set(view)
    g.close()


def test_scans_see_rows_added_by_the_file_loaders(tmp_path):
    """load_csv() and load_triples() write to disk without going through the
    memory view that an earlier scan is being served from."""
    g = open_graph()
    g.put("a", "name", "Alpha")
    names = "SELECT (COUNT(*) AS ?n) WHERE { ?s <name> ?o }"
    count = lambda: int(g.sparql(names)["results"]["bindings"][0]["n"]["value"])
    assert count() == 1
    people = tmp_path / "people.csv"
    people.write_text("id,name\n1,Alice\n2,Bob\n", encoding="utf-8")
    g.load_csv(str(people), "id")
    assert count() == 3
    more = tmp_path / "more.nt"
    more.write_text("c name Carol .\nd name Dan .\n", encoding="utf-8")
    g.load_triples(str(more))
    assert count() == 5
    assert len(g.rdf()) == 7  # the CSV loader also stores each row's id column
    g.close()


def test_a_scan_does_not_load_a_large_table_into_memory(monkeypatch):
    """A table bigger than one memory-view page is scanned from disk; only a
    table the view already holds whole is served from it."""
    monkeypatch.setattr(cog.memory_view, "DEFAULT_PAGE_SIZE", 10)
    g = open_graph()
    g.put_batch([("s%d" % i, "p", "o%d" % i) for i in range(100)])
    g.close()
    g = open_graph()
    view = g.rdf()
    assert len(view) == 100
    assert len(list(view.triples((None, URIRef("p"), None)))) == 100
    loaded = g._get_mg(hash_predicate("p"))
    assert not loaded.fully_loaded and len(loaded._out) + len(loaded._in) <= 10
    g.close()


# ================================================================ query cache

def test_a_query_string_is_parsed_once():
    g = open_graph()
    g.put("a", "p", "b")
    from rdflib.plugins import sparql
    with mock.patch.object(sparql, "prepareQuery", wraps=sparql.prepareQuery) as prepare:
        for _ in range(5):
            assert g.sparql("SELECT ?o WHERE { <a> <p> ?o }")["results"]["bindings"][0]["o"]["value"] == "b"
        assert prepare.call_count == 1
        g.sparql("SELECT ?o WHERE { <a> <p> ?o } LIMIT 1")
        assert prepare.call_count == 2
        list(g.rdf().query("SELECT ?o WHERE { <a> <p> ?o }"))  # the rdflib view shares the cache
        assert prepare.call_count == 2
    g.close()


def test_a_cached_query_sees_new_data_and_new_bindings():
    g = open_graph()
    g.put("a", "p", "b")
    query = "SELECT ?o WHERE { ?s <p> ?o }"
    ask = lambda s: sorted(b["o"]["value"] for b in g.sparql(query, init_bindings={"s": s})["results"]["bindings"])
    assert ask("a") == ["b"] and ask("z") == []
    g.put("a", "p", "c")
    g.put("z", "p", "y")
    assert ask("a") == ["b", "c"] and ask("z") == ["y"]
    g.sparql_update("DELETE WHERE { <a> <p> <b> }")
    assert ask("a") == ["c"]
    g.close()


def test_the_same_text_with_other_prefixes_is_another_query():
    g = open_graph()
    g.put("http://one/a", "http://one/p", "x")
    g.put("http://two/a", "http://two/p", "y")
    query = "SELECT ?o WHERE { n:a n:p ?o }"
    one = g.sparql(query, init_ns={"n": "http://one/"})["results"]["bindings"]
    two = g.sparql(query, init_ns={"n": "http://two/"})["results"]["bindings"]
    assert (one[0]["o"]["value"], two[0]["o"]["value"]) == ("x", "y")
    g.close()


def test_the_cache_is_bounded(monkeypatch):
    monkeypatch.setattr(cog.rdf_store, "QUERY_CACHE_SIZE", 3)
    g = open_graph()
    g.put("a", "p", "b")
    for i in range(10):
        g.sparql("SELECT ?o WHERE { <a> <p> ?o } LIMIT %d" % (i + 1))
    store = g.rdf().store
    assert len(store._queries) == 3
    assert [key[0].rsplit(" ", 1)[1] for key in store._queries] == ["8", "9", "10"]  # the most recent three
    g.close()


# ================================================================ threads

COLD_PROCESS = r"""
import shutil, sys, threading
from cog.config import CogConfig
from cog.torque import Graph
import cog.rdf_store

home = sys.argv[1]
cog.rdf_store.QUERY_CACHE_SIZE = 4

def open_graph(name):
    config = CogConfig(COG_HOME=name, COG_PATH_PREFIX=home)
    config.CUSTOM_COG_DB_PATH = None
    g = Graph("g", config=config)
    g.put_batch([("p%d" % i, "knows", "p%d" % (i + 1)) for i in range(40)])
    g.put_batch([("p%d" % i, "city", "c%d" % (i % 4)) for i in range(40)])
    return g

# Each thread's first query uses different grammar rules, and nothing has
# been parsed in this process yet.
SHAPES = [
    "SELECT ?o WHERE { <p%d> <knows> ?o }",
    "SELECT ?o WHERE { <p%d> <knows>+ ?o } ORDER BY ?o LIMIT 3",
    "SELECT (COUNT(?o) AS ?n) WHERE { <p%d> <knows> ?o } GROUP BY ?o HAVING (COUNT(?o) > 0)",
    "SELECT ?o ?c WHERE { <p%d> <knows> ?o OPTIONAL { ?o <city> ?c } FILTER(?o != <p0>) }",
    "ASK { <p%d> <knows> ?o . ?o <city> ?c }",
    "CONSTRUCT { ?o <knownBy> <p%d> } WHERE { <p%d> <knows> ?o }",
    "SELECT ?o WHERE { { <p%d> <knows> ?o } UNION { ?o <knows> <p%d> } MINUS { ?o <city> <c9> } }",
    "SELECT ?x WHERE { VALUES ?s { <p%d> } ?s <knows> ?o BIND(STR(?o) AS ?x) }",
]
errors = []

def own_graph(i):  # one graph per thread, as when a server runs different graphs' queries in parallel
    try:
        g = open_graph("own%d" % i)
        shape = SHAPES[i]
        for n in range(1, 30):
            g.sparql(shape.replace("%d", str(n)))
        g.sparql_update("INSERT DATA { <new%d> <knows> <p1> } ; DELETE WHERE { <p3> <city> ?c }" % i)
        assert ("new%d" % i, "knows", "p1") in g.triples()
        g.close()
    except Exception as error:
        errors.append("%s: %s" % (type(error).__name__, error))

def shared_graph(seed):  # many threads, one store: only reads, and more query strings than the cache holds
    try:
        for n in range(1, 400):
            k = (n * (seed + 3)) % 12 + 1
            rows = shared.sparql("SELECT ?o WHERE { <p%d> <knows> ?o } LIMIT %d" % (k, k))["results"]["bindings"]
            assert [b["o"]["value"] for b in rows] == ["p%d" % (k + 1)], rows
    except Exception as error:
        errors.append("%s: %s" % (type(error).__name__, error))

threads = [threading.Thread(target=own_graph, args=(i,)) for i in range(8)]
[t.start() for t in threads]; [t.join() for t in threads]
shared = open_graph("shared")
threads = [threading.Thread(target=shared_graph, args=(i,)) for i in range(8)]
[t.start() for t in threads]; [t.join() for t in threads]
shared.close()
shutil.rmtree(home, ignore_errors=True)
print("errors:", errors)
sys.exit(1 if errors else 0)
"""


def test_queries_from_several_threads_in_a_fresh_process():
    """rdflib's SPARQL parser breaks, for the rest of the process, if two
    threads use a grammar rule for the first time together. A fresh
    interpreter is needed to see that, so this runs in a child process."""
    import os
    repo = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = dict(os.environ, PYTHONPATH=repo + os.pathsep + os.environ.get("PYTHONPATH", ""))
    child = subprocess.run([sys.executable, "-c", COLD_PROCESS, HOME + "/threads"],
                           capture_output=True, text=True, timeout=120, env=env)
    assert child.returncode == 0, child.stdout[-2000:] + child.stderr[-2000:]


# ================================================================ join planner

def company_graph(memory_view=True, people=300, companies=15):
    g = open_graph(memory_view=memory_view)
    triples = []
    for i in range(people):
        p = EX["p%d" % i]
        triples += [(p, RDF.type, EX.Person), (p, EX.worksAt, EX["c%d" % (i % companies)]),
                    (p, EX.city, EX["city%d" % (i % 10)]), (p, EX.knows, EX["p%d" % ((i + 1) % people)]),
                    (p, EX.email, Literal("p%d@example.org" % i))]
        if i % 3 == 0:
            triples.append((p, EX.knows, EX.p0))
    for c in range(companies):
        triples += [(EX["c%d" % c], RDF.type, EX.Company), (EX["c%d" % c], EX.locatedIn, EX["city%d" % (c % 10)])]
    reference = rdflib.Graph()
    for t in triples:
        reference.add(t)
    g.rdf().store.addN((s, p, o, None) for s, p, o in triples)
    return g, reference


def rows(graph, query, **kwargs):
    return sorted(tuple(map(str, row)) for row in graph.query(PREFIX + query, **kwargs))


PLANNED = [
    # (query, most store lookups a sane plan needs). On company_graph() the
    # planner uses 316, 21, 41 and 3; rdflib's own order uses 4516, 102, 631
    # and 3.
    ("SELECT ?p ?c WHERE { ?p a ex:Person . ?c a ex:Company . ?p ex:worksAt ?c }", 320),
    ("SELECT ?s WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 }", 25),
    ("SELECT ?p ?q WHERE { ?p ex:city ex:city3 . ?q ex:worksAt ex:c1 . ?p ex:knows ?q }", 80),
    ("SELECT ?p WHERE { ?p a ex:Person . ?p ex:email 'p77@example.org' . ?p ex:worksAt ?c }", 5),
]


@MODES
@pytest.mark.parametrize("query,budget", PLANNED, ids=["typed-join", "hub-vs-rare", "two-anchors", "rare-literal"])
def test_joins_are_ordered_by_fanout(memory_view, query, budget):
    g, reference = company_graph(memory_view)
    view = g.rdf()
    expected = rows(reference, query)
    calls = count_lookups(view)
    assert rows(view, query) == expected
    assert sum(calls.values()) <= budget, calls
    g.close()


def test_a_pattern_that_cannot_match_is_settled_first():
    g, reference = company_graph()
    view = g.rdf()
    calls = count_lookups(view)
    query = "SELECT ?p WHERE { ?p a ex:Person . ?p ex:worksAt ?c . ?c ex:noSuchPredicate ?x }"
    assert rows(view, query) == rows(reference, query) == []
    assert sum(calls.values()) == 1, calls
    g.close()


def test_initial_bindings_anchor_the_plan():
    g, reference = company_graph()
    view = g.rdf()
    calls = count_lookups(view)
    query = "SELECT ?p WHERE { ?p a ex:Person . ?p ex:worksAt ?c }"
    bindings = {"c": EX.c3}
    assert rows(view, query, initBindings=bindings) == rows(reference, query, initBindings=bindings)
    assert sum(calls.values()) <= 25, calls
    g.close()


def test_a_group_evaluated_once_per_row_is_planned_once():
    g, reference = company_graph()
    query = "SELECT ?p ?c ?city WHERE { ?p a ex:Person OPTIONAL { ?p ex:worksAt ?c . ?c ex:locatedIn ?city } }"
    with mock.patch.object(CogStore, "_join_order", autospec=True, side_effect=CogStore._join_order) as plan:
        assert rows(g.rdf(), query) == rows(reference, query)
    assert plan.call_count == 1  # 300 outer rows, one plan for the optional group
    g.close()


def test_plans_are_not_kept_between_queries():
    """Fan-outs change with the data, so the next run of a query plans again."""
    g, _ = company_graph()
    view = g.rdf()
    query = PREFIX + "SELECT ?s WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 }"
    with mock.patch.object(CogStore, "_join_order", autospec=True, side_effect=CogStore._join_order) as plan:
        first = sorted(view.query(query))
        g.put_batch([("http://example.org/p%d" % i, "http://example.org/worksAt", "http://example.org/c3")
                     for i in range(0, 300, 3)])
        second = sorted(view.query(query))
    assert plan.call_count == 2
    assert len(first) == 20 and len(second) == 100
    g.close()


def test_the_planner_leaves_other_stores_alone():
    g, reference = company_graph()
    query = "SELECT ?p ?c WHERE { ?p a ex:Person . ?c a ex:Company . ?p ex:worksAt ?c }"
    list(g.rdf().query(PREFIX + query))  # registers the hook
    from rdflib.plugins.sparql import CUSTOM_EVALS
    assert list(CUSTOM_EVALS).count("cogdb.join_order") == 1
    with mock.patch.object(CogStore, "_join_order", side_effect=AssertionError("planned a foreign store")):
        assert len(rows(reference, query)) == 300
    g.close()


def test_a_planning_failure_falls_back_to_rdflibs_order(caplog):
    g, reference = company_graph()
    query = "SELECT ?s WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 }"
    with mock.patch.object(CogStore, "_join_order", side_effect=ValueError("planner bug")):
        with caplog.at_level(logging.WARNING, logger="cog.rdf_store"):
            assert rows(g.rdf(), query) == rows(reference, query)
    assert any("join planning failed" in record.message for record in caplog.records)
    g.close()


# A join is a join of solution sets, so its result does not depend on the
# order the patterns are evaluated in (SPARQL 1.1, section 18.5), and a path
# with a variable at both ends ranges over the nodes of the graph only
# (section 18.4: ZeroLengthPath). rdflib 7.6.0 evaluates a path whose end is
# already bound differently from one evaluated on its own and joined
# afterwards, so moving a path changes the answer. Expected rows below are
# worked out by hand from the data.
PATH_GROUPS = [
    # p* reaches a and b from a; the cycle back to a must not repeat it
    ("zero-or-more over a cycle",
     [("s", "q", "a"), ("a", "p", "b"), ("b", "p", "a"), ("a", "r", "t1"), ("b", "r", "t2")],
     "SELECT ?x ?y WHERE { ?s <q> ?x . ?x <p>* ?y . ?y <r> ?z }",
     [("a", "a"), ("a", "b")]),
    ("zero-or-more over a cycle, counted",
     [("s", "q", "a"), ("a", "p", "b"), ("b", "p", "a"), ("a", "r", "t1"), ("b", "r", "t2")],
     "SELECT (COUNT(*) AS ?n) WHERE { ?s <q> ?x . ?x <p>* ?y . ?y <r> ?z }",
     [("2",)]),
    # nothing has a q edge into the empty literal
    ("one-or-more into the empty literal",
     [("a", "label", '""'), ("x", "q", "y"), ("x", "r", "w")],
     "SELECT ?s ?o ?x WHERE { ?s <label> ?o . ?x <q>+ ?o . ?x <r> ?z }",
     []),
    # the predicate p0 is not a subject or object anywhere, so it is not a node
    ("zero-or-more from a term that is not a node",
     [("a", "p0", "b"), ("b", "r", "t")],
     "SELECT ?s ?pred ?c WHERE { ?s ?pred ?d . ?pred <p0>* ?c . ?d <r> ?b }",
     []),
]


@MODES
@pytest.mark.parametrize("data,query,expected", [case[1:] for case in PATH_GROUPS], ids=[case[0] for case in PATH_GROUPS])
def test_a_group_with_a_property_path_gives_the_same_rows_in_any_order(memory_view, data, query, expected):
    g = open_graph(memory_view=memory_view)
    g.put_batch(data)
    assert sorted(tuple(map(str, row)) for row in g.rdf().query(query)) == expected
    g.close()


@pytest.mark.parametrize("path", ["ex:knows+", "ex:knows*", "ex:knows?", "!ex:worksAt", "^ex:knows+",
                                  "ex:knows/ex:knows*", "(ex:knows|ex:worksAt)+"])
def test_a_group_with_a_transitive_or_negated_path_is_not_reordered(path):
    g, reference = company_graph(people=60, companies=6)
    query = "SELECT ?p ?q WHERE { ?p ex:worksAt ex:c3 . ?p %s ?q . ?q ex:city ex:city3 }" % path
    with mock.patch.object(CogStore, "_join_order", autospec=True, side_effect=CogStore._join_order) as plan:
        assert rows(g.rdf(), query) == rows(reference, query)
        assert plan.call_count == 0
        # and a group without one is still planned
        rows(g.rdf(), "SELECT ?s WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 }")
        assert plan.call_count == 1
    g.close()


# An inverse, sequence or alternative path over plain predicates matches the
# same pairs whichever end is bound, so its group is ordered like any other.
# On company_graph() rdflib's own order evaluates the first query's path
# once for each of the 300 x 15 pairs of the two class patterns.
FIXED_LENGTH_PATHS = [
    ("SELECT ?p ?c WHERE { ?p a ex:Person . ?c a ex:Company . ?p ex:knows/ex:worksAt ?c }", 2000),
    ("SELECT ?p ?c WHERE { ?p a ex:Person . ?c a ex:Company . ?c ^ex:worksAt ?p }", 700),
    ("SELECT ?s ?x WHERE { ?s ex:knows ex:p0 . ?s ex:worksAt ex:c3 . ?s ex:worksAt|ex:city ?x }", 100),
]


@MODES
@pytest.mark.parametrize("query,budget", FIXED_LENGTH_PATHS, ids=["sequence", "inverse", "alternative"])
def test_a_group_with_a_fixed_length_path_is_planned(memory_view, query, budget):
    g, reference = company_graph(memory_view)
    view = g.rdf()
    expected = rows(reference, query)
    calls = count_lookups(view)
    with mock.patch.object(CogStore, "_join_order", autospec=True, side_effect=CogStore._join_order) as plan:
        assert rows(view, query) == expected
    assert plan.call_count == 1
    assert sum(calls.values()) <= budget, calls
    g.close()


@MODES
@pytest.mark.parametrize("seed", [1, 2, 3])
def test_random_basic_graph_patterns_match_reference(memory_view, seed):
    """Whatever order the planner picks, a basic graph pattern has one answer."""
    rnd = random.Random(seed)
    nodes = [EX["n%d" % i] for i in range(12)] + [Literal(i) for i in range(3)]
    predicates = [EX["p%d" % i] for i in range(4)]
    g = open_graph(memory_view=memory_view)
    reference = rdflib.Graph()
    triples = {(rnd.choice(nodes[:12]), rnd.choice(predicates), rnd.choice(nodes)) for _ in range(90)}
    for t in triples:
        reference.add(t)
    g.rdf().store.addN((s, p, o, None) for s, p, o in triples)
    view = g.rdf()
    variables = ["?a", "?b", "?c", "?d"]

    def term(pool, constant_chance):
        return rnd.choice(pool).n3() if rnd.random() < constant_chance else rnd.choice(variables)

    for _ in range(120):
        patterns = []
        for _ in range(rnd.randint(2, 4)):
            predicate = rnd.choice(predicates).n3() if rnd.random() < 0.85 else rnd.choice(["?p", "?q"])
            patterns.append("%s %s %s" % (term(nodes[:12], 0.25), predicate, term(nodes, 0.25)))
        query = "SELECT * WHERE { %s }" % " . ".join(patterns)
        expected = sorted(sorted((str(k), str(v)) for k, v in row.asdict().items()) for row in reference.query(query))
        actual = sorted(sorted((str(k), str(v)) for k, v in row.asdict().items()) for row in view.query(query))
        assert actual == expected, query
    g.close()
