"""
Term codec: the mapping between rdflib terms and CogDB stored strings.

CogDB stores vertex ids and predicate names as plain strings. RDF terms are
richer — an IRI, a blank node, or a literal carrying an optional language tag
or datatype. This module defines the single, bidirectional rule for moving
between the two so that distinct RDF terms are always distinct stored strings
and every stored string decodes back to exactly one term.

Encoding rules (N-Triples syntax for literals and blank nodes, bare for IRIs):

    URIRef("alice")                     <->  alice
    URIRef("http://ex/alice")           <->  http://ex/alice
    Literal("chat")                     <->  "chat"            (quotes kept)
    Literal("chat", lang="fr")          <->  "chat"@fr
    Literal("chat", lang="FR")           ->  "chat"@fr         (tag in lower case)
    Literal("42", datatype=xsd:integer) <->  "42"^^<http://www.w3.org/2001/XMLSchema#integer>
    Literal("two\nlines")               <->  "two\\nlines"     (one line, escaped)
    BNode("b0")                         <->  _:b0

A literal is always written in the single-line N-Triples form: its lexical
form between double quotes, with backslash, double quote, newline and
carriage return escaped (\\\\ \\" \\n \\r) and every other character kept as it
is. The codec does not use rdflib's Literal.n3() / from_n3() pair for this:
n3() switches to a triple-quoted form for multi-line strings, and from_n3()
cannot read every string that produces.

A language tag is written in lower case. Tags are case-insensitive and their
value space is lower case (RDF 1.1 Concepts, section 3.3), so "chat"@FR and
"chat"@fr are one term and must be one stored string. A literal therefore
comes back with its tag in lower case, whatever case it was written with.

IRIs are stored bare (no angle brackets) so the two query surfaces see one
graph: a triple written with the Torque API — g.put("alice", "follows",
"bob") — is queryable from SPARQL as { <alice> <follows> ?x }, and an IRI
written through rdflib is addressable from Torque as g.v("http://ex/alice").
Vertex ids of existing graphs therefore decode as IRIs. Blank-node ids
created by put_json() already use the _:label convention and decode as
blank nodes.

RFC 3987 forbids the character '"' and the "_:" prefix shape in IRIs, so
real IRIs never collide with the literal/blank-node encodings. A URIRef that
nevertheless starts with one of these (only constructible by hand) is stored
as-is and will not round-trip; everything else is bijective.

A stored string that starts with a double quote but is not exactly what
encode_term() would write for some literal — a vertex id that merely begins
with a quote, a literal spelled with other escapes, or one written through
Torque with an upper-case language tag ('"chat"@FR') — decodes as an IRI.
That keeps the mapping one-to-one in both directions.

Torque vertex ids are arbitrary strings, so many of them ("The Matrix",
"New York") are not well-formed IRIs. They still decode as IRI terms and can
be matched, joined, filtered and returned like any other; what they cannot
do is appear inline in SPARQL text, because <The Matrix> is not valid
syntax. Pass such ids as initial bindings instead (see Graph.sparql).
"""
import re
from functools import lru_cache

from rdflib import BNode, Literal, URIRef
from rdflib.term import Identifier

# "<lexical>" followed by nothing, @<language tag> or ^^<<datatype IRI>>.
_LITERAL = re.compile(
    r'"((?:[^"\\]|\\.)*)"(?:@([A-Za-z0-9-]+)|\^\^<(.*)>)?\Z', re.DOTALL)

_ESCAPES = {"\\": "\\\\", '"': '\\"', "\n": "\\n", "\r": "\\r"}
_UNESCAPES = {"\\": "\\", '"': '"', "n": "\n", "r": "\r"}
_TO_ESCAPE = re.compile(r'[\\"\n\r]')
_ESCAPED = re.compile(r'\\(.)', re.DOTALL)


def _iri(stored):
    """IRI term for a stored string, built without rdflib's validity check.

    URIRef(...) logs a warning for every value that is not a well-formed
    IRI. Stored vertex ids are data, not IRIs someone mistyped, and a graph
    of Torque-written ids would log one warning per id.
    """
    return str.__new__(URIRef, stored)


def _encode_literal(literal):
    encoded = '"' + _TO_ESCAPE.sub(lambda m: _ESCAPES[m.group()], str(literal)) + '"'
    if literal.language:
        # Lower case: "x"@EN and "x"@en are the same term (see the module
        # docstring), and rdflib keeps the tag in whatever case it was given.
        return encoded + "@" + literal.language.lower()
    if literal.datatype is not None:
        return encoded + "^^<" + str(literal.datatype) + ">"
    return encoded


def encode_term(term):
    """Encode an rdflib term to its CogDB stored-string form."""
    # Order matters: URIRef, Literal and BNode are all str subclasses.
    if isinstance(term, URIRef):
        return str(term)
    if isinstance(term, Literal):
        return _encode_literal(term)
    if isinstance(term, BNode):
        return "_:" + str(term)
    raise TypeError(
        "expected an rdflib URIRef, Literal or BNode, got {!r}".format(term))


def _decode_literal(stored):
    """The Literal that stored is the encoding of, or None."""
    match = _LITERAL.match(stored)
    if match is None:
        return None
    body, language, datatype = match.groups()
    try:
        lexical = _ESCAPED.sub(lambda m: _UNESCAPES[m.group(1)], body)
        # normalize=False: keep the lexical form exactly as stored. rdflib
        # would otherwise rewrite "01"^^xsd:integer to "1".
        literal = Literal(
            lexical, lang=language,
            datatype=None if datatype is None else _iri(datatype),
            normalize=False)
    except (KeyError, ValueError, TypeError):
        return None  # an escape encode_term never writes, or a bad language tag
    # Accept the parse only if it reproduces the stored string exactly.
    return literal if _encode_literal(literal) == stored else None


@lru_cache(maxsize=65536)
def decode_term(stored):
    """Decode a CogDB stored string back to an rdflib term."""
    if stored.startswith('"'):
        literal = _decode_literal(stored)
        return literal if literal is not None else _iri(stored)
    if stored.startswith("_:"):
        return BNode(stored[2:])
    return _iri(stored)


def _lower_tag(text):
    """text with its language tag, if it is a literal that has one, in lower case."""
    match = _LITERAL.match(text)
    if match is None or match.group(2) is None:
        return text
    return text[:match.start(2)] + match.group(2).lower()


def to_term(value):
    """Coerce a query argument to an rdflib term.

    rdflib terms pass through. A plain string is read as a CogDB stored
    string, the same way decode_term reads one from disk, so a Torque vertex
    id can be handed to SPARQL without importing rdflib: "The Matrix" becomes
    the IRI term for that vertex, '"chat"@fr' a language-tagged literal.

    A literal may be given with its language tag in any case: '"chat"@FR'
    names the same literal as '"chat"@fr'. That holds for every string of
    the form "text"@tag whose tag is well formed, so '"Great product"@JohnDoe'
    is read as a literal too. To address a vertex whose id really is such a
    text, written that way through Torque, pass rdflib.URIRef(...) with it.
    A string that is not a literal in that form (a tag that is not well
    formed, as in '"Great product"@JohnDoe42' or '"x"@EN-', or text with an
    escape the codec never writes) is left exactly as it is.
    """
    if isinstance(value, Identifier):
        return value
    if isinstance(value, str):
        if value.startswith('"'):
            literal = _decode_literal(_lower_tag(value))
            if literal is not None:
                return literal
        return decode_term(value)
    raise TypeError(
        "expected an rdflib term or a stored string, got {!r}".format(value))


def term_to_n3(term):
    """N-Triples form of a term, for returning triples to the caller:
    <iri>, _:label, or a literal as encode_term() writes it.

    Unlike term.n3(), an IRI is never refused: n3() raises for IRIs that are
    not well-formed, which Torque vertex ids often are not.
    """
    if isinstance(term, URIRef):
        return "<{}>".format(term)
    return encode_term(term)
