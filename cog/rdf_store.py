"""
rdflib Store adapter for CogDB.

CogStore exposes a cog.torque.Graph as an rdflib-compatible triple store,
which gives CogDB SPARQL 1.1 Query (SELECT, ASK, CONSTRUCT, DESCRIBE,
property paths, aggregates, subqueries, OPTIONAL/UNION/MINUS/FILTER, ...) and
SPARQL 1.1 Update (INSERT DATA, DELETE DATA, DELETE/INSERT ... WHERE, CLEAR,
...) through rdflib's engine, plus rdflib's parsers and serializers (Turtle,
N-Triples, JSON-LD, RDF/XML).

The adapter maps rdflib's pattern-at-a-time triples() calls onto CogDB's
per-predicate adjacency tables, so bound lookups hit the same O(1) paths
Torque's out()/inc() use:

    (s, p, o)   membership test in s's out-set for p
    (s, p, ?)   out-neighbors of s in p's table
    (?, p, o)   in-neighbors of o in p's table
    (?, p, ?)   scan of p's table
    (.., ?, ..) the above, looped over every predicate table

Terms are converted at this boundary — and only here — using cog.rdf_terms.

Reads are snapshots. rdflib's update evaluator deletes while it is still
iterating the matches of the same pattern (DELETE WHERE), and callers do the
same in loops, so triples() never hands out a live view of storage: neighbor
sets are copied before they are yielded, and a table scan is materialized one
predicate at a time. A scan that overlapped writes to the same table would
otherwise skip records whose index bucket was rewritten under it.

Updates are buffered. rdflib's update evaluator writes one triple at a time,
and a single CogDB delete rewrites the whole adjacency record of both
endpoints, so removing d edges that share a vertex one by one costs O(d^2)
writes. While a SPARQL Update runs (see update()), single-triple writes are
collected and applied as one delete_batch() and one put_batch(); they are
flushed before the store is next read and when the update ends, so the
evaluator always reads its own writes and Torque sees the result as soon as
the update returns. Outside an update, add() and remove() write through
immediately.

Queries are planned. rdflib evaluates a basic graph pattern as nested loops,
in an order it picks from the query text alone: patterns with the fewest
unbound positions first. Given "?p a :Person . ?c a :Company . ?p :worksAt ?c"
it evaluates both type patterns before the edge that connects them, which is
a cross product. The store knows the exact fan-out of any pattern anchored on
a constant, so it supplies the order instead (see _join_order), through
rdflib's custom-evaluation hook. The hook is process-wide, and passes on every
pattern that is not being evaluated against a CogStore.

Parsed queries are cached. Parsing and translating a query takes rdflib about
twenty times longer than evaluating a point lookup, so query() keeps the
translated form of recent query strings.

Threads. Parsing is serialized process-wide (see _PARSE_LOCK) and the query
cache is locked, so stores for different graphs can be queried from different
threads. One store must still run one query or update at a time, as one
Torque Graph must: the write buffer and the per-query plans are not shared
safely between concurrent calls.

Usage:
    from cog.torque import Graph
    g = Graph("my_graph")
    g.sparql("SELECT ?x WHERE { <alice> <follows> ?x }")   # uses CogStore

    # or explicitly, as a plugin:
    import rdflib
    rg = rdflib.Graph(store="cogdb")
    rg.open("my_graph")
"""
import logging
import threading
from collections import OrderedDict

from rdflib import BNode, URIRef, Variable
from rdflib.store import Store, VALID_STORE

from cog.database import hash_predicate
from cog.rdf_terms import decode_term, encode_term

logger = logging.getLogger(__name__)

# Triples handed to Graph.put_batch() per call by addN(), so loading a large
# document never holds more than this many encoded triples at once.
ADD_BATCH_SIZE = 1000

# Buffered writes held during a SPARQL Update before they are flushed early.
PENDING_WRITES_LIMIT = 50000

# Translated queries kept per store, keyed by query text.
QUERY_CACHE_SIZE = 256

# Join-order estimates: rows a pattern yields per row already bound. Patterns
# anchored on a constant use the exact fan-out instead of these guesses.
_CHECK = 1            # both ends known: an existence test
_BOUND_FANOUT = 5     # one end bound by an earlier pattern, its value not yet known
_SCAN = 10 ** 6       # neither end known: every edge of the predicate
_ANY_PREDICATE = 20   # variable predicate or property path, one end known
_ANYTHING = 10 ** 9   # variable predicate or property path, no end known

_PLANNER = "cogdb.join_order"

# rdflib's SPARQL grammar is not safe to use from several threads until every
# rule in it has run once: its parse actions work out their own arity on
# first call, and two threads doing that together fail with TypeError and
# leave the parser broken for the rest of the process. Every parse this
# module starts, in any store, goes through this one lock.
_PARSE_LOCK = threading.Lock()


def _plan_bgp(ctx, part):
    """rdflib custom-evaluation hook: evaluate a basic graph pattern over a
    CogStore in the store's join order. Declines everything else."""
    if part.name != "BGP":
        raise NotImplementedError()
    store = getattr(ctx.graph, "store", None)
    if not isinstance(store, CogStore) or len(part.triples) < 2:
        raise NotImplementedError()
    # A group inside OPTIONAL or EXISTS is evaluated once per outer row.
    # Plan it once per query for each combination of known positions, not
    # once per row. The entry keeps `part` alive, so its id cannot be reused.
    known = tuple(ctx[term] is not None for triple in part.triples for term in triple)
    plan = store._plans.get(id(part))
    if plan is not None and plan[0] is part and plan[1] == known:
        ordered = plan[2]
    else:
        try:
            ordered = store._join_order(ctx, part.triples)
        except Exception:
            # Any order is correct, so a planning failure must not fail the query.
            logger.warning("join planning failed; using rdflib's order", exc_info=True)
            raise NotImplementedError()
        store._plans[id(part)] = (part, known, ordered)
    from rdflib.plugins.sparql.evaluate import evalBGP
    return evalBGP(ctx, ordered)


def _register_planner():
    from rdflib.plugins.sparql import CUSTOM_EVALS
    CUSTOM_EVALS.setdefault(_PLANNER, _plan_bgp)


class CogStore(Store):
    """An rdflib Store backed by a cog.torque.Graph."""

    context_aware = False
    formula_aware = False
    transaction_aware = False
    graph_aware = False

    def __init__(self, configuration=None, identifier=None):
        """
        :param configuration: a cog.torque.Graph instance, or a graph name
            string (the plugin path: rdflib.Graph(store="cogdb").open("name")),
            or None to open() later.
        :param identifier: rdflib graph identifier (unused, kept for the
            plugin protocol).
        """
        self.__namespace = {}
        self.__prefix = {}
        self.cog_graph = None
        self._graph_name = None
        self._owns_graph = False
        self._buffering = 0  # depth of update() calls in progress
        self._pending = {}   # encoded (s, p, o) -> True to add, False to remove
        self._queries = OrderedDict()  # (text, base, namespaces) -> translated query
        self._queries_lock = threading.Lock()
        self._views = {}     # graph identifier -> rdflib.Graph over this store
        self._plans = {}     # id(pattern group) -> its join order, for the running query only
        graph = None
        if configuration is not None and not isinstance(configuration, str):
            graph, configuration = configuration, None
        super().__init__(configuration=configuration, identifier=identifier)
        if graph is not None:
            self._attach(graph)

    # === Store lifecycle ===

    def _attach(self, graph, owned=False):
        if getattr(graph, "_cloud", False):
            raise NotImplementedError(
                "SPARQL over cloud-mode graphs is not supported yet; "
                "open the graph locally.")
        self.cog_graph = graph
        # The Graph object is mutable: use() points it at a different graph.
        # Remember which one this store was created for (see _graph).
        self._graph_name = graph.graph_name
        self._owns_graph = owned

    def open(self, configuration, create=False):
        if isinstance(configuration, str) and configuration:
            from cog.torque import Graph as CogGraph
            self._attach(CogGraph(graph_name=configuration), owned=True)
        return VALID_STORE

    def close(self, commit_pending_transaction=False):
        # A Graph handed in by the caller stays theirs to close. One this
        # store opened by name (the plugin path) is closed with the store.
        if self._owns_graph and self.cog_graph is not None:
            self.cog_graph.close()
            self.cog_graph = None
            self._owns_graph = False

    def _graph(self):
        g = self.cog_graph
        if g is None:
            raise RuntimeError(
                "CogStore is not attached to a graph; pass a cog.torque.Graph "
                "to CogStore(...) or call open(graph_name).")
        if g.graph_name != self._graph_name:
            # Following the switch would silently read and write another
            # graph under this store's old identifier.
            raise RuntimeError(
                "this RDF view was created for graph {!r}, but its Graph has "
                "since switched to {!r} with use(). Call rdf() again for a "
                "view of the current graph.".format(
                    self._graph_name, g.graph_name))
        return g

    # === Write buffering (active only inside update()) ===

    def _reader(self):
        """The graph, with every buffered write applied: call before reading
        storage so a read never misses a write that preceded it."""
        if self._pending:
            self._flush()
        return self._graph()

    def _buffer(self, triple, add):
        # Writes to different triples commute, and for one triple only the
        # last write matters, so a dict keyed by triple holds exactly the
        # net effect of the writes made so far.
        self._pending[triple] = add
        if len(self._pending) >= PENDING_WRITES_LIMIT:
            self._flush()

    def _flush(self):
        pending, self._pending = self._pending, {}
        g = self._graph()
        removes = [t for t, add in pending.items() if not add]
        adds = [t for t, add in pending.items() if add]
        if removes:
            g.delete_batch(removes)
        if adds:
            g.put_batch(adds)

    # === CogDB access helpers ===

    def _predicate_entries(self, pred=None):
        """Yield (pred_hash, predicate_name) pairs.

        With pred (an encoded predicate name) bound, yields at most one entry
        and only if that predicate exists — a lookup on a missing predicate
        must not create its table files. Unbound, yields every real predicate,
        skipping CogDB-internal tables.
        """
        g = self._reader()
        if pred is not None:
            pred_hash = hash_predicate(pred)
            if pred_hash in g.all_predicates:
                yield pred_hash, pred
            return
        edge_set = g.config.GRAPH_EDGE_SET_TABLE_NAME
        internal = {g.config.GRAPH_NODE_SET_TABLE_NAME, edge_set,
                    g.config.EMBEDDING_SET_TABLE_NAME}
        tables = g.all_predicates
        for pred_hash in tables:
            if pred_hash in internal:
                continue
            name = g._predicate_reverse_lookup_cache.get(pred_hash)
            if name is None:
                if edge_set not in tables:
                    continue
                # Read the name without going through cog.use_table(), which
                # would change the table Torque operations are positioned on.
                table = g.cog.get_table(edge_set, g.graph_name)
                record = table.indexer.get(pred_hash, table.store)
                if record is None:
                    continue
                name = record.value
                g._predicate_reverse_lookup_cache[pred_hash] = name
            yield pred_hash, name

    def _live_neighbors(self, pred_hash, node, direction, build_view=True):
        """Adjacent vertex ids of node for one predicate, or None.

        May be the memory view's own dict: test membership on it, but never
        yield from it (use _neighbors).

        With build_view=False a predicate whose memory view has not been
        built is read from disk, one index lookup, instead of building the
        view first. A pattern with an unbound predicate asks every predicate
        table the same question, and building a view sweeps the table's whole
        index.
        """
        g = self._reader()
        if build_view:
            mg = g._get_mg(pred_hash)
        else:
            mg = g._mg.get(pred_hash) if g._use_memory_view else None
        if mg is not None:
            return mg.get_out(node) if direction == 'out' else mg.get_in(node)
        return g._disk_get_neighbors(pred_hash, node, direction)

    def _neighbors(self, pred_hash, node, direction, build_view=True):
        """Snapshot of the adjacent vertex ids of node for one predicate."""
        nbrs = self._live_neighbors(pred_hash, node, direction, build_view)
        return tuple(nbrs) if nbrs else ()

    def _scan(self, pred_hash):
        """Yield (subject, objects) per stored out-record of one predicate.

        objects is a single stored string or a collection of them.
        """
        g = self._reader()
        mg = g._get_mg(pred_hash)
        if mg is not None and mg.fully_loaded:
            # A disk scan sweeps every bucket of the table's index, however
            # few edges it holds. A table that fits in the memory view's
            # first page is already held there whole. A larger one is read
            # from disk: loading the rest of it here would pin the whole
            # table in memory for one scan.
            for subject, targets in mg.out_edges():
                yield subject, targets
            return
        table = g.cog.get_table(pred_hash, g.graph_name)
        for record in table.indexer.scanner(table.store):
            key = record.key
            if not isinstance(key, (bytes, bytearray)) or key[:1] != b'\x00':
                continue  # only out-direction keys; \x01 mirrors them
            yield key[1:].decode('utf-8'), record.value

    def _edges(self, pred_hash):
        """Snapshot of the (subject, object) pairs stored for one predicate."""
        edges = []
        for subject, objects in self._scan(pred_hash):
            # scanner() re-wraps records with a default value_type, so branch
            # on the runtime type: str is a single object, list/set is a
            # materialized value chain.
            if isinstance(objects, str):
                edges.append((subject, objects))
            else:
                edges.extend((subject, obj) for obj in objects)
        return edges

    def _match(self, enc_s, enc_p, enc_o):
        """Yield the stored-string triples matching a pattern of encoded
        terms, where None is a wildcard."""
        build_view = enc_p is not None
        for pred_hash, pred_name in self._predicate_entries(enc_p):
            if enc_s is not None and enc_o is not None:
                nbrs = self._live_neighbors(pred_hash, enc_s, 'out', build_view)
                if nbrs and enc_o in nbrs:
                    yield enc_s, pred_name, enc_o
            elif enc_s is not None:
                for obj in self._neighbors(pred_hash, enc_s, 'out', build_view):
                    yield enc_s, pred_name, obj
            elif enc_o is not None:
                for subj in self._neighbors(pred_hash, enc_o, 'in', build_view):
                    yield subj, pred_name, enc_o
            else:
                for subj, obj in self._edges(pred_hash):
                    yield subj, pred_name, obj

    @staticmethod
    def _encode_pattern(triple_pattern):
        return tuple(encode_term(t) if t is not None else None
                     for t in triple_pattern)

    @staticmethod
    def _contexts():
        return iter(())

    # === Join order ===

    def _join_order(self, ctx, triples):
        """Order the patterns of a basic graph pattern for nested-loop
        evaluation: repeatedly take the pattern expected to yield the fewest
        rows, given the variables the patterns before it bind.

        A pattern with a constant at one end and a constant predicate is
        costed exactly, from the fan-out of that vertex. Ties keep the order
        rdflib chose.
        """
        g = self._reader()
        exact = {}

        def fanout(pred_hash, term, direction):
            key = (pred_hash, term, direction)
            if key not in exact:
                nbrs = self._live_neighbors(pred_hash, encode_term(term), direction)
                exact[key] = len(nbrs) if nbrs else 0
            return exact[key]

        def estimate(triple):
            s, p, o = triple
            vs, vp, vo = ctx[s], ctx[p], ctx[o]  # a value, or None if not known yet
            s_known = vs is not None or s in bound
            o_known = vo is not None or o in bound
            if type(vp) is not URIRef:  # variable predicate or property path
                if s_known and o_known:
                    return _CHECK * 2
                return _ANY_PREDICATE if s_known or o_known else _ANYTHING
            if s_known and o_known:
                return _CHECK
            pred_hash = hash_predicate(encode_term(vp))
            if pred_hash not in g.all_predicates:
                return 0  # matches nothing: settle that first
            if vs is not None:
                return fanout(pred_hash, vs, 'out')
            if vo is not None:
                return fanout(pred_hash, vo, 'in')
            return _BOUND_FANOUT if s_known or o_known else _SCAN

        remaining = list(triples)
        bound = set()
        ordered = []
        while remaining:
            costs = [estimate(triple) for triple in remaining]
            triple = remaining.pop(costs.index(min(costs)))
            ordered.append(triple)
            bound.update(t for t in triple if isinstance(t, (Variable, BNode)))
        return ordered

    # === Store read interface ===

    def triples(self, triple_pattern, context=None):
        s, p, o = triple_pattern
        try:
            for subj, pred, obj in self._match(*self._encode_pattern(triple_pattern)):
                yield (s if s is not None else decode_term(subj),
                       p if p is not None else decode_term(pred),
                       o if o is not None else decode_term(obj)), self._contexts()
        except TypeError as error:
            # list(result) asks for len(result) first, and CPython reads a
            # TypeError from __len__ as "this object has no length": the
            # error would disappear and the query would seem to match nothing.
            raise RuntimeError(
                "CogStore failed to match {!r}: {}".format(triple_pattern, error)) from error

    def __len__(self, context=None):
        total = 0
        for pred_hash, _ in self._predicate_entries():
            for _, objects in self._scan(pred_hash):
                total += 1 if isinstance(objects, str) else len(objects)
        return total

    def _view(self, identifier):
        """An rdflib.Graph over this store, for running a query or update."""
        view = self._views.get(identifier)
        if view is None:
            import rdflib
            view = self._views[identifier] = rdflib.Graph(store=self, identifier=identifier)
        return view

    def query(self, query, initNs, initBindings, queryGraph, **kwargs):
        """Run a SPARQL query with rdflib's processor.

        rdflib's Graph.query() offers every query to the store first; this
        takes it to reuse the translated form of a query string seen before
        and to make sure the join planner is registered. Evaluation is
        rdflib's.
        """
        import rdflib
        from rdflib.query import Processor, Result
        _register_planner()
        self._plans.clear()  # fan-outs may have changed since the last query
        if isinstance(query, str):
            base = kwargs.pop("base", None)
            key = (query, base, tuple(sorted(initNs.items())) if initNs else ())
            with self._queries_lock:
                prepared = self._queries.get(key)
                if prepared is not None:
                    self._queries.move_to_end(key)
            if prepared is None:
                from rdflib.plugins.sparql import prepareQuery
                with _PARSE_LOCK:
                    prepared = prepareQuery(query, initNs=initNs, base=base)
                with self._queries_lock:
                    self._queries[key] = prepared
                    while len(self._queries) > QUERY_CACHE_SIZE:
                        self._queries.popitem(last=False)
            query = prepared
        processor = rdflib.plugin.get("sparql", Processor)(self._view(queryGraph))
        return rdflib.plugin.get("sparql", Result)(
            processor.query(query, initBindings, initNs, **kwargs))

    # === Store write interface ===

    def add(self, triple, context, quoted=False):
        encoded = self._encode_pattern(triple)
        if self._buffering:
            self._buffer(encoded, True)
        else:
            self._graph().put(*encoded)

    def addN(self, quads):
        if self._buffering:
            for s, p, o, _ in quads:
                self._buffer(self._encode_pattern((s, p, o)), True)
            return
        g = self._graph()
        batch = []
        for s, p, o, _ in quads:
            batch.append(self._encode_pattern((s, p, o)))
            if len(batch) >= ADD_BATCH_SIZE:
                g.put_batch(batch)
                batch = []
        if batch:
            g.put_batch(batch)

    def remove(self, triple_pattern, context=None):
        encoded = self._encode_pattern(triple_pattern)
        if self._buffering and None not in encoded:
            self._buffer(encoded, False)
            return
        # Collect every match before deleting anything, then delete in one
        # batch: each adjacency record is rewritten once, however many of
        # its edges go.
        matched = list(self._match(*encoded))
        if matched:
            self._graph().delete_batch(matched)

    def update(self, update, initNs, initBindings, queryGraph, **kwargs):
        """Run a SPARQL Update with rdflib's processor, buffering its writes.

        rdflib's Graph.update() offers every update to the store first; this
        takes it only to bracket the standard evaluation with write buffering
        (see the module docstring). Evaluation itself is unchanged.
        """
        import rdflib
        from rdflib.query import UpdateProcessor
        _register_planner()
        self._plans.clear()
        if isinstance(update, str):
            from rdflib.plugins.sparql import prepareUpdate
            with _PARSE_LOCK:
                update = prepareUpdate(update, initNs=initNs)
        processor = rdflib.plugin.get("sparql", UpdateProcessor)(self._view(queryGraph))
        self._buffering += 1
        try:
            return processor.update(update, initBindings, initNs, **kwargs)
        finally:
            self._buffering -= 1
            if not self._buffering and self._pending:
                # Also on failure: a request is not atomic, and the writes
                # evaluated before the error are applied either way.
                self._flush()

    # === Namespace persistence (in-memory, per session) ===

    def bind(self, prefix, namespace, override=True):
        bound_namespace = self.__namespace.get(prefix)
        bound_prefix = self.__prefix.get(namespace)
        if override:
            if bound_prefix is not None:
                del self.__namespace[bound_prefix]
            if bound_namespace is not None:
                del self.__prefix[bound_namespace]
            self.__prefix[namespace] = prefix
            self.__namespace[prefix] = namespace
        else:
            self.__prefix[bound_namespace or namespace] = bound_prefix or prefix
            self.__namespace[bound_prefix or prefix] = bound_namespace or namespace

    def namespace(self, prefix):
        return self.__namespace.get(prefix)

    def prefix(self, namespace):
        return self.__prefix.get(namespace)

    def namespaces(self):
        for prefix, namespace in self.__namespace.items():
            yield prefix, namespace
