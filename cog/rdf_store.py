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
collected and applied as one put_batch() and one delete_batch(); they are
flushed before the store is next read and when the update ends, so the
evaluator always reads its own writes and Torque sees the result as soon as
the update returns. Outside an update, add() and remove() write through
immediately.

Additions are applied before removals. A DELETE/INSERT moves values, and
written in this order a request that fails or is interrupted part-way has
not removed a triple whose replacement it has not yet written. A request too
large for the buffer is applied in several batches, split between two
solutions so that the same holds for each batch (see _buffer for the two
cases in which a batch can end inside a solution).

A write that fails is raised to the caller, wherever the flush was
triggered, including inside an operation marked SILENT; the buffered writes
it had not applied yet are dropped, not retried (see _flush).

Queries are planned. rdflib evaluates a basic graph pattern as nested loops,
in an order it picks from the query text alone: patterns with the fewest
unbound positions first. Given "?p a :Person . ?c a :Company . ?p :worksAt ?c"
it evaluates both type patterns before the edge that connects them, which is
a cross product. The store knows the exact fan-out of any pattern anchored on
a constant, so it supplies the order instead (see _join_order), through
rdflib's custom-evaluation hook. The hook is process-wide, and passes on every
pattern that is not being evaluated against a CogStore.

A group that contains a transitive, optional or negated property path (p*,
p+, p?, !p, alone or inside another path) is left in rdflib's order. The
result of a join does not depend on the order of its patterns, but rdflib's
evaluator for these paths does not hold to that: a path whose end is already
bound yields solutions that the same path, evaluated on its own and joined
afterwards, does not (the start vertex once more for each cycle back to it;
a term that is not a vertex of the graph; an end bound to the empty literal
treated as unbound). Moving such a path would change the answer. Inverse,
sequence and alternative paths over plain predicates (^p, p/q, p|q) match
the same pairs whichever end is bound, and their groups are planned.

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
    rg.open("my_graph", create=True)
"""
import logging
import os
import threading
from collections import OrderedDict

from rdflib import BNode, URIRef, Variable
from rdflib.paths import AlternativePath, InvPath, Path, SequencePath
from rdflib.store import Store, NO_STORE, VALID_STORE

from cog.config import CogConfig
from cog.database import hash_predicate
from cog.rdf_terms import decode_term, encode_term

logger = logging.getLogger(__name__)

# Triples handed to Graph.put_batch() per call by addN(), so loading a large
# document never holds more than this many encoded triples at once.
ADD_BATCH_SIZE = 1000

# Buffered writes held during a SPARQL Update before they are flushed early
# (see CogStore._buffer for exactly when).
PENDING_WRITES_LIMIT = 50000

# Translated queries kept per store, keyed by query text.
QUERY_CACHE_SIZE = 256

# Join-order estimates: rows a pattern yields per row already bound. Patterns
# anchored on a constant use the exact fan-out instead of these guesses.
_CHECK = 1            # both ends known: an existence test
_BOUND_FANOUT = 5     # one end bound by an earlier pattern, its value not yet known
_SCAN = 10 ** 6       # neither end known: every edge of the predicate
_ANY_PREDICATE = 20   # variable predicate, one end known
_ANYTHING = 10 ** 9   # variable predicate, no end known

_PLANNER = "cogdb.join_order"

# rdflib's SPARQL grammar is not safe to use from several threads until every
# rule in it has run once: its parse actions work out their own arity on
# first call, and two threads doing that together fail with TypeError and
# leave the parser broken for the rest of the process. Every parse this
# module starts, in any store, goes through this one lock.
_PARSE_LOCK = threading.Lock()


def _moving_changes_rows(predicate):
    """True if rdflib gives different rows for a pattern with this predicate
    depending on whether its ends are bound when it is evaluated: a path
    that is, or contains, a transitive, optional or negated one. Any kind of
    path this does not know is treated the same way."""
    if isinstance(predicate, InvPath):
        return _moving_changes_rows(predicate.arg)
    if isinstance(predicate, (SequencePath, AlternativePath)):
        return any(_moving_changes_rows(step) for step in predicate.args)
    return isinstance(predicate, Path)


def _plan_bgp(ctx, part):
    """rdflib custom-evaluation hook: evaluate a basic graph pattern over a
    CogStore in the store's join order. Declines everything else."""
    if part.name != "BGP":
        raise NotImplementedError()
    store = getattr(ctx.graph, "store", None)
    if not isinstance(store, CogStore) or len(part.triples) < 2:
        raise NotImplementedError()
    if any(_moving_changes_rows(predicate) for _, predicate, _ in part.triples):
        # Reordering this group would change the answer (see the module
        # docstring). rdflib's order stands.
        raise NotImplementedError()
    # A group inside OPTIONAL or EXISTS is evaluated once per outer row.
    # Plan it once per query for each combination of known positions, not
    # once per row. The entry keeps `part` alive, so its id cannot be reused.
    known = tuple(ctx[term] is not None for triple in part.triples for term in triple)
    plan = store._plans.get(id(part))
    if plan is not None and plan[0] is part and plan[1] == known:
        ordered = plan[2]
    else:
        # Planning reads the store, and a read applies the buffered writes.
        # Apply them here, outside the try: a write that fails must fail the
        # request, and must not be taken for a planning failure.
        store._reader()
        try:
            ordered = store._join_order(ctx, part.triples)
        except Exception:
            # Any order of plain patterns is correct, so a planning failure
            # must not fail the query.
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
        :param configuration: a cog.torque.Graph instance; or the name or
            the path of a graph that exists, which is opened as open() would
            with create=False; or None to open() later (the plugin path:
            rdflib.Graph(store="cogdb").open(location, create=True)).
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
        self._added_run = 0        # additions buffered in a row, up to the latest write
        self._has_removal = False  # a removal has been buffered since the last flush
        self._write_error = None   # first error of a flush during the running update()
        self._queries = OrderedDict()  # (text, base, namespaces) -> translated query
        self._queries_lock = threading.Lock()
        self._views = {}     # graph identifier -> rdflib.Graph over this store
        self._plans = {}     # id(pattern group) -> its join order, for the running query only
        graph = None
        if configuration is not None and not isinstance(configuration, (str, os.PathLike)):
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

    @staticmethod
    def _locate(configuration):
        """Where an open() configuration points: (graph name, config, graph
        directory, instance file of its CogDB home).

        A name is the graph of that name in CogDB's default home, the one
        Graph(name) opens; config is then None. A path is the directory of
        a graph: its last part is the graph's name and the directory above
        it is the CogDB home, so "/data/kb/people" is the graph that
        Graph("people", cog_home="kb", cog_path_prefix="/data") opens.
        """
        if isinstance(configuration, os.PathLike):
            path, is_path = os.fsdecode(configuration), True
        else:
            path = configuration
            is_path = "/" in path or os.sep in path or bool(os.altsep and os.altsep in path)
        if not is_path:
            config = CogConfig(COG_HOME="cog_home")  # what Graph(name) uses
            return path, None, config.cog_data_dir(path), config.cog_instance_sys_file()
        home, name = os.path.split(os.path.abspath(os.path.expanduser(path)))
        if not name:
            raise ValueError(
                "{!r} is not the path of a graph directory: it has to end in "
                "the graph's name.".format(configuration))
        config = CogConfig()
        config.CUSTOM_COG_DB_PATH = home
        return name, config, config.cog_data_dir(name), config.cog_instance_sys_file()

    def open(self, configuration, create=False):
        """Open a graph by name or by the path of its directory (see
        _locate), as rdflib.Graph(store="cogdb").open(...) does.

        create is False unless it is passed, as everywhere in rdflib. A
        graph that does not exist is then not created: NO_STORE is returned,
        nothing is written, and a graph this store already has open stays
        open. With create=True the graph is created if it is not there.
        """
        if isinstance(configuration, os.PathLike) or (isinstance(configuration, str) and configuration):
            if self.cog_graph is not None and not self._owns_graph:
                # Following the call would leave the Graph's sparql() and
                # its Torque methods working on two different graphs.
                raise RuntimeError(
                    "this store is a view of the Graph it was created with "
                    "(Graph.rdf()) and cannot be opened on another graph. "
                    "Create a cog.torque.Graph for {!r} and use its rdf() "
                    "view.".format(configuration))
            name, config, graph_dir, instance_file = self._locate(configuration)
            # Looked at before a Graph is made for it: making one creates
            # its directory, and the home around it.
            if not create and not (os.path.isdir(graph_dir) and os.path.isfile(instance_file)):
                return NO_STORE
            self.close()  # a graph this store opened earlier is closed first
            from cog.torque import Graph as CogGraph
            if config is None:
                graph = CogGraph(graph_name=name)
            else:
                graph = CogGraph(graph_name=name, config=config)
            self._attach(graph, owned=True)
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
                "to CogStore(...), or call open(name_or_path) for a graph "
                "that exists and open(name_or_path, create=True) for a new one.")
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
        # A full buffer is flushed early, but only between two solutions.
        # rdflib writes a DELETE/INSERT one solution at a time, its removals
        # and then its additions, so a removal that follows an addition
        # begins a new solution: a flush there never puts a removal in an
        # earlier batch than what replaces it. A buffer of additions alone
        # can be flushed anywhere.
        #
        # A buffer that holds removals and does not come to such a point is
        # flushed once it is twice the limit, to stay bounded: before a
        # removal that follows a removal (a request that only deletes), or
        # inside a run of additions as long as the limit. It is not flushed
        # before an addition that follows a removal, which would separate
        # the two. These forced flushes are the only ones that can fall
        # inside a solution: between the removals of a DELETE template of
        # several triples, when removals have filled the buffer with no
        # addition among them; and among the additions of one solution, or
        # of one INSERT DATA, that adds more triples than the limit.
        size = len(self._pending)
        if size >= PENDING_WRITES_LIMIT:
            if not self._has_removal or (self._added_run and not add):
                self._flush()
            elif size >= 2 * PENDING_WRITES_LIMIT and (
                    not add or self._added_run >= PENDING_WRITES_LIMIT):
                self._flush()
        # Writes to different triples commute, and for one triple only the
        # last write matters, so a dict keyed by triple holds exactly the
        # net effect of the writes made so far.
        self._pending[triple] = add
        self._added_run = self._added_run + 1 if add else 0
        self._has_removal = self._has_removal or not add

    def _flush(self):
        """Apply the buffered writes: every addition, then every removal.

        The two sets are disjoint (one entry per triple), so the order does
        not change the result. It decides what an interruption leaves
        behind: with additions first, no triple has been removed while a
        triple buffered with it is still unwritten.

        The buffer is emptied before anything is applied. If a write fails,
        the error goes to the caller and the writes not yet applied are
        dropped: additions that failed take the removals with them, so the
        old triples stay. They are not kept for a later attempt, because a
        write that cannot be stored would then fail every read that follows.
        """
        pending, self._pending = self._pending, {}
        self._added_run, self._has_removal = 0, False
        g = self._graph()
        adds = [t for t, add in pending.items() if add]
        removes = [t for t, add in pending.items() if not add]
        try:
            if adds:
                g.put_batch(adds)
            if removes:
                g.delete_batch(removes)
        except BaseException as error:
            # rdflib discards whatever is raised inside an operation marked
            # SILENT, and tries its next parser when a LOAD fails. Keep the
            # first write error of the request so that update() can raise
            # it, whatever became of it on the way up.
            if self._buffering and self._write_error is None:
                self._write_error = error
            raise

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
            if type(vp) is not URIRef:  # variable predicate (groups with a path are not planned)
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
            result = processor.update(update, initBindings, initNs, **kwargs)
        finally:
            self._buffering -= 1
            write_error = None
            if not self._buffering:
                write_error, self._write_error = self._write_error, None
                if self._pending:
                    # Also on failure: a request is not atomic, and the
                    # writes evaluated before the error are applied either
                    # way. (After a failed flush there is nothing left
                    # here: see _flush.)
                    self._flush()
        if write_error is not None:
            # The request ran to its end although a write had failed on the
            # way: something between here and the flush discarded the error.
            raise write_error
        return result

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
