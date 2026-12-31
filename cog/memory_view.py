"""
In-memory adjacency view with demand paging.

Loads edges from a predicate table in pages using a resumable scanner.
On a cache miss, falls back to a single-key disk read and caches the
result so the same vertex never misses twice.

Writes are applied inline via add_edge / remove_edge so the view
never goes stale relative to disk.

Invariant: an adjacency entry that is present is complete and current. While
the table is only partly loaded, a write to a vertex the view has not seen
loads that vertex from disk first; otherwise the entry would hold the new
edge alone and hide the vertex's existing ones. Page loads only add entries
for vertices that have none, so a record read by a scan that was paused
across a write never replaces a newer entry.

Pure Python, no external dependencies.
"""

from cog.database import out_nodes, in_nodes

_PRESENT = True

DEFAULT_PAGE_SIZE = 50_000


def _targets(value):
    """Adjacency dict for one record value.

    A multi-value record materializes as a list (or set) of targets. A
    single-value record, written by Cog.put_new_edge, holds its one target as
    a bare string, and iterating that would index each character as a
    separate neighbor.
    """
    if isinstance(value, str):
        return {value: _PRESENT}
    return dict.fromkeys(value, _PRESENT)


class NoEdges:
    """What a lookup gets for a predicate that has no table: the reading
    side of a MemoryView with nothing in it. Asking for the edges of a
    predicate nothing is stored under must not create its table."""

    fully_loaded = True

    def get_out(self, node_id):
        return None

    def get_in(self, node_id):
        return None

    def out_edges(self):
        return []


NO_EDGES = NoEdges()


class MemoryView:

    def __init__(self, table, page_size=None, shared_out=None, shared_in=None):
        self._table = table
        self._page_size = page_size or DEFAULT_PAGE_SIZE
        self._out = shared_out if shared_out is not None else {}
        self._in = shared_in if shared_in is not None else {}
        self._shared = shared_out is not None
        if self._shared:
            self._scanner = None
            self._fully_loaded = True
        else:
            self._scanner = table.indexer.scanner(table.store)
            self._fully_loaded = False
            self._load_page()

    def _load_page(self):
        if self._fully_loaded:
            return
        count = 0
        for record in self._scanner:
            self._ingest_record(record)
            count += 1
            if count >= self._page_size:
                return
        self._fully_loaded = True
        self._scanner = None

    def _ingest_record(self, record):
        key_bytes = record.key
        if not isinstance(key_bytes, (bytes, bytearray)):
            return
        prefix = key_bytes[0:1]
        node = key_bytes[1:].decode('utf-8')
        if prefix == b'\x00':
            index = self._out
        elif prefix == b'\x01':
            index = self._in
        else:
            return
        if node not in index:
            index[node] = _targets(record.value)

    def _demand_load(self, node_id, direction):
        """Single-key disk read on cache miss. Caches the result."""
        indexer = self._table.indexer
        store = self._table.store
        if direction == 'out':
            record = indexer.get(out_nodes(node_id), store)
            if record is not None:
                self._out[node_id] = _targets(record.value)
                return self._out[node_id]
            self._out[node_id] = {}
            return None
        else:
            record = indexer.get(in_nodes(node_id), store)
            if record is not None:
                self._in[node_id] = _targets(record.value)
                return self._in[node_id]
            self._in[node_id] = {}
            return None

    def load_more(self):
        self._load_page()

    @property
    def fully_loaded(self):
        return self._fully_loaded

    def _entry(self, node_id, direction):
        """The adjacency dict of node_id, read from disk first if this view
        has not loaded the node yet. Never None."""
        index = self._out if direction == 'out' else self._in
        entry = index.get(node_id)
        if entry is None:
            if not self._fully_loaded:
                self._demand_load(node_id, direction)
                entry = index.get(node_id)
            if entry is None:
                entry = index[node_id] = {}
        return entry

    def add_edge(self, src, tgt):
        self._entry(src, 'out')[tgt] = _PRESENT
        self._entry(tgt, 'in')[src] = _PRESENT

    def remove_edge(self, src, tgt):
        self._entry(src, 'out').pop(tgt, None)
        self._entry(tgt, 'in').pop(src, None)

    def replace_out(self, src, new_tgt):
        old = self._out.get(src)
        if old is None and not self._fully_loaded:
            # src was never loaded, and disk already holds the new edge, so
            # its previous targets are unknown: drop src from every in-entry.
            for sources in self._in.values():
                sources.pop(src, None)
        elif old:
            for t in old:
                i = self._in.get(t)
                if i is not None:
                    i.pop(src, None)
        self._out[src] = {new_tgt: _PRESENT}
        self._entry(new_tgt, 'in')[src] = _PRESENT

    def clear(self):
        self._out.clear()
        self._in.clear()
        if not self._shared:
            self._scanner = self._table.indexer.scanner(self._table.store)
            self._fully_loaded = False

    def out_edges(self):
        """Snapshot of every (source, targets) pair in the table, loading
        whatever part of it has not been paged in yet."""
        while not self._fully_loaded:
            self._load_page()
        return [(src, tuple(tgts)) for src, tgts in self._out.items() if tgts]

    def get_out(self, node_id):
        result = self._out.get(node_id)
        if result is not None:
            return result if result else None
        if not self._fully_loaded:
            return self._demand_load(node_id, 'out')
        return None

    def get_in(self, node_id):
        result = self._in.get(node_id)
        if result is not None:
            return result if result else None
        if not self._fully_loaded:
            return self._demand_load(node_id, 'in')
        return None
