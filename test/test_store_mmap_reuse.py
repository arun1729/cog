"""
The store reads records through a read-only mmap of its file. A read that
follows a buffered write flushes the writer first; it must not also build a
new mapping when the record it wants lies inside the one it already has.

A new mapping costs an open, an mmap and a munmap for every such read, and
on macOS CPython's mmap constructor forces a full disk sync as well. A bulk
load in batch mode makes one such read per record once the tables have
outgrown the record cache, and ran at a few hundred triples a second.

These tests count mappings, not time, so they hold on every platform.
"""
import shutil

import pytest

import cog.core
from cog.config import CogConfig
from cog.torque import Graph

HOME = "/tmp/StoreMmapReuseTest"


def open_graph(**kwargs):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    # Other test modules set the module-level CUSTOM_COG_DB_PATH and leave it set;
    # a CogConfig copies it at construction and it overrides the path given here.
    config.CUSTOM_COG_DB_PATH = None
    return Graph("g", config=config, **kwargs)


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


@pytest.fixture
def mappings_built(monkeypatch):
    """The store files for which a new mapping was built, one entry each time."""
    built = []
    refresh = cog.core.Store._refresh_mmap

    def counted(self):
        before = self._mmap
        refresh(self)
        if self._mmap is not before:
            built.append(self.store)

    monkeypatch.setattr(cog.core.Store, "_refresh_mmap", counted)
    return built


def forget_cached_records(g):
    """Leave the graph as a large one is, with most records in neither the
    record cache nor the dedupe cache, so that reads go to the file."""
    g.cog.cache.clear()
    for table in g.cog.namespaces[g.graph_name].values():
        table.store.store_cache.cache.clear()


def targets(g, subject):
    return sorted(r["id"] for r in g.v(subject).out("knows").all()["result"])


def test_a_batch_that_reads_old_records_keeps_its_mapping(mappings_built):
    g = open_graph()
    g.put_batch([("s%d" % i, "knows", "a%d" % i) for i in range(400)])
    forget_cached_records(g)
    del mappings_built[:]
    # every put reads its subject's record from the file, then writes
    g.put_batch([("s%d" % i, "knows", "b%d" % i) for i in range(400)])
    # one first mapping for each of the three store files at most; it used
    # to be a new one for every record read, several hundred here
    assert len(mappings_built) <= 4, len(mappings_built)
    for i in (0, 123, 399):
        assert targets(g, "s%d" % i) == ["a%d" % i, "b%d" % i]
    g.close()
    g = open_graph()
    assert len(g.triples()) == 800
    assert all(targets(g, "s%d" % i) == ["a%d" % i, "b%d" % i] for i in range(400))
    g.close()


def test_writes_flushed_by_hand_keep_the_mapping_too(mappings_built):
    """flush_interval=0 leaves every write buffered until sync(), like a batch."""
    g = open_graph(flush_interval=0)
    for i in range(200):
        g.put("s%d" % i, "knows", "a%d" % i)
    g.sync()
    forget_cached_records(g)
    del mappings_built[:]
    for i in range(200):
        g.put("s%d" % i, "knows", "b%d" % i)
    assert len(mappings_built) <= 4, len(mappings_built)
    g.sync()
    g.close()
    g = open_graph()
    assert all(targets(g, "s%d" % i) == ["a%d" % i, "b%d" % i] for i in range(200))
    g.close()


@pytest.mark.parametrize("flush_interval", [1, 0, 50])
def test_records_written_after_the_mapping_was_built_are_read(flush_interval):
    """The mapping is kept, so it has to be replaced when a read reaches
    past its end, and records inside it whose links were rewritten in place
    have to show their new links."""
    g = open_graph(flush_interval=flush_interval)
    g.put_batch([("s%d" % i, "knows", "a%d" % i) for i in range(150)])
    forget_cached_records(g)
    assert all(targets(g, "s%d" % i) == ["a%d" % i] for i in range(150))  # builds the mappings
    for round_ in ("b", "c"):
        g.put_batch([("s%d" % i, "knows", "%s%d" % (round_, i)) for i in range(0, 150, 2)]
                    + [("%s-new%d" % (round_, i), "knows", "a%d" % i) for i in range(40)])
        forget_cached_records(g)
        for i in range(150):
            expected = ["a%d" % i] + (["b%d" % i] if i % 2 == 0 else []) + (
                ["c%d" % i] if i % 2 == 0 and round_ == "c" else [])
            assert targets(g, "s%d" % i) == sorted(expected)
        assert targets(g, "%s-new7" % round_) == ["a7"]
        assert sorted(r["id"] for r in g.v("a7").inc("knows").all()["result"]) == sorted(
            ["s7"] + ["%s-new7" % r for r in ("b", "c") if r <= round_])
    g.sync()
    g.close()
    g = open_graph()
    assert targets(g, "s10") == ["a10", "b10", "c10"] and targets(g, "s11") == ["a11"]
    g.close()
