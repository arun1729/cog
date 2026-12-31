"""
sync() and close() return once what has been written is on disk: every
store and index file written since it was last synced is fsynced, the store
before the index that points into it. Writes themselves do not fsync (a bulk
load would crawl), and a table nothing was written to costs nothing.

os.fsync is wrapped to see which files are synced, and when.
"""
import hashlib
import os
import shutil

import pytest

import cog.core
from cog.config import CogConfig
from cog.torque import Graph

HOME = "/tmp/SyncToDiskTest"
GRAPH_DIR = os.path.join(HOME, "home", "g")


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def open_graph(flush_interval=1):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    return Graph("g", config=config, flush_interval=flush_interval)


class Synced:
    """What has been fsynced since the last clear(), by file name."""

    def __init__(self, monkeypatch):
        self.inodes = []
        self.device_flushes = 0
        real_fsync, real_flush = os.fsync, cog.core._flush_device

        def fsync(fd):
            self.inodes.append(os.fstat(fd).st_ino)
            real_fsync(fd)

        def flush_device(path):
            self.device_flushes += 1
            real_flush(path)

        monkeypatch.setattr(os, "fsync", fsync)
        monkeypatch.setattr(cog.core, "_flush_device", flush_device)

    def clear(self):
        del self.inodes[:]
        self.device_flushes = 0

    def names(self):
        """Names of the graph's files that were synced, in order."""
        by_inode = {os.stat(os.path.join(GRAPH_DIR, name)).st_ino: name for name in os.listdir(GRAPH_DIR)}
        return [by_inode[inode] for inode in self.inodes if inode in by_inode]

    def directory_synced(self):
        return os.stat(GRAPH_DIR).st_ino in self.inodes


@pytest.fixture
def synced(monkeypatch):
    return Synced(monkeypatch)


def contents():
    """A digest of every file of the graph, as the operating system has it."""
    digests = {}
    for name in os.listdir(GRAPH_DIR):
        with open(os.path.join(GRAPH_DIR, name), "rb") as f:
            digests[name] = hashlib.sha1(f.read()).hexdigest()
    return digests


def changed(before):
    after = contents()
    return sorted(name for name in after if before.get(name) != after[name])


def table_of(name):
    return name.split("-")[0]


BASE = ([("s%d" % i, "type", "Person") for i in range(20)] + [("s%d" % i, "knows", "s%d" % (i + 1)) for i in range(20)]
        + [("x", "untouched", "y")])

WRITES = {
    "put": lambda g: g.put("s3", "knows", "s9"),
    "put_new_predicate": lambda g: g.put("s3", "likes", "tea"),
    "put_batch": lambda g: g.put_batch([("n%d" % i, "knows", "s1") for i in range(30)]),
    "delete": lambda g: g.delete("s3", "type", "Person"),
    "delete_last_value": lambda g: g.delete("s3", "knows", "s4"),
    "delete_batch": lambda g: g.delete_batch([("s3", "type", "Person"), ("s4", "type", "Person")]),
    "update": lambda g: g.put("s3", "knows", "s7", update=True),
    "put_embedding": lambda g: g.put_embedding("s3", [0.1, 0.2, 0.3]),
    # the key is alone in its index bucket, so only the index is written
    "delete_embedding": lambda g: g.delete_embedding("s5"),
}
try:
    import rdflib  # noqa: F401
    WRITES["sparql_update"] = lambda g: g.sparql_update(
        "DELETE { <s3> <knows> ?o } INSERT { <s3> <knows> <s8> } WHERE { <s3> <knows> ?o }")
except ImportError:
    pass


@pytest.mark.parametrize("flush_interval", [1, 0, 50])
@pytest.mark.parametrize("ending", ["sync", "close"])
@pytest.mark.parametrize("api", sorted(WRITES))
def test_what_a_write_changed_is_synced_by_sync_and_by_close(api, ending, flush_interval, synced):
    g = open_graph(flush_interval)
    g.put_batch(BASE)
    g.put_embedding("s5", [0.5, 0.5, 0.5])
    g.sync()
    before = contents()
    synced.clear()

    WRITES[api](g)
    assert synced.inodes == []                      # a write does not sync

    if ending == "sync":
        g.sync()
    else:
        g.close()
    touched = changed(before)
    assert touched, "the write changed no file"
    names = synced.names()
    assert sorted(names) == touched                 # all of them, each once, and nothing else
    assert synced.device_flushes == 1
    # the store of a table is synced before its index
    for name in names:
        if "-index-" in name:
            stores = [i for i, other in enumerate(names) if "-store-" in other and table_of(other) == table_of(name)]
            assert not stores or stores[0] < names.index(name)
    assert not any(table_of(name) == table_of_predicate("untouched") for name in names)

    if ending == "sync":
        synced.clear()
        g.sync()                                    # nothing written since: nothing to sync
        assert synced.inodes == [] and synced.device_flushes == 0
        g.close()
        assert synced.inodes == [] and synced.device_flushes == 0


def table_of_predicate(predicate):
    from cog.database import hash_predicate
    return hash_predicate(predicate)


def test_a_handle_that_only_reads_syncs_nothing(synced):
    g = open_graph()
    g.put_batch(BASE)
    g.close()
    synced.clear()
    g = open_graph()
    assert len(g.v("s3").out("knows").all()["result"]) == 1
    assert g.v().count() > 0 and len(g.triples()) == len(BASE)
    g.v("s3").out("no-such-predicate").all()
    g.sync()
    g.close()
    assert synced.inodes == [] and synced.device_flushes == 0


@pytest.mark.skipif(os.name == "nt", reason="a directory cannot be synced on Windows")
def test_the_directory_is_synced_with_the_files_created_in_it(synced):
    g = open_graph()
    g.put("alice", "knows", "bob")
    synced.clear()
    g.sync()
    assert synced.directory_synced()
    names = synced.names()
    assert len(names) == len(os.listdir(GRAPH_DIR)) and len(names) == len(set(names))
    g.close()


def test_a_graph_synced_and_closed_reads_back(synced):
    g = open_graph(flush_interval=0)
    g.put_batch(BASE)
    g.sync()
    g.put("late", "knows", "s1")
    g.close()
    assert synced.names()
    g = open_graph()
    assert sorted(g.triples()) == sorted(BASE + [("late", "knows", "s1")])
    g.close()


@pytest.mark.parametrize("ending", ["sync", "close"])
def test_a_sync_that_fails_is_raised_and_close_still_closes(ending, monkeypatch):
    g = open_graph()
    g.put_batch(BASE)
    tables = [table for space in g.cog.namespaces.values() for table in (space or {}).values()]
    real = os.fsync

    def failing(fd):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(os, "fsync", failing)
    with pytest.raises(OSError):
        g.sync() if ending == "sync" else g.close()
    monkeypatch.setattr(os, "fsync", real)
    if ending == "sync":
        g.sync()                                    # still owed, and done now
        g.close()
    assert tables and all(table.store.store_file.closed for table in tables)
    assert all(index.db.closed for table in tables for index in table.indexer.index_list)
    g = open_graph()
    assert sorted(g.triples()) == sorted(BASE)
    g.close()


@pytest.mark.parametrize("discard", ["truncate", "drop"])
def test_files_about_to_be_deleted_are_not_synced(discard, synced):
    """The files are not written to disk only to be deleted. That they are
    gone is: by drop() itself, and after truncate() by the next sync() or
    close(), like anything else done to a graph that stays open."""
    g = open_graph()
    g.put_batch(BASE)
    directory, home = os.stat(GRAPH_DIR).st_ino, os.stat(os.path.dirname(GRAPH_DIR)).st_ino
    synced.clear()
    if discard == "truncate":
        g.truncate()
        # Nothing was synced while the old files were there. (Not checked by
        # their inode numbers after this point: a file system may give the
        # number of a deleted file to the next file created.)
        assert synced.inodes == [] and synced.device_flushes == 0
        assert os.listdir(GRAPH_DIR) == []
        g.close()
        if os.name != "nt":
            assert synced.inodes == [directory] and synced.device_flushes == 1
    else:
        g.drop()
        if os.name != "nt":
            assert synced.inodes == [home] and synced.device_flushes == 1
        else:
            assert synced.inodes == []


def test_a_graph_emptied_and_written_again_syncs_its_directory_once(synced):
    g = open_graph()
    g.put_batch(BASE)
    g.truncate()
    g.put("alice", "knows", "bob")
    directory = os.stat(GRAPH_DIR).st_ino
    synced.clear()
    g.close()
    assert len(synced.names()) == len(os.listdir(GRAPH_DIR))
    if os.name != "nt":
        assert synced.inodes.count(directory) == 1 and synced.device_flushes == 1
    g = open_graph()
    assert g.triples() == [("alice", "knows", "bob")]
    g.close()


@pytest.mark.skipif(os.name == "nt", reason="open files cannot be removed on Windows")
def test_close_returns_when_the_files_have_been_removed(synced):
    """A program that deletes the directory before it closes the graph."""
    g = open_graph()
    g.put_batch(BASE)
    shutil.rmtree(HOME)
    g.sync()
    g.put("late", "knows", "s1")
    g.close()
