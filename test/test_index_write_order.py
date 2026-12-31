"""
Writing a key that shares its index bucket with other keys puts the new
record at the head of the bucket's chain and unlinks the key's older record
from further down. The bucket has to point at the new record before the
older one is unlinked: stopped in between, the key is then in the chain
twice, newest first, and the older record is out of sight of lookups and
scans. The other way round, the key is in the chain not at all, and
everything stored under it is unreachable.

Failures are injected at the in-place link updates, which is where a full
disk or a killed process would cut the write short.
"""
import shutil

import pytest

import cog.core
from cog.config import CogConfig
from cog.torque import Graph

HOME = "/tmp/IndexWriteOrderTest"


@pytest.fixture(autouse=True)
def clean_home():
    shutil.rmtree(HOME, ignore_errors=True)
    yield
    shutil.rmtree(HOME, ignore_errors=True)


def open_graph(memory_view=False, capacity=2):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    config.INDEX_CAPACITY = capacity  # every key shares a bucket with others
    return Graph("g", config=config, use_memory_view=memory_view)


def follows(g, vertex):
    return sorted(r["id"] for r in g.v(vertex).out("follows").all()["result"])


EDGES = [("p%d" % i, "follows", "q%d" % j) for i in range(6) for j in range(3)]


def fail_at_link_update(monkeypatch, n, after=True):
    """The write stops at the n-th in-place link update: just after it has
    been made, or just before."""
    update = cog.core.Store.update_record_link_inplace
    calls = []

    def failing(self, start_pos, int_value):
        calls.append(start_pos)
        if len(calls) == n and not after:
            raise OSError(28, "No space left on device")
        update(self, start_pos, int_value)
        if len(calls) == n:
            raise OSError(28, "No space left on device")

    monkeypatch.setattr(cog.core.Store, "update_record_link_inplace", failing)
    return lambda: monkeypatch.setattr(cog.core.Store, "update_record_link_inplace", update)


@pytest.mark.parametrize("after", [True, False], ids=["after", "before"])
@pytest.mark.parametrize("fail_at", range(1, 9))
@pytest.mark.parametrize("subject", ["p0", "p3", "p5"])
def test_a_write_cut_short_never_makes_a_key_unreachable(subject, fail_at, after, monkeypatch):
    g = open_graph()
    g.put_batch(EDGES)
    g.close()
    g = open_graph()
    restore = fail_at_link_update(monkeypatch, fail_at, after)
    try:
        g.put(subject, "follows", "new")
    except OSError:
        pass
    restore()
    g.close()
    for memory_view in (False, True):
        g = open_graph(memory_view)
        for i in range(6):
            found = follows(g, "p%d" % i)
            assert [q for q in ("q0", "q1", "q2") if q not in found] == [], ("p%d" % i, found)
        for j in range(3):
            assert len(g.v("q%d" % j).inc("follows").all()["result"]) == 6
        g.close()


@pytest.mark.parametrize("fail_at", range(1, 9))
def test_a_key_left_in_a_bucket_twice_is_scanned_once(fail_at, monkeypatch):
    """What a write cut short between the two steps leaves behind: a scan,
    like a lookup, has to see the key once, with its newest values."""
    g = open_graph()
    g.put_batch(EDGES)
    g.close()
    g = open_graph()
    restore = fail_at_link_update(monkeypatch, fail_at)
    try:
        g.delete("p3", "follows", "q1")
    except OSError:
        pass
    restore()
    g.close()
    for memory_view in (False, True):
        g = open_graph(memory_view)
        scanned = sorted(t for t in g.triples() if t[1] == "follows")
        assert len(scanned) == len(set(scanned))
        by_lookup = sorted((s, "follows", o) for s in ("p%d" % i for i in range(6)) for o in follows(g, s))
        assert scanned == by_lookup
        g.close()


# ------------------------------------------- what a write cut short leaves behind
#
# Stopped between the two steps, a write leaves the key's older record further
# down the chain, out of sight of lookups and scans. Deleting the key later
# must not bring that older record back into sight.

REQUESTS = {
    "delete": lambda g, s: g.delete(s, "follows", "q1"),
    "put": lambda g, s: g.put(s, "follows", "new"),
    "delete_batch": lambda g, s: g.delete_batch([(s, "follows", "q0"), (s, "follows", "q1")]),
}
TARGETS = ("q0", "q1", "q2", "new")


def sources(g, vertex):
    return sorted(r["id"] for r in g.v(vertex).inc("follows").all()["result"])


@pytest.mark.parametrize("reopen", [True, False], ids=["reopened", "same-handle"])
@pytest.mark.parametrize("after", [True, False], ids=["after", "before"])
@pytest.mark.parametrize("fail_at", range(1, 9))
@pytest.mark.parametrize("subject", ["p0", "p3"])
@pytest.mark.parametrize("api", sorted(REQUESTS))
def test_edges_deleted_after_a_write_cut_short_stay_deleted(api, subject, fail_at, after, reopen, monkeypatch):
    g = open_graph()
    g.put_batch(EDGES)
    g.close()
    g = open_graph()
    restore = fail_at_link_update(monkeypatch, fail_at, after)
    try:
        REQUESTS[api](g, subject)
    except OSError:
        pass
    restore()
    if reopen:
        g.close()
        g = open_graph()
    for target in TARGETS:
        g.delete(subject, "follows", target)
    assert follows(g, subject) == []
    g.close()
    for memory_view in (False, True):
        g = open_graph(memory_view)
        assert follows(g, subject) == []
        assert [t for t in g.triples() if t[0] == subject] == []
        for target in TARGETS:
            assert subject not in sources(g, target)
        for i in range(6):
            if "p%d" % i != subject:
                assert follows(g, "p%d" % i) == ["q0", "q1", "q2"]
        g.close()


# ------------------------------------------------ a put after a write that failed
#
# put() skips a value it remembers having stored and links a new value onto
# the record it remembers. After a write that failed part-way, what it
# remembers must not be older than what the files hold.

def fail_at_flush(monkeypatch, n):
    """The n-th hand-over of buffered writes to the operating system fails."""
    flush = cog.core.Store.flush_buffer
    calls = []

    def failing(self):
        calls.append(1)
        if len(calls) == n:
            raise OSError(28, "No space left on device")
        flush(self)

    monkeypatch.setattr(cog.core.Store, "flush_buffer", failing)
    return lambda: monkeypatch.setattr(cog.core.Store, "flush_buffer", flush)


FAILURES = ([("link", n, after) for n in range(1, 7) for after in (True, False)]
            + [("flush", n, False) for n in range(1, 7)])
WRITES = {
    "delete": lambda g: g.delete("p3", "follows", "q1"),
    "delete_batch": lambda g: g.delete_batch([("p3", "follows", "q1")]),
    "update": lambda g: g.put("p3", "follows", "q2", update=True),
    "put": lambda g: g.put("p3", "follows", "m1"),
}


@pytest.mark.parametrize("follow_up", ["q1", "n1"])
@pytest.mark.parametrize("failure", FAILURES, ids=lambda f: "%s%d%s" % (f[0], f[1], "after" if f[2] else ""))
@pytest.mark.parametrize("api", sorted(WRITES))
def test_a_put_after_a_failed_write_goes_by_what_is_stored(api, failure, follow_up, monkeypatch):
    g = open_graph()
    g.put_batch(EDGES)
    g.close()
    g = open_graph()
    # Edges that are already there: put() now remembers the records of p3
    # and of q1.
    g.put("p3", "follows", "q0")
    g.put("p0", "follows", "q1")
    kind, n, after = failure
    if kind == "link":
        restore = fail_at_link_update(monkeypatch, n, after)
    else:
        restore = fail_at_flush(monkeypatch, n)
    try:
        WRITES[api](g)
    except OSError:
        pass
    restore()
    stored = follows(g, "p3")
    g.put("p3", "follows", follow_up)
    expected = sorted(set(stored) | {follow_up})
    assert follows(g, "p3") == expected
    assert "p3" in sources(g, follow_up)
    g.close()
    for memory_view in (False, True):
        g = open_graph(memory_view)
        assert follows(g, "p3") == expected
        assert "p3" in sources(g, follow_up)
        g.close()


# ------------------------------------------------------ a buffered write, killed
#
# With flush_interval=0, and inside put_batch() at any setting, records wait
# in the process before they reach the file, while an index write is in the
# file at once. A process killed in between must not leave an index bucket
# pointing at a record that is not in the file yet, or at one whose link to
# the rest of the bucket is not: every other key of that bucket would be gone.

def killed_copies(monkeypatch):
    """Copies of the files as a process killed at that moment would leave
    them: around every in-place link update, after every record saved and
    after every index write."""
    copies = []

    def copy():
        target = "%s-killed-%d" % (HOME, len(copies))
        shutil.rmtree(target, ignore_errors=True)
        shutil.copytree(HOME, target)
        copies.append(target)

    update = cog.core.Store.update_record_link_inplace
    save = cog.core.Store.save
    index_put = cog.core.Index.put

    def update_and_copy(self, start_pos, int_value):
        copy()
        update(self, start_pos, int_value)
        copy()

    def save_and_copy(self, record):
        position = save(self, record)
        copy()
        return position

    def put_and_copy(self, key, store_position, store):
        link = index_put(self, key, store_position, store)
        copy()
        return link

    monkeypatch.setattr(cog.core.Store, "update_record_link_inplace", update_and_copy)
    monkeypatch.setattr(cog.core.Store, "save", save_and_copy)
    monkeypatch.setattr(cog.core.Index, "put", put_and_copy)

    def stop():
        monkeypatch.setattr(cog.core.Store, "update_record_link_inplace", update)
        monkeypatch.setattr(cog.core.Store, "save", save)
        monkeypatch.setattr(cog.core.Index, "put", index_put)
        return copies

    return stop


def open_copy(path, capacity):
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=path)
    config.CUSTOM_COG_DB_PATH = None
    config.INDEX_CAPACITY = capacity
    return Graph("g", config=config, use_memory_view=False)


BUFFERED = {
    "put": (0, lambda g: g.put("p3", "follows", "new")),
    "put_batch": (1, lambda g: g.put_batch([("p3", "follows", "new"), ("n0", "follows", "q1")])),
    "put_batch_unflushed": (0, lambda g: g.put_batch([("p3", "follows", "new"), ("n0", "follows", "q1")])),
}


@pytest.mark.parametrize("capacity", [1, 2])
@pytest.mark.parametrize("api", sorted(BUFFERED))
def test_a_buffered_write_killed_at_any_step_keeps_every_other_edge(api, capacity, monkeypatch):
    flush_interval, request = BUFFERED[api]
    g = open_graph(capacity=capacity)
    g.put_batch(EDGES)
    g.close()
    config = CogConfig(COG_HOME="home", COG_PATH_PREFIX=HOME)
    config.CUSTOM_COG_DB_PATH = None
    config.INDEX_CAPACITY = capacity
    g = Graph("g", config=config, use_memory_view=False, flush_interval=flush_interval)
    stop = killed_copies(monkeypatch)
    request(g)
    copies = stop()
    g.close()
    assert len(copies) > 10
    lost = []
    try:
        for step, path in enumerate(copies):
            g = open_copy(path, capacity)
            scanned = set(g.triples())
            for i in range(6):
                found = follows(g, "p%d" % i)
                if [q for q in ("q0", "q1", "q2") if q not in found]:
                    lost.append((step, "p%d" % i, found))
            for j in range(3):
                if len([s for s in sources(g, "q%d" % j) if s.startswith("p")]) != 6:
                    lost.append((step, "q%d" % j, sources(g, "q%d" % j)))
            if [e for e in EDGES if e not in scanned]:
                lost.append((step, "scan", len(scanned)))
            g.close()
    finally:
        for path in copies:
            shutil.rmtree(path, ignore_errors=True)
    assert lost == []
