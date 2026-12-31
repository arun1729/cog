import mmap
import struct
import os
import os.path
import time
import logging
import threading
import queue
# from profilehooks import profile
from cog.store_cache import StoreCache
from cog.codec import (
    SpindleCodec,
    detect_codec,
)
from cog.config import INDEX_BLOCK_LEN as _DEFAULT_INDEX_BLOCK_LEN
import xxhash

# Zero-byte sentinel for new indexes: ftruncate provides these for free.
# Identical to struct.pack('<q', 0) — 8 bytes of 0x00.
_ZERO_BLOCK = b'\x00' * _DEFAULT_INDEX_BLOCK_LEN

# Pre-compiled struct for int64 LE — avoids re-parsing '<q' on every call.
_I64 = struct.Struct('<q')
_i64_pack = _I64.pack
_i64_unpack_from = _I64.unpack_from

try:
    import fcntl
    _F_FULLFSYNC = getattr(fcntl, 'F_FULLFSYNC', None)  # macOS
except ImportError:  # Windows
    _F_FULLFSYNC = None


# Writing to disk. sync() and close() fsync every store and index file that
# has been written since it was last synced. Nothing else does: a write
# hands its data to the operating system and returns.

def _fsync_directory(path):
    """A file is only sure to be found again after a power failure once the
    directory it was created in has been written to disk as well. Not done
    on Windows, where a directory cannot be opened to be synced."""
    if os.name == 'nt':
        return
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass  # a file system that will not sync a directory
    finally:
        os.close(fd)


def _flush_device(path):
    """Have the drive that holds path write down what it has been handed.

    On macOS fsync() hands a file to the drive, and the drive may keep it in
    its own cache for a while; F_FULLFSYNC waits until the drive has written
    everything it holds. It takes milliseconds where fsync() takes
    microseconds, and it covers every file synced before it, so it is asked
    for once per sync() or close(), not once per file. Elsewhere fsync()
    itself waits for the device and there is nothing more to do.
    """
    if _F_FULLFSYNC is None:
        return
    try:
        fd = os.open(path, os.O_RDONLY)
    except OSError:
        return  # the files have been removed under the open handle
    try:
        fcntl.fcntl(fd, _F_FULLFSYNC)
    except OSError:
        pass  # a file system that does not offer it: fsync() is what there is
    finally:
        os.close(fd)


class TableMeta:
    __slots__ = ('name', 'namespace', 'db_instance_id', 'column_mode')

    def __init__(self, name, namespace, db_instance_id, column_mode):
        self.name = name
        self.namespace = namespace
        self.db_instance_id = db_instance_id
        self.column_mode = column_mode


class Table:

    def __init__(self, name, namespace, db_instance_id, config, column_mode=False, shared_cache=None,
                 flush_interval=1):
        self.logger = logging.getLogger('cog.table')
        self.config = config
        self.shared_cache = shared_cache
        self.flush_interval = flush_interval
        self.table_meta = TableMeta(name, namespace, db_instance_id, column_mode)
        self.indexer = self.__create_indexer()
        self.store = self.__create_store(shared_cache)

    def __create_indexer(self):
        return Indexer(self.table_meta, self.config, self.logger)

    def __create_store(self, shared_cache):
        return Store(self.table_meta, self.config, self.logger, shared_cache=shared_cache,
                     flush_interval=self.flush_interval)

    def sync(self, flush_device=True):
        """Write the table to disk: whatever of its store and index files
        has been written since it was last synced is fsynced. The store goes
        first, so that the index on disk never points at records that are
        not. Returns True if there was anything to sync.

        flush_device=False leaves out the last step (see _flush_device) for
        a caller that syncs several tables and takes that step once.
        """
        synced = self.store.sync()
        synced = self.indexer.sync() or synced
        if synced and flush_device:
            _flush_device(self.store.store)
        return synced

    def close(self, sync=True):
        """Close the table, writing it to disk first (see sync) unless
        sync=False, which is for files that are about to be deleted. If the
        sync fails the error is raised, and the files are closed all the
        same."""
        try:
            if sync:
                self.sync()
        finally:
            try:
                self.indexer.close()
            finally:
                self.store.close(sync=False)
        self.logger.info("closed table: " + self.table_meta.name)


class Record:
    '''
    Record is the basic unit of storage in cog.
    value_type: s - string, l - list, u - set
    timestamp: int64 nanoseconds since epoch. Stamped in Store.save at write time.
    '''
    __slots__ = ('key', 'value', 'timestamp',
                 'store_position', 'key_link', 'value_link', 'value_type')

    RECORD_LINK_NULL = -1
    VALUE_LINK_NULL = -1

    def __init__(self, key, value, store_position=None,
                 value_type="s", key_link=-1, value_link=-1, timestamp=None, **_ignored):
        self.key = key
        self.value = value
        self.store_position = store_position
        self.key_link = key_link
        self.value_link = value_link
        self.value_type = value_type
        self.timestamp = timestamp

    def set_store_position(self, pos):
        if type(pos) is not int:
            raise ValueError("store position must be int but provided : " + str(pos))
        self.store_position = pos

    def set_key_link(self, pos):
        self.key_link = pos

    def set_value_link(self, pos):
        self.value_link = pos

    def set_value(self, value):
        self.value = value

    def is_equal_val(self, other_record):
        return self.key == other_record.key and self.value == other_record.value

    def get_kv_tuple(self):
        return self.key, self.value

    def marshal(self, codec=None):
        """Serialize to on-disk bytes using the given codec (defaults to SpindleCodec)."""
        if codec is None:
            codec = SpindleCodec()
        return codec.encode_record(self)

    def is_empty(self):
        return self.key is None and self.value is None

    def __str__(self):
        return ("key: {}, value: {}, timestamp: {}, "
                "store_position: {}, key_link: {}, value_link: {}, value_type: {}").format(
            self.key, self.value, self.timestamp,
            self.store_position, self.key_link, self.value_link, self.value_type)

    @classmethod
    def unmarshal(cls, store_bytes, codec=None):
        """Deserialize from on-disk bytes using the given codec (defaults to SpindleCodec)."""
        if codec is None:
            codec = SpindleCodec()
        return codec.decode_record(store_bytes)

    @classmethod
    def __load_value(cls, store_pointer, val_list, store, linked_from=None):
        """loads value from the store

        linked_from is the position of the record whose value link is being
        followed. Every writer links a record to an older one, lower in the
        file, so a link that does not point lower is damage (releases up to
        4.0.3 could write a record linked to itself) and following it would
        never end: the chain stops there, with what has been read.
        """
        while store_pointer != Record.VALUE_LINK_NULL:
            if linked_from is not None and store_pointer >= linked_from:
                break
            rec = store.read(store_pointer)
            if rec is None:
                # dangling value link (e.g. store truncated by a crash) —
                # return what is intact rather than crash.
                break
            # Go by the collection being filled, not by this record's own
            # type: releases up to 4.0.3 could link a list record onto a
            # single-value record, and that record's value belongs to the
            # list like the others.
            if isinstance(val_list, list):
                val_list.append(rec.value)
            else:
                val_list.add(rec.value)
            linked_from = store_pointer
            store_pointer = rec.value_link
        return val_list

    @classmethod
    def materialize_values(cls, record, store):
        """Return a new Record with the full value chain materialized for
        list/set types. The original record is not mutated (important when
        it lives in the store cache). No-op copy for scalars."""
        if record.value_type == 'l':
            full_value = cls.__load_value(record.value_link, [record.value], store, record.store_position)
        elif record.value_type == 'u':
            full_value = cls.__load_value(record.value_link, {record.value}, store, record.store_position)
        else:
            return record
        out = Record(record.key, full_value, store_position=record.store_position,
                     value_type=record.value_type, key_link=record.key_link,
                     value_link=record.value_link, timestamp=record.timestamp)
        return out

    @classmethod
    # @profile
    def load_from_store(cls, position: int, store):
        record = store.read(position)
        if record is None:
            return None
        return cls.materialize_values(record, store)


class Index:

    def __init__(self, table_meta, config, logger, index_id=0):
        self.logger = logging.getLogger('cog.index')
        self.table = table_meta
        self.config = config
        self.name = self.config.cog_index(table_meta.namespace, table_meta.name, table_meta.db_instance_id, index_id)

        # Cache hot config values as instance vars (LOAD_FAST vs LOAD_ATTR chain)
        self._block_len = config.INDEX_BLOCK_LEN
        self._capacity = config.INDEX_CAPACITY

        self.empty_block = _ZERO_BLOCK if self._block_len == _DEFAULT_INDEX_BLOCK_LEN else b'\x00' * self._block_len

        # True while the file holds changes that have not been fsynced.
        self._unsynced = False
        if not os.path.exists(self.name):
            self._unsynced = True
            self.logger.info("creating index...")
            # ftruncate: O(1) — OS provides zero-filled pages lazily, no disk I/O.
            total_size = self._block_len * self._capacity
            fd = os.open(self.name, os.O_RDWR | os.O_CREAT, 0o644)
            os.ftruncate(fd, total_size)
            os.close(fd)
            self.logger.info("new index with capacity" + str(self._capacity) + "created: " + self.name)
        else:
            self.logger.info("Index: "+self.name+" already exists.")

        self.db = open(self.name, 'r+b')
        self.db_mem = mmap.mmap(self.db.fileno(), 0)
        self._closed = False

    def sync(self):
        """Write the index to disk if it has changed since it was last
        synced. Returns True if it had."""
        if self._closed or not self._unsynced:
            return False
        self.db_mem.flush()
        os.fsync(self.db.fileno())
        self._unsynced = False
        return True

    def close(self):
        if self._closed:
            return
        self._closed = True
        self.db_mem.flush()
        self.db_mem.close()
        self.db.close()

    def get_index_key(self, int_store_position):
        return _i64_pack(int_store_position)

    # @profile
    def put(self, key, store_position, store):
        """
        key chain
        :param key:
        :param store_position:
        :param store:
        :return:
        """

        """
        k5 -> k4 -> k3 -> k2 -> k1
        add: k6
        k6 -> k5 -> k4 -> k3 -> k2 -> k1
        add/update: k4
        1. k4 -> k6 -> k5 -> k4 -> k3 -> k2 -> k1
        2. k4 -> k6 -> k5 -> k3 -> k2 -> k1

        """
        block_len = self._block_len
        db_mem = self.db_mem
        orig_position = self.get_index(key)
        head_pos = _i64_unpack_from(db_mem, orig_position)[0]
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug('writing : %s current data at store position: %d', key, head_pos)
        existing_record = None if head_pos == 0 else store.read(head_pos)
        older_from = None  # where an older record of this key may be linked in
        if existing_record is None:
            # First record in the key bucket (or the head pointer dangles into
            # a truncated/corrupt region — abandon that chain), point next
            # link to null.
            store.update_record_link_inplace(store_position, Record.RECORD_LINK_NULL)
            key_link = store_position
        elif existing_record.key == key:
            # the record at the top of the bucket has the same key, update the record in place.
            # a new entry has been made to the store, update pre and next links.
            store.update_record_link_inplace(store_position, existing_record.key_link)
            key_link = existing_record.key_link
        else:
            # this is hash collision.
            # the record at the top of the bucket has a different key, add new record to the top of the bucket.
            # set next link to the record at the top of the bucket, prev is null by default, no need to set.
            store.update_record_link_inplace(store_position, existing_record.store_position)
            key_link = existing_record.store_position
            older_from = existing_record

        # Point the bucket at the new record. An index write is in the file
        # at once, while the record and the key link just written into it
        # may still be waiting in the store's write buffer (inside a batch,
        # or with a flush interval other than 1). Stopped in between, the
        # bucket would lead to a record that is not in the file, or to one
        # that does not lead on to the rest of the bucket, and every other
        # key of the bucket would be gone. So the buffer goes first.
        store.flush_buffer()
        db_mem[orig_position: orig_position + block_len] = _i64_pack(store_position)
        self._unsynced = True

        if older_from is not None:
            # Only now is an older record of this key unlinked from further
            # down the chain. Stopped before that, the key is in the chain
            # twice, the newer record first, which is the one a lookup and a
            # scan take; delete() unlinks both. Unlinked before the bucket
            # pointed at the new record, the key would be in the chain not
            # at all.
            prev_record = existing_record  # start with the head
            while existing_record.key_link != Record.RECORD_LINK_NULL:
                next_pos = existing_record.key_link
                # Head-only read (O(1)) instead of load_from_store (O(n))
                existing_record = store.read(next_pos)
                if existing_record is None:
                    break  # chain runs into an unreadable record
                if existing_record.key == key:
                    """
                    if same key found in bucket, update previous record in chain to point to key_link of this record
                    prev_rec -> current rec.key_link
                    curr_rec will not be linked in the bucket anymore.
                    """
                    store.update_record_link_inplace(prev_record.store_position, existing_record.key_link)
                    key_link = existing_record.key_link
                    # unlinked — don't advance prev_record
                else:
                    prev_record = existing_record

        return key_link

    def get_index(self, key):
        return self._block_len * cog_hash(key, self._capacity)

    def link_for_new_head(self, key, store):
        """The key link a record needs to become the head of key's bucket:
        the value put() will patch into it. A record saved with this link
        already in it is complete in the file before the index points at it.
        """
        head_pos = _i64_unpack_from(self.db_mem, self.get_index(key))[0]
        existing_record = None if head_pos == 0 else store.read(head_pos)
        if existing_record is None:
            return Record.RECORD_LINK_NULL
        if existing_record.key == key:
            return existing_record.key_link
        return existing_record.store_position

    # @profile
    def get(self, key, store):
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("GET: Reading index: %s", self.name)
        index_position = self.get_index(key)
        db_mem = self.db_mem
        store_pos = _i64_unpack_from(db_mem, index_position)[0]
        if store_pos == 0:
            return None
        # Walk the collision chain with head-only reads (O(1)); only
        # load_from_store (which materializes the value chain) for the match.
        record = store.read(store_pos)
        if record is None:
            return None
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("read record %s", record)

        if record.key == key:
            return Record.materialize_values(record, store)
        while record.key_link != Record.RECORD_LINK_NULL:
            if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
                self.logger.debug("record.key_link: %d", record.key_link)
            store_pos = record.key_link
            record = store.read(store_pos)
            if record is None:
                return None
            if record.key == key:
                return Record.materialize_values(record, store)
        return None

    def get_head_only(self, key, store):
        """
        Get only the head record without traversing the value chain.
        This is O(1) compared to get() which is O(n) for multi-value keys.

        Returns: (record, store_position) or (None, None)
        """
        index_position = self.get_index(key)
        store_position = _i64_unpack_from(self.db_mem, index_position)[0]
        if store_position == 0:
            return None, None
        # Head-only read, don't load value chain
        record = store.read(store_position)
        if record is None:
            return None, None

        if record.key == key:
            return record, store_position
        else:
            # Hash collision - follow key_link chain
            while record.key_link != Record.RECORD_LINK_NULL:
                store_position = record.key_link
                record = store.read(store_position)
                if record is None:
                    return None, None
                if record.key == key:
                    return record, store_position
        return None, None

    '''
        Iterates through all records in the index, following key_link chains for hash collisions.
    '''

    def scanner(self, store):
        block_len = self._block_len
        db_mem = self.db_mem
        mem_len = len(db_mem)
        scan_cursor = 0
        while scan_cursor + block_len <= mem_len:
            store_position = _i64_unpack_from(db_mem, scan_cursor)[0]
            if store_position == 0:
                scan_cursor += block_len
                continue

            # Load head record and follow key_link chain to get all records in this bucket
            first_key = None
            seen_keys = None
            while store_position != Record.RECORD_LINK_NULL:
                record = Record.load_from_store(store_position, store)
                if record is None:
                    # unreadable record (e.g. store truncated by a crash) —
                    # skip the rest of this bucket chain but keep scanning
                    # the remaining buckets, otherwise one bad record hides
                    # every record after it.
                    self.logger.error(
                        "unreadable record at store position %d; skipping rest of bucket chain",
                        store_position)
                    break
                store_position = record.key_link
                # A write cut short can leave an older record of a key
                # further down its chain. The first one is the current one,
                # as for a lookup; later ones are skipped.
                if first_key is None:
                    first_key = record.key
                elif seen_keys is None:
                    if record.key == first_key:
                        continue
                    seen_keys = {first_key, record.key}
                elif record.key in seen_keys:
                    continue
                else:
                    seen_keys.add(record.key)
                yield Record(record.key, record.value)

            scan_cursor += block_len

    def delete(self, key, store):
        """
               k5 -> k4 -> k3 -> k2 -> k1
               del: k3
               k5 -> k4 -> k2 -> k1

        Every record of the key in the chain is unlinked, not only the first
        one. A write cut short can leave an older record of the key further
        down (see put()); left there, it would be the key's record again
        once the current one is gone, and what was deleted would be back.
        The older ones are unlinked first: stopped at any point, the key has
        its current record or none.
        """
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("DELETE: Reading index: %s", self.name)
        block_len = self._block_len
        db_mem = self.db_mem
        index_position = self.get_index(key)

        head_pos = _i64_unpack_from(db_mem, index_position)[0]
        if head_pos == 0:
            return False

        # delete only needs key/key_link/store_position — head-only reads (O(1))
        # instead of load_from_store, which would materialize the value chain.
        record = store.read(head_pos)
        if record is None:
            return False
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("read record %s", record)

        current = None         # the key's first record: the one a lookup returns
        before_current = None  # the record linked to it (None: it is the head)
        after_current = None   # where the chain goes on behind it
        linked = None          # the last record walked that is still in the chain
        while True:
            next_pos = record.key_link
            if record.key != key:
                linked = record
            elif current is None:
                current, before_current, after_current = record, linked, next_pos
                linked = record
            else:
                # an older record of the key: goes before the current one does
                store.update_record_link_inplace(linked.store_position, next_pos)
                if linked is current:
                    after_current = next_pos
            if next_pos == Record.RECORD_LINK_NULL:
                break
            record = store.read(next_pos)
            if record is None:
                break  # chain runs into an unreadable record

        if current is None:
            return False
        if before_current is not None:
            # update in place the key link pointer of previous record
            store.update_record_link_inplace(before_current.store_position, after_current)
            return True
        # The key's record is the head of the bucket: point the index to the
        # next record in the chain, or clear the bucket. As in put(), the
        # index is written only once the links it relies on are in the file.
        store.flush_buffer()
        if after_current != Record.RECORD_LINK_NULL:
            db_mem[index_position:index_position + block_len] = _i64_pack(after_current)
        else:
            db_mem[index_position:index_position + block_len] = self.empty_block
        self._unsynced = True
        return True

    def flush(self):
        self.db_mem.flush()


class Store:
    """
    Store manages persistence of records to disk with configurable flush behavior.
    
    Args:
        flush_interval: Number of writes before auto-flush. 
                       1 = flush every write (safest, default)
                       0 = manual flush only (fastest, use sync())
                       N>1 = flush every N writes with async background thread

    Whatever the interval, and inside a batch too, a record and its links
    are handed to the operating system before an index is pointed at them
    (Index.put and Index.delete call flush_buffer()). A process that is
    stopped therefore never leaves an index pointing at data that was still
    in its own write buffer. The interval decides when the writes nothing
    depends on yet are handed over. None of this is an fsync: sync() and
    close() are what write the file to disk.
    """

    def __init__(self, tablemeta, config, logger, caching_enabled=True, shared_cache=None,
                 flush_interval=1):
        self.caching_enabled = caching_enabled
        self.batch_mode = False  # When True, defers flush() until end_batch()
        self.logger = logging.getLogger('cog.store')
        self.tablemeta = tablemeta
        self.config = config
        self.flush_interval = flush_interval
        self.write_count = 0
        self._closed = False
        # True when there are buffered writes the OS (and therefore the read
        # mmap) cannot yet see. The mmap maps the same file the buffered writer
        # appends to, so a read must flush before trusting it. Cleared whenever
        # the write buffer is actually flushed.
        self._dirty = False
        # True while the file holds writes that have not been fsynced: set
        # by every write, cleared by sync() and close().
        self._unsynced = False

        self.store = self.config.cog_store(
            tablemeta.namespace, tablemeta.name, tablemeta.db_instance_id)
        # Resolved once so _refresh_mmap reopens this exact file even if the
        # process later changes its working directory.
        self._store_abspath = os.path.abspath(self.store)
        self.store_cache = StoreCache(self.store, shared_cache)
        fd = os.open(self.store, os.O_RDWR | os.O_CREAT, 0o644)
        self.store_file = os.fdopen(fd, 'rb+')

        file_size = os.fstat(self.store_file.fileno()).st_size
        self.codec = detect_codec(self.store_file, file_size)
        if file_size == 0:
            self.codec.write_header(self.store_file)
            self.store_file.flush()
            self._unsynced = True
        self.created_at = self.codec.created_at
        self.data_start = self.codec.HEADER_SIZE

        # Thread safety
        self._lock = threading.Lock()

        # Read-only mmap for fast-path reads. Writes go through the fd.
        self._mmap = None
        self._refresh_mmap()

        # Auto-enable async flush when interval > 1
        self._use_async = flush_interval > 1
        if self._use_async:
            self._flush_queue = queue.Queue()
            self._flush_thread = threading.Thread(target=self._flush_worker, daemon=True)
            self._flush_thread.start()
            self._shutdown = False

        logger.info(f"Store init: {self.store} (flush_interval={flush_interval}, codec=v{self.codec.VERSION})")

    def _refresh_mmap(self):
        try:
            size = os.fstat(self.store_file.fileno()).st_size
        except (OSError, ValueError):
            return
        if size <= self.data_start:
            return
        current = self._mmap
        if current is not None and len(current) >= size:
            return
        # Map through a private read-only descriptor, never store_file's.
        # On Windows, CPython's mmap constructor seeks the descriptor it is
        # given to offset 0. Doing that to store_file desynchronises its
        # buffered position, so a later flush()/close() rewinds to a negative
        # offset and fails with OSError [Errno 22]. mmap keeps its own
        # duplicate of the handle, so the private descriptor closes at once.
        try:
            fd = os.open(self._store_abspath,
                         os.O_RDONLY | getattr(os, "O_BINARY", 0))
        except OSError:
            return  # keep the current mapping; reads fall back to store_file
        try:
            self._mmap = mmap.mmap(fd, 0, access=mmap.ACCESS_READ)
        finally:
            os.close(fd)
        if current is not None:
            current.close()

    def _flush_worker(self):
        """Background thread that processes flush requests."""
        while True:
            try:
                # Wait for flush signal (blocks until item available)
                item = self._flush_queue.get(timeout=1.0)
                if item == "SHUTDOWN":
                    # Drain remaining items and shutdown
                    while not self._flush_queue.empty():
                        try:
                            self._flush_queue.get_nowait()
                            self._flush_queue.task_done()
                        except queue.Empty:
                            break
                    self._flush_queue.task_done()
                    break
                # Perform actual flush (check if not closed)
                if not self._closed:
                    with self._lock:
                        if not self._closed:
                            self.store_file.flush()
                            self._dirty = False
                self._flush_queue.task_done()
            except queue.Empty:
                # Timeout - check if we should continue
                if getattr(self, '_shutdown', False):
                    break
                continue

    def _request_flush(self):
        """Request a flush - async if interval > 1, sync otherwise."""
        if self._closed:
            return
        if self._use_async:
            self._flush_queue.put("FLUSH")
        else:
            self.store_file.flush()
            self._dirty = False

    def _handle_write_flush(self):
        """Increment write count and trigger flush if threshold reached."""
        if not self.batch_mode:
            self.write_count += 1
            if self.flush_interval > 0 and self.write_count >= self.flush_interval:
                self._request_flush()
                self.write_count = 0

    def sync(self):
        """
        Hand all pending writes to the operating system and, if the file has
        been written since it was last synced, have it written to disk
        (fsync). Blocks until that is done. Returns True if there was
        anything to write to disk.
        """
        if self._closed:
            return False
        with self._lock:
            if not self._closed:
                self.store_file.flush()
                self._dirty = False
        if self._use_async:
            # Wait for async queue to drain
            self._flush_queue.join()
        with self._lock:
            if self._closed or not self._unsynced:
                return False
            self.store_file.flush()
            self._dirty = False
            os.fsync(self.store_file.fileno())
            self._unsynced = False
        return True

    def close(self, sync=True):
        """Close the store, ensuring all data is flushed, and written to
        disk (see sync) unless sync=False. If writing it to disk fails the
        error is raised, and the file is closed all the same."""
        if self._closed:
            return
            
        # Mark as closed first
        self._closed = True
        
        if self._use_async:
            self._shutdown = True
            self._flush_queue.put("SHUTDOWN")
            self._flush_thread.join(timeout=5.0)
        
        with self._lock:
            try:
                self.store_file.flush()
                self._dirty = False
                if sync and self._unsynced:
                    os.fsync(self.store_file.fileno())
                    self._unsynced = False
            except ValueError:
                pass  # File already closed
            finally:
                self._mmap = None
                try:
                    self.store_file.close()
                except ValueError:
                    pass  # File already closed

    def flush_buffer(self):
        """Hand every buffered write to the operating system now, whatever
        the flush interval and whether or not a batch is open. Not an fsync:
        the data survives the process, not a power failure."""
        if self._closed or not self._dirty:
            return
        with self._lock:
            self.store_file.flush()
            self._dirty = False

    def begin_batch(self):
        """
        Enable batch mode - defers flush() until end_batch() is called.
        Use this when inserting many records for significantly better performance.
        """
        self.batch_mode = True

    def end_batch(self):
        """
        End batch mode and flush all pending writes to disk.
        """
        with self._lock:
            self.store_file.flush()
            self._dirty = False
        self.batch_mode = False

    def save(self, record):
        """
        Store data with configurable flush behavior.
        """
        # Stamp a fresh write timestamp inside the lock so positions and
        # timestamps are consistent under concurrent writers.
        with self._lock:
            record.timestamp = time.time_ns()
            self.store_file.seek(0, 2)
            store_position = self.store_file.tell()
            record.set_store_position(store_position)
            marshalled_record = self.codec.encode_record(record)
            self.store_file.write(marshalled_record)
            self._dirty = True
            self._unsynced = True

            if type(record.value) is list:
                # Lists persist as float64 arrays (int elements widen), so
                # normalize the in-memory record too — a cache hit must
                # return exactly what a disk read would.
                record.value = [float(e) for e in record.value]

            if self.caching_enabled:
                self.store_cache.put(store_position, record)

            # Handle flush based on interval
            self._handle_write_flush()

        return store_position

    def update_record_link_inplace(self, start_pos, int_value):
        """updates record link in store file in place"""
        if type(int_value) is not int:
            raise ValueError("store position must be int but provided : " + str(start_pos))

        byte_value = self.codec.key_link_bytes(int_value)
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug('update_record_link_inplace: %s', byte_value)

        with self._lock:
            self.store_file.seek(start_pos)
            self.store_file.write(byte_value)
            self._dirty = True
            self._unsynced = True

            if self.caching_enabled:
                cached = self.store_cache.peek(start_pos)
                if cached is not None:
                    cached.key_link = int_value

            self._handle_write_flush()

    # @profile
    def read(self, position):
        """Read a record from the store at the given byte position.

        The returned record may be a shared cached object.  Callers must
        not mutate it; treat it as read-only.
        """
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("store read request at position: %d", position)
        if self.caching_enabled:
            cached_record = self.store_cache.get(position)
            if cached_record is not None:
                return cached_record

        # Cache miss: we are about to read from the mmap/disk, which only
        # reflect data the OS has. If the buffered writer holds unflushed bytes
        # (batch mode, flush_interval > 1, or a pending async flush), flush them
        # first so the mmap is coherent. The fast path stays lock-free in the
        # common case because _dirty is almost always False under the default
        # per-write flush.
        if self._dirty:
            with self._lock:
                if self._dirty:
                    self.store_file.flush()
                    self._dirty = False
                    # The mapping is not rebuilt here. It maps the file, so
                    # it stays valid for every position inside it, links
                    # rewritten in place included, and it is replaced just
                    # below when the position asked for lies past its end.
                    # Rebuilding it for every read that follows a buffered
                    # write costs an open, an mmap and a munmap each time,
                    # and on macOS a full disk sync as well (CPython's mmap
                    # constructor calls fcntl(F_FULLFSYNC) there).

        # mmap fast path — decode directly from the mapped region, no
        # intermediate raw-bytes copy or seek/read syscalls.
        mm = self._mmap
        if mm is None or position + 17 > len(mm):
            self._refresh_mmap()
            mm = self._mmap
        if mm is not None and position + 17 <= len(mm):
            try:
                record, _ = self.codec.decode_at(mm, position)
            except (ValueError, KeyError, struct.error):
                pass
            else:
                record.store_position = position
                if self.caching_enabled:
                    with self._lock:
                        self.store_cache.put(position, record)
                return record

        # Fallback: position past the mapping or truncated mmap.
        # Acquire lock to prevent concurrent writers from moving the
        # shared fd seek pointer between our seek and read.
        with self._lock:
            self.store_file.seek(position)
            raw = self.codec.read_record(self.store_file)
        if raw is None:
            return None
        try:
            record = self.codec.decode_record(raw)
        except (ValueError, KeyError, struct.error):
            # corrupt record content (the mmap fast path above tolerates the
            # same errors) — treat as unreadable rather than crash the reader.
            return None
        record.store_position = position

        if self.caching_enabled:
            with self._lock:
                self.store_cache.put(position, record)

        return record


class Indexer:
    '''
    Manages indexes. Creates new index when an index is full.
    Searches all indexes for get requests.
    Provides same get/put/del method as single index but over multuple files.
    '''

    def __init__(self, tablemeta, config, logger):
        self.tablemeta = tablemeta
        self.config = config
        self.logger = logging.getLogger('cog.indexer')
        self.index_list = []  # future range index.
        self.index_id = 0
        self.load_indexes()
        # if no index currenlty exist, create new live index.
        if len(self.index_list) == 0:
            self.index_list.append(Index(tablemeta, self.config, logger, self.index_id))
            self.live_index = self.index_list[self.index_id]

    def sync(self):
        """Write every index that has changed to disk. Returns True if any
        had."""
        synced = False
        for idx in self.index_list:
            synced = idx.sync() or synced
        return synced

    def close(self):
        for idx in self.index_list:
            idx.close()

    def load_indexes(self):
        for f in os.listdir(self.config.cog_data_dir(self.tablemeta.namespace)):
            if f.endswith(('.v3_backup', '.v4_tmp')):
                continue
            if self.config.INDEX in f:
                if self.tablemeta.name == self.config.get_table_name(f):
                    self.logger.info("loading index file: " + f)
                    id = self.config.index_id(f)
                    index = Index(self.tablemeta, self.config, self.logger, id)
                    self.index_list.append(index)
                    # make the latest index the live index.
                    if id >= self.index_id:
                        self.index_id = id
                        self.live_index = index

    def link_for_new_head(self, key, store):
        return self.live_index.link_for_new_head(key, store)

    def put(self, key, store_position, store):
        resp = self.live_index.put(key, store_position, store)
        if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
            self.logger.debug("Key: %s indexed in: %s", key, self.live_index.name)
        return resp

    # @profile
    def get(self, key, store):
        for idx in self.index_list:
            result = idx.get(key, store)
            if result is not None:
                return result
        return None

    def get_head_only(self, key, store):
        """Get head record only, O(1) - doesn't traverse value chain."""
        for idx in self.index_list:
            record, pos = idx.get_head_only(key, store)
            if record is not None:
                return record, pos
        return None, None

    def scanner(self, store):
        for idx in self.index_list:
            if __debug__ and self.logger.isEnabledFor(logging.DEBUG):
                self.logger.debug("SCAN: index: %s", idx.name)
            for r in idx.scanner(store):
                yield r

    def delete(self, key, store):
        for idx in self.index_list:
            if idx.delete(key, store):
                return True
        return False

def cog_hash(string, index_capacity):
    return xxhash.xxh32(string, seed=2).intdigest() % index_capacity
