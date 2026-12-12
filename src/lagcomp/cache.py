"""Bounded store in front of the counters.

The store caches one counter snapshot per ``(facet, value)`` pair, so a probe
replayed against the same cell reads the counters only once.  It is a strict
LRU cache: at most ``capacity`` entries survive, capacity 0 switches the store
off and capacity 1 keeps only the most recent entry.  Newly ingested records
invalidate the whole store, so a cached counter can never disagree with the
index.
"""

from __future__ import annotations

from collections import OrderedDict

from .index import (decode_identifier, encode_identifier, shared_id_signature)
from .ingest import FACETS, FACET_POOLS, bump

DEFAULT_CAPACITY = 28
HEADER = b"XCLCP1"


def _varint_encode(number):
    out = bytearray()
    while True:
        byte = number & 0x7F
        number >>= 7
        if number:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _varint_decode(data, pos):
    shift = 0
    number = 0
    while True:
        byte = data[pos]
        pos += 1
        number |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return number, pos
        shift += 7


class Cache:
    """LRU store of per-cell counters keyed by ``(kind, value)``."""

    def __init__(self, index, capacity=DEFAULT_CAPACITY):
        self._index = index
        self._capacity = int(capacity)
        self._items = OrderedDict()

    @property
    def capacity(self):
        return self._capacity

    def invalidate(self):
        """Drop every cached cell (called when records are ingested)."""
        self._items.clear()

    def lookup(self, kind, value, meter=None):
        """Return the cached stat or ``None``; bookkeep hit versus miss."""
        if self._capacity <= 0:
            bump(meter, "cache_misses")
            return None
        item = self._items.get((kind, value))
        if item is None:
            bump(meter, "cache_misses")
            return None
        self._items.move_to_end((kind, value))
        bump(meter, "cache_hits")
        return {"n": int(item["n"]), "top": list(item["top"])}

    def store(self, kind, value, stat, meter=None):
        """Insert or refresh one cell, evicting the least recently used."""
        if self._capacity <= 0:
            return
        key = (kind, value)
        snapshot = {"n": int(stat["n"]), "top": list(stat["top"])}
        if key in self._items:
            self._items.move_to_end(key)
        self._items[key] = snapshot
        while len(self._items) > self._capacity:
            self._items.popitem(last=False)

    def peek(self, kind, value):
        item = self._items.get((kind, value))
        if item is None:
            return None
        return {"n": int(item["n"]), "top": list(item["top"])}

    def clear(self):
        self._items.clear()

    def entries(self):
        return [(kind, value, int(stat["n"]), list(stat["top"]))
                for (kind, value), stat in self._items.items()]

    def dump(self, meter=None):
        # Sorted encoding: cache content does not depend on probe order.
        rows = sorted(self._items.items(), key=lambda item: item[0])
        all_ids = [identifier for _, stat in rows for identifier in stat["top"]]
        signature = shared_id_signature(all_ids)
        body = bytearray()
        body += _varint_encode(len(rows))
        if signature is None:
            body.append(0)
        else:
            prefix, width = signature
            encoded_prefix = prefix.encode("utf-8")
            body.append(1)
            body += _varint_encode(len(encoded_prefix))
            body += encoded_prefix
            body += _varint_encode(width)
        for (kind, value), stat in rows:
            body.append(FACETS.index(kind))
            body.append(FACET_POOLS[kind].index(value))
            body += _varint_encode(stat["n"])
            head = list(stat["top"])
            body += _varint_encode(len(head))
            for identifier in head:
                encode_identifier(identifier, signature, body)
        return HEADER + bytes(body)
