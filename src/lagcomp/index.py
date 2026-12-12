"""Counted cells, one per family and value.

Every accepted record lands in one cell per facet family.  Each cell keeps
the running count and the smallest ``TOP`` identifiers in sorted order, so the
stored state never depends on ingestion order.  The dump is a compact binary
encoding whose byte length is independent of both ingestion and dump order.
"""

from __future__ import annotations

import re

from .ingest import FACETS, FACET_POOLS, ID_FIELD, record_key, bump

KINDS = FACETS
TOP = 6
HEADER = b"LCP1"
_ID_TAIL = re.compile(r"^(.*?)([0-9]+)$")


def key_of(kind, record):
    """Value a canonical record contributes to ``kind``."""
    return record_key(kind, record)


def _varint_encode(number):
    if number < 0:
        raise ValueError("varint cannot encode %r" % number)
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
        if shift > 63:
            raise ValueError("varint too long")


def _id_signature(identifier):
    """Shared ``(prefix, digit width)`` when all ids share one, else None."""
    match = _ID_TAIL.match(identifier)
    if match is None:
        return None
    return match.group(1), len(match.group(2))


def shared_id_signature(identifiers):
    """One ``(prefix, width)`` for every id, or ``None`` when they differ."""
    identifiers = list(identifiers)
    if not identifiers:
        return ("", 0)
    signature = _id_signature(identifiers[0])
    if signature is None:
        return None
    for identifier in identifiers[1:]:
        if _id_signature(identifier) != signature:
            return None
    return signature


def encode_identifier(identifier, signature, buf):
    """Append one identifier to ``buf`` under the shared ``signature``."""
    if signature is None:
        encoded = identifier.encode("utf-8")
        buf += _varint_encode(len(encoded))
        buf += encoded
    else:
        tail = _ID_TAIL.match(identifier).group(2)
        buf += _varint_encode(int(tail))


def decode_identifier(data, pos, signature):
    """Read one identifier under the shared ``signature``."""
    if signature is None:
        id_len, pos = _varint_decode(data, pos)
        return data[pos:pos + id_len].decode("utf-8"), pos + id_len
    tail, pos = _varint_decode(data, pos)
    prefix, width = signature
    return prefix + str(tail).zfill(width), pos


class Index:
    """Counters keyed by ``(family, value)`` with bounded sorted heads."""

    def __init__(self):
        # (kind, value) -> [count, [smallest identifiers, <= TOP]]
        self._stats = {}

    def add(self, record, meter=None):
        identifier = record[ID_FIELD]
        for kind in KINDS:
            bump(meter, "index_ops")
            value = key_of(kind, record)
            cell = self._stats.get((kind, value))
            if cell is None:
                cell = [0, []]
                self._stats[(kind, value)] = cell
            cell[0] += 1
            head = cell[1]
            if len(head) < TOP or identifier < head[-1]:
                head.append(identifier)
                head.sort()
                if len(head) > TOP:
                    del head[TOP:]

    def entries(self):
        return len(self._stats)

    def keys(self):
        return list(self._stats)

    def examine(self, kind, value, meter=None):
        cell = self._stats.get((kind, value))
        if cell is None:
            return {"n": 0, "top": []}
        return {"n": int(cell[0]), "top": list(cell[1])}

    # -- binary encoding ----------------------------------------------------

    def dump(self, meter=None):
        items = sorted(self._stats.items())
        body = bytearray()
        body += _varint_encode(len(items))

        # Identifier compression: when every head id shares one prefix and one
        # digit width, store only the numeric tail.  Otherwise store strings.
        all_ids = [identifier for _, (_, head) in items for identifier in head]
        signature = shared_id_signature(all_ids)
        if signature is None:
            body.append(0)
        else:
            prefix, width = signature
            encoded_prefix = prefix.encode("utf-8")
            body.append(1)
            body += _varint_encode(len(encoded_prefix))
            body += encoded_prefix
            body += _varint_encode(width)

        for (kind, value), (count, head) in items:
            kind_index = FACETS.index(kind)
            value_index = FACET_POOLS[kind].index(value)
            body.append(kind_index)
            body.append(value_index)
            body += _varint_encode(count)
            body += _varint_encode(len(head))
            for identifier in head:
                encode_identifier(identifier, signature, body)
        return HEADER + bytes(body)

    @classmethod
    def load(cls, data):
        if not data.startswith(HEADER):
            raise ValueError("bad index header")
        pos = len(HEADER)
        cell_count, pos = _varint_decode(data, pos)
        mode = data[pos]
        pos += 1
        signature = None
        if mode == 1:
            prefix_len, pos = _varint_decode(data, pos)
            prefix = data[pos:pos + prefix_len].decode("utf-8")
            pos += prefix_len
            width, pos = _varint_decode(data, pos)
            signature = (prefix, width)

        instance = cls()
        for _ in range(cell_count):
            kind = FACETS[data[pos]]
            pos += 1
            value = FACET_POOLS[kind][data[pos]]
            pos += 1
            count, pos = _varint_decode(data, pos)
            head_len, pos = _varint_decode(data, pos)
            head = []
            for _ in range(head_len):
                identifier, pos = decode_identifier(data, pos, signature)
                head.append(identifier)
            instance._stats[(kind, value)] = [count, head]
        if pos != len(data):
            raise ValueError("trailing bytes in index dump")
        return instance
