"""Pipeline: the entry point wiring intake, counters, store, answering, summary.

The pipeline folds each accepted record into the counters (refusing malformed
ones with reason codes), answers only the probes that pass validation and
writes one deterministic byte string for the whole state.
"""

from __future__ import annotations

import hashlib

from . import cache as cache_module
from . import index as index_module
from . import ingest, query as query_module, report as report_module

HEADER = b"LCP1"


class Pipeline:
    """Model state for one batch, reusable across ingest/query calls."""

    def __init__(self, cache_capacity=cache_module.DEFAULT_CAPACITY):
        self._index = index_module.Index()
        self._cache = cache_module.Cache(self._index, cache_capacity)
        self._meter = {}
        self._answers = []
        self._reasons = {}

    @property
    def index(self):
        return self._index

    @property
    def cache(self):
        return self._cache

    def ingest(self, rows):
        rows = list(rows)
        batch = ingest.ingest_batch(rows, self._meter)
        reasons = {}
        for reason in batch["rejected"]:
            reasons[reason] = reasons.get(reason, 0) + 1
            self._reasons[reason] = self._reasons.get(reason, 0) + 1
        for record in batch["accepted"]:
            self._index.add(record, self._meter)
        # New records make every cached counter stale.
        self._cache.invalidate()
        return {
            "accepted": len(batch["accepted"]),
            "rejected": len(batch["rejected"]),
            "reasons": dict(sorted(reasons.items())),
        }

    def query(self, requests):
        requests = list(requests)
        batch = ingest.request_batch(requests, self._meter)
        self._answers = query_module.answer_all(
            self._index, self._cache, batch["accepted"], self._meter)
        return list(self._answers)

    def metrics(self):
        return dict(self._meter)

    def index_dump(self):
        return self._index.dump()

    def snapshot(self):
        return HEADER + self._index.dump() + self._cache.dump()

    def report(self, truth=None):
        index_bytes = self._index.dump()
        state = {
            "cells": self._index.entries(),
            "fingerprint": hashlib.sha256(index_bytes).hexdigest(),
            "bytes": len(HEADER + index_bytes + self._cache.dump()),
            "reasons": self._reasons,
        }
        return report_module.build(self._answers, truth, self._meter, state)


def run(rows, requests, truth=None):
    """Ingest, answer and summarise one batch."""
    pipe = Pipeline()
    pipe.ingest(rows)
    answers = pipe.query(requests)
    snapshot = pipe.snapshot()
    summary = pipe.report(truth)
    return {
        "answers": answers,
        "report": summary,
        "snapshot": snapshot,
        "bytes": len(snapshot),
    }
