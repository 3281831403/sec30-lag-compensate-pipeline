"""Reporting: fold answers, counters and the stored state into one summary.

The summary always carries the same eighteen operator-facing fields, no more
and no fewer, so downstream dashboards can rely on a fixed shape.
"""

from __future__ import annotations

FIELDS = ('shots', 'resolved', 'refused', 'refused_by_kind', 'probes', 'replies',
          'dropped', 'exact', 'exact_share', 'parse_cost', 'fold_cost',
          'probe_cost', 'reads', 'warm', 'cold', 'cells', 'fingerprint', 'bytes')

SEEN = FIELDS[0]
KEPT = FIELDS[1]
DISCARDED = FIELDS[2]
REASONS = FIELDS[3]
PROBES = FIELDS[4]
ANSWERED = FIELDS[5]
REFUSED = FIELDS[6]
MATCHED = FIELDS[7]
SHARE = FIELDS[8]
INTAKE = FIELDS[9]
INDEX_COST = FIELDS[10]
PROBE_COST = FIELDS[11]
READS = FIELDS[12]
WARM = FIELDS[13]
COLD = FIELDS[14]
KEYS_FIELD = FIELDS[15]
DIGEST = FIELDS[16]
BYTES = FIELDS[17]


def _exactness(answers, truth):
    """Return ``(exact count, exact share)`` against an optional truth map."""
    if not truth:
        return 0, 0.0
    matched = 0
    judged = 0
    for answer in answers:
        wanted = truth.get(answer.get("rid"))
        if wanted is None:
            continue
        judged += 1
        if (int(answer["total"]) == int(wanted[0])
                and list(answer["head"]) == list(wanted[1])):
            matched += 1
    share = matched / judged if judged else 0.0
    return matched, share


def build(answers, truth=None, metrics=None, state=None):
    """Build the fixed-shape summary for one run.

    ``state`` optionally carries ``cells``, ``fingerprint``, ``bytes`` and the
    record-level refusal breakdown; everything else comes from the meter.
    """
    metrics = metrics or {}
    state = state or {}
    matched, share = _exactness(answers, truth)

    reasons = state.get("reasons")
    if reasons is None:
        reasons = {key[len("reason:"):]: count
                   for key, count in metrics.items()
                   if key.startswith("reason:")}

    summary = {
        SEEN: int(metrics.get("rows_seen", 0)),
        KEPT: int(metrics.get("accepted", 0)),
        DISCARDED: int(metrics.get("rejected", 0)),
        REASONS: dict(sorted(reasons.items())),
        PROBES: int(metrics.get("requests_seen", 0)),
        ANSWERED: int(metrics.get("replies", 0)),
        REFUSED: int(metrics.get("dropped", 0)),
        MATCHED: matched,
        SHARE: share,
        INTAKE: int(metrics.get("ingest_ops", 0)),
        INDEX_COST: int(metrics.get("index_ops", 0)),
        PROBE_COST: int(metrics.get("query_ops", 0)),
        READS: int(metrics.get("index_reads", 0)),
        WARM: int(metrics.get("cache_hits", 0)),
        COLD: int(metrics.get("cache_misses", 0)),
        KEYS_FIELD: int(state.get("cells", 0)),
        DIGEST: str(state.get("fingerprint", "")),
        BYTES: int(state.get("bytes", 0)),
    }
    return summary
