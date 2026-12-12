"""Intake for the 延迟补偿回溯 pipeline.

Every record and every probe is read through a strict validator: a malformed
entry is refused with a reason code instead of being folded into the state.
Accepted entries leave here in canonical form with trimmed, lower-cased text
fields and integer measurements.
"""

from __future__ import annotations

SCHEMA = ('shot', 'weapon', 'outcome', 'lag', 'rewind', 'window')
FACETS = ('weapon', 'outcome', 'lagb', 'rewb', 'spreadb')
MAX_HEAD = 6
MAX_ID = 18
ID_FIELD = 'shot'

WORDS = ('rifle', 'smg', 'bow', 'launcher', 'blade')
CODES = ('hit', 'miss', 'graze', 'blocked')

# Inclusive measurement ranges.
RANGES = {'lag': (0, 9), 'rewind': (0, 12), 'window': (1, 31)}
NUMERIC_FIELDS = ('lag', 'rewind', 'window')

# Banded families: value expression, band edges, band codes.
# "|a-b|" marks an absolute difference; a bare name marks a source field.
BANDS = {
    'lagb': ('lag', (2, 5, 8), ('a0', 'a1', 'a2', 'a3')),
    'rewb': ('rewind', (3, 6, 9), ('b0', 'b1', 'b2', 'b3')),
    'spreadb': ('|rewind-window|', (3, 8, 16), ('c0', 'c1', 'c2', 'c3')),
}
FACET_POOLS = {
    'weapon': WORDS,
    'outcome': CODES,
    'lagb': ('a0', 'a1', 'a2', 'a3'),
    'rewb': ('b0', 'b1', 'b2', 'b3'),
    'spreadb': ('c0', 'c1', 'c2', 'c3'),
}

# Refusal reason codes.
R_MISSING = 'missing_field'
R_BAD_WEAPON = 'bad_weapon'
R_BAD_OUTCOME = 'bad_outcome'
R_BAD_NUMBER = 'bad_number'
R_BAD_ID = 'bad_id'
R_BAD_FACET = 'bad_facet'
R_BAD_WANT = 'bad_want'
R_BAD_KEY = 'bad_key'
R_BAD_RID = 'bad_rid'
R_DUP_RID = 'duplicate_rid'


class Rejected(ValueError):
    """Kept for callers that expect a refusal type."""


def bump(meter, key, n=1):
    """Add ``n`` to ``meter[key]`` when a meter is supplied."""
    if meter is not None:
        meter[key] = meter.get(key, 0) + n


def band_code(value, edges, codes):
    """Code of a numeric ``value`` inside a banded family."""
    for edge, code in zip(edges, codes):
        if value < edge:
            return code
    return codes[-1]


def _band_value(expression, record):
    """Numeric value of a band expression over a canonical record."""
    if expression.startswith('|'):
        left, right = expression.strip('|').split('-')
        return abs(record[left] - record[right])
    return record[expression]


def record_key(facet, record):
    """Value a canonical record contributes to one facet family."""
    rule = BANDS.get(facet)
    if rule is None:
        return record[facet]
    expression, edges, codes = rule
    return band_code(_band_value(expression, record), edges, codes)


def _is_plain_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def validate_record(raw, meter=None):
    """Validate one raw record.

    Return a canonical record on success, otherwise the reason code string.
    """
    bump(meter, 'ingest_ops')
    if not isinstance(raw, dict):
        return R_MISSING
    for name in SCHEMA:
        if name not in raw or raw[name] is None:
            return R_MISSING

    shot = raw[ID_FIELD]
    if not isinstance(shot, str):
        return R_BAD_ID
    shot = shot.strip()
    if not shot or len(shot) > MAX_ID or any(ch.isspace() for ch in shot):
        return R_BAD_ID

    weapon = raw['weapon']
    if not isinstance(weapon, str):
        return R_BAD_WEAPON
    weapon = weapon.strip().lower()
    if weapon not in WORDS:
        return R_BAD_WEAPON

    outcome = raw['outcome']
    if not isinstance(outcome, str):
        return R_BAD_OUTCOME
    outcome = outcome.strip().lower()
    if outcome not in CODES:
        return R_BAD_OUTCOME

    numbers = {}
    for name in NUMERIC_FIELDS:
        value = raw[name]
        if not _is_plain_int(value):
            return R_BAD_NUMBER
        low, high = RANGES[name]
        if value < low or value > high:
            return R_BAD_NUMBER
        numbers[name] = value

    return {
        ID_FIELD: shot,
        'weapon': weapon,
        'outcome': outcome,
        'lag': numbers['lag'],
        'rewind': numbers['rewind'],
        'window': numbers['window'],
    }


def validate_request(raw, meter=None, seen_rids=None):
    """Validate one raw probe.

    Return a canonical request on success, otherwise the reason code string.
    ``seen_rids`` is the set of canonical rids already accepted in this batch.
    """
    bump(meter, 'parse_ops')
    if not isinstance(raw, dict):
        return R_BAD_RID
    rid = raw.get('rid')
    facet = raw.get('facet')
    key = raw.get('key')
    want = raw.get('want')

    if not isinstance(rid, str):
        return R_BAD_RID
    rid = rid.strip()
    if not rid:
        return R_BAD_RID

    if not isinstance(facet, str):
        return R_BAD_FACET
    facet = facet.strip().lower()
    if facet not in FACETS:
        return R_BAD_FACET

    if not _is_plain_int(want) or want < 1 or want > MAX_HEAD:
        return R_BAD_WANT

    if not isinstance(key, str):
        return R_BAD_KEY
    key = key.strip().lower()
    if key not in FACET_POOLS[facet]:
        return R_BAD_KEY

    if seen_rids is not None:
        if rid in seen_rids:
            return R_DUP_RID
        seen_rids.add(rid)

    return {'rid': rid, 'facet': facet, 'key': key, 'want': want}


def ingest_batch(rows, meter=None):
    """Split a record batch into canonical accepts and reason-coded refuses."""
    accepted = []
    rejected = []
    for raw in rows:
        bump(meter, 'rows_seen')
        result = validate_record(raw, meter)
        if isinstance(result, str):
            rejected.append(result)
            bump(meter, 'rejected')
            bump(meter, 'reason:' + result)
        else:
            accepted.append(result)
            bump(meter, 'accepted')
    return {'accepted': accepted, 'rejected': rejected}


def request_batch(requests, meter=None):
    """Split a probe batch into canonical accepts and reason-coded refuses."""
    accepted = []
    rejected = []
    seen_rids = set()
    for raw in requests:
        bump(meter, 'requests_seen')
        result = validate_request(raw, meter, seen_rids)
        if isinstance(result, str):
            rejected.append(result)
            bump(meter, 'dropped')
            bump(meter, 'preason:' + result)
        else:
            accepted.append(result)
            bump(meter, 'replies')
    return {'accepted': accepted, 'rejected': rejected}
