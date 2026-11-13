"""Lead CSV ingestion: header mapping, validation, normalisation, rejection, merging."""
from __future__ import annotations

import csv
import io
import json
import sqlite3
from dataclasses import dataclass

from .catalog import Field, WorkflowSchema
from .crypto import PiiVault
from .normalize import (normalize_date, normalize_decimal, normalize_enum, normalize_header,
                        normalize_phone)


# --------------------------------------------------------------------------- pure row logic

def _normalise_value(f: Field, value: str) -> str | None:
    if f.type == "string":
        return value
    if f.type == "phone":
        return normalize_phone(value)
    if f.type == "date":
        return normalize_date(value)
    if f.type == "decimal":
        return normalize_decimal(value)
    if f.type == "enum":
        return normalize_enum(value, list(f.values))
    raise AssertionError(f.type)  # pragma: no cover - rejected when the schema is loaded


@dataclass
class RowResult:
    reason: str | None                 # None => valid lead row
    values: dict[str, str | None]      # canonical value per schema field (None = missing/invalid)
    warnings: int = 0

    @property
    def rejected(self) -> bool:
        return self.reason is not None


def validate_row(schema: WorkflowSchema, raw: dict[str, str]) -> RowResult:
    """Walk fields in schema order; the first failure is the row's single rejection reason.

    raw maps schema field name -> raw cell text (absent = column not in file).
    """
    values: dict[str, str | None] = {}
    reason: str | None = None
    warnings = 0
    for f in schema.fields:
        cell = (raw.get(f.name) or "").strip()
        if not cell:
            values[f.name] = None
            if f.required and reason is None:
                reason = f"missing_required:{f.name}"
            continue
        norm = _normalise_value(f, cell)
        values[f.name] = norm
        if norm is None:
            if f.type == "phone":
                reason = reason or "invalid_phone"
            elif f.required:
                # Not reachable with the shipped schemas (required fields are string/phone).
                reason = reason or f"invalid_required:{f.name}"
            else:
                warnings += 1
    if reason is not None:
        return RowResult(reason, values, 0)  # warnings only count for rows that become leads
    return RowResult(None, values, warnings)


def map_header(schema: WorkflowSchema, header: list[str]) -> dict[int, str]:
    """column index -> field name. Unmatched columns are ignored; if two columns map to
    the same field the left-most one wins."""
    mapping: dict[int, str] = {}
    claimed: set[str] = set()
    for idx, h in enumerate(header):
        name = schema.header_lookup.get(normalize_header(h))
        if name and name not in claimed:
            mapping[idx] = name
            claimed.add(name)
    return mapping


def iter_data_rows(text: str):
    """Yield (row_number, cells) for non-blank data rows. Row numbers start at 1 after the header."""
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    yield header
    n = 0
    for cells in reader:
        if all(not c.strip() for c in cells):
            continue  # blank rows are skipped and not counted
        n += 1
        yield n, cells


# --------------------------------------------------------------------------- merging + persistence

@dataclass
class _LeadState:
    lead_id: int | None
    values: dict[str, str | None]
    pii_tokens: dict[str, str]
    dirty: bool = False


@dataclass
class LeadFileStats:
    rows: int = 0
    created: int = 0
    merged: int = 0
    rejected: int = 0
    warnings: int = 0


def ingest_lead_file(conn: sqlite3.Connection, vault: PiiVault, schema: WorkflowSchema,
                     text: str, file_id: int, batch_id: str) -> LeadFileStats:
    """Process one CSV inside the caller's (write-locked) transaction.

    Three passes so the database is touched in bulk rather than per row:
    1. validate every row and compute its identity (phone blind index);
    2. prefetch the leads this file touches that already exist;
    3. replay rows in file order applying create / merge, then write in bulk.
    """
    stats = LeadFileStats()
    rows = iter_data_rows(text)
    header = next(rows)
    mapping = map_header(schema, header or [])
    phone_f = schema.phone_field.name
    ref_f = schema.reference_field.name
    pii_fields = [f.name for f in schema.fields if f.pii]

    # pass 1: validate
    validated: list[tuple[int, RowResult, str | None]] = []
    for row_number, cells in rows:
        raw = {name: cells[idx] for idx, name in mapping.items() if idx < len(cells)}
        res = validate_row(schema, raw)
        ph = None if res.rejected else vault.phone_index(res.values[phone_f])
        validated.append((row_number, res, ph))

    # pass 2: existing leads for these identities
    cache = _load_existing(conn, schema.workflow_id, {ph for _, _, ph in validated if ph})

    # pass 3: create / merge in file order
    row_log: list[tuple] = []  # (row_number, outcome, reason, phone_hash, warnings)
    for row_number, res, ph in validated:
        stats.rows += 1
        if res.rejected:
            stats.rejected += 1
            row_log.append((row_number, "rejected", res.reason, None, 0))
            continue
        stats.warnings += res.warnings
        state = cache.get(ph)
        if state is None:
            # first valid row for this identity creates the lead (and fixes its batch_id)
            cache[ph] = _LeadState(None, dict(res.values), {}, dirty=True)
            stats.created += 1
            row_log.append((row_number, "created", None, ph, res.warnings))
        else:
            # later valid row: overwrite only the fields where it has a value (last write wins)
            for k, v in res.values.items():
                if v is not None and state.values.get(k) != v:
                    state.values[k] = v
                    state.dirty = True
            stats.merged += 1
            row_log.append((row_number, "merged", None, ph, res.warnings))

    # write: lead ids are allocated here; safe because the caller holds the write lock
    next_id = conn.execute("SELECT COALESCE(MAX(lead_id), 0) + 1 FROM leads").fetchone()[0]
    inserts, updates = [], []
    for ph, state in cache.items():
        if not state.dirty:
            continue
        values = _apply_defaults(schema, state.values)
        for k in pii_fields:
            if isinstance(values.get(k), str):  # new plaintext; the sentinel means "unchanged"
                state.pii_tokens[k] = vault.encrypt(values[k], k)
        attrs_json = json.dumps({k: v for k, v in values.items() if k not in pii_fields},
                                sort_keys=True, ensure_ascii=False)
        pii_json = json.dumps(state.pii_tokens, sort_keys=True)
        if state.lead_id is None:
            state.lead_id = next_id
            next_id += 1
            inserts.append((state.lead_id, schema.workflow_id, ph, values[phone_f][-4:], values[ref_f],
                            batch_id, file_id, attrs_json, pii_json))
        else:
            updates.append((values[ref_f], attrs_json, pii_json, state.lead_id))
    conn.executemany(
        "INSERT INTO leads (lead_id, workflow_id, phone_hash, phone_last4, external_ref, batch_id,"
        " created_file_id, attributes, pii) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", inserts)
    conn.executemany("UPDATE leads SET external_ref = ?, attributes = ?, pii = ? WHERE lead_id = ?", updates)
    conn.executemany(
        "INSERT INTO lead_rows (file_id, row_number, outcome, reason, lead_id, field_warnings)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        [(file_id, n, outcome, reason, cache[ph].lead_id if ph else None, w)
         for n, outcome, reason, ph, w in row_log])
    return stats


def _apply_defaults(schema: WorkflowSchema, values: dict) -> dict:
    """Defaults fill fields still null after merging. Storing the defaulted value is
    equivalent to defaulting at read time: a later non-null value overwrites either way,
    and a later null never overwrites."""
    out = dict(values)
    for f in schema.fields:
        if out.get(f.name) is None and f.default is not None:
            out[f.name] = f.default
    return out


def _load_existing(conn: sqlite3.Connection, workflow_id: str, hashes: set[str]) -> dict[str, _LeadState]:
    out: dict[str, _LeadState] = {}
    hashes = sorted(hashes)
    for i in range(0, len(hashes), 900):  # below SQLite's bound-parameter limit
        chunk = hashes[i:i + 900]
        for lead_id, ph, attrs, pii in conn.execute(
                "SELECT lead_id, phone_hash, attributes, pii FROM leads WHERE workflow_id = ?"
                f" AND phone_hash IN ({','.join('?' * len(chunk))})", [workflow_id, *chunk]):
            tokens = json.loads(pii)
            # PII stays encrypted; a sentinel marks it present so any incoming non-null value
            # is treated as an overwrite and re-encrypted.
            values = dict(json.loads(attrs))
            for k in tokens:
                values[k] = _Encrypted
            out[ph] = _LeadState(lead_id, values, tokens)
    return out


class _EncryptedSentinel:
    def __repr__(self) -> str:  # pragma: no cover
        return "<encrypted>"


_Encrypted = _EncryptedSentinel()
