# Submission

## Candidate
- **Name:** Lakshmisagar
- **Assignment chosen:** A (Data)
- **Time spent (honest estimate):** about 2h (with heavy AI assistance; see AI_USAGE.md)

## How to run
```bash
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt                        # adds `cryptography` for PII encryption

python assignment-a-data/tools/generate_data.py --seed 42 --scale small --out data
python solution/main.py ingest data/drop_1
python solution/main.py ingest data/drop_2
python solution/main.py report --out reports/

python -m pytest solution                              # 135 tests
```
State goes in `./.ledger/` (`ledger.db` + generated `secret.key`; the folder git-ignores itself).
`rm -rf .ledger` resets everything. More options are in [`solution/README.md`](solution/README.md).

## Design

**Shape.** `ingest` turns files into durable facts: lead state plus an append-only event ledger.
`report` derives everything else from those facts in SQL on every run. Nothing derived is
stored, so late-arriving data can never leave a stale number behind.

```
drop/leads/<wf>/*.csv ──► validate ─► lead_rows (audit, append-only) ─► leads (merged state, PII encrypted)
drop/events/*.jsonl ───► parse ─────► event_rejects (malformed / duplicate)
                                     └► events (the ledger, append-only, phone → blind index)
                                              │
report:  events ⋈ leads ─► linked ─► call_owner ─► calls ─► lead_facts ─► 5 files
         (anything not in `linked` is an orphan: quarantined in the ledger, absent from reports)
```

**Schema (SQLite).**

| Table | Grain | Notes |
|---|---|---|
| `source_files` | one ingested file | `UNIQUE(kind, logical_name)` + `content_sha256`. This is the idempotency registry and the unit of atomicity. |
| `lead_rows` | one non-blank CSV row | outcome `created`/`merged`/`rejected`, reason, warnings, `lead_id`. CHECKs tie reason↔rejected↔no lead. No PII. Rejections and lead counters come from here. |
| `leads` | one lead (`UNIQUE(workflow_id, phone_hash)`) | `batch_id` fixed at creation, `external_ref`, `phone_last4`, non-PII `attributes` JSON, `pii` JSON of encrypted fields |
| `events` | one distinct event | `event_id UNIQUE`, normalised columns (`occurred_at_us` as UTC epoch µs, `phone_hash`, `disposition_code`), payload JSON. No raw phone. |
| `event_rejects` | one malformed/duplicate line | line number + event_id for duplicates. Raw text is **not** kept because a truncated line can still contain a phone number. |
| `dispositions` | catalogue | refreshed from `dispositions.csv` on every run |
| `meta` | | schema version, key fingerprint |

`events`, `event_rejects`, `lead_rows` and `source_files` have `BEFORE UPDATE/DELETE`
triggers that `RAISE(ABORT)`, so the database itself enforces append-only. `leads` is the
only mutable table, because merging is defined as overwriting fields.

**Linking is derived, not stored.** An event's lead is a pure function of `(events, leads)`.
Writing `lead_id` onto events would mean updating the ledger when a lead turns up a drop
later. Instead, `report` joins `events` to `leads` on `(workflow_id, phone_hash)`.
Overrides join through the call's owner on `(workflow_id, call_id)`. An orphan from drop_1
starts counting automatically once its lead arrives, and orphan counts always reflect the
final state.

**PII.**
- Phone: `phone_hash` = HMAC-SHA256(secret, canonical `+91…`), truncated to 16 bytes. It is
  deterministic, so matching is an indexed equality join. It is keyed because the whole Indian
  mobile space (about 4×10⁹ numbers) can be hashed in minutes, so an unkeyed SHA-256 would be
  as good as plaintext. Raw phones from events are reduced to this hash in memory and never
  written.
- Every `"pii": true` field (name, phone) is stored as AES-256-GCM with a random nonce per
  value and the field name as associated data, so a token can't be moved to another column.
  Ops can still decrypt them to place calls. Reports never decrypt anything:
  `phone_masked` comes from `phone_last4`.
- Both keys are derived from one master secret (`LEDGER_SECRET` or `.ledger/secret.key`,
  never in the DB). A key fingerprint in `meta` makes a wrong key fail loudly. Otherwise
  every event would silently become an orphan.

**Idempotency and incrementality.** A file's identity is its path inside the drop
(`leads/motor_renewal/batch_001.csv`). Same path and same SHA-256 means it's skipped. Same
path with different bytes is refused with an error. Each file is processed in one
`BEGIN IMMEDIATE` transaction together with its `source_files` row, so a crash leaves all of
a file or none of it, and the next run resumes. Drop 2 never re-reads drop 1: lead merges
load only the existing leads whose identities appear in the new file, and event dedupe is an
indexed `IN` lookup. Every rule that depends on order (first valid row wins, first event_id
wins) follows ingestion order, which is drop order, then filename order, then row order. So
`ingest drop_1; ingest drop_2`, `ingest drop_1 drop_2` and `ingest data/` produce
byte-identical reports. A test checks this.

**Derived facts (SQL, `report.py`).** The `calls` table holds every call that has a linked
`call.initiated`. `connected` and `telephony_failed` are flags. The effective disposition is
taken from known-code events only, using `ROW_NUMBER() OVER (… ORDER BY is_override DESC,
occurred_at DESC, event_id DESC)`. Buckets are a `CASE` over per-lead aggregates in the
spec's order. Python only formats values (4-decimal rate, IST ISO timestamps) and writes the
files atomically (temp file, then `os.replace`). All five files come from one read
transaction, so they describe the same snapshot.

## Decisions & assumptions

| Decision | Why | Alternative considered |
|---|---|---|
| Event→lead linking computed at report time | The ledger stays strictly append-only, and late leads and overrides are always reflected | Storing `lead_id` on events and back-filling (mutates the ledger) |
| Call owner = lead of the call's earliest linked `call.initiated`; if there is none, the earliest linked phone-bearing event. Overrides link through that owner (even if an override carries a phone). Events of the call linked to a *different* lead don't contribute to it. | The spec says overrides link "to the lead of that call's other events", and this keeps one call → one lead | Linking each event independently (one call could split across leads) |
| A call whose `call.initiated` timestamp can't be parsed is not counted | It has no IST date, so it can't go in `daily_overview` | Counting it without a date |
| Unparseable `occurred_at` is not "malformed" (the spec defines malformed as bad JSON or no event_id). The event is stored, and the raw string is kept for audit. | Follows the spec's definition literally | Treating it as malformed |
| `event_id` must be a non-empty string or an integer. Valid JSON that isn't an object counts as malformed. | Neither has a usable event_id | |
| Whitespace-only lines are not counted in `events_total` | "every non-empty line" | |
| Unknown disposition = code not in the catalogue **for that workflow**, compared exactly (case-sensitive). A missing code is unknown. A code valid only in the other workflow is unknown. | Catalogue is per workflow | Case-insensitive match (would turn `Renewed` into a known code) |
| Unknown-disposition and orphan counts follow the spec's order: an orphan is never also counted as unknown | "Process each line in this order" | |
| Tie-breaks: same `occurred_at` → higher `event_id` wins. Same initiated time → higher `call_id`. Same `external_ref` → `batch_id`, `phone_masked`, then creation order. | Deterministic and independent of arrival order | Arrival order (depends on how drops were split) |
| `rejections_by_reason` lists only reasons that occurred, sorted by key | Possible reasons depend on the schema. Zero entries are noise. | Listing every possible reason with 0 |
| `batch_summary` lists every ingested batch file, even if all its rows were rejected or merged into earlier leads (zeros) | "How is Monday's upload doing?" deserves an answer of 0, not a missing row | Grouping only over leads |
| Phone rules are applied once, in the order given (`+91 0 98765 43210` → 13 digits → invalid) | Literal reading | Stripping repeatedly |
| Any phone-type field that is present but invalid → `invalid_phone`, even if optional. A required non-phone field that is present but invalid → `invalid_required:<field>`. | The spec's rejection list wins for phones. The second case can't happen with the shipped schemas (required fields are strings), but it needs a reason. | Treating it as missing |
| Dates: two-digit day and month exactly; numeric separators must match (`01/12-2026` is invalid); `Mon` is English, three letters, any case | Literal reading of the four formats | Lenient 1-digit days |
| Decimals: commas must sit between digits, but group widths aren't checked (Indian `1,23,456` is accepted). At most one space after the prefix. Rounding is ROUND_HALF_UP to 2 places. `.5` and negatives are invalid. | Indian uploads use lakh grouping | Strict 3-digit groups |
| If two columns map to the same field, the left-most wins | Deterministic | Using the first non-empty value |
| Defaults are written when the merged lead is stored | Same result as applying them at read time: a later non-null value overwrites either way, and a later null never does | Applying defaults in a view |
| The same path with different bytes is refused. A different path with the same bytes is processed as a new delivery. | Silently re-ingesting would double-count merges. Overwriting would rewrite history. | `--replace` flow for corrected uploads (future work) |
| Lead CSV for a workflow with no schema, or a non-UTF-8 CSV → hard error. Files already ingested stay committed. | Configuration problem. Better loud than silently dropped. | Skipping with a warning |
| `connectivity_rate` uses Python `f"{x:.4f}"` | The most likely reference implementation. Exact ties are rare. | Decimal half-up |
| `last_call_at` shows seconds, plus microseconds only if non-zero | Matches the example format | |

## Failure modes considered
- **Re-runs:** a file already ingested is skipped by content hash. Tests check that re-ingest
  leaves report bytes, row counts and even lead ciphertexts unchanged.
- **Crash mid-ingest:** per-file transactions mean the next run picks up at the first
  uncommitted file. With WAL and `synchronous=NORMAL`, a power cut can lose the last commits
  but can't corrupt the DB. The lost files are simply ingested again.
- **Concurrent ingests:** `BEGIN IMMEDIATE` plus a 30 s busy timeout, and the registry check
  happens inside the write transaction. Lead ids are allocated under the write lock.
- **Wrong or missing key:** a fingerprint mismatch means exit 1, not silent orphans.
- **Corrected re-upload under the same name:** refused (see Decisions).
- **Dirty input:** malformed JSON, non-object JSON, bad UTF-8, missing fields, invalid phones
  and timestamps, unknown event types, unknown workflows (orphaned), ragged CSV rows, BOMs,
  blank rows, duplicate columns.
- **Not handled:**
  - Key rotation tooling.
  - Right-to-erasure (append-only plus one shared key; per-lead keys for crypto-shredding
    would solve it).
  - Corrected batch re-uploads.
  - Files are read fully into memory (fine at 5k lines per file, not for multi-GB files).
  - SQLite means a single writer host.
  - The report recomputes over the whole ledger each run (see Results).

## Testing
- **Unit tests** (`test_normalize.py`, `test_leads.py`): every phone format the generator
  emits, plus edge cases (13 digits, landlines, Devanagari digits). All four date formats,
  impossible dates, leap years. Currency prefixes, lakh grouping, rounding, negatives.
  Rejection order. Warnings only on non-rejected rows. Blank-row numbering. Header aliases and
  duplicate columns. Merge semantics. Defaults after merge.
- **Scenario tests** (`test_events_report.py`) run the real CLI on hand-built drops:
  - override beats a later set;
  - latest override across mixed timezone formats;
  - unknown codes are ignored and counted (including codes from the other workflow);
  - all four buckets, including terminal beating telephony-failed;
  - calls without `initiated`;
  - an orphan in drop_1 that links in drop_2;
  - overrides on orphan calls;
  - malformed and duplicate events across drops;
  - IST midnight crossing in `daily_overview`;
  - `current_disposition` skipping newer calls that have no disposition.
- **End-to-end** (`test_pipeline.py`, seeds 42 and 7):
  - reports are compared byte for byte with `tests/oracle.py`, an independent reimplementation
    (plain dicts, `strptime`, no SQL), so a bug would have to be written twice to slip through;
  - incremental == all-at-once == directory-of-drops;
  - parallel == serial;
  - re-ingest is a no-op;
  - conflicting redelivery is refused;
  - no plaintext name or phone anywhere in the DB or WAL bytes;
  - PII decrypts with the right key, and a token can't be swapped between columns;
  - append-only triggers fire;
  - a wrong key is refused.
- **Also checked by hand:** seeds 1, 7, 2026 and 99999 (small) and seed 42 large all match
  the oracle. The README's own examples (`0.5625` for motor_renewal on 2026-10-01, and
  `2026-10-14T17:55:24+05:30`) appear verbatim in the seed-42 output.
- **Not tested:** the shared-tie-break paths (identical timestamps). The generator never
  produces them, so the rules are documented rather than tested against expected output.
  Crash injection mid-transaction isn't tested. It relies on SQLite atomicity.

## Results
Seed 42, small: 2,057 lead rows, 108 rejected, 57 merged, 122 field warnings, 1,892 leads.
8,745 event lines: 8 malformed, 237 duplicate, 462 orphan, 18 unknown dispositions.
Ingest takes about 1 s per drop. The report takes under 1 s.

Seed 42, large (143,990 lead rows, 632,602 event lines, 132,903 leads, 161 MB DB). Measured
on an i5-1135G7 laptop under Windows 11 with Python 3.10. **Other processes held the CPU at
100% throughout** (it was pegged even while the pipeline was idle), so wall-clock times were
noisy:

| Step | CPU time (serial, main process) | Wall time observed |
|---|---|---|
| ingest drop_1 | 36 s | 48–65 s |
| ingest drop_2 | 31 s | 59–97 s |
| report | 16.5 s | 21–47 s |

About 84 s of CPU for the whole run, so it should come in under 2 minutes on an idle laptop.
On this machine I measured 130–190 s, and **I did not reach the 2-minute goal here**. What
moved the numbers, in order:
1. Stopping SQLite's auto-checkpoint after every file commit. The commit fsync was costing
   about 8 s per file once the DB passed 100 MB. Now the WAL is checkpointed once, at close.
2. Dropping secondary indexes on `events`. The report never needs them, and random-key index
   inserts made each file slower than the last.
3. Batch prefetch and `executemany` for leads.
4. AES-GCM instead of Fernet (90 µs → 5 µs per value).
5. Set-based SQL in place of per-call correlated subqueries.
6. A memoised date→epoch timestamp parser.
7. Event-file parsing in a process pool, with dedupe and writes kept serial and in order.

A test checks that output is identical with the pool.

Surprises in the data:
- The truncated "malformed" lines are prefixes of real lines. If they parsed, they would be
  duplicates.
- Rows rejected for a missing name or reference still have valid phones and real calls.
  Their events are legitimate orphans.
- All unknown codes are on `disposition.set`, never on overrides.
- About 5% of connected calls get an override up to 72 h later, so the override often lands
  in the next drop.

**Incremental trade-off (stretch).** Ingest is truly incremental. The report is a full
recompute over the ledger: 17 s of CPU at 600k events. That keeps late leads and late
overrides trivially correct. The next step would be a persisted `lead_facts` table refreshed
only for leads touched by the new files.

**Running this in production at 100k leads/day.**
- **Storage:** Postgres. Files land in object storage, and an arrival event triggers an
  orchestrated job (Airflow or Temporal) per drop.
- **Ingest:** keep `source_files` as the idempotency key. `COPY` into staging tables, then a
  set-based merge.
- **Ledger:** partition `events` by month. Keep the same append-only rules through role
  grants (no UPDATE/DELETE) as well as triggers.
- **Reports:** materialise per-lead facts incrementally, recomputing only leads touched by
  the drop. The full recompute stays as a nightly reconciliation that alerts on any diff.
- **Keys:** KMS envelope encryption, a per-tenant blind-index key, and key versions in the
  token prefix (`g1:` is already there) for rotation.
- **Failures:** retry per file and alert on refusal. Data-quality thresholds (rejection rate,
  orphan rate, unknown codes) page someone.
- **Backfills:** because the ledger is append-only and `source_files.ingested_at` is
  recorded, any past report can be rebuilt as of a cutoff.

## If I had another day
1. Persist `lead_facts` incrementally and keep the full recompute as a reconciliation check.
2. A `--replace` flow for corrected batch uploads that records a supersession instead of
   rewriting history.
3. Per-lead data keys, so one customer's PII can be crypto-shredded without touching the
   ledger.
4. A Postgres backend behind the same SQL (the derivation is already plain SQL with window
   functions).
5. Property-based tests (Hypothesis) for the normalisers, and fault injection between file
   commits.
