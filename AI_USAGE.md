# AI Usage Disclosure

AI tools are allowed. We want to know **how** you used them, because using them well is a
skill. Honest answers are never held against you. Discovering undisclosed use is.

## Tools used
- Claude Code (Claude Opus 5.5), run as an agent in the repository.

## What I used them for
- I gave the agent the assignment README and asked it to build the solution end to end.
- It wrote the full first implementation:
  - the normalisers, schema/DDL, lead and event ingestion, and SQL report derivation;
  - the CLI;
  - the test suite and the independent test oracle (`solution/tests/oracle.py`);
  - the first draft of `SUBMISSION.md` and `solution/README.md`.
- It ran the generator on several seeds and on the large scale, compared the pipeline against
  the oracle, and profiled and tuned performance.

## What I wrote or decided myself
- I chose Assignment A and set the scope: a complete, end-to-end, correct pipeline rather
  than a partial one.
- The design decisions were proposed by the AI; I reviewed and accepted them as my
  submission. They include:
  - deriving event-to-lead linking at report time, so the ledger stays append-only;
  - a keyed blind index plus AES-GCM for PII;
  - per-file idempotency by content hash;
  - the spec interpretations in the decisions table in `SUBMISSION.md`.
- I decided how the work is submitted: a private repository, with honest reporting of the
  results, including that the 2-minute performance target was not met on my machine.

## Where the AI was wrong or unhelpful
These all happened during the session. Each was caught by tests, the oracle or profiling.
- **Test fixtures.** The first scenario tests failed because the event helper's default phone
  didn't match the test lead's phone. Every event was an orphan. Fixed in the helper, not in
  the pipeline.
- **PII test heuristic.** The first PII-at-rest test guessed the name column by position and
  flagged order IDs (`ORD-…`) as "leaked names". It was rewritten to use the schema's own
  header mapping.
- **Event parsing.** A scripted edit turned `b"\n"` into a literal newline and broke
  `events.py`. pytest caught it at import.
- **Performance assumptions.**
  - The first large-scale run took over 4 minutes.
  - Profiling showed three causes: Fernet encryption at ~90 µs per value, per-row SQL in lead
    merging, and SQLite auto-checkpoints costing ~8 s per commit on this machine.
  - A "rollback-journal might be faster" experiment was measured and turned out much worse
    (194 s versus 73 s for drop_2), so it was reverted.
- **Transactions.** `executescript()` would have silently committed the report's snapshot
  transaction. Derivation statements now run one at a time.

## How I verified AI-generated code
- 135 pytest tests:
  - unit tests for every normalisation rule;
  - scenario tests for linking, overrides and buckets;
  - end-to-end tests on generated data for two seeds.
- The independent oracle reimplements the spec with no database and no shared parsing code.
  The pipeline's five report files match it byte for byte on seeds 42, 7, 1, 2026 and 99999
  (small) and on seed 42 (large).
- The assignment README's own example values (`0.5625` for motor_renewal on 2026-10-01, and
  `2026-10-14T17:55:24+05:30`) appear in the seed-42 output.
- Re-ingest, incremental versus all-at-once, and parallel versus serial runs are compared
  byte for byte.
- I read through the modules myself and ran the test suite and the pipeline on generated
  data to check the results.
