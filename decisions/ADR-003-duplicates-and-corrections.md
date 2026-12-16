# ADR-003: Repeated rows keep the first copy and quarantine the rest; Finance corrections set the discount through one MERGE

- **Status:** Accepted
- **Date:** 2026-12-16
- **Decision owner:** Kemoko

## Context

The exports repeat data, and Finance sends corrections, both of which move promotion
revenue if handled wrongly. Every raw row must end in a curated table or in quarantine with
a reason (the brief's reconciliation rule). Rules as built, with today's counts from the
full rebuild of 16 Dec (`work/evidence/tuning/m1_full.txt`), details in `data_findings.md`:

- **Events** (107,923,388 rows): an event is identified by (`platform`, `event_id`). The
  first copy by arrival date, then source file, is curated; later copies go to quarantine
  as `duplicate_event` (429,495 rows). Events outside 1 Oct 2024 to 30 Sep 2026 go to
  quarantine as `outside_history_window` (583). 107,493,310 curated.
- **Order lines** (5,310,290 rows): a line is (`order_id`, `line_no`). The monthly exports
  do not overlap, except that one extra export, dated 5 Jan 2026, repeats every November
  2025 line: 189,799 identical and 31,012 differing only in status, now final
  (`data_findings.md`). The copy from the latest export is curated (latest `export_date`,
  then `exported_at`, then file), the earlier ones go to quarantine as
  `superseded_by_later_export` (220,811, all with `kept export 2026-01-05`). The analyst's
  script counts every copy. 5,089,479 curated.
- **Finance corrections** (1,891 rows, `finance_corrections.csv`): read with an explicit
  schema, PERMISSIVE with a corrupt-record column. A correction **sets** the line's
  `discount_ghs` (never adds to it); the exported value stays in `discount_exported_ghs`,
  the date in `corrected_on`, Finance's reason in `correction_reason` (mid-lab change).
  Applied with one Iceberg MERGE, so the table before it is one snapshot (tagged
  `before-corrections-2026-12-16`).
  - 1,884 applied; discount change GHS 347,582.51
  - 2 `duplicate_correction`: the same line listed twice with the same value, applied once
  - 5 `order_not_in_export`: the order is in no export
  - the same line with two different values: the run stops and names the lines (0 today)
  - `line_not_in_export`, `invalid_correction` (null, negative, above the line's gross),
    `unparseable_row`: 0 today

A month reprocess gives the same rows as the full rebuild, quarantine included
(`work/evidence/tests/month_vs_full_2026-03_2025-07.txt`).

Found and fixed on 16 Dec: the stage's own reject reason was named `reason` and replaced
Finance's `reason` column in the quarantine payload
(`work/evidence/tuning/m1_quarantine_diff_2026-03.txt`).

## Decision

- Every repeated row is quarantined with a reason, never dropped. For events, the first
  copy by arrival is curated. For order lines, the copy from the latest export is curated,
  because the 5 Jan 2026 export that repeats November 2025 carries the final status for
  31,012 of those lines.
- A Finance correction sets the line's discount (it never adds to it) and keeps the
  exported value beside it. All corrections are applied in one Iceberg MERGE on a tagged
  snapshot. Anything that cannot be applied is quarantined with a reason, and two different
  values for one line stop the run.

## Alternatives considered

### Alternative A: drop repeated rows instead of quarantining them

- **How it would work:** `dropDuplicates` on the key; no record of what was removed.
- **Why it is attractive:**
  - It is one line of code and leaves no quarantine table to store or explain.
- **Why rejected:**
  - It breaks the brief's reconciliation rule: every raw row must end in a curated table or
    in quarantine with a reason. Today that is 429,495 events and 220,811 order lines that
    would vanish without a record.
  - `dropDuplicates` keeps an arbitrary copy, so which copy survives can change between a
    full rebuild and a month reprocess. That matters most for order lines, where 31,012
    repeated copies differ in status; repeated events are identical.
  - With no record, nobody can answer "why does my count differ from the export?" The
    analyst's script counts every copy, so that question will come.

### Alternative B: keep the latest copy of a repeated event instead of the first

- **How it would work:** order by arrival descending. For events, copies with the same key
  were compared by content hash (`events.py`, `_classify`).
- **Why it is attractive:**
  - It is the same rule as order lines (latest wins), so there would be one rule to explain.
  - If a later copy were a resend that fixed something, it would carry the fix.
- **Why rejected:**
  - It would change no measure. Copies with the same key but different content go to
    quarantine as `duplicate_event_conflict`, and the full rebuild has 0 of them: all
    429,495 repeats are `duplicate_event`, with identical content hashes.
  - So the choice is only about stability. Keeping the first copy means a later
    re-delivery never changes a row that is already curated. With latest-wins, every
    re-upload would replace curated rows and move the earlier copy into quarantine.

### Alternative C: count every exported copy of an order line (the analyst's method)

- **How it would work:** no superseding; 5,310,290 lines instead of 5,089,479.
- **Why it is attractive:**
  - It matches the analyst's script, so the numbers Nana has seen before would not move.
  - It needs no rule about which export wins.
- **Why rejected:**
  - It counts the same line more than once: 220,811 extra lines, 4.3 % more than the
    5,089,479 real ones. All of them are November 2025, so the error lands on the November
    promotions: in-window revenue comes out about 100 % too high for FS2511A to FS2511C
    and 103.8 % too high for BLACKFRI25 (`data_findings.md`). That is the number the
    budget decision rests on.
  - The later copies carry the final status for 31,012 lines, so the earlier copies are
    out of date as well as repeated.

### Alternative D: add the correction to the discount, or apply corrections by rewriting the table

- **How it would work:** discount + correction, or a full overwrite of `order_lines` with
  corrected values instead of MERGE.
- **Why it is attractive:**
  - Adding is natural if Finance sends a difference rather than a new value.
  - A full overwrite is simple to write and needs no matching logic.
- **Why rejected:**
  - Adding is not safe to repeat: applying the same file twice would double the change.
    Setting the value gives the same result however many times it runs, and the
    `duplicate_correction` case (the same line listed twice with the same value) is
    harmless.
  - A full overwrite replaces every line, not just the 1,884 corrected ones, and loses the
    per-line outcome (applied, or quarantined with which reason). Not measured.
  - MERGE applies everything in one commit, so the table just before it is a single
    snapshot (`before-corrections-2026-12-16`) that can be restored if Finance's file turns
    out to be wrong.

### Alternative E: when Finance gives two values for one line, pick one (latest, largest)

- **How it would work:** choose by `raised_on` or by size instead of stopping the run.
- **Why it is attractive:**
  - The run never blocks waiting for Finance.
- **Why rejected:**
  - Either choice quietly changes revenue on a guess. Which value Finance meant is a
    Finance question, and `raised_on` or size does not answer it.
  - Stopping costs nothing today (0 such lines), and the run names the lines, so Finance
    can answer quickly.

## Consequences

- **What this buys:**
  - Every raw row is accounted for, and the counts add up: 107,923,388 events =
    107,493,310 curated + 429,495 duplicates + 583 outside the window; 5,310,290 order
    lines = 5,089,479 curated + 220,811 superseded; 1,891 corrections = 1,884 applied + 2
    duplicates + 5 for orders in no export.
  - Promotion revenue counted once per line, with Finance's corrections applied (a
    GHS 347,582.51 change in discounts), and the exported value kept beside each corrected
    one.
  - A month reprocess gives the same rows as the full rebuild, quarantine included.
  - A tagged snapshot before the corrections, so they can be undone in one step.
- **What this costs:**
  - A quarantine table to store, and a payload format to keep right. The `reason` column
    clash found on 16 Dec shows the format can break quietly.
  - A run can stop on conflicting corrections, possibly on the day a budget figure is due,
    until Finance answers.
  - Ranking copies by arrival and file to find the first one. This runs only over events
    whose id repeats; the other 107 M rows skip it. Its cost is part of the full rebuild's
    time and is not measured on its own.
- **What it costs the client if I am wrong:**
  - If Finance's values are meant as differences, not new values, every corrected discount
    is wrong, and the GHS 347,582.51 change would be wrong. Restoring the
    `before-corrections-2026-12-16` tag undoes it.
  - If a later export were wrong and an earlier one right, superseding would keep the wrong
    line. The earlier copy stays in quarantine, so it can be recovered.
- **What would make me revisit this:**
  - Any `duplicate_event_conflict` rows in a run (0 today): repeated events with different
    content would make the choice of first copy matter.
  - Finance saying its file holds differences, or that some lines should be summed.
  - Conflicting corrections becoming common enough that stopping the run delays work.
  - A quarantine reason growing suddenly between runs.

## What this survives

- **A file re-uploaded under a new name:**
  - Events: duplicates are found by (`platform`, `event_id`), not by file name, so the
    re-uploaded copies arrive later and go to quarantine as `duplicate_event`. The curated
    rows do not change.
  - Events: real data has tested this. The `-resend` file of 16 Feb 2026 is such a
    re-send, and its 429,495 copies went to quarantine.
  - Order lines: not tested. A re-upload of the same export has the same `export_date` and
    `exported_at`, so the extra copy is quarantined as `duplicate_in_export`, not as
    superseded. The file name decides which copy is curated: names sort descending, so the
    file whose name sorts later wins. The content is the same, so no measure changes.
- **A new export with a changed column (drill 2):**
  - [TODO: add the drill 2 result: which column changed, whether the run stopped or the
    rows went to quarantine, and whether the curated counts were unchanged.]
- **Finance sending a correction twice with different values:**
  - It survives: the run stops and names the lines instead of picking one (0 today). The
    same value sent twice is applied once and the copy is quarantined as
    `duplicate_correction` (2 today).
- **A correction for an order not exported yet:**
  - It is quarantined as `order_not_in_export` (5 today), so it is not lost.
  - From the code (not tested): Finance's file is read whole on every run, and a correction
    is matched by the month of its line. Once the order appears in an export, the next run
    covering that month applies it, as long as the row is still in Finance's file. Nobody
    has to re-send it, but that month does need a run.

---
AI use: The decisions, reasoning and evidence are mine. Claude drafted the Context section and the "How it would work" lines from my evidence files; a separate Claude session rewrote my reasoning in plainer language, and Claude reviewed the result and argued against weak points, which I revised.
