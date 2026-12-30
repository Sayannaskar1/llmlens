# Evaluation report

Copied from `data/eval/report.md` (written by `python -m llmlens evaluate` on 2026-12-28, thresholds
frozen in the threshold-freeze commit), with the reading notes below added by hand. The tables are unchanged
except for the one-flag notes at strength 0.25.

## Reading notes

- **False alarms: 0 in 10,440 distinct judged model-hours (seeds 7 to 11).** Each strength row
  judges the same 10,440 model-hours, so the rows must not be added up. The four strengths of a seed are not independent samples. They use the same seed, so the same incident plan and the same random numbers: only rows inside incident windows differ between strengths (tested in `test_weaker_strength_changes_only_incident_rows`). Every normal hour is therefore the same data at all four strengths, and re-judging it four times adds no new evidence.
  Strength 0.0 is the cleanest false-alarm test, because none of its hours contain an incident.
- **Precision at strength 0.25 is based on one flag only** (seed 8), so "100%" there says almost nothing.
- **Detection fails between strength 0.5 and 0.25.** At 0.25 every incident effect is smaller than its
  threshold (for example latency x1.75 against a x2 rule), and 39 of 40 incidents are missed.
- All data is synthetic, and the generator's noise is mild. See the limitations in the README.


Synthetic data. Thresholds frozen before any evaluation data existed:

| Setting | Value |
|---|---|
| min_calls | 20 |
| min_earlier_hours | 24 |
| latency_ratio | 2.0 |
| cost_ratio | 2.0 |
| error_delta | 0.1 |
| quality_delta | 0.1 |
| baseline_hours | 72 |

## Summary, one row per strength (strengths are never combined)

| Strength | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | Delay h (mean / median / max) |
|---|---|---|---|---|---|---|
| 1.0 | 100.0% (40/40) | 100.0% (175/175) | 0 | 10,440 | 0.00 | 0.00 / 0 / 0 |
| 0.5 | 100.0% (40/40) | 100.0% (169/169) | 0 | 10,440 | 0.00 | 0.03 / 0 / 1 |
| 0.25 | 2.5% (1/40) | 100.0% (1/1, one flag only) | 0 | 10,440 | 0.00 | 2.00 / 2 / 2 |
| 0.0 | not defined | n/a (no incidents) | 0 | 10,440 | 0.00 | - |

## Recall by incident type (seeds pooled)

| Strength | latency_spike | cost_spike | error_spike | quality_drop |
|---|---|---|---|---|
| 1.0 | 10/10 | 10/10 | 10/10 | 10/10 |
| 0.5 | 10/10 | 10/10 | 10/10 | 10/10 |
| 0.25 | 0/10 | 0/10 | 1/10 | 0/10 |

## Strength 1.0, per seed

| Seed | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | Delay h (mean / median / max) |
|---|---|---|---|---|---|---|
| 7 | 100.0% (8/8) | 100.0% (35/35) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 8 | 100.0% (8/8) | 100.0% (29/29) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 9 | 100.0% (8/8) | 100.0% (41/41) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 10 | 100.0% (8/8) | 100.0% (38/38) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 11 | 100.0% (8/8) | 100.0% (32/32) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| **combined** | 100.0% (40/40) | 100.0% (175/175) | 0 | 10,440 | 0.00 | 0.00 / 0 / 0 |

## Strength 0.5, per seed

| Seed | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | Delay h (mean / median / max) |
|---|---|---|---|---|---|---|
| 7 | 100.0% (8/8) | 100.0% (33/33) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 8 | 100.0% (8/8) | 100.0% (27/27) | 0 | 2,088 | 0.00 | 0.12 / 0 / 1 |
| 9 | 100.0% (8/8) | 100.0% (39/39) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 10 | 100.0% (8/8) | 100.0% (38/38) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| 11 | 100.0% (8/8) | 100.0% (32/32) | 0 | 2,088 | 0.00 | 0.00 / 0 / 0 |
| **combined** | 100.0% (40/40) | 100.0% (169/169) | 0 | 10,440 | 0.00 | 0.03 / 0 / 1 |

## Strength 0.25, per seed

| Seed | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | Delay h (mean / median / max) |
|---|---|---|---|---|---|---|
| 7 | 0.0% (0/8) | not defined (0/0) | 0 | 2,088 | 0.00 | - |
| 8 | 12.5% (1/8) | 100.0% (1/1, one flag only) | 0 | 2,088 | 0.00 | 2.00 / 2 / 2 |
| 9 | 0.0% (0/8) | not defined (0/0) | 0 | 2,088 | 0.00 | - |
| 10 | 0.0% (0/8) | not defined (0/0) | 0 | 2,088 | 0.00 | - |
| 11 | 0.0% (0/8) | not defined (0/0) | 0 | 2,088 | 0.00 | - |
| **combined** | 2.5% (1/40) | 100.0% (1/1, one flag only) | 0 | 10,440 | 0.00 | 2.00 / 2 / 2 |

## Strength 0.0, per seed

| Seed | Recall | Precision | False alarms | Judged model-hours | False alarms per 1,000 | Delay h (mean / median / max) |
|---|---|---|---|---|---|---|
| 7 | not defined | n/a (no incidents) | 0 | 2,088 | 0.00 | - |
| 8 | not defined | n/a (no incidents) | 0 | 2,088 | 0.00 | - |
| 9 | not defined | n/a (no incidents) | 0 | 2,088 | 0.00 | - |
| 10 | not defined | n/a (no incidents) | 0 | 2,088 | 0.00 | - |
| 11 | not defined | n/a (no incidents) | 0 | 2,088 | 0.00 | - |
| **combined** | not defined | n/a (no incidents) | 0 | 10,440 | 0.00 | - |

## Missed incidents

- strength 0.25, seed 7: #1 cost_spike on synth-large at 2026-11-06T10:00:00Z: closest hour 1.63x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 7: #2 error_spike on synth-small at 2026-11-08T01:00:00Z: closest hour +0.082 vs baseline (needs > +0.1); 6 of 6 hours judged
- strength 0.25, seed 7: #3 quality_drop on synth-small at 2026-11-11T14:00:00Z: closest hour dropped 0.067 (needs a drop > 0.1); 5 of 5 hours judged
- strength 0.25, seed 7: #4 quality_drop on synth-large at 2026-11-13T20:00:00Z: closest hour dropped 0.068 (needs a drop > 0.1); 4 of 4 hours judged
- strength 0.25, seed 7: #5 error_spike on synth-large at 2026-11-17T22:00:00Z: closest hour +0.080 vs baseline (needs > +0.1); 3 of 3 hours judged
- strength 0.25, seed 7: #6 latency_spike on synth-large at 2026-11-22T16:00:00Z: closest hour 1.85x baseline (needs > 2x); 5 of 5 hours judged
- strength 0.25, seed 7: #7 latency_spike on synth-large at 2026-11-25T00:00:00Z: closest hour 1.99x baseline (needs > 2x); 5 of 5 hours judged
- strength 0.25, seed 7: #8 cost_spike on synth-small at 2026-11-27T14:00:00Z: closest hour 1.55x baseline (needs > 2x); 4 of 4 hours judged
- strength 0.25, seed 8: #1 quality_drop on synth-small at 2026-11-09T18:00:00Z: closest hour dropped 0.067 (needs a drop > 0.1); 3 of 3 hours judged
- strength 0.25, seed 8: #2 latency_spike on synth-large at 2026-11-11T01:00:00Z: closest hour 1.89x baseline (needs > 2x); 4 of 4 hours judged
- strength 0.25, seed 8: #3 latency_spike on synth-large at 2026-11-13T06:00:00Z: closest hour 1.85x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 8: #5 cost_spike on synth-large at 2026-11-15T03:00:00Z: closest hour 1.53x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 8: #6 error_spike on synth-small at 2026-11-19T01:00:00Z: closest hour +0.084 vs baseline (needs > +0.1); 3 of 3 hours judged
- strength 0.25, seed 8: #7 cost_spike on synth-medium at 2026-11-21T11:00:00Z: closest hour 1.65x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 8: #8 quality_drop on synth-large at 2026-11-27T00:00:00Z: closest hour dropped 0.065 (needs a drop > 0.1); 3 of 3 hours judged
- strength 0.25, seed 9: #1 quality_drop on synth-small at 2026-11-05T03:00:00Z: closest hour dropped 0.069 (needs a drop > 0.1); 5 of 5 hours judged
- strength 0.25, seed 9: #2 quality_drop on synth-small at 2026-11-12T13:00:00Z: closest hour dropped 0.067 (needs a drop > 0.1); 6 of 6 hours judged
- strength 0.25, seed 9: #3 latency_spike on synth-small at 2026-11-20T15:00:00Z: closest hour 1.76x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 9: #4 cost_spike on synth-large at 2026-11-21T13:00:00Z: closest hour 1.69x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 9: #5 error_spike on synth-large at 2026-11-23T14:00:00Z: closest hour +0.087 vs baseline (needs > +0.1); 6 of 6 hours judged
- strength 0.25, seed 9: #6 error_spike on synth-small at 2026-11-25T16:00:00Z: closest hour +0.092 vs baseline (needs > +0.1); 3 of 3 hours judged
- strength 0.25, seed 9: #7 cost_spike on synth-large at 2026-11-28T14:00:00Z: closest hour 1.67x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 9: #8 latency_spike on synth-medium at 2026-11-29T18:00:00Z: closest hour 1.82x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 10: #1 quality_drop on synth-small at 2026-11-06T20:00:00Z: closest hour dropped 0.068 (needs a drop > 0.1); 6 of 6 hours judged
- strength 0.25, seed 10: #2 cost_spike on synth-medium at 2026-11-08T12:00:00Z: closest hour 1.70x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 10: #3 latency_spike on synth-large at 2026-11-11T19:00:00Z: closest hour 1.90x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 10: #4 error_spike on synth-medium at 2026-11-15T10:00:00Z: closest hour +0.077 vs baseline (needs > +0.1); 5 of 5 hours judged
- strength 0.25, seed 10: #5 error_spike on synth-small at 2026-11-18T13:00:00Z: closest hour +0.089 vs baseline (needs > +0.1); 4 of 4 hours judged
- strength 0.25, seed 10: #6 quality_drop on synth-medium at 2026-11-19T20:00:00Z: closest hour dropped 0.067 (needs a drop > 0.1); 5 of 5 hours judged
- strength 0.25, seed 10: #7 latency_spike on synth-small at 2026-11-26T08:00:00Z: closest hour 1.80x baseline (needs > 2x); 6 of 6 hours judged
- strength 0.25, seed 10: #8 cost_spike on synth-medium at 2026-11-26T14:00:00Z: closest hour 1.60x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 11: #1 quality_drop on synth-large at 2026-11-08T18:00:00Z: closest hour dropped 0.067 (needs a drop > 0.1); 4 of 4 hours judged
- strength 0.25, seed 11: #2 cost_spike on synth-large at 2026-11-17T13:00:00Z: closest hour 1.72x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 11: #3 error_spike on synth-medium at 2026-11-19T01:00:00Z: closest hour +0.080 vs baseline (needs > +0.1); 3 of 3 hours judged
- strength 0.25, seed 11: #4 latency_spike on synth-medium at 2026-11-20T12:00:00Z: closest hour 1.85x baseline (needs > 2x); 5 of 5 hours judged
- strength 0.25, seed 11: #5 quality_drop on synth-medium at 2026-11-22T03:00:00Z: closest hour dropped 0.062 (needs a drop > 0.1); 4 of 4 hours judged
- strength 0.25, seed 11: #6 latency_spike on synth-small at 2026-11-25T15:00:00Z: closest hour 1.72x baseline (needs > 2x); 3 of 3 hours judged
- strength 0.25, seed 11: #7 cost_spike on synth-small at 2026-11-29T00:00:00Z: closest hour 1.65x baseline (needs > 2x); 4 of 4 hours judged
- strength 0.25, seed 11: #8 error_spike on synth-large at 2026-11-30T06:00:00Z: closest hour +0.092 vs baseline (needs > +0.1); 6 of 6 hours judged

## False alarms

None.

## Phase 5 rerun with dbt

On 2026-12-29 the evaluation was rerun after `hourly_metrics` moved into dbt, with the thresholds
and detection SQL unchanged since the threshold-freeze commit. The report was identical to the one above.
Every flagged hour was identical in all 20 datasets. In 5 `score.json` files (all strength 0.25),
the value and baseline shown for near-miss hours changed in the last binary digit (at most 8.9e-16),
because dbt adds the same numbers in a different order.
