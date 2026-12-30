# Project brief

## In one sentence

LLMLens processes LLM call logs into trusted metrics, and flags when cost, speed, errors
or answer quality move away from normal.

## Example

A company's chatbot makes thousands of LLM calls a day. On Tuesday at 14:00 the average
cost per call triples, because a change made the replies much longer. Nobody notices until
the bill arrives. LLMLens would flag the 14:00 hour, name the model, and show the change
on a chart.

## Key terms

| Term | Meaning |
|---|---|
| Trace | One record describing one LLM call |
| Token | A piece of text a model reads or writes. Cost is based on tokens |
| Latency | How long a call took |
| p95 latency | 95% of calls were at least this fast. It shows slowness that averages hide |
| Quality score | A 0 to 1 rating of an answer. In this project it is synthetic |
| Quality drift | Quality scores falling compared with the recent past |
| Idempotent | Running the same step twice gives the same result as running it once |
| Quarantine | A separate table for bad rows, kept with the reason they were rejected |

## Questions the finished project must answer

1. How much did we spend per day, per model and per feature?
2. Which model is slowest at p95, and when did it slow down?
3. When did the error rate jump, and which error type caused it?
4. Is answer quality falling for any model?
5. How many rows were rejected or duplicated, and why?
6. How many of the injected incidents did the detector catch?

## Goals

- Show core data engineering: ingestion, idempotency, data quality, modelling, orchestration, testing.
- Produce a few measured results that are safe to put on a resume.
- Be simple enough for the owner to explain every part.

## Out of scope

- Training or fine-tuning models
- Real-time streaming (explain how it would be added, do not build it)
- Cloud deployment
- User accounts, login or a custom web front end
- Storing prompt or response text
- Competing with existing observability products

## Constraints

- One person, part-time, on a Mac laptop
- Free tools only, no Docker
- A working demo must exist by the end of phase 4, before any heavier tool is added
