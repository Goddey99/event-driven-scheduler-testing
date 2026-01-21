# CO-STAR Testing Prompt — Python Event-Driven Task Scheduler

## Context
You are testing a Python-based event-driven task scheduler that dispatches callables to a worker/executor when scheduled times are reached.

## Objective
Write automated tests that validate:
- delayed execution
- invalid scheduling times
- concurrent task dispatch
- cancellation rules

## Scope
- Unit tests only
- No real sleeping / wall-clock delays
- Deterministic and repeatable tests
- Tests should expose race conditions and boundary failures

## Tools
- pytest
- unittest.mock
- threading primitives (Barrier/Event)

## Assertions
Tests must cover:
- boundary timing: before, exactly at, and after run_at
- invalid times: negative, NaN, infinity, past times
- concurrency: multiple threads calling tick() must not duplicate dispatch
- cancellation: cancel-before-dispatch, idempotent cancel, cancel vs dispatch race

## Rules / Assumptions
- Scheduler uses an injected clock (now()).
- Scheduler uses an injected worker/executor (submit(fn)).
- A task is dispatched at most once.
- Cancelled tasks never dispatch.
- Scheduler remains thread-safe under concurrent access.
