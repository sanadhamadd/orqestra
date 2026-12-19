-- The rung and the escalation of each provider call.
--
-- Additive: provider_calls gains three nullable columns. rung is the ladder rung a call
-- was made at, 0 to 2 (orqestra.calls.escalation.MAX_RUNGS - 1, pinned by a test).
-- escalated_from_seq is the call_seq, in the same attempt, of the call whose result made
-- the item climb, and escalation_trigger the signal that made it. Every existing row, and
-- every call made without a ladder, keeps NULL in all three; rung 0 of a ladder is
-- rung = 0 with no escalation. Every call at rung k > 0, retries included, names the
-- call whose signal moved the item to rung k, and that signal: a rung-1 retry repeats the
-- first rung-1 call's escalated_from_seq and trigger.
--
-- The trigger list is the signals that can escalate, escalation.ESCALATING | AGREEMENT,
-- pinned by a test. transient_exhausted is not in it: moving to another route after
-- transient failures is failover, which DEC-055 forbids.
--
-- The lock: ADD COLUMN needs ACCESS EXCLUSIVE on provider_calls, so it is taken first and
-- with NOWAIT, like 0002 to 0009: while any session uses the table, readers included,
-- the migration fails at once, changing nothing, instead of waiting behind it and
-- stopping every later reader. Nullable columns without defaults are catalogue-only, so
-- the table is never rewritten. The constraints are validated, so PostgreSQL reads every
-- existing row once under the lock; that read grows with the ledger's size, and nothing
-- in it can fail, since every new value is NULL. No other table is locked or altered.
-- The append-only triggers are untouched and still refuse UPDATE, DELETE and TRUNCATE.
-- The new foreign key needs no index on its referencing columns: the table is
-- append-only, so its ON DELETE RESTRICT can never fire, and nothing looks calls up by
-- the call they escalated from.
--
-- Rollout: stop all application processes, apply this migration, then start code from
-- this slice or later. Code from before it never writes the new columns, and a call it
-- records reads as a call made without a ladder.

DO $$
BEGIN
    LOCK TABLE provider_calls IN ACCESS EXCLUSIVE MODE NOWAIT;
EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION 'migration 0010 could not lock provider_calls because another session is using it; '
        'stop application processes and end open transactions, then retry'
        USING ERRCODE = 'lock_not_available';
END
$$;

ALTER TABLE provider_calls
    ADD COLUMN rung               smallint,
    ADD COLUMN escalated_from_seq integer,
    ADD COLUMN escalation_trigger text,
    ADD CONSTRAINT provider_calls_rung_range CHECK (rung BETWEEN 0 AND 2),
    ADD CONSTRAINT provider_calls_escalation_paired
        CHECK ((escalated_from_seq IS NULL) = (escalation_trigger IS NULL)),
    ADD CONSTRAINT provider_calls_escalation_rung
        CHECK ((escalated_from_seq IS NOT NULL) = (rung IS NOT NULL AND rung > 0)),
    ADD CONSTRAINT provider_calls_escalated_from_earlier CHECK (escalated_from_seq < call_seq),
    ADD CONSTRAINT provider_calls_escalation_trigger_valid
        CHECK (escalation_trigger IN
            ('reply_unusable', 'field_missing', 'rule_failed', 'reads_disagree', 'doubtful_value')),
    ADD CONSTRAINT provider_calls_escalated_from_fk
        FOREIGN KEY (attempt_id, escalated_from_seq)
        REFERENCES provider_calls (attempt_id, call_seq) ON DELETE RESTRICT;
