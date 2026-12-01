-- Staged jobs: the blocked state, a stage on every staged task, and a guard (DEC-078).
--
-- A staged job's tasks carry a stage: 0 for its parts, 1 to 15 for its combine
-- steps. A plain job's tasks keep a NULL stage, which marks them on the row itself:
-- every rule below that is about staged jobs is false for them, so plain jobs are
-- stored and behave exactly as before. A later stage waits in the new state
-- 'blocked' until the stage below it has finished; it is only ever created that way
-- (by staged submission), released to 'queued', or cancelled.
--
-- staged_jobs holds a staged job's result size bounds; job_stages holds one counter
-- row per stage, which the stage barrier moves in the transaction that finishes each
-- task. Nothing in this migration writes either: staged submission and the barrier
-- are later changes.
--
-- The guard. A staged task may reach a terminal state only inside a transaction that
-- set orqestra.stage_barrier to 'on' with SET LOCAL, which only the barrier does. So
-- code from before this migration (a sweep's revocation, a direct cancellation, a
-- completion), which knows nothing of stages, cannot finish a staged task and leave
-- its stage's counter behind: its write is refused, with nothing changed. A plain
-- task's terminal write never enters the guard. current_setting(…, true) is NULL in
-- a session that never set the variable and '' after a transaction that set it
-- locally, so the comparison is IS DISTINCT FROM 'on'. The guard stops code that does
-- not know the rule; it does not stop a person who sets the variable by hand.
--
-- A task's stage never changes once stored: each stage's task count is fixed at
-- submission and the barrier counts by stage, and the guard reads the row's stage.
-- staged_jobs never changes either: a replay compares it.
--
-- Rollout: stop all application processes, apply this migration, then start only code
-- from this slice or later. A worker that was already running is not stopped by the
-- startup history check (DEC-051); the guard is what keeps it from finishing a staged
-- task. Like 0002 to 0005, every lock is taken before any change and with NOWAIT, so the
-- migration fails at once instead of waiting: ACCESS EXCLUSIVE on tasks, while any session
-- uses it, and SHARE ROW EXCLUSIVE on jobs, which staged_jobs' foreign key needs, while
-- any session writes jobs (it does not conflict with plain readers). Replacing
-- tasks_state_valid and adding the checks scan tasks under that lock: the runner
-- applies a file in one transaction, so NOT VALID followed by VALIDATE would not
-- shorten it. Its duration on 1,000,000 tasks is recorded in DEC-078.

DO $$
BEGIN
    LOCK TABLE tasks IN ACCESS EXCLUSIVE MODE NOWAIT;
EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION 'migration 0007 could not lock tasks because another session is using it; '
        'stop application processes and end open transactions, then retry'
        USING ERRCODE = 'lock_not_available';
END
$$;

DO $$
BEGIN
    LOCK TABLE jobs IN SHARE ROW EXCLUSIVE MODE NOWAIT;
EXCEPTION WHEN lock_not_available THEN
    RAISE EXCEPTION 'migration 0007 could not lock jobs because another session is writing it; '
        'stop application processes and end open transactions, then retry'
        USING ERRCODE = 'lock_not_available';
END
$$;

ALTER TABLE tasks ADD COLUMN stage smallint;

ALTER TABLE tasks DROP CONSTRAINT tasks_state_valid;
ALTER TABLE tasks
    ADD CONSTRAINT tasks_state_valid
        CHECK (state IN ('queued', 'blocked', 'running', 'succeeded', 'failed', 'cancelled')),
    ADD CONSTRAINT tasks_stage_range CHECK (stage BETWEEN 0 AND 15),
    -- A blocked task has never started.
    ADD CONSTRAINT tasks_blocked_has_no_attempt CHECK (state <> 'blocked' OR attempt_count = 0),
    -- Only a staged job's later stage waits; written so that a NULL stage cannot pass.
    ADD CONSTRAINT tasks_blocked_is_later_stage
        CHECK (state <> 'blocked' OR (stage IS NOT NULL AND stage > 0)),
    -- Like a queued task, a blocked one is cancelled at once, never left with a request.
    ADD CONSTRAINT tasks_cancel_request_not_blocked
        CHECK (cancel_requested_at IS NULL OR state <> 'blocked');

CREATE TABLE staged_jobs (
    job_id                  uuid    NOT NULL,
    max_result_bytes        integer NOT NULL,
    max_combine_input_bytes integer NOT NULL,
    CONSTRAINT staged_jobs_pkey PRIMARY KEY (job_id),
    CONSTRAINT staged_jobs_job_fk FOREIGN KEY (job_id) REFERENCES jobs (id) ON DELETE RESTRICT,
    CONSTRAINT staged_jobs_max_result_bytes_range CHECK (max_result_bytes >= 1),
    CONSTRAINT staged_jobs_combine_input_holds_a_result
        CHECK (max_combine_input_bytes >= max_result_bytes)
);

CREATE TABLE job_stages (
    job_id      uuid        NOT NULL,
    stage       smallint    NOT NULL,
    task_count  integer     NOT NULL,
    succeeded   integer     NOT NULL DEFAULT 0,
    finished    integer     NOT NULL DEFAULT 0,
    released_at timestamptz,
    CONSTRAINT job_stages_pkey PRIMARY KEY (job_id, stage),
    CONSTRAINT job_stages_job_fk
        FOREIGN KEY (job_id) REFERENCES staged_jobs (job_id) ON DELETE RESTRICT,
    CONSTRAINT job_stages_stage_range CHECK (stage BETWEEN 0 AND 15),
    CONSTRAINT job_stages_task_count_range CHECK (task_count >= 1),
    -- finished counts succeeded, failed and cancelled tasks.
    CONSTRAINT job_stages_counts_valid
        CHECK (0 <= succeeded AND succeeded <= finished AND finished <= task_count)
);

CREATE FUNCTION tasks_stage_barrier_check() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF current_setting('orqestra.stage_barrier', true) IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION 'task % belongs to a staged job and may finish only through the stage barrier',
            NEW.id
            USING ERRCODE = 'check_violation', CONSTRAINT = 'tasks_stage_barrier';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER tasks_stage_barrier
    BEFORE UPDATE OF state ON tasks
    FOR EACH ROW
    WHEN (NEW.stage IS NOT NULL
          AND OLD.state NOT IN ('succeeded', 'failed', 'cancelled')
          AND NEW.state IN ('succeeded', 'failed', 'cancelled'))
    EXECUTE FUNCTION tasks_stage_barrier_check();

CREATE FUNCTION tasks_stage_refuse_change() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the stage of task % never changes once stored', OLD.id
        USING ERRCODE = 'check_violation', CONSTRAINT = 'tasks_stage_immutable';
END
$$;

CREATE TRIGGER tasks_stage_immutable
    BEFORE UPDATE OF stage ON tasks
    FOR EACH ROW
    WHEN (OLD.stage IS DISTINCT FROM NEW.stage)
    EXECUTE FUNCTION tasks_stage_refuse_change();

-- 0005's append-only refusal, by table name.
CREATE TRIGGER staged_jobs_immutable
    BEFORE UPDATE OR DELETE ON staged_jobs
    FOR EACH ROW EXECUTE FUNCTION provider_usage_refuse_change();
