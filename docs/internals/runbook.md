# Runbook

What to do when one of clink's alerts fires.

The alert rules in `deploy/prometheus/clink-alerts.yaml` ship with the project; the
response did not, so every operator worked it out independently. Each section below
covers one alert: what it means, what to look at first, and what the likely causes
are in order of how often they turn out to be the answer.

Two things apply throughout.

**A red alert on a busy machine is often the machine.** Several of clink's failure
signatures - checkpoint duration, restart loops, subtask failures - move with load.
Before treating an alert as a defect, check whether something else on the host is
consuming the cores. This is not hypothetical: a full day of this project's own
hardening work went into diagnosing thirteen "failures" that were an unrelated
process holding seven of twelve cores.

**The coordinator's log is the primary source.** Every recovery decision it takes is
logged with the job id and the reason: `awaiting_restart (attempt N/M)`,
`worker lost`, `replanned job_id=...`, `refusing to rewrite active-leader.json`. If
the log is silent about a job that is misbehaving, that silence is itself the
finding - it means the coordinator did not observe the event, which is a different
class of problem from handling it badly. A daemon logs to stderr, and also to a
rolling, zstd-compressed file when started with `--log-file=<path>`; `--log-level`
sets the level, `info` by default, and `clink_node --help` lists the other logging
flags.

---

The Grafana dashboard at `deploy/grafana/clink-dashboard.json` charts the same
metrics these procedures reference, section for section, and is gated the same
way as the alert rules: every metric a panel queries is checked against the
metric constants by `tests/test_dashboard.cpp`, so a renamed metric fails the
build rather than leaving a panel silently empty mid-incident. Import it and
point its data-source variable at the Prometheus that scrapes the cluster.

## ClinkCheckpointsStalled

`time() - clink_ckpt_last_completed_unix_seconds > 300`

No checkpoint has completed for five minutes. Until one does, the job's recovery
point is frozen: a failure now replays from wherever the last completed checkpoint
was, and every record since is reprocessed.

**Look at:** the coordinator log for `checkpoint <id> of job <id> FAILED`, which
names the subtasks that could not snapshot.

**Likely causes, in order:**

1. **One subtask cannot write.** The failure line names it. Check the disk where
   that worker's state lives (see `ClinkDiskFillingWhereStateLives`) and its
   permissions. A checkpoint completes only when every subtask acks, so one stuck
   subtask stalls the whole job.
2. **A subtask is wedged, not failing.** No FAILED line at all, just silence. The
   barrier has not reached it. Check `clink_op_input_depth` for a
   backpressured operator upstream of the quiet one.

   One cause of this used to be invisible: a source whose barrier could not be sent
   acked the checkpoint as successful anyway, so the component that knew the send had
   failed reported success and the checkpoint simply stopped. That now fails fast with
   `source could not deliver the barrier to every downstream channel` (F69). Silence
   with no such line means the barrier did leave the source.
3. **The interval is longer than you think.** `--checkpoint-interval-ms` is per job.
   A job configured at 600000 will trip a 300s alert permanently and correctly.

**Do not** restart the job to "unstick" it before reading the FAILED line. A restart
rolls back to the last completed checkpoint, which is exactly the data you are
trying not to lose.

---

## ClinkCheckpointsFailing

Checkpoints are being attempted and none are completing. Same investigation as
`ClinkCheckpointsStalled`, but the coordinator is definitely seeing attempts, so
skip straight to the FAILED lines and the named subtasks.

**If a restore fails on integrity, read the whole message.** It now names the older
checkpoint in the same directory that still verifies, or says plainly that none does.
That older one is a recovery option, not an automatic one: the failing checkpoint was
marked COMPLETED, so a sink may already have committed output for it, and restoring
further back replays everything after it. Check the sinks before taking it.

`--checkpoint-num-retained` defaults to 2, so there is usually one older checkpoint
to name; raising it buys more. At 1 there is none.

One specific cause worth knowing: a checkpoint whose payload and sidecar disagree is
refused at restore, not at write. If the log shows
`checkpoint-N.snap is X bytes, sidecar declares Y`, something wrote that file twice.
That was a real defect in the rescale path (F59) where a restore staged state into a
directory another subtask was reading; if it appears outside a rescale, treat it as
a storage-layer problem and check whether two processes share a state directory.

---

## ClinkCheckpointDurationP99High

p99 checkpoint duration above 20s. A warning, not an outage: checkpoints are
completing, just slowly.

**Look at:** the size of each completed checkpoint alongside the duration: the
checkpoint directory on disk (`du -sh <checkpoint_dir>/<id>` over the last few
ids), or `clink_disagg_checkpoint_object_bytes` on a disaggregated backend.
There is no per-snapshot bytes metric. If the size is growing steadily, this is
state growth, not a storage problem.

**Likely causes:**

1. **Unbounded keyed state.** A GROUP BY or a window with no TTL accumulates
   indefinitely. The SQL planner refuses the clearest cases at submission, but a
   hand-built DAG can still do it. Set a state TTL.
2. **Slow durable storage.** Divide the checkpoint size by `clink_ckpt_duration_ms`
   for an effective write rate and check it against the device.
3. **Checkpoint interval too short for the state size.** If a snapshot takes 20s and
   the interval is 10s, checkpoints queue behind each other and the p99 climbs
   without bound.

---

## ClinkWorkerLost

`increase(clink_coordinator_workers_lost_total[10m]) > 0`

The coordinator declared a worker lost. Its jobs roll back to their last completed
checkpoint and redeploy onto the survivors.

**Find the cause first.** The coordinator logs it in its
`worker lost: <id> (<cause>)` line, and puts the same text in the `cause` field
of the `coordinator.worker_lost` event. It is one of three:

- `heartbeat timeout`: nothing arrived from the worker for `heartbeat_timeout`.
  The process died, was paused, or the network between the two failed. Check
  whether the worker process is still running and what it logged last. A
  repeating count with live workers is a heartbeat timeout set too tight for the
  network or the hosts' load.
- `no outbound progress for <N> ms with <M> frames pending`: the worker went on
  heartbeating but stopped reading what the coordinator sent it, for longer than
  `outbound_stall_timeout`. Check the worker's log for a frame whose handling
  never returned (a `Deploy` held in loading a fresh plugin is the usual one),
  and its host for CPU, memory or disk pressure.
- `outbound queue stopped (<reason>): <detail>`: the worker's outbound queue on
  the coordinator stopped by itself. `overflow` means more was queued for the
  worker than the outbound bounds allow, so it had stopped reading for a while
  (the detail names the bound); `allocation` means the coordinator could not
  allocate memory to queue a frame, so look at the coordinator's own memory. A
  connection that broke under the coordinator's writer is not a cause of its
  own: the worker's heartbeats stop with it, and it reads `heartbeat timeout`.

**Look at:** whether the job recovered. The coordinator logs
`awaiting_restart (attempt N/M)` and then a redeploy. If both appear and the job is
running, the system did its job and this alert is informational.

**If the job did NOT recover, check first whether the worker came straight back.**
A worker that dies and is restarted quickly - which is what a container
orchestrator does by default - used to leave the job hung: the coordinator retired
the previous session and never restarted the subtasks, because the watchdog does not
declare a worker lost while it is alive, heartbeating and reading under the same id.
That is fixed (F64), but the signature is worth recognising: the log shows
`worker=<id> re-registered; previous session retired` and then nothing.

**Capacity:** if the lost worker's slots are needed and no survivor has room, the
redeploy cannot be placed. See `ClinkNoSlotCapacity`.

---

## ClinkJobRestartLoop

`increase(clink_coordinator_job_restarts_total[30m]) > 5`

A job is restarting repeatedly. Each restart rolls back to the last completed
checkpoint, so a loop means the job is making no forward progress and reprocessing
the same records.

**Look at:** the coordinator log for the restart reason. It differs per attempt and
the pattern matters more than any single line.

**Likely causes:**

1. **A deterministic subtask failure.** The job restores, processes to the same
   record, and fails identically. The subtask error is in the log with the job id.
   A restart budget will not fix this; the job needs a code or data fix.
2. **An unstable worker.** The restarts follow worker losses rather than subtask
   errors. Correlate with `clink_coordinator_workers_lost_total` and treat it as an
   infrastructure problem.
3. **The budget is masking it.** `--max-restarts-on-worker-loss` bounds the attempts.
   A high budget turns a hard failure into a long loop; the job would be more
   diagnosable failing fast.

---

## ClinkNoSlotCapacity

Every slot in the cluster is in use. New submissions are refused and a redeploy
after a worker loss has nowhere to go, which turns a recoverable failure into a
stuck job.

**Look at:** `/api/v1/workers` for slot capacity and usage per worker.

**Note on sizing for recovery:** a cluster sized so that the job exactly fits cannot
survive a worker loss - the survivors have no room for the redeploy. Recovery needs
one worker's worth of spare capacity, not just enough to run.

---

## ClinkFencedFrames

`increase(clink_worker_fenced_frames_total[10m]) > 0`

Workers are rejecting frames from a coordinator whose epoch is below the one they
are bound to. The fencing is working - a superseded coordinator is being ignored -
but a healthy cluster does not produce these continuously.

**A burst around a failover is expected.** The old leader's in-flight frames arrive
after the new one has taken over and are correctly refused.

**A steady trickle is not.** It means a superseded coordinator is still running and
still trying to drive the cluster. Check for two live coordinators sharing an HA
directory, and confirm the loser has actually exited.

**The dangerous variant this cannot see:** if the HA directory is on a filesystem
that does not honour POSIX write locks, both coordinators believe they lead and each
announces a higher epoch - so neither is fenced and this metric stays at zero. A
coordinator now proves the lock works at start-up and refuses leadership if it does
not (F57), logging `refusing to stand for leadership`. Bind mounts, 9p/virtiofs
shares and NFS mounted `nolock` are the usual offenders. The check covers one host;
it cannot detect a mount that honours locks locally but not between hosts, which is
the NFS mode that matters most for multi-node. Use the etcd coordinator there.

---

## ClinkProtocolMismatch

A peer was rejected for an incompatible protocol version. Almost always a partial
upgrade: some binaries at the new version, some at the old.

**Look at:** the coordinator log, which names the refused peer and both versions.
`/api/v1/workers` reports the `protocol_version` each admitted worker registered with
(0 for a peer that predates the field), which shows how far a partial upgrade has
got. No CLI command reports either.

---

## ClinkWorkerControlDisconnected

`clink_worker_control_connected == 0` for two minutes

The worker process is alive but has no admitted coordinator session. Its health
endpoint returns 503 while it drains the old session, discovers a leader, or waits
in reconnect backoff. It must not run or expose subtasks in this state.

**Look at:** the worker's `/api/v1/worker` recovery snapshot and
`worker.recovery` log lines. `state`, `last_error`, `coordinator_epoch`,
`connection_attempts` and `successful_reconnections` distinguish normal failover
from a persistent refusal. Correlate with
`clink_worker_control_disconnects_total` and
`clink_worker_control_connection_attempts_total`.

**A short dip during coordinator failover is expected.** The worker has fenced and
cancelled its old subtasks, then will register a fresh session without changing
PID. A rising `clink_worker_control_reconnects_total` confirms recovery.

**A sustained zero is actionable.** Check leader discovery, reachability, TLS and
the last registration refusal. Temporary coordinator connection-cap pressure is
retried with jitter. Protocol or configuration refusals are fatal and the worker
process exits with code 2 so the external process supervisor and operator can see
that retrying the same binary/configuration is not progress.

---

## ClinkRestoreDiscardedKeyedState

`increase(clink_state_restore_keys_dropped_total[15m]) > 0`

A restore loaded keyed entries whose key group falls outside the range the subtask was
given and discarded them.

**Only a restore that names a parent narrows.** That is a rescale, or a restart whose
restore point is still a pre-rescale checkpoint. A subtask restoring its own snapshot
is given the whole key space and discards nothing, so a plain restart, a failover or
a savepoint restore does not move this counter on a Worker and job module later than
v0.16.2. Those up to it narrowed every restore: if the counter moves with no rescale
in play, check both versions.

**At a scale-up it is expected.** Each new subtask reads a parent snapshot covering a
wider key range than it owns and keeps its share; its siblings keep the rest. The log
says as much: `At a scale-up that is correct`.

**At a scale-down, or for an operator a replan left at its own parallelism, it is
state loss.** Those subtasks read every snapshot their range covers, so no entry
should fall outside it. One that does was filed under another key group than the one
its records are routed by: an open window of a DataStream window operator (a known
issue, see [fault tolerance](fault-tolerance-and-rescale.md#guarantees-and-caveats)), an
operator keyed by the string `identity` extractor, or an operator keeping keyed state
on a stream that was never key-partitioned. At a scale-up the same entries are among
the discarded ones and cannot be told apart by the count.

**It no longer signals a restore under the wrong layout.** A submit-time restore
reads each subtask's own index and is not narrowed, so a snapshot that belongs to
another subtask is kept whole. The guards for that are the submit's layout check (see
"refusing to restore checkpoint N" below), which compares subtask indices and so does
not tell apart two layouts that share an index set, and the restore verdict, which
refuses state no subtask of the job runs.

---

## A job refuses to start with "refusing to restore subtask N with empty state"

Not an alert - a hard refusal at deploy, which fails the job once rather than
restarting it into the same refusal. The coordinator named a completed checkpoint
to restore from, and that subtask's snapshot file is not in the checkpoint directory.

**This is the engine declining to lose your state quietly.** It used to bring the
subtask up holding nothing while its peers restored fully, which resumes a job that
looks healthy with one operator's state gone.

**Look at:** the path in the message, and `clink checkpoint-verify` over the
checkpoint directory. A completed checkpoint should have a snapshot for every
participant, and the COMPLETED marker records which subtasks those were.

**Likely causes, in order:**

1. **The directory was pruned by hand.** Deleting snapshot files to reclaim disk is
   the usual way one goes missing. Drop whole checkpoints oldest first instead, and
   see `ClinkDiskFillingWhereStateLives`.
2. **Storage lost it.** A volume that was remounted, restored from a backup taken
   mid-checkpoint, or is silently dropping writes.
3. **The operator is genuinely new.** A stateful operator added to an existing job has
   no prior state. That case is legitimate and is what
   `CLINK_ALLOW_MISSING_RESTORE_STATE=1` is for. If the new operator gave the job a
   different subtask layout, a submit-time restore is refused before this point
   (next section), and the override does not bypass that.
4. **The state is not where its marker says.** The COMPLETED marker records where its
   checkpoint's state is (`state=`): `_state/<job id>` under the checkpoint directory,
   or the state backend's location. A checkpoint directory copied without its `_state/`
   directory, or the top-level `v<N>` directories an earlier release wrote deleted
   while a job still restores from one of that release's checkpoints, leaves the
   restore reading a location that holds nothing.

**Do not set the override to make a restore start.** It converts the refusal back into
silent state loss for every subtask, not just the new one. Confirm which subtask is
missing and why first; if the answer is not case 3, the checkpoint is not safe to
restore from and an older complete one is the better recovery point.

## A job fails as it deploys with "refusing to restore subtask N from checkpoint C: it holds keyed state of operator X"

Not an alert - a refusal on the Worker as the restored job deploys, which fails the job
once rather than restarting it into the same refusal. The subtask's snapshot holds
keyed rows written by an operator the restored job no longer runs in that subtask, so
nothing would ever read them.

**This is the engine declining to start an operator empty without telling you.** It
used to accept the restore: the operator came back under a new id with no state, and
the old rows rode along in every later checkpoint.

**Look at:** the operator ids in the message, against the uids of the job's stateful
operators. An operator's id is derived from its uid (`operator_id_from_uid`), or from
its position in its subtask when it has none. `clink state-cat` on the checkpoint shows
the slots those ids hold.

**Likely causes, in order:**

1. **A uid changed, or was dropped.** Renaming `.uid("...")`, or removing it so the
   operator falls back to a position-derived id, gives the operator a new id. Put the
   old uid back and resubmit: the state restores.
2. **The operator left the job on purpose.** A stateful operator removed from the
   graph, or a SQL query changed so that one goes away. If its state is not wanted,
   resubmit with `--allow-unrestored-state`: the restore drops those rows, logs a
   warning naming them, and the job's manifest keeps the choice for a takeover.
3. **The checkpoint was taken by a build older than the stable operator ids, and the
   operator has no uid.** A restore moves an older build's state to the new ids, through
   the old uid hash for an operator with a uid and the old position hash for one
   without. The position hash changes with the operator's place in its subtask, so after
   an upgrade that also changed the job's parallelism or chaining, a uid-less operator's
   old state is not found. Restore at the layout the checkpoint was taken with, then
   change it.

**Do not pass the flag to make a restore start** unless the answer is case 2: it drops
the state for good.

## A job fails as it deploys with "refusing to restore: the checkpoint holds state of operator X ... that no subtask of the job runs"

Not an alert - the Coordinator's restore verdict, which fails the job once as it
deploys. Every subtask restored its state and reported what it holds; the checkpoint
has state, keyed or operator state, of an operator that no subtask of the restored job
runs, so nothing would read it. The per-subtask keyed check above cannot see operator
state, a source's offsets among it, because that state crosses subtasks at a restore.

**Look at:** each operator the message names, by id, by the uid it had when its
snapshot was written (shown when the snapshot recorded one, from the build that added
the stable ids on), and by row counts. An operator with operator-state rows only is
usually a source: without the refusal it would start again from its configured start
position, replaying or skipping its input.

**Likely causes, in order:**

1. **A uid changed, or was dropped.** Put the uid the message names back and resubmit.
2. **The operator left the job on purpose.** Resubmit with `--allow-unrestored-state`:
   the verdict lets the job run and the Coordinator logs what is left unread
   (`coordinator.restore`).

The same verdict refuses with "the job keys a parallel operator with the built-in
string 'identity' extractor" when a checkpoint taken before the stable operator ids is
restored into such a job: the extractor's hash changed, so its keys would route away
from their state. Restore it at parallelism 1, take a checkpoint, then rescale.

A job whose subtasks log "no restore verdict from the coordinator within ..." waited
`restore_verdict_timeout` (ten minutes) for one: a subtask never reported, usually
because its restore was still running or it is stuck. The job restarts as it would for
any retryable failure; look at the subtask that did not report.

## A submit is refused with "refusing to restore checkpoint N ... this plan deploys M"

Not an alert - a refusal before anything deploys. The submitter gets it as a failed
submit (an error response over HTTP); an HA recovery that hits it does not recover the
job, and the coordinator logs `recovery failed for job_id=...` with the same text.
The checkpoint's `COMPLETED` marker records which subtask indices took it, and the job
as submitted plans a different set. State is restored by job-global subtask index, so
restoring anyway would hand operators each other's state - which is what happened
before this check, with a worker's `restore discarded N keyed entries` warning
(`ClinkRestoreDiscardedKeyedState`) as the only trace, a warning such a restore no
longer raises.

**Look at:** the two counts and index ranges in the message, and the marker it read:
the `subtasks=` line of `<restore dir>/_jobs/<job>/COMPLETED-<id>`, or of
`<restore dir>/COMPLETED-<id>` when the restore named a job's marker directory.

**Likely causes, in order:**

1. **An engine upgrade changed the plan.** The message names the plan's
   single-instance operators. SQL scalar subqueries in `SELECT` and null-aware `IN` /
   `NOT IN` run as one instance from v0.9.0, so a v0.8.0 savepoint of such a
   job at a parallelism above 1 has more subtasks than the job now plans.
2. **A different parallelism or graph.** The job was submitted at another
   `--parallelism` than the savepoint was taken at, or its graph changed, including a
   stateful operator added with its own subtask.
3. **An HA recovery after a rescale.** Recovery plans the graph the job was submitted
   with, and a checkpoint taken after a rescale records the rescaled layout.

**What to do:** restore with the layout the checkpoint was taken with - the same graph
and parallelism, on the engine version that took it - or submit without the restore to
start from empty state. Do not edit the marker to get past the check: the operators
would still read each other's files.

## A submit is refused with "cannot restore checkpoint N from DIR: jobs A, B each completed a checkpoint N there"

Not an alert - a refusal before anything deploys. Several jobs checkpoint into the
directory the restore named, each keeps its own state under `_state/<job id>`, and more
than one of them completed a checkpoint with the id the restore asked for. Job ids
number checkpoints independently, so this is the ordinary case for jobs that share a
directory, such as the INSERT statements of one script.

**What to do:** name the job by its marker directory, `--restore-from-dir
DIR/_jobs/<job id>`, with the id of the job whose state you want; the message lists
each candidate. `clink list`, or the coordinator's job history, shows which id ran which
pipeline. A restore point is one job's state, so a script that submits several jobs is
restored one job at a time, or runs its statements as one job with
`EXECUTE STATEMENT SET`.

## ClinkSubtaskFailures

Subtasks are failing on a worker. The job restarts if it has budget; if not, it
fails.

**Look at:** the worker log for the subtask's own error. The coordinator's line
gives the job and subtask; the cause is on the worker.

**Likely causes:** an exception escaping user code in an operator, a connector
losing its external system, or a state backend that cannot read or write. The three
look identical from the coordinator and completely different on the worker.

---

## ClinkMalformedFrames

The coordinator or a worker rejected a frame it could not parse. Frames are
length-prefixed and size-capped, so a malformed one is refused rather than
allocated for.

**Likely causes:** a non-clink client connecting to the control port, a partial
upgrade (see `ClinkProtocolMismatch`), or a network middlebox altering the stream.
Sustained malformed frames from one peer address with no upgrade in progress is
worth treating as unexpected traffic on the port.

---

## ClinkDiskFillingWhereStateLives

The filesystem holding checkpoints or state backends is filling.

**This is the one to act on early.** A checkpoint that cannot be written does not
complete, the recovery point freezes, and the failure surfaces as
`ClinkCheckpointsStalled` some minutes later - by which time the disk is fuller.

**Look at:** the checkpoint directory. Retention keeps a bounded number of
checkpoints, but a job with large state and a short interval can still outrun a
small volume between cleanups.

**Do not** delete checkpoint files by hand to buy room. A payload without its
sidecar, or a partially deleted checkpoint, reads as incomplete and can cost you
the recovery point you were trying to preserve. Use
`clink checkpoint-verify` to see what is valid, and drop whole checkpoints oldest
first.

---

## Things that are worth checking whatever the alert

**Is the coordinator the leader you think it is?** `/api/v1/config` reports the
epoch. Two coordinators serving the same cluster is a specific and serious failure -
see `ClinkFencedFrames`.

**Did the job actually recover, or did it merely restart?** A restart that keeps
failing looks like activity. `clink list` shows the terminal status; the coordinator
log shows the attempt count against the budget.

**A restarted coordinator shows no jobs.** That is the contract, not a loss, when the
coordinator runs without `--ha-dir`: job manifests are persisted (and recovered on
leadership) only under an HA directory, so a plain restart abandons running jobs while
their `COMPLETED-N` markers remain intact. Recover manually by resubmitting with
`--restore-from-dir=<checkpoint dir>/_jobs/<job id>` and
`--restore-from-checkpoint-id=<latest N>` (the checkpoint directory alone also works
when no other job completed checkpoint N there), or run the coordinator with
`--ha-dir` - one node is enough - so restarts recover jobs on their own.

**What is this job actually configured to do?** `/api/v1/jobs/:id` reports the
checkpoint configuration the job is running with - directory, interval, state backend,
restore source, restart budget and alignment. Check it before assuming a job that is
not checkpointing is broken: an interval of 0, or an empty checkpoint_dir, means it was
never asked to. The same response (and each row of `/api/v1/jobs`) carries
`delivery_guarantee`, the end-to-end level the submit gate computed, with
`guarantee_limiting_factor` naming what caps it and, on the detail, the gate's
`guarantee_reasons` and `guarantee_warnings`; so "is this job exactly-once?" is a
read, not a search of the submit log.

**Is the recovery point moving?** `clink_ckpt_last_completed_unix_seconds` advancing
is the single best signal that a job is healthy. A job that is running, consuming and
producing, but not completing checkpoints, is accumulating unbounded replay on its
next failure.

## What this runbook does not cover

There is no Grafana dashboard in the repository. The metric names above are stable
and the alert rules encode the thresholds, but assembling a dashboard is left to the
deployment.

None of the procedures here are exercised by an automated test, unlike the alert
rules themselves (`tests/test_alert_rules.cpp`). They are written from the failure
modes this engine has actually produced, but a runbook step that has never been
walked through on a live incident should be read as informed guidance rather than a
verified procedure.
