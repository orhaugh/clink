"""What a SQL job's validation compares, and how a verdict follows from it.

Three things are compared, each in a form that keeps every difference:

* Output rows, as tuples of canonical cells read from the destination
  (clickhouse.read_cells), as a multiset: a repeated row and a missing one
  both count, and no value is rounded to agree.
* Logical state (sqlstate.decode): the source's identity and positions, the
  watermark progress, the window watermark, the open windows and the timers.
* The independent reference's result (`clink-upgrade-reference` version 2):
  the state it computes at the savepoint, the rows of the continuation and
  the state at its end.

The reference is a program the caller selects. It is given a request
(`clink-upgrade-reference-request` version 1) naming a scratch copy of the
retained log, the savepoint's positions and recorded watermark, the
continuation's end, the history it may read and the destination's columns,
and writes its result; nothing a build produced is among its inputs except
the watermark the savepoint recorded, which it treats as evidence to bound
and check, not as a result.

Where the reference says the evidence does not fix an outcome (a window left
out as undetermined or as unrepresentable), that window is taken out of the
comparison and the check is not established; a difference anywhere else is a
failure whatever was left out, and so is what no outcome allows: a left-out
window written more than once, a row the reference stated that is missing,
more rows than the reference's and those it left out together.

A restored job's state is read from what it stores, and a job that kept a
group's stored windows without holding them would store the same. What shows
a restored window is used is what the job then does with it: it closes the
window, which writes a row, or it writes the window's group again from what
it holds, because a record is added to the group, or leaves it stored when
another window of the group should have closed. The reference says which of
the savepoint's windows the continuation does none of this for; for those the
restore is not established (`exercised_verdict`). It also says which
partitions' restored watermark progress the watermark's end depends on, which
is stated with the verdict and decides none: a continuation in which every
partition goes on delivering supersedes that progress at once.

A state that holds a row the documented decoders do not read is never taken
as equal to anything. Where that is all that was found (the values that were
read agree, and what is absent is absent on the side that could not be read),
the check is unsupported: the comparison was not made. A difference between
values that were read stays a failure beside it.
"""

import collections
import json

from . import sqlstate
from .compare import multiset_diff
from .report import FAILED, PASSED, UNAVAILABLE, UNSUPPORTED

REQUEST_FORMAT = "clink-upgrade-reference-request"
REQUEST_VERSION = 1
RESULT_FORMAT = "clink-upgrade-reference"
RESULT_VERSION = 2
MAX_SAMPLES = 10


class ReferenceInvalid(Exception):
    """A result that is not the reference's answer to the request made."""


def _text(positions):
    return {str(p): int(o) for p, o in sorted(positions.items(), key=lambda kv: int(kv[0]))}


def request(kind, log_dir, log_sha256, parallelism, savepoint, watermark, to, history, columns):
    return {"format": REQUEST_FORMAT, "version": REQUEST_VERSION, "kind": kind, "log": log_dir,
            "log_sha256": log_sha256, "parallelism": parallelism,
            "savepoint": {"positions": _text(savepoint), "watermark_ms": watermark},
            "to": _text(to), "history": history,
            "destination": None if columns is None else {"columns": [list(c) for c in columns]}}


def load_result(path, req):
    """The reference's result, once it is seen to answer `req`."""
    try:
        with open(path, "rb") as f:
            doc = json.loads(f.read().decode("utf-8"))
    except (OSError, ValueError) as e:
        raise ReferenceInvalid("the reference wrote no readable result: %s" % e)
    if not isinstance(doc, dict) or doc.get("format") != RESULT_FORMAT:
        raise ReferenceInvalid("the reference's result is not a %s document" % RESULT_FORMAT)
    if doc.get("version") != RESULT_VERSION:
        raise ReferenceInvalid("the reference's result is version %r of %s; this release reads "
                               "version %d" % (doc.get("version"), RESULT_FORMAT, RESULT_VERSION))
    if doc.get("kind") != req["kind"]:
        raise ReferenceInvalid("the reference computed %r for a %s job" % (doc.get("kind"),
                                                                           req["kind"]))
    scope = doc.get("scope") or {}
    wanted = {"log_sha256": req["log_sha256"], "parallelism": req["parallelism"],
              "savepoint": req["savepoint"]["positions"],
              "savepoint_watermark_ms": req["savepoint"]["watermark_ms"], "to": req["to"]}
    for k, v in wanted.items():
        if scope.get(k) != v:
            raise ReferenceInvalid("the reference's result is for another scope: its %s is %s, "
                                   "the request's %s" % (k, json.dumps(scope.get(k)),
                                                         json.dumps(v)))
    if (scope.get("history") or {}).get("mode") != req["history"]["mode"]:
        raise ReferenceInvalid("the reference read history as %r, the request gives %r"
                               % ((scope.get("history") or {}).get("mode"), req["history"]["mode"]))
    for section in ("savepoint", "final"):
        if not isinstance(doc.get(section), dict):
            raise ReferenceInvalid("the reference's result has no %s section" % section)
    return doc


# ---- windows --------------------------------------------------------------------------

def state_windows(state, plan):
    """A decoded state's open windows by the destination's own names:
    {window id: {aggregate column: value}}."""
    w = plan.get("window")
    if not w:
        return {}
    names = list(zip(w["group_keys"], w["key_columns"]))
    out = {}
    for item in state["windows"].values():
        key = {}
        for source, column in names:
            if source in item["key"]:
                key[column] = item["key"][source]
            elif column in item["key"]:
                key[column] = item["key"][column]
            else:
                raise ReferenceInvalid("a window's key %s does not name the group column %s"
                                       % (json.dumps(item["key"], sort_keys=True), source))
        values = {}
        for spec, a in zip(w["aggregates"], item["aggregates"]):
            values[spec["column"]] = ("count:%d" % a["count"]) if "count" in a else a["sum"]
        out[sqlstate.window_id(key, item["start"], item["end"])] = values
    return out


UNDETERMINED = "undetermined"


def _reference_sum(a):
    """A SUM as the reference states it, in the words sqlstate gives a
    state's: see its module text."""
    total, reads = a["sum"], a.get("reads")
    flags = [k for k in ("undetermined", "overflowed") if a.get(k)]
    if total is None:
        if reads is not None or len(flags) > 1:
            raise ValueError("a SUM with no total and %s" % (flags + [reads]))
        return UNDETERMINED if "undetermined" in flags else "overflowed" if flags else "null"
    if not isinstance(total, str) or flags or reads not in (None, "null"):
        raise ValueError("a SUM whose total is %r, reads %r%s" % (total, reads,
                                                                  "".join(", " + f for f in flags)))
    return ("null:" if reads == "null" else "dec:") + sqlstate.plain(total)


def reference_windows(items):
    out = {}
    for item in items or []:
        try:
            values = {}
            for a in item["aggregates"]:
                if "count" in a:
                    if isinstance(a["count"], bool) or not isinstance(a["count"], int):
                        raise ValueError("a count that is not a whole number")
                    values[a["column"]] = "count:%d" % a["count"]
                else:
                    values[a["column"]] = _reference_sum(a)
            wid = sqlstate.window_id(item["key"], item["start"], item["end"])
            if wid in out:
                raise ValueError("the window %s twice" % wid)
            out[wid] = values
        except (KeyError, TypeError, ValueError, ArithmeticError) as e:
            raise ReferenceInvalid("the reference's result holds a window that cannot be read: %s"
                                   % e)
    return out


def windows_diff(expected, got, skip=(), a="reference", b="state"):
    skip = set(skip)
    ids = sorted((set(expected) | set(got)) - skip)
    changed = [w for w in ids if expected.get(w) != got.get(w)]
    return {"equal": not changed, a: len(set(expected) - skip), b: len(set(got) - skip),
            "different": len(changed), "left_out": len(skip & (set(expected) | set(got))),
            "missing": len([w for w in changed if w not in got]),
            "unexpected": len([w for w in changed if w not in expected]),
            "samples": [{"window": w, a: expected.get(w), b: got.get(w)}
                        for w in changed[:MAX_SAMPLES]]}


def _partitions_diff(expected, got):
    keys = sorted(set(expected) | set(got), key=int)
    changed = [p for p in keys if expected.get(p) != got.get(p)]
    return {"equal": not changed, "different": len(changed),
            "absent": len([p for p in changed if got.get(p) is None]),
            "samples": [{"partition": p, "reference": expected.get(p), "state": got.get(p)}
                        for p in changed[:MAX_SAMPLES]]}


UNREAD = ("the documented decoders do not read %d row(s) of the state (first: %s), so it was not "
          "compared: not established")


def _unread_only(state, role, different, absent):
    """Whether a section's differences are all values the state lacks while
    rows of the operator that would hold them were not read."""
    return different == absent and role in (state.get("unread") or ())


def _state_against(section, state, plan):
    """One section of the reference (the savepoint's or the final one)
    against a decoded state: (differences as text, details, windows left out,
    why the state could not be compared or None)."""
    problems, details = [], {}
    d = _partitions_diff(section.get("positions") or {}, state["positions"])
    details["positions"] = d
    if not d["equal"] and not _unread_only(state, "source", d["different"], d["absent"]):
        s = d["samples"][0]
        problems.append("source positions: partition %s is at %s, the reference at %s" % (
            s["partition"], s["state"], s["reference"]))
    left = []
    if plan["kind"] == "windows":
        greatest = {p: g for p, g in (section.get("greatest_ms") or {}).items() if g is not None}
        d = _partitions_diff(greatest, state["progress"])
        details["progress"] = d
        if not d["equal"] and not _unread_only(state, "watermarks", d["different"], d["absent"]):
            s = d["samples"][0]
            problems.append("watermark progress: partition %s's greatest event time is %s in the "
                            "state and %s by the reference" % (s["partition"], s["state"],
                                                               s["reference"]))
        if not state["watermark_agreed"]:
            problems.append("the window's subtasks hold different watermarks (%s)" % json.dumps(
                state["watermarks"], sort_keys=True))
        skip = []
        for item in list(section.get("undetermined") or []) + [
                x.get("window") for x in section.get("left_out") or []]:
            skip.append(sqlstate.window_id(item["key"], item["start"], item["end"]))
        left = sorted(set(skip))
        expected = reference_windows(section.get("windows"))
        unsaid = [w for w, values in expected.items()
                  if w not in left and UNDETERMINED in values.values()]
        if unsaid:
            raise ReferenceInvalid("the reference leaves a SUM of the window %s undetermined and "
                                   "does not list the window as left out" % unsaid[0])
        d = windows_diff(expected, state_windows(state, plan), skip=left)
        details["windows"] = d
        if not d["equal"] and not _unread_only(state, "windows", d["different"], d["missing"]):
            s = d["samples"][0]
            problems.append("open windows: %d differ (%d missing, %d unexpected), first %s: the "
                            "state holds %s, the reference %s" % (
                                d["different"], d["missing"], d["unexpected"], s["window"],
                                json.dumps(s["state"], sort_keys=True),
                                json.dumps(s["reference"], sort_keys=True)))
    unread = None
    if state.get("undecoded"):
        unread = UNREAD % (len(state["undecoded"]), state["undecoded"][0])
        details["undecoded"] = {"count": len(state["undecoded"]),
                                "first": state["undecoded"][:MAX_SAMPLES]}
    return problems, details, left, unread


def savepoint_verdict(ref, state, plan):
    """The savepoint's state against the reference at its source positions."""
    sp = ref["savepoint"]
    if not sp.get("established", True):
        return UNAVAILABLE, "not established: %s" % (sp.get("why") or "the reference gave no reason"), {}
    problems, details, left, unread = _state_against(sp, state, plan)
    if plan["kind"] == "windows":
        bound, recorded = sp.get("source_bound_ms"), state["watermark"]
        details["watermark"] = {"recorded": recorded, "source_bound": bound}
        if state["watermark_agreed"] and recorded is not None and (bound is None or recorded > bound):
            problems.append(
                "the savepoint records the watermark %d, and its source positions allow %s: the "
                "history given is not what the job read, or its watermark is wrong" % (
                    recorded, "none (a partition has delivered nothing)" if bound is None
                    else "at most %d" % bound))
    if problems and plan["kind"] == "windows" and state["watermark"] is None \
            and state["watermark_agreed"] and details.get("windows", {}).get("missing"):
        problems.append("the savepoint records no window watermark, under which no window has "
                        "closed, and it lacks windows its history opened: its watermark state "
                        "is missing, or the history given is not what the job read")
    if problems:
        return FAILED, "; ".join(problems + ([unread] if unread else [])), details
    if unread:
        return UNSUPPORTED, unread, details
    if left:
        return UNAVAILABLE, ("not established for %d window(s) the reference's own state leaves "
                             "undetermined; the rest of the savepoint's state equals the "
                             "reference's" % len(left)), details
    if plan["kind"] == "windows":
        return PASSED, ("the savepoint's positions, watermark progress and %d open window(s) equal "
                        "the reference's, and its watermark %s is within the %s its source "
                        "positions allow" % (len(state["windows"]), state["watermark"],
                                             sp.get("source_bound_ms"))), details
    return PASSED, "the savepoint's source positions are the reference's; a record-wise job " \
                   "holds no other state", details


def _identity_index(cont, columns):
    names = [c[0] for c in columns]
    ident = cont.get("identity")
    if not ident:
        return None
    try:
        return [names.index(c) for c in ident]
    except ValueError:
        raise ReferenceInvalid("the reference identifies a window by %s, which are not all "
                               "columns of the destination" % ident)


def left_out_rows(ref, columns):
    """(identity column indexes, identities the reference left out)."""
    cont = (ref or {}).get("continuation") or {}
    idx = _identity_index(cont, columns) if cont else None
    return idx, {tuple(x["identity"]) for x in cont.get("left_out") or []}


def split_rows(rows, idx, skip):
    """(rows compared, rows of left-out windows)."""
    if not skip or idx is None:
        return list(rows), []
    kept, out = [], []
    for r in rows:
        (out if tuple(r[i] for i in idx) in skip else kept).append(r)
    return kept, out


def repeated(rows, idx):
    """The windows `rows` hold more than once, of those given: a window is
    written once, whatever the evidence leaves open about what it holds."""
    counts = collections.Counter(tuple(r[i] for i in idx) for r in rows)
    return sorted([list(k), n] for k, n in counts.items() if n > 1)


def reference_verdict(ref, rows, state, plan, columns):
    """A build's continuation output and final state against the reference."""
    cont = ref.get("continuation")
    if cont is None:
        return UNAVAILABLE, "the reference computed no continuation", {}
    sp = ref["savepoint"]
    if not sp.get("established", True):
        return UNAVAILABLE, "not established: %s" % (sp.get("why") or ""), {}
    if cont.get("columns") != [c[0] for c in columns]:
        raise ReferenceInvalid("the reference's rows have the columns %s, the destination %s"
                               % (cont.get("columns"), [c[0] for c in columns]))
    idx, skip = left_out_rows(ref, columns)
    left = list(cont.get("left_out") or [])
    kept, excluded = split_rows(rows, idx, skip)
    d = multiset_diff([tuple(r) for r in cont["rows"]], kept)
    text = []
    # A record-wise row the reference could not state has no identity among the
    # destination's columns, so it cannot be set aside by name. What the reference did
    # state must all be there, and beside it no more rows than it left out.
    unstated = bool(left) and idx is None
    if unstated and (d["missing"] or d["unexpected"] > len(left)):
        text.append(
            "output: %d rows against the %d the reference states and the %d it could not state "
            "exactly: %d of those it states are missing, and %d row(s) are not among them%s" % (
                d["rows"], d["expected_rows"], len(left), d["missing"], d["unexpected"],
                ", first missing %s" % json.dumps(d["missing_samples"][0])
                if d["missing_samples"] else ""))
    twice = repeated(excluded, idx) if idx is not None else []
    if twice:
        text.append("output: the window %s, whose content the evidence does not decide, was "
                    "written %d times, and a window is written once" % (json.dumps(twice[0][0]),
                                                                       twice[0][1]))
    problems, details, final_left, unread = _state_against(ref["final"], state, plan)
    if plan["kind"] == "windows":
        want, got = ref["final"].get("watermark_ms"), state["watermark"]
        details["watermark"] = {"reference": want, "state": got}
        if state["watermark_agreed"] and want != got and not (
                got is None and "windows" in (state.get("unread") or ())):
            problems.append("the final watermark is %s, the reference's %s" % (got, want))
    details.update(rows=d, left_out=left[:MAX_SAMPLES], rows_of_left_out_windows=len(excluded),
                   left_out_windows_written_twice=twice[:MAX_SAMPLES])
    if not d["equal"] and not unstated:
        text.append("output: %d rows against the reference's %d: %d missing, %d unexpected%s" % (
            d["rows"], d["expected_rows"], d["missing"], d["unexpected"],
            (", first missing %s" % json.dumps(d["missing_samples"][0]) if d["missing_samples"]
             else ", first unexpected %s" % json.dumps(d["unexpected_samples"][0]))))
    text += ["final state: " + p for p in problems]
    if text:
        return FAILED, "; ".join(text + (["final state: " + unread] if unread else [])), details
    if unread:
        return UNSUPPORTED, ("output: %d rows, %s; final state: %s" % (
            d["rows"], "the %d the reference states among them" % d["expected_rows"] if unstated
            else "equal to the reference's as a multiset", unread)), details
    if unstated:
        return UNAVAILABLE, (
            "not established: the reference could not state %d row(s) exactly (first: %s); the "
            "%d it states are all among the %d written, and the final state equals the "
            "reference's" % (len(left), left[0].get("why"), d["expected_rows"], d["rows"])), details
    if left or final_left:
        why = (left[0].get("why") if left else "its outcome depends on the order the partitions "
               "were read in")
        return UNAVAILABLE, (
            "not established for %d window(s) of the output and %d still open, which the "
            "evidence does not decide (first: %s); the other %d row(s) and the rest of the final "
            "state equal the reference's" % (len(left), len(final_left), why, d["rows"])), details
    return PASSED, ("output: %d rows, equal to the reference's as a multiset; final state: "
                    "positions%s equal the reference's" % (
                        d["rows"], ", watermark progress, watermark %s and %d open window(s)" % (
                            state["watermark"], len(state["windows"]))
                        if plan["kind"] == "windows" else "")), details


def output_verdict(base_rows, cand_rows, ref, columns):
    """The candidate's rows against the baseline's."""
    d = multiset_diff(base_rows, cand_rows)
    if d["equal"]:
        return PASSED, "candidate against baseline: %d rows, equal as a multiset" % d["rows"], d
    idx, skip = (None, set())
    if ref is not None:
        idx, skip = left_out_rows(ref, columns)
    kept_b, out_b = split_rows(base_rows, idx, skip)
    kept_c, out_c = split_rows(cand_rows, idx, skip)
    decided = multiset_diff(kept_b, kept_c)
    text = "candidate against baseline: %d rows against %d: %d missing, %d unexpected" % (
        d["rows"], d["expected_rows"], d["missing"], d["unexpected"])
    for name, rows in (("candidate", out_c), ("baseline", out_b)):
        twice = repeated(rows, idx) if idx is not None else []
        if twice:
            return FAILED, ("%s; the %s wrote the window %s %d times, and a window is written "
                            "once whatever the evidence leaves open about what it holds" % (
                                text, name, json.dumps(twice[0][0]), twice[0][1])), d
    if decided["equal"] and skip:
        return UNAVAILABLE, ("%s, all of them rows of %d window(s) whose outcome the evidence "
                             "does not decide: not established" % (text, len(skip))), d
    sample = d["missing_samples"][0] if d["missing_samples"] else d["unexpected_samples"][0]
    return FAILED, "%s, first %s %s" % (text, "missing" if d["missing_samples"] else "unexpected",
                                        json.dumps(sample)), d


def state_verdict(base, cand, ref, base_plan, cand_plan):
    """The candidate's final logical state against the baseline's."""
    d = sqlstate.diff(base, cand, "baseline", "candidate")
    notes = ("; representation: " + "; ".join(d["representation"])) if d["representation"] else ""
    if d["equal"]:
        return PASSED, "candidate against baseline, logically: equal" + notes, d
    if not d["differs"]:
        return UNSUPPORTED, ("candidate against baseline, logically: %s; the values that were "
                             "read agree, and the rows that were not read were not compared: "
                             "not established" % sqlstate.describe(d)), d
    only_windows = all(v["equal"] for k, v in d["sections"].items() if k != "open windows") \
        and not d.get("undecoded")
    if only_windows and ref is not None:
        # The reference names a window by the destination's columns, so both
        # states' windows are put in those names before they are matched.
        left = {sqlstate.window_id(x["window"]["key"], x["window"]["start"], x["window"]["end"])
                for x in (ref.get("final") or {}).get("left_out") or []}
        wb, wc = state_windows(base, base_plan), state_windows(cand, cand_plan)
        differing = {w for w in set(wb) | set(wc) if wb.get(w) != wc.get(w)}
        if left and differing and differing <= left:
            return UNAVAILABLE, ("candidate against baseline, logically: %s, all in windows "
                                 "whose outcome the evidence does not decide: not established"
                                 % sqlstate.describe(d)), d
    return FAILED, "candidate against baseline, logically: " + sqlstate.describe(d) + notes, d


def _progress_account(progress):
    """What the reference says of each partition's restored watermark
    progress, in words: ({"decisive", "superseded", "idle"}, sentence)."""
    try:
        said = {k: sorted(int(p) for p in progress[k]) for k in ("decisive", "superseded", "idle")}
    except (KeyError, TypeError, ValueError) as e:
        raise ReferenceInvalid("the reference does not say which restored watermark progress "
                               "the continuation depends on: %s" % (e if str(e) else type(e).__name__))

    def named(parts):
        return ", ".join(map(str, parts))
    words = []
    if said["decisive"]:
        words.append("the watermark's end depends on the restored progress of partition(s) %s"
                     % named(said["decisive"]))
    rest = []
    if said["superseded"]:
        rest.append("partition(s) %s, whose own records since supersede it"
                    % named(said["superseded"]))
    if said["idle"]:
        rest.append("partition(s) %s, which deliver nothing while the watermark stays where the "
                    "savepoint left it" % named(said["idle"]))
    if rest:
        words.append("%s on that of %s: a job that restored without it would give the same "
                     "result over this continuation, which shows nothing about it" % (
                         "and not" if said["decisive"] else
                         "the watermark's end does not depend", ", or of ".join(rest)))
    return said, ("; ".join(words) if words else "no partition had watermark progress at the "
                                                 "savepoint")


def exercised_verdict(ref, plan):
    """Whether the continuation puts every window the savepoint holds to use,
    by the reference's account of it, with what it says of the restored
    watermark progress. Of no build: it is the evidence's coverage.

    The verdict is the windows'. A partition's restored progress decides the
    result only where the partition delivers nothing, or nothing newer, while
    the others take the watermark past the savepoint's, and a continuation in
    which every partition goes on delivering supersedes it at once: no
    continuation puts all of it to use, so it is stated, in the reason and in
    the details, and no verdict is drawn from it."""
    if plan["kind"] != "windows":
        return PASSED, ("a record-wise job keeps its source positions and nothing else, and a "
                        "restored run writes those from what it holds"), {}
    sp = ref["savepoint"]
    if not sp.get("established", True):
        return UNAVAILABLE, "not established: %s" % (sp.get("why") or ""), {}
    final = ref.get("final") or {}
    try:
        windows = list(final["unexercised"]["windows"])
        ids = sorted(reference_windows(windows))
        ends = [int(w["end"]) for w in windows]
    except (KeyError, TypeError, ValueError, ReferenceInvalid) as e:
        raise ReferenceInvalid("the reference does not say what the continuation leaves "
                               "unexercised: %s" % (e if str(e) else type(e).__name__))
    progress, about = _progress_account(final.get("progress"))
    held = len(sp.get("windows") or [])
    details = {"windows_open_at_the_savepoint": held, "unexercised_windows": len(ids),
               "first": ids[:MAX_SAMPLES], "watermark_progress": progress}
    if not ids:
        return PASSED, ("every window open at the savepoint (%d) is put to use: it closes with "
                        "a row that is compared, or it is still open and its group is added to "
                        "or has another window close. Watermark progress, of which no verdict "
                        "is drawn: %s" % (held, about)), details
    return UNAVAILABLE, (
        "not established for %d of the %d window(s) open at the savepoint (first %s): nothing "
        "the continuation produces shows that a restored job holds them. Their groups are not "
        "added to and no other window of theirs closes, or they close with a row the evidence "
        "does not decide, so they are seen as the restored job stores them, which a job that "
        "did not hold them would store too; retain the topic until the watermark passes %d and "
        "their allowed lateness, and check again. Watermark progress, of which no verdict is "
        "drawn: %s" % (len(ids), held, ids[0], max(ends), about)), details
