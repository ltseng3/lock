"""Analyze the tagged WRITE and subsequent READs using clock-error bounds."""

import json


def log_records(log, prefix):
    return [json.loads(line[len(prefix):]) for line in log.splitlines() if line.startswith(prefix)]


def audit_write_crash(logs, fault, data_node, survivors, clock_error_us):
    # Each host can be off by the configured bound, in opposite directions.
    skew = 2 * clock_error_us * 1000
    watch = log_records(logs[data_node], "PROTECTED_WRITE_WATCH_READY ")
    observations = log_records(logs[data_node], "PROTECTED_WRITE_VISIBLE ")
    if len(watch) != 1 or watch[0] + skew >= fault["before_post_ns"] or len(observations) > 1:
        raise ValueError("protected-write observer did not cover the crash")

    reads = []
    trace_ends = []
    for node in survivors:
        traces = log_records(logs[node], "PROTECTED_READ_STARTS ")
        if len(traces) != 1:
            raise ValueError(f"missing protected-read trace from node {node}")
        trace = traces[0]
        if trace["begin_ns"] + skew >= fault["before_post_ns"]:
            raise ValueError(f"protected-read trace starts too late on node {node}")
        trace_ends.append(trace["end_ns"])
        reads.extend((position, before, after, node) for position, before, after in trace["starts"]
                     if position > fault["position"])
    if not reads:
        raise ValueError("no successor protected READ was recorded")
    position, before, after, node = min(reads)
    if not 0 < before <= after or after + skew >= min(trace_ends):
        raise ValueError("first successor is outside the common READ trace window")
    audit = {
        "first_successor": {"position": position, "node": node,
                            "before_post_ns": before, "after_post_ns": after},
        "pairwise_clock_error_ns": skew,
        "visibility": None,
        "relative_to_crash": "not_observed",
        "relative_to_successor": "not_observed",
    }
    if observations:
        observed = observations[0]
        lo, hi = observed["last_not_seen_ns"], observed["first_seen_ns"]
        if observed["request"] != fault["request"] or not watch[0] <= lo <= hi:
            raise ValueError("invalid tagged protected-write observation")
        audit["visibility"] = observed
        audit["relative_to_crash"] = (
            "before_kill_request" if hi + skew < fault["kill_unix_ns"] else
            "after_exit_observed" if lo - skew > fault["exit_unix_ns"] else
            "uncertain")
        audit["relative_to_successor"] = (
            "before_read_post" if hi + skew < before else
            "after_read_post" if lo - skew > after else "uncertain")
    return audit
