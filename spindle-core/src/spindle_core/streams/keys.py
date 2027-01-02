STREAM_KEY = "spindle:commands"

# Result stream (connectors to orchestrator).
RESULTS_STREAM_KEY = "spindle:results"

# Per-step-type work streams.  The router fan-outs commands here; connectors
# consume from spindle:work:{step_type}.  Promoted from connectors/consumer.py
# so streams/ never imports from connectors/.
WORK_STREAM_PREFIX = "spindle:work:"

# Dead-letter stream for commands that cannot be parsed or routed.
DEAD_COMMANDS_STREAM_KEY = "spindle:dead:commands"

# Dead-letter stream for result messages that cannot be decoded or processed.
DEAD_RESULTS_STREAM_KEY = "spindle:dead:results"

# Prefix for per-step-type dead-letter work streams (spindle:dead:work:{step_type}).
DEAD_WORK_STREAM_PREFIX = "spindle:dead:work:"

# Consumer-group names — kept together so all stream identities are visible in
# one place.  Each group name is unique across the system.
ROUTER_GROUP_NAME = "spindle-router"
# Consumer group for the results consumer (orchestrator side).
RESULTS_GROUP_NAME = "spindle-orchestrator"

# Cancel markers written by the deadline sweeper for timed-out forward steps.
# Connectors check this key before every DispatchStep HTTP attempt.
CANCEL_MARKER_PREFIX = "spindle:cancel:"
CANCEL_MARKER_TTL_SECONDS = 7 * 24 * 60 * 60  # 7 days


def cancel_marker_key(saga_id: str, step_id: str) -> str:
    """Return the Redis key for a timed-out forward step's cancel marker."""
    return f"{CANCEL_MARKER_PREFIX}{saga_id}:{step_id}"
