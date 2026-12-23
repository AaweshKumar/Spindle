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
