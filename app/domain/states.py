"""Order state machine. Pure logic, no I/O."""
PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED = (
    "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED",
)
ALL = [PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED]
TERMINAL = {DELIVERED, CANCELLED}

TRANSITIONS = {
    PLACED: {ACCEPTED, CANCELLED},
    ACCEPTED: {READY, CANCELLED},
    READY: {PICKED_UP, CANCELLED},
    PICKED_UP: {DELIVERED, CANCELLED},
    DELIVERED: set(),
    CANCELLED: set(),
}

# Who may drive each forward transition.
ACTORS = {
    ACCEPTED: {"restaurant", "admin"},
    READY: {"restaurant", "admin"},
    PICKED_UP: {"rider", "admin"},
    DELIVERED: {"rider", "admin"},
}

# Cancellation rules: from which states each role may cancel.
CANCEL_FROM = {
    "customer": {PLACED, ACCEPTED},          # before the food is ready
    "restaurant": {PLACED, ACCEPTED, READY},  # before a rider has it
    "admin": {PLACED, ACCEPTED, READY, PICKED_UP},
}


def check(current: str, new: str, role: str):
    """Return None if allowed, else (kind, message); kind is 'illegal' or 'forbidden'."""
    if new not in TRANSITIONS.get(current, set()):
        return "illegal", f"Cannot move order from {current} to {new}"
    if new == CANCELLED:
        if current not in CANCEL_FROM.get(role, set()):
            return "forbidden", f"Role '{role}' cannot cancel an order that is {current}"
        return None
    if role not in ACTORS.get(new, set()):
        return "forbidden", f"Role '{role}' cannot set status {new}"
    return None
