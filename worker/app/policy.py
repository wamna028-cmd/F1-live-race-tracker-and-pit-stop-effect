"""Retry / dead-letter decision, kept pure so it can be unit tested."""
RETRY = "retry"
DEAD_LETTER = "dead_letter"


def next_action(failures_so_far: int, max_retries: int = 3) -> str:
    """`failures_so_far` counts the failure that just happened. A batch that fails `max_retries` times is dead-lettered."""
    return DEAD_LETTER if failures_so_far >= max_retries else RETRY
