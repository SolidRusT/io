# Modified by CCP ehf.
# Guard for the scheduler pump loops.
#
# The classic shape this module replaces:
#
#     while t.alive:
#         scheduler.run()
#         socket.dispatch()
#
# spins at ~100% CPU when the pumped tasklet parks on IO that never
# completes: scheduler.run() returns immediately (nothing is runnable) and
# socket.dispatch() ticks libuv in UV_RUN_NOWAIT mode, so neither call ever
# blocks the OS thread. On a CI runner that holds the leg (and the runner)
# until an operator kills the container; observed once at 23+ minutes of
# uninterrupted spin in CANTest.testSendMultiFrames.
#
# pump_tasklets() keeps the healthy path identical (one scheduler.run() plus
# one socket.dispatch() per iteration, with an OS yield between iterations)
# and bounds the loop by wall clock instead. On expiry it raises RuntimeError
# naming the loop state, the elapsed time and the iteration count, after
# invoking on_stall (when given) so callers can release waiters that would
# otherwise deadlock on the abandoned tasklet.
#
# The stall bound defaults to 90 s and can be overridden for local runs with
# CARBON_IO_TEST_PUMP_TIMEOUT (seconds; non-positive or malformed values fall
# back to the default, never to an unbounded loop). 90 s sits below the Linux
# CI farm's 120 s per-test ctest bound so the diagnostic reaches the job log
# before the farm kills the leg.

import os
import time

DEFAULT_STALL_SECONDS = 90.0


def _stall_seconds():
    raw = os.environ.get("CARBON_IO_TEST_PUMP_TIMEOUT")
    if raw is None or not raw.strip():
        return DEFAULT_STALL_SECONDS
    try:
        value = float(raw)
    except ValueError:
        return DEFAULT_STALL_SECONDS
    return value if value > 0.0 else DEFAULT_STALL_SECONDS


def pump_tasklets(should_continue, what, on_stall=None):
    """Pump scheduler tasklets and the carbon-io event loop until done.

    should_continue is re-evaluated every iteration (it replaces the old
    `while t.alive:` / `while self.result is None:` condition). what is a
    short human-readable description of the pumped loop used in the stall
    diagnostic. on_stall, when provided, is called with the RuntimeError
    just before it is raised, so callers can unblock waiters and queue the
    error for the main thread.
    """
    # Imported lazily: under plain test discovery these modules may be the
    # unpatched stdlib ones, and the pump must only ever run inside a
    # carbon-io flavored interpreter.
    import scheduler
    import socket

    stall_seconds = _stall_seconds()
    started = time.monotonic()
    deadline = started + stall_seconds
    iterations = 0
    while should_continue():
        scheduler.run()
        socket.dispatch()
        iterations += 1
        # The two calls above never block; without an explicit yield the
        # loop is a pure busy-poll between IO completions.
        time.sleep(0)
        if time.monotonic() >= deadline:
            elapsed = time.monotonic() - started
            error = RuntimeError(
                "carbon-io test pump stalled: %s; loop condition still true "
                "after %.1fs and %d iterations (tasklet never reached its "
                "next blocking wait; spin guard bound %.0fs, override with "
                "CARBON_IO_TEST_PUMP_TIMEOUT)"
                % (what, elapsed, iterations, stall_seconds)
            )
            if on_stall is not None:
                on_stall(error)
            raise error


def pump_schedule(should_continue, what):
    """Bounded variant for loops that run INSIDE a tasklet.

    Identical guard to pump_tasklets, but the per-iteration step is
    scheduler.schedule() (a cooperative yield to the next tasklet), which
    is what these loops already do; scheduler.run() must not be called
    from inside a tasklet.
    """
    import scheduler
    import socket

    stall_seconds = _stall_seconds()
    started = time.monotonic()
    deadline = started + stall_seconds
    iterations = 0
    while should_continue():
        scheduler.schedule()
        socket.dispatch()
        iterations += 1
        time.sleep(0)
        if time.monotonic() >= deadline:
            elapsed = time.monotonic() - started
            raise RuntimeError(
                "carbon-io test pump stalled: %s; loop condition still true "
                "after %.1fs and %d iterations (cooperative schedule loop; "
                "spin guard bound %.0fs, override with "
                "CARBON_IO_TEST_PUMP_TIMEOUT)"
                % (what, elapsed, iterations, stall_seconds)
            )
