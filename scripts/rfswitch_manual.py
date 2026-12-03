"""Interactive RF switch bring-up tool.

Pick an entry from a numbered menu. The menu has two parts:

* **Switch paths** — every raw rfswitch path (``RFANT``, ``VNAO``, ...,
  ``RFSP2``). Selecting one moves only the switch; the two auxiliary
  control lines are left where they are.
* **Observing modes** — the composite modes the observer schedules,
  resolved through :data:`eigsep_observing.client.OBS_MODES` so this
  tool drives exactly what ``eigsep-panda`` would: the switch path plus
  the SP1 failsafe termination (potmon pico) and the external noise
  source control line (rfswitch pico):

  - ``RFSP1_SHORT`` / ``RFSP1_OPEN``: Spare 1 cable shorted / open;
  - ``RFEXTNON`` / ``RFEXTNOFF``: Spare 2 with the external noise
    source on / off (y-factor bench).

Single keys also drive each control line on its own: ``s`` / ``o`` for
the SP1 termination, ``n`` / ``f`` for the external noise source, and
``c`` cycles through every raw path with a pause between each.

Every command goes through PicoManager via
:class:`picohost.proxy.PicoProxy`, the same path the observing loops
use — so a switch that works here will work in production. After each
command the tool reads the result back from the metadata snapshot
(``sw_state_name``, ``sp1_term_name``, ``ext_ns_name``) and prints it;
cross-check against the live-status dashboard tile. The potmon pico and
the external noise line are soft dependencies: if either is missing,
its commands report the failure and the rest of the tool keeps working.

Run alongside ``scripts/live_status.py`` so you can see the rfswitch
tile flip in the browser as you exercise each state.
"""

from argparse import ArgumentParser
import logging
import time

from eigsep_redis import MetadataSnapshotReader
from picohost.base import PicoRFSwitch
from picohost.proxy import PicoProxy

from eigsep_observing import run_tag
from eigsep_observing._scripts_util import (
    add_redis_args,
    build_transport,
    require_pico,
)
from eigsep_observing.client import OBS_MODES
from eigsep_observing.utils import configure_eig_logger


configure_eig_logger(level=logging.INFO)
logger = logging.getLogger(__name__)

# Raw switch paths — sourced from the firmware-side class so a new
# path added in firmware shows up here without a code change.
PATHS = list(PicoRFSwitch.PATHS)

# Composite observing modes offered in the menu (path + control lines),
# resolved through the observer's own mode table.
COMPOSITE_MODES = ["RFSP1_SHORT", "RFSP1_OPEN", "RFEXTNON", "RFEXTNOFF"]
_MODE_NOTES = {
    "RFSP1_SHORT": "Spare 1 cable, SHORT",
    "RFSP1_OPEN": "Spare 1 cable, OPEN",
    "RFEXTNON": "Spare 2, external noise source ON",
    "RFEXTNOFF": "Spare 2, external noise source OFF",
}

# Menu entries in display order: (kind, name). Index = menu number.
ENTRIES = [("path", p) for p in PATHS] + [
    ("mode", m) for m in COMPOSITE_MODES
]


def _print_menu():
    print()
    print("=== Switch paths (switch only) ===")
    for i, (kind, name) in enumerate(ENTRIES):
        if kind == "path":
            print(f"  [{i:>2}] {name}")
    print("=== Observing modes (path + control lines) ===")
    for i, (kind, name) in enumerate(ENTRIES):
        if kind == "mode":
            path, term, ext = OBS_MODES[name]
            print(
                f"  [{i:>2}] {name:<11} {_MODE_NOTES[name]}"
                f"  ({path}, SP1 {term}, ext {ext})"
            )
    print("=== Single controls ===")
    print("  [ c] cycle through all switch paths")
    print("  [ s] SP1 termination SHORT (failsafe)")
    print("  [ o] SP1 termination OPEN")
    print("  [ n] external noise source ON")
    print("  [ f] external noise source OFF (failsafe)")
    print("  [ q] quit")


def _read(snapshot, stream, field):
    """One field of one metadata entry, or None if it hasn't published.

    Reads only ``stream``'s entry (not the whole hash), so the snapshot
    reader's staleness warning fires only for the entries this tool
    uses, not for every stale key left in Redis by other picos.
    """
    try:
        snap = snapshot.get(stream)
    except KeyError:
        return None
    return snap.get(field) if isinstance(snap, dict) else None


def _read_current_state(snapshot):
    return _read(snapshot, "rfswitch", "sw_state_name")


def _read_sp1_term(snapshot):
    return _read(snapshot, "potmon", "sp1_term_name")


def _read_ext_noise(snapshot):
    return _read(snapshot, "ext_noise", "ext_ns_name")


def _send(proxy, what, action, **kwargs):
    """Send one command; print a one-line reason and return False on
    failure.

    ``send_command`` returns ``None`` when the pico's heartbeat is
    missing, raises ``TimeoutError`` if PicoManager doesn't respond
    within the proxy timeout, and ``RuntimeError`` if the firmware or
    manager reports a failure (e.g. an older firmware without the
    command). All three are operator-actionable here.
    """
    try:
        result = proxy.send_command(action, **kwargs)
    except (TimeoutError, RuntimeError) as exc:
        print(f"  !! {what} failed: {type(exc).__name__}: {exc}")
        return False
    if result is None:
        print(f"  !! {what} failed: {proxy.name} unavailable")
        return False
    return True


def _confirm(snapshot, label, reader, expected):
    seen = reader(snapshot)
    if seen == expected:
        print(f"   metadata confirms {label}={seen}")
    else:
        print(f"   metadata shows {label}={seen!r} (expected {expected})")


def _do_switch(proxy, snapshot, state, *, settle_s=0.4):
    print(f"-> switching to {state}")
    if not _send(proxy, f"switch to {state}", "switch", state=state):
        return
    # Give PicoManager a tick to publish the new sw_state_name.
    time.sleep(settle_s)
    _confirm(snapshot, "sw_state_name", _read_current_state, state)


def _do_set_term(pot_proxy, snapshot, term, *, settle_s=0.4):
    print(f"-> SP1 termination {term}")
    if not _send(
        pot_proxy,
        f"SP1 termination {term}",
        "set_sp1_termination",
        state=term,
    ):
        return
    time.sleep(settle_s)
    _confirm(snapshot, "sp1_term_name", _read_sp1_term, term)


def _do_set_ext(proxy, snapshot, state, *, settle_s=0.4):
    print(f"-> external noise source {state}")
    if not _send(
        proxy, f"external noise {state}", "set_ext_noise", state=state
    ):
        return
    time.sleep(settle_s)
    _confirm(snapshot, "ext_ns_name", _read_ext_noise, state)


def _do_mode(proxy, pot_proxy, snapshot, mode, *, settle_s=0.4):
    """Drive one observing mode: path, then SP1 termination, then the
    external noise source — the same three commands, in the same order,
    as ``PandaClient._apply_obs_mode`` with ``use_ext_noise`` on."""
    path, term, ext = OBS_MODES[mode]
    print(f"=> mode {mode}: {path}, SP1 {term}, external noise {ext}")
    _do_switch(proxy, snapshot, path, settle_s=settle_s)
    _do_set_term(pot_proxy, snapshot, term, settle_s=settle_s)
    _do_set_ext(proxy, snapshot, ext, settle_s=settle_s)


def _cycle(proxy, snapshot, dwell_s):
    for state in PATHS:
        _do_switch(proxy, snapshot, state)
        time.sleep(dwell_s)


def _repl(proxy, pot_proxy, snapshot, cycle_dwell_s):
    while True:
        _print_menu()
        print(
            f"Current: sw_state_name={_read_current_state(snapshot)!r}  "
            f"sp1_term={_read_sp1_term(snapshot)!r}  "
            f"ext_noise={_read_ext_noise(snapshot)!r}"
        )
        try:
            choice = input("Select> ").strip().lower()
        except EOFError:
            print()
            return
        if not choice:
            continue
        if choice == "q":
            return
        if choice == "c":
            _cycle(proxy, snapshot, cycle_dwell_s)
            continue
        if choice in ("s", "o"):
            term = "SHORT" if choice == "s" else "OPEN"
            _do_set_term(pot_proxy, snapshot, term)
            continue
        if choice in ("n", "f"):
            _do_set_ext(proxy, snapshot, "ON" if choice == "n" else "OFF")
            continue
        try:
            idx = int(choice)
        except ValueError:
            print(f"  ?? unrecognized input: {choice!r}")
            continue
        if not 0 <= idx < len(ENTRIES):
            print(f"  ?? index {idx} out of range")
            continue
        kind, name = ENTRIES[idx]
        if kind == "path":
            _do_switch(proxy, snapshot, name)
        else:
            _do_mode(proxy, pot_proxy, snapshot, name)


def _parse_args():
    parser = ArgumentParser(
        description=(
            "Interactive RF switch bring-up: drive each switch path, "
            "observing mode and control line by hand."
        )
    )
    parser.add_argument(
        "--dummy",
        action="store_true",
        help="Run against a fakeredis-backed DummyPandaClient",
    )
    add_redis_args(parser)
    parser.add_argument(
        "--cycle-dwell",
        type=float,
        default=2.0,
        help="Seconds to dwell at each path in cycle (c) mode.",
    )
    return parser.parse_args()


def main():
    args = _parse_args()
    transport = build_transport(
        args.dummy, host=args.redis_host, real_port=args.redis_port
    )
    with run_tag.session(transport, "rfswitch_manual"):
        proxy = PicoProxy("rfswitch", transport, source="rfswitch_manual")
        require_pico(proxy)
        # potmon is a soft dependency: rfswitch bring-up must keep
        # working with the potmon pico down. Not require_pico'd — the
        # SP1 commands surface unavailability at use time.
        pot_proxy = PicoProxy("potmon", transport, source="rfswitch_manual")
        snapshot = MetadataSnapshotReader(transport)
        try:
            _repl(proxy, pot_proxy, snapshot, args.cycle_dwell)
        except KeyboardInterrupt:
            print()


if __name__ == "__main__":
    main()
