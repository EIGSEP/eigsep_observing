import logging
import threading
import time
from contextlib import contextmanager

from cmt_vna import VNA
from eigsep_redis import (
    ConfigStore,
    HeartbeatWriter,
    MetadataSnapshotReader,
    StatusWriter,
)
from picohost.base import PicoPotentiometer, PicoRFSwitch
from picohost.proxy import PicoProxy

from . import vna_service
from .motion_switch import MotionSwitchCoordinator
from .motor_client import MotorClient, MotorLimitError
from .motor_homer import MotorHomer
from .tempctrl_client import TempCtrlClient
from .vna import VnaWriter
from .vna import measure_s11 as _measure_s11

logger = logging.getLogger(__name__)

# Exception types that motor_loop should absorb and recover from.
# MotorLimitError is a ValueError; without explicit inclusion it would
# propagate out of the bare Thread(target=client.motor_loop) in
# scripts/panda_observe.py and silently kill autonomous scanning.
_MOTOR_LOOP_ERRORS = (TimeoutError, RuntimeError, MotorLimitError)

# Observing modes: schedule / session keys resolved to
# (rfswitch path, SP1 termination, external noise source) triples. To the
# operator a mode looks like any other switch state; the coordination
# (rfswitch path, the potmon-driven failsafe termination on the SP1 long
# cable, and the rfswitch pico's external noise source line for Spare 2)
# is resolved here. Every plain rfswitch path is a
# mode implying the failsafe SHORT and the external source OFF — both
# re-asserted on each transition so the system self-heals after a potmon
# reboot. RFSP1 is deliberately NOT a mode: a schedule must say which
# reflection standard it means. RFEXTNON / RFEXTNOFF put the LNA on
# Spare 2 with the external noise source on / off (y-factor bench); they
# need ``use_ext_noise: true`` in the config (see EXT_NS_MODES).
SP1_TERM_SHORT = "SHORT"
SP1_TERM_OPEN = "OPEN"
EXT_NS_OFF = "OFF"
EXT_NS_ON = "ON"
OBS_MODES = {
    **{
        path: (path, SP1_TERM_SHORT, EXT_NS_OFF)
        for path in PicoRFSwitch.PATHS
        if path != "RFSP1"
    },
    "RFSP1_SHORT": ("RFSP1", SP1_TERM_SHORT, EXT_NS_OFF),
    "RFSP1_OPEN": ("RFSP1", SP1_TERM_OPEN, EXT_NS_OFF),
    "RFEXTNON": ("RFSP2", SP1_TERM_SHORT, EXT_NS_ON),
    "RFEXTNOFF": ("RFSP2", SP1_TERM_SHORT, EXT_NS_OFF),
}
# Modes that exist only with the external noise source control line
# enabled (``use_ext_noise: true``). With it disabled the line is never
# commanded — a deployment without the line (or with an older potmon
# firmware/picohost) is unaffected — and these modes are rejected.
EXT_NS_MODES = frozenset({"RFEXTNON", "RFEXTNOFF"})


class PandaClient:
    """
    Client class that runs on the computer in the suspended box.

    Reads sensor data published to Redis by PicoManager and sends
    control commands (e.g. RF switching) via PicoManager's Redis
    command stream. Does **not** hold serial connections — all pico
    communication is mediated by the PicoManager service.

    Parameters
    ----------
    transport : eigsep_redis.Transport
        Shared Redis transport. The client builds only the per-bus
        writer/reader surfaces it actually uses (config, metadata
        snapshot, status, heartbeat, VNA producer) — not the full
        observer-side bus. Wrong-role access (e.g. ``corr_reader``) is
        an ``AttributeError`` rather than a runtime foot-gun.
    cfg : dict, optional
        Transient observing config. If ``None`` (default), read the
        persistent cfg from Redis (raise ``RuntimeError`` if absent —
        an uploader script such as ``panda_observe`` must have seeded
        Redis first). If a dict, use it directly and skip the Redis
        read entirely. Bring-up scripts pass a local cfg here so they
        do not mutate the persistent cfg used by file-header overlays.
    """

    def __init__(self, transport, *, cfg=None):
        self.logger = logger
        self.transport = transport
        self.config = ConfigStore(transport)
        self.metadata_snapshot = MetadataSnapshotReader(transport)
        self.status = StatusWriter(transport)
        self.heartbeat = HeartbeatWriter(transport)
        self.vna_writer = VnaWriter(transport)
        self.stop_client = threading.Event()
        if cfg is None:
            cfg = self._get_cfg()
            if cfg is None:
                raise RuntimeError(
                    "No obs_config in Redis; start panda_observe "
                    "(or another uploader) first, or pass cfg=<dict> "
                    "for transient use."
                )
        self.cfg = cfg

        # RF switch proxy is a thin Redis-key facade — no hardware
        # contact, so construction cannot fail. PicoManager owns the
        # real serial link and publishes its device list into the
        # "picos" Redis set; we just log it for startup observability.
        self.sw_proxy = PicoProxy(
            "rfswitch", self.transport, source="panda_client"
        )
        # Potmon proxy drives the SP1 failsafe termination switch
        # (GPIO 27 on the potmon pico). Same thin Redis-key facade as
        # sw_proxy — construction cannot fail.
        self.pot_proxy = PicoProxy(
            "potmon", self.transport, source="panda_client"
        )
        # ``RLock`` (not plain ``Lock``) so the no-switch-observation
        # script can hold an outer ``switch_session`` while inner
        # ``MotorClient.scan`` re-acquires per move via
        # ``coord.motion_section`` from the same thread.
        self._switch_lock = threading.RLock()
        self.coord = MotionSwitchCoordinator(
            self._switch_lock,
            serialize=bool(
                self.cfg.get("serialize_motion_and_switching", False)
            ),
            logger=self.logger,
        )
        available = self.transport.r.smembers("picos")
        if available:
            names = sorted(
                n.decode() if isinstance(n, bytes) else n for n in available
            )
            self.logger.info(f"PicoManager devices: {names}")
        else:
            self.logger.warning("No pico devices registered by PicoManager.")

        # Boot-time invariant: wake up in RFANT. RFANT is the
        # all-switches-off state, so it's the physically safe default;
        # anything else must be an explicit switch-out by switch_loop
        # or switch_session. Side benefit: forces PicoManager to
        # publish ``sw_state_name`` immediately so downstream readers
        # have a truth to read from the first iteration. Best-effort —
        # if the rfswitch pico is unreachable at boot, log loudly and
        # continue; the Python client can't enforce the hardware
        # default on its own.
        if not self._safe_switch("RFANT"):
            self._error_with_status(
                "Boot-time RFANT initialization failed; rfswitch state "
                "is unknown."
            )

        # Boot-time invariant: SP1 termination wakes up in SHORT — the
        # failsafe pin level a freshly-booted potmon pico drives.
        # Best-effort like the RFANT init above; the hardware failsafe
        # (unpowered = SHORT) covers the failure case.
        if not self._safe_set_sp1_term(SP1_TERM_SHORT):
            self._error_with_status(
                "Boot-time SP1 SHORT initialization failed; termination "
                "state unknown (hardware failsafe is SHORT)."
            )

        # External noise source control line (y-factor bench, rfswitch
        # pico), opt-in. Boot-time invariant when enabled: the source
        # wakes up OFF, the failsafe level a freshly-booted rfswitch pico
        # drives.
        self._ext_noise_enabled = bool(self.cfg.get("use_ext_noise", False))
        if self._ext_noise_enabled and not self._safe_set_ext_noise(
            EXT_NS_OFF
        ):
            self._error_with_status(
                "Boot-time external noise source OFF initialization "
                "failed; source state unknown (hardware failsafe is OFF)."
            )

        # VNA is lazy: cmtvna.service busy-loops the CPU, so it runs
        # on-demand. vna_open()/vna_session() start the service, wait for
        # readiness, and build a fresh VNA; the service is stopped on
        # close. self.vna is None between sessions. See
        # eigsep_observing.vna_service.
        self.vna = None
        self._vna_enabled = self.cfg.get("use_vna", False)
        self._vna_depth = 0
        if not self._vna_enabled:
            self.logger.info("VNA disabled (use_vna=false)")

        if self.cfg.get("use_motor", False):
            self.init_motor_client()
        else:
            self.motor_client = None
            self.motor_homer = None
            self.logger.info("Motor client not initialized")

        if self.cfg.get("use_tempctrl", False):
            self.init_tempctrl()
        else:
            self.tempctrl = None
            self.logger.info("Tempctrl not initialized")

        self.heartbeat_thd = threading.Thread(
            target=self._send_heartbeat,
            kwargs={"ex": 60},
            daemon=True,
        )
        self.heartbeat_thd.start()

    def _log_with_status(self, msg, level):
        """Log locally at ``level`` and push to the Redis status stream.

        Panda-side ``self.logger`` writes only to a local
        ``RotatingFileHandler``; the ground observer sees the message
        only if it's also pushed through ``self.status``, which
        ``EigObserver.status_logger`` re-emits ground-side. Use the
        ``_warn_with_status`` / ``_error_with_status`` wrappers for
        operator-visible events (contract violations, config errors,
        hardware fault detection) — not for steady-state DEBUG/INFO
        telemetry, because the status stream is bounded to the last
        ``StatusWriter.maxlen`` entries.
        """
        self.logger.log(level, msg)
        self.status.send(msg, level=level)

    def _warn_with_status(self, msg):
        self._log_with_status(msg, logging.WARNING)

    def _error_with_status(self, msg):
        """ERROR-level sibling of ``_warn_with_status``.

        Per CLAUDE.md, safety nets around non-corr processing that
        swallow an exception or recover from a broken invariant must
        log at ERROR so the upstream fault is visible and actionable.
        """
        self._log_with_status(msg, logging.ERROR)

    def _get_cfg(self):
        """
        Try to get the current configuration from Redis. If it fails,
        return None.

        Returns
        -------
        cfg : dict or None
            The configuration dictionary if available, otherwise None.

        """
        try:
            cfg = self.config.get()
        except ValueError:
            return None  # no config in Redis
        upload_time = cfg["upload_time"]
        # upload_time is Unix seconds (Transport.upload_dict); render
        # for the operator log without changing the on-the-wire format.
        upload_str = time.strftime(
            "%Y-%m-%dT%H:%M:%SZ", time.gmtime(upload_time)
        )
        self.logger.info(f"Using config from Redis, updated at {upload_str}.")
        return cfg

    def _switch(self, state):
        """Route an RF switch command through PicoManager; raise on failure.

        Wired as ``switch_fn`` for ``cmt_vna.VNA`` (see :meth:`init_VNA`).
        Matches the eigsep-vna 1.3 ``switch_fn`` contract: raise on any
        failure, return is ignored. A switch failure during an S11
        measurement propagates out of ``measure_*`` and aborts the run
        instead of contaminating it.

        Raises
        ------
        RuntimeError
            Firmware/manager error, or device not registered with
            PicoManager (``None`` from the proxy).
        TimeoutError
            Proxy timeout waiting for the firmware response.
        """
        result = self.sw_proxy.send_command("switch", state=state)
        if result is None:
            raise RuntimeError(
                f"RF switch to {state} failed: rfswitch device not "
                f"registered with PicoManager."
            )

    def _safe_switch(self, state):
        """Bool-returning wrapper around :meth:`_switch` for observing loops.

        Returns ``True`` on confirmed success, ``False`` on any
        failure. Never raises: observing loops depend on this to stay
        up across transient Pico faults so corr data keeps flowing
        while a switch hiccup is logged for the operator. Not wired
        as ``switch_fn`` — cmt_vna gets the raising :meth:`_switch`
        directly so a mid-measurement switch failure aborts cleanly.
        """
        try:
            self._switch(state)
        except (RuntimeError, TimeoutError) as exc:
            self.logger.warning(
                f"RF switch to {state} failed: {type(exc).__name__}: {exc}"
            )
            return False
        return True

    def _set_sp1_term(self, term):
        """Drive the SP1 termination through PicoManager; raise on failure.

        Passed to ``measure_s11`` as ``sp1_term_fn`` — same raising
        contract as :meth:`_switch`, so a termination failure mid-VNA
        aborts the sequence instead of contaminating it.

        Raises
        ------
        ValueError
            Unknown termination name.
        RuntimeError
            Firmware/manager error, or potmon not registered with
            PicoManager (``None`` from the proxy).
        TimeoutError
            Proxy timeout waiting for the firmware response.
        """
        if term not in PicoPotentiometer.SP1_TERMINATIONS:
            raise ValueError(
                f"Invalid SP1 termination {term!r}; valid: "
                f"{sorted(PicoPotentiometer.SP1_TERMINATIONS)}"
            )
        result = self.pot_proxy.send_command("set_sp1_termination", state=term)
        if result is None:
            raise RuntimeError(
                f"SP1 termination to {term} failed: potmon device not "
                f"registered with PicoManager."
            )

    def _safe_set_sp1_term(self, term):
        """Bool-returning wrapper around :meth:`_set_sp1_term` for loops.

        Mirrors :meth:`_safe_switch`: never raises, warns on failure.
        A failed command leaves the hardware failsafe (SHORT) in
        charge, and the potmon stream keeps recording the true pin
        state, so files cannot lie about the termination.
        """
        try:
            self._set_sp1_term(term)
        except (ValueError, RuntimeError, TimeoutError) as exc:
            self.logger.warning(
                f"SP1 termination to {term} failed: "
                f"{type(exc).__name__}: {exc}"
            )
            return False
        return True

    def _set_ext_noise(self, state):
        """Drive the external noise source control line; raise on failure.

        Same raising contract as :meth:`_set_sp1_term`.

        Raises
        ------
        ValueError
            Unknown state name.
        RuntimeError
            Firmware/manager error, or rfswitch not registered with
            PicoManager (``None`` from the proxy).
        TimeoutError
            Proxy timeout waiting for the firmware response.
        """
        if state not in (EXT_NS_OFF, EXT_NS_ON):
            raise ValueError(
                f"Invalid external noise state {state!r}; valid: "
                f"{[EXT_NS_OFF, EXT_NS_ON]}"
            )
        result = self.sw_proxy.send_command("set_ext_noise", state=state)
        if result is None:
            raise RuntimeError(
                f"External noise source to {state} failed: rfswitch device "
                f"not registered with PicoManager."
            )

    def _safe_set_ext_noise(self, state):
        """Bool-returning wrapper around :meth:`_set_ext_noise` for loops.

        Mirrors :meth:`_safe_set_sp1_term`: never raises, warns on
        failure. The rfswitch pico's ``ext_noise`` stream records the true
        pin level (``ext_ns_name``), so files cannot lie about the source
        state.
        """
        try:
            self._set_ext_noise(state)
        except (ValueError, RuntimeError, TimeoutError) as exc:
            self.logger.warning(
                f"External noise source to {state} failed: "
                f"{type(exc).__name__}: {exc}"
            )
            return False
        return True

    def _valid_modes(self):
        """Observing modes usable with this config (see EXT_NS_MODES)."""
        if self._ext_noise_enabled:
            return set(OBS_MODES)
        return set(OBS_MODES) - EXT_NS_MODES

    def _apply_obs_mode(self, mode):
        """Drive rfswitch path + potmon control lines for one mode.

        The observing-loop counterpart of :meth:`_safe_switch`: never
        raises, returns ``True`` only if every command succeeded. The
        external noise source line is driven only when
        ``use_ext_noise`` is enabled. ``mode`` must be one of
        :meth:`_valid_modes` (callers validate).
        """
        path, term, ext = OBS_MODES[mode]
        path_ok = self._safe_switch(path)
        term_ok = self._safe_set_sp1_term(term)
        ext_ok = True
        if self._ext_noise_enabled:
            ext_ok = self._safe_set_ext_noise(ext)
        return path_ok and term_ok and ext_ok

    def _read_ext_noise_from_redis(self):
        """Return the external noise source state last published.

        Reads ``ext_ns_name`` (``"OFF"``/``"ON"``) from the rfswitch
        pico's ``ext_noise`` metadata snapshot; ``None`` if it hasn't
        published.
        """
        try:
            snap = self.metadata_snapshot.get("ext_noise")
        except KeyError:
            return None
        return snap.get("ext_ns_name")

    def _read_sp1_term_from_redis(self):
        """Return the SP1 termination name potmon last published.

        Reads ``sp1_term_name`` from the potmon metadata snapshot
        (picohost >= 4.5). Returns ``None`` if potmon hasn't published
        or the pin level didn't map to a known name. Mirrors
        :meth:`_read_switch_mode_from_redis`.
        """
        try:
            snap = self.metadata_snapshot.get("potmon")
        except KeyError:
            return None
        return snap.get("sp1_term_name")

    def _read_switch_mode_from_redis(self):
        """Return the RF switch mode string PicoManager last published.

        Reads ``sw_state_name`` from the rfswitch metadata snapshot —
        picohost v3's rfswitch redis handler publishes the
        human-readable name alongside the raw ``sw_state`` int, so no
        reverse-mapping is needed here. Returns ``None`` if the
        rfswitch hasn't published yet or if the firmware could not map
        the raw state to a known mode (mid-switch, manual override),
        in which case ``sw_state_name`` is ``None``. The caller
        decides the fallback. PicoManager's published state is the
        single source of truth; the panda holds no shadow that could
        drift across a restart on either side.
        """
        try:
            snap = self.metadata_snapshot.get("rfswitch")
        except KeyError:
            return None
        return snap.get("sw_state_name")

    @contextmanager
    def switch_session(self):
        """Context manager for interactive / scripted RF switch use.

        Acquires the switch lock via :meth:`coord.switch_section`
        (pausing ``switch_loop`` and ``vna_loop`` for the duration of
        the block), yields a callable ``sw(mode) -> bool`` that routes
        through :meth:`_apply_obs_mode`, and restores the rfswitch path
        and SP1 termination that were active on entry when the block
        exits. Matches the common "switch, measure, switch back" REPL
        pattern without manual bookkeeping.

        The callable accepts *observing modes* — :data:`OBS_MODES` keys
        (rfswitch paths minus ``RFSP1``, plus ``RFSP1_SHORT`` /
        ``RFSP1_OPEN``) — not bare rfswitch path names. Plain
        ``"RFSP1"`` is rejected: a caller must name the SP1 termination
        explicitly.

        Behavior:

        * The callable warns and returns ``False`` if either the
          rfswitch or SP1-termination command fails; returns ``True``
          only if both succeeded.
        * Auto-restore fires only if ``sw`` was called with a valid
          mode inside the block — even a partially failed switch may
          have moved hardware, so restore is attempted. A "just pause
          the loops" block (or one that only passed invalid modes)
          leaves hardware alone on exit.
        * If the rfswitch hasn't published any state on entry (the
          session starts with an unknown mode), the path restore is
          skipped with a warning — auto-guessing RFANT would be
          surprising. The SP1 termination restore is not skipped in
          this case: an unknown entry termination falls back to the
          failsafe SHORT rather than being silently left at whatever
          the block last set.
        * A failed restore logs a warning; the lock is released either
          way, so a stuck switch doesn't wedge the session.

        Examples
        --------
        >>> with panda.switch_session() as sw:
        ...     sw("RFAMB")
        ...     take_measurement()
        # rfswitch + SP1 termination auto-restored to what was active
        # on entry
        """
        with self.coord.switch_section():
            prev_mode = self._read_switch_mode_from_redis()
            prev_term = self._read_sp1_term_from_redis()
            prev_ext = self._read_ext_noise_from_redis()
            switched = False
            valid_modes = self._valid_modes()

            def sw(mode):
                nonlocal switched
                if mode not in valid_modes:
                    self.logger.warning(
                        f"Invalid switch mode {mode}; valid modes are "
                        f"{sorted(valid_modes)}"
                    )
                    return False
                # Commands are issued from here on: even a partial
                # failure (path moved, termination command failed) may
                # have moved hardware, so arm the exit restore
                # regardless of the composite result.
                switched = True
                if not self._apply_obs_mode(mode):
                    self.logger.warning(f"Failed to switch to {mode}")
                    return False
                return True

            try:
                yield sw
            finally:
                if switched:
                    if prev_mode is None:
                        self.logger.warning(
                            "switch_session: entry mode unknown "
                            "(rfswitch had not published); skipping "
                            "auto-restore."
                        )
                    elif not self._safe_switch(prev_mode):
                        self.logger.warning(
                            f"switch_session: failed to restore to {prev_mode}"
                        )
                    # Termination restore differs from the path
                    # restore: an unknown entry state falls back to
                    # SHORT (the failsafe) rather than being skipped —
                    # leaving OPEN behind silently is never right.
                    restore_term = prev_term
                    if restore_term not in PicoPotentiometer.SP1_TERMINATIONS:
                        self.logger.warning(
                            "switch_session: entry SP1 termination "
                            "unknown; restoring failsafe SHORT."
                        )
                        restore_term = SP1_TERM_SHORT
                    if not self._safe_set_sp1_term(restore_term):
                        self.logger.warning(
                            f"switch_session: failed to restore SP1 "
                            f"termination to {restore_term}"
                        )
                    # External noise source: same rule as the
                    # termination — unknown entry state restores the
                    # failsafe OFF; never leave the source on silently.
                    if self._ext_noise_enabled:
                        restore_ext = prev_ext
                        if restore_ext not in (EXT_NS_OFF, EXT_NS_ON):
                            self.logger.warning(
                                "switch_session: entry external noise "
                                "state unknown; restoring failsafe OFF."
                            )
                            restore_ext = EXT_NS_OFF
                        if not self._safe_set_ext_noise(restore_ext):
                            self.logger.warning(
                                "switch_session: failed to restore "
                                f"external noise source to {restore_ext}"
                            )

    def _send_heartbeat(self, ex=60):
        """
        Send a heartbeat message to the Redis server to indicate that the
        client is alive and running.

        Parameters
        ----------
        ex : float
            The expiration time for the heartbeat in seconds.

        """
        while not self.stop_client.is_set():
            self.heartbeat.set(ex=ex, alive=True)
            self.stop_client.wait(1.0)
        self.heartbeat.set(alive=False)

    def stop(self, timeout=5.0):
        """
        Signal all client loops to stop and wait for the heartbeat
        thread to emit its ``alive=False`` farewell.

        Idempotent — safe to call more than once. Caller-managed
        threads (``switch_loop``, ``vna_loop``) observe ``stop_client``
        and must be joined separately.
        """
        self.stop_client.set()
        if self.heartbeat_thd.is_alive():
            self.heartbeat_thd.join(timeout=timeout)
            if self.heartbeat_thd.is_alive():
                self.logger.warning(
                    f"Heartbeat thread did not exit within {timeout}s."
                )

    def init_VNA(self):
        """
        Initialize the VNA instance using the configuration from Redis.

        Notes
        -----
        Called by the constructor of the client. Can be called again
        to reinitialize the VNA if the configuration changes.

        """
        self.logger.info("INIT VNA")
        self.vna = VNA(
            ip=self.cfg["vna_ip"],
            port=self.cfg["vna_port"],
            timeout=self.cfg["vna_timeout"],
            switch_fn=self._switch,
        )
        kwargs = self.cfg["vna_settings"].copy()
        kwargs["power_dBm"] = kwargs["power_dBm"]["ant"]
        self.logger.info(f"vna kwargs: {kwargs}")
        self.vna.setup(**kwargs)
        self.logger.info("VNA initialized")

    _manage_vna_service = True

    @property
    def vna_enabled(self):
        """True if the config enabled the VNA (``use_vna``)."""
        return self._vna_enabled

    def vna_open(self):
        """Start cmtvna.service, wait for readiness, and build the VNA.

        Refcounted: the service starts and the VNA is built on the
        outermost open; inner opens only bump the depth. On the outermost
        open, a readiness/build failure stops the service again before
        re-raising, so a failed open never leaves the CPU pegged. Raises
        RuntimeError if the config disabled the VNA.
        """
        if not self._vna_enabled:
            raise RuntimeError(
                "Cannot open a VNA session: VNA disabled in config "
                "(use_vna=false)."
            )
        if self._vna_depth == 0:
            if self._manage_vna_service:
                vna_service.start()
            try:
                if self._manage_vna_service:
                    vna_service.wait_ready(
                        self.cfg["vna_ip"], self.cfg["vna_port"]
                    )
                self.init_VNA()
            except Exception:
                self._teardown_vna()
                if self._manage_vna_service:
                    try:
                        vna_service.stop()
                    except Exception:
                        self.logger.warning(
                            "cmtvna stop after failed open also failed",
                            exc_info=True,
                        )
                raise
        self._vna_depth += 1

    def _teardown_vna(self):
        """Close the VNA socket (if any) and clear the handle."""
        vna = self.vna
        self.vna = None
        sock = getattr(vna, "s", None)
        if sock is not None and hasattr(sock, "close"):
            try:
                sock.close()
            except Exception:
                self.logger.warning("VNA socket close failed", exc_info=True)

    def vna_close(self):
        """Tear down the VNA and stop cmtvna.service on the outermost close."""
        if self._vna_depth == 0:
            return
        self._vna_depth -= 1
        if self._vna_depth > 0:
            return
        self._teardown_vna()
        if self._manage_vna_service:
            try:
                vna_service.stop()
            except Exception:
                self.logger.warning("cmtvna stop failed", exc_info=True)

    @contextmanager
    def vna_session(self):
        """Context-managed VNA window: open on enter, close on exit.

        Wrap it OUTSIDE ``coord.switch_section()`` so the ~5.5s warm-up
        does not hold the RF-switch lock.
        """
        self.vna_open()
        try:
            yield
        finally:
            self.vna_close()

    def init_motor_client(self):
        """
        Build a :class:`MotorClient` from the config.

        ``motor_client_kwargs`` (optional) forwards to the
        :class:`MotorClient` constructor (per-axis step delays, poll
        interval, stall timeout). Absent/empty → use client defaults.

        When ``home_after_scan`` is true, also builds a
        :class:`MotorHomer` bound to the same client; kwargs come from
        ``motor_homer_kwargs`` (optional dict).

        Notes
        -----
        Called by the constructor when ``use_motor`` is true. Safe to
        call again if the config changes; no hardware contact, so
        construction cannot fail.
        """
        self.motor_client = None
        self.motor_homer = None
        raw_kwargs = self.cfg.get("motor_client_kwargs")
        kwargs = raw_kwargs or {}
        if not isinstance(kwargs, dict):
            self.logger.warning(
                "Invalid motor_client_kwargs config; expected dict, "
                f"got {type(raw_kwargs).__name__}. Motor client disabled."
            )
            return
        try:
            self.motor_client = MotorClient(
                self.transport, coord=self.coord, **kwargs
            )
        except TypeError as err:
            self.logger.warning(
                "Invalid motor_client_kwargs for MotorClient: "
                f"{err}. Motor client disabled."
            )
            return
        self.logger.info(f"Motor client initialized (kwargs={kwargs})")
        if self.cfg.get("home_after_scan", False):
            raw_homer_kwargs = self.cfg.get("motor_homer_kwargs", {})
            homer_kwargs = raw_homer_kwargs or {}
            if not isinstance(homer_kwargs, dict):
                self.logger.warning(
                    "Invalid motor_homer_kwargs config; expected dict, "
                    f"got {type(raw_homer_kwargs).__name__}. "
                    "Motor homer disabled."
                )
                return
            try:
                self.motor_homer = MotorHomer(
                    self.transport,
                    motor_client=self.motor_client,
                    **homer_kwargs,
                )
            except TypeError as err:
                self.logger.warning(
                    "Invalid motor_homer_kwargs for MotorHomer: "
                    f"{err}. Motor homer disabled."
                )

    def init_tempctrl(self):
        """
        Build a :class:`TempCtrlClient` from the config.

        ``tempctrl_settings`` (yaml, nested per-channel) forwards to the
        :class:`TempCtrlClient` constructor and is re-applied every
        iteration of :meth:`tempctrl_loop`. Absent → no settings are
        pushed by :meth:`TempCtrlClient.apply_settings` (firmware keeps
        whatever it had).

        Notes
        -----
        Called by the constructor when ``use_tempctrl`` is true. Safe
        to call again if the config changes; no hardware contact, so
        construction cannot fail for config reasons — only a malformed
        settings block (non-dict at any level, bad numeric type, or
        non-bool ``enable``) disables the client. Validation happens
        in :meth:`TempCtrlClient._coerce_settings` so a bad field
        surfaces here rather than unwinding the loop thread on the
        first apply.
        """
        self.tempctrl = None
        raw_settings = self.cfg.get("tempctrl_settings")
        try:
            self.tempctrl = TempCtrlClient(
                self.transport, settings=raw_settings
            )
        except (TypeError, ValueError) as err:
            self.logger.warning(
                f"Invalid tempctrl_settings: {err}. Tempctrl disabled."
            )
            return
        self.logger.info(
            f"Tempctrl initialized (settings={self.tempctrl.settings})"
        )
        # Deliberate non-default deployment choice, surfaced once at
        # init rather than every tempctrl_loop iteration — it's a
        # config decision, not a runtime fault.
        section = self.tempctrl.settings.get("LOAD", {})
        if section.get("installed") is False:
            # Hardware descope: the module is physically absent — never
            # sampled, never driven, no Redis stream, no dashboard
            # tiles.
            self.logger.warning(
                "Tempctrl LOAD not installed — channel descoped: "
                "no sampling, no drive, no metadata stream."
            )

    def switch_loop(self):
        """
        Use the RF switches to switch between sky, load, and noise
        source measurements according to the switch schedule. Every
        transition also asserts the mode's SP1 failsafe termination
        (see :data:`OBS_MODES`) via :meth:`_apply_obs_mode`.

        Notes
        -----
        The majority of the observing time is spent on sky
        measurements. Therefore, S11 measurements are only allowed
        to interrupt the sky measurements, and not the load or
        noise source measurements. That is, we release the switch
        lock immediately after switching to sky.

        """
        schedule = self.cfg.get("switch_schedule", None)
        if schedule is None:
            self.logger.warning(
                "No switch schedule found in config. Cannot execute "
                "switching commands."
            )
            return
        elif not schedule:
            self.logger.warning(
                "Empty switch schedule found in config. Cannot execute "
                "switching commands."
            )
            return
        windows = self._vna_window_modes()
        if self._vna_enabled and not set(windows) & set(schedule):
            self._warn_with_status(
                f"No VNA window mode ({windows}) is in the switch "
                "schedule: vna_loop can only measure while one of them "
                "is dwelling, so VNA sweeps may starve. Set "
                "vna_window_modes to a scheduled mode."
            )
        if any(k not in self._valid_modes() for k in schedule):
            ext = sorted(set(schedule) & EXT_NS_MODES)
            if ext and not self._ext_noise_enabled:
                self._warn_with_status(
                    f"Schedule uses {ext}, which need the external noise "
                    "source control line: set use_ext_noise: true. "
                    "Cannot execute switching commands."
                )
                return
            self.logger.warning(
                "Invalid switch keys found in schedule. Cannot execute "
                "switching commands. Schedule keys must be in: "
                f"{sorted(self._valid_modes())}."
            )
            return
        # Validate wait_time values and drop zero-wait modes into a
        # local schedule — do not mutate self.cfg["switch_schedule"].
        active_schedule = {}
        for mode, wait_time in schedule.items():
            if not isinstance(wait_time, (int, float)) or wait_time < 0:
                self.logger.warning(
                    f"Invalid wait_time for mode {mode}: {wait_time}. "
                    "All wait_time values must be positive numbers."
                )
                return
            elif wait_time == 0:
                self.logger.info(
                    f"Zero wait_time for mode {mode}: skipping this mode."
                )
                continue
            active_schedule[mode] = wait_time
        while not self.stop_client.is_set():
            for mode, wait_time in active_schedule.items():
                # VNA window modes (default RFANT, the sky) release the
                # switch lock during the wait so an S11 measurement can
                # interrupt; other modes hold the lock for the full wait.
                hold_lock_during_wait = mode not in windows
                with self.coord.switch_section():
                    self.logger.info(f"Switching to {mode} measurements")
                    if not self._apply_obs_mode(mode):
                        self._warn_with_status(f"Failed to switch to {mode}")
                    if hold_lock_during_wait and self._wait_or_stop(wait_time):
                        return
                if not hold_lock_during_wait and self._wait_or_stop(wait_time):
                    return

    def _vna_window_modes(self):
        """Schedule modes during whose dwell vna_loop may take the switch.

        ``vna_window_modes`` in the config (default ``["RFANT"]``).
        Only modes that leave both control lines at their failsafe
        level (SP1 SHORT, external noise OFF) are allowed: a VNA cycle
        ends with both lines at failsafe and restores only the switch
        path, so interrupting any other mode would leave its dwell with
        the wrong line state. Others are dropped with a warning.
        """
        raw = self.cfg.get("vna_window_modes") or ["RFANT"]
        windows = []
        for mode in raw:
            spec = OBS_MODES.get(mode)
            if spec is None or spec[1:] != (SP1_TERM_SHORT, EXT_NS_OFF):
                self._warn_with_status(
                    f"vna_window_modes: {mode!r} is not a mode with SP1 "
                    "SHORT and the external noise source OFF; ignored."
                )
                continue
            windows.append(mode)
        return windows

    def _vna_modes(self):
        """VNA bundles to run each vna_loop cycle (``vna_modes``)."""
        return list(self.cfg.get("vna_modes") or ["ant", "rec"])

    def _wait_or_stop(self, wait_time):
        """Sleep for ``wait_time`` or until ``stop_client`` fires.

        Returns True if stop was requested (caller should unwind its
        loop), False otherwise.
        """
        if self.stop_client.wait(wait_time):
            self.logger.info("Switching stopped by event")
            return True
        return False

    def measure_s11(self, mode):
        """
        Measure S11 with the VNA and stream the results to Redis.

        Parameters
        ----------
        mode : str
            The mode of operation, either 'ant' for antenna or 'rec'
            for receiver.

        Raises
        ------
        ValueError
            If the mode is not 'ant' or 'rec'.
        RuntimeError
            If the VNA is not initialized.

        Returns
        -------
        s11 : dict[str, np.ndarray]
            The bundle that was just published (raw DUT traces plus
            ``cal:VNAO`` / ``cal:VNAS`` / ``cal:VNAL`` standards).
        header : dict
            The VNA header that was just published, including the
            provenance overlays (``run_tag``, ``obs_config``,
            ``metadata_snapshot_unix``).
        metadata : dict
            The panda-side metadata snapshot captured at trigger time.

        Returning the published payload lets bring-up scripts (e.g.
        ``scripts/vna_manual.py``) write a local artifact without
        having to re-drain the VNA stream and racing the live-status
        aggregator's reader.

        Notes
        -----
        This function does all the switching needed for the VNA
        measurement, including to OSL calibrators. The VNA internally
        invokes the ``switch_fn`` callable wired in ``init_VNA``, which
        routes through PicoManager.

        """
        return _measure_s11(
            self.vna,
            mode,
            cfg=self.cfg,
            transport=self.transport,
            vna_writer=self.vna_writer,
            metadata_snapshot=self.metadata_snapshot,
            sp1_term_fn=self._set_sp1_term,
            ext_noise_fn=(
                self._set_ext_noise if self._ext_noise_enabled else None
            ),
            on_contract_violation=self._warn_with_status,
            logger=self.logger,
        )

    def run_calibration_sequence(
        self, *, vna_modes=("ant", "rec"), schedule=None
    ):
        """Run one calibration cycle: VNA sweep + non-RFANT switch dwells.

        Used by ``src/eigsep_observing/scripts/no_switch_observation.py``
        to bracket a clean
        motor scan with calibration solutions on either side. Order:

        1. VNA first — ``measure_s11`` for each mode in ``vna_modes``,
           held under one ``coord.switch_section()`` so no other
           thread can interleave a state change with the OSL +
           DUT sequence (mirrors :meth:`vna_loop`).
        2. Then iterate the configured ``switch_schedule`` minus any
           RFANT entries, dwelling on each calibration mode for its
           configured ``wait_time``. RFANT is filtered because RFANT
           is the science target, not a calibration source. Reuses
           the existing ``switch_schedule`` values rather than
           duplicating a calibration-specific config block.

        Parameters
        ----------
        vna_modes : tuple of str
            Modes to sweep with the VNA, in order. Defaults to the
            ``vna_loop`` pair ``("ant", "rec")``.
        schedule : dict or None
            Override for the switch_schedule. ``None`` reads
            ``self.cfg["switch_schedule"]``.

        Returns
        -------
        bool
            True if the sequence ran to completion; False if
            ``stop_client`` fired mid-sequence so the caller can
            unwind cleanly.

        Raises
        ------
        ValueError
            If the resolved ``switch_schedule`` is neither ``None`` nor
            a dict.
        """
        if not self._vna_enabled:
            self._warn_with_status(
                "VNA disabled (use_vna=false); skipping VNA portion of "
                "calibration."
            )
        else:
            try:
                with self.vna_session():
                    with self.coord.switch_section():
                        try:
                            for mode in vna_modes:
                                if self.stop_client.is_set():
                                    return False
                                self.logger.info(
                                    f"Calibration: measuring S11 of "
                                    f"{mode} with VNA"
                                )
                                self.measure_s11(mode)
                        except Exception as exc:
                            # Match vna_loop's recovery posture: log
                            # loudly and continue to the dwell phase
                            # rather than aborting calibration
                            # outright.
                            self._error_with_status(
                                f"Calibration VNA cycle aborted "
                                f"({type(exc).__name__}: {exc})."
                            )
            except Exception as exc:
                self._error_with_status(
                    f"Calibration VNA session failed "
                    f"({type(exc).__name__}: {exc})."
                )

        if self.stop_client.is_set():
            return False

        raw = self.cfg.get("switch_schedule") if schedule is None else schedule
        if raw is None:
            schedule = {}
        elif not isinstance(raw, dict):
            raise ValueError(
                f"switch_schedule must be a dict; got {type(raw).__name__}."
            )
        else:
            schedule = raw
        for mode, wait_time in schedule.items():
            if mode == "RFANT":
                continue
            if mode not in self._valid_modes():
                self._warn_with_status(
                    f"Calibration: invalid switch mode {mode!r}; skipping."
                )
                continue
            if not isinstance(wait_time, (int, float)) or wait_time <= 0:
                self.logger.info(
                    "Calibration: skipping mode %s (wait_time=%r).",
                    mode,
                    wait_time,
                )
                continue
            with self.coord.switch_section():
                self.logger.info(f"Calibration dwell: {mode} for {wait_time}s")
                if not self._apply_obs_mode(mode):
                    self._warn_with_status(
                        f"Calibration: failed to switch to {mode}"
                    )
                if self._wait_or_stop(wait_time):
                    return False
        return True

    def vna_loop(self):
        """
        Observe with VNA and write data to files.
        """
        if not self._vna_enabled:
            self._warn_with_status(
                "VNA disabled in config (use_vna=false); vna_loop exiting."
            )
            return
        while not self.stop_client.is_set():
            try:
                with self.vna_session():
                    with self.coord.switch_section():
                        prev_mode = self._read_switch_mode_from_redis()
                        if prev_mode is None:
                            self._warn_with_status(
                                "rfswitch state unavailable in Redis; "
                                "defaulting post-VNA switch-back to RFANT."
                            )
                            prev_mode = "RFANT"
                        target_mode = prev_mode
                        try:
                            for mode in self._vna_modes():
                                self.logger.info(
                                    f"Measuring S11 of {mode} with VNA"
                                )
                                self.measure_s11(mode)
                        except Exception as exc:
                            # Any exception from measure_s11 (``_switch``
                            # raising mid-OSL under the eigsep-vna 1.3
                            # contract, VNA instrument TimeoutError, Redis
                            # write failure, ...) leaves the switch at
                            # whatever state cmt_vna last drove it to.
                            # Default the recovery target to RFANT rather
                            # than prev_mode — we've lost the
                            # "known-good state" invariant and RFANT is
                            # the physically safe fallback. The next
                            # switch_loop iteration will re-assert the
                            # configured mode.
                            self._error_with_status(
                                f"VNA cycle aborted "
                                f"({type(exc).__name__}: {exc}); "
                                "recovering rfswitch to RFANT."
                            )
                            target_mode = "RFANT"
                        self.logger.info(
                            f"Switching rfswitch to {target_mode} "
                            f"(previous mode: {prev_mode})"
                        )
                        if not self._safe_switch(target_mode):
                            self._warn_with_status(
                                f"Failed to switch back to {target_mode}"
                            )
            except Exception as exc:
                self._error_with_status(
                    f"VNA session failed "
                    f"({type(exc).__name__}: {exc}); skipping this cycle."
                )
            self.stop_client.wait(self.cfg["vna_interval"])

    def motor_loop(self):
        """Periodic az/el beam scans, sibling of :meth:`vna_loop`.

        Runs a full ``MotorClient.scan`` every ``motor_interval``
        seconds with ``motor_scan`` kwargs (``az_range_deg``,
        ``el_range_deg``, ``el_first``, ``repeat_count``, ``pause_s``,
        ``sleep_between``). Runs concurrently with ``switch_loop`` and
        ``vna_loop``; does **not** acquire ``coord.switch_section``.
        This is the
        steady-state "do a pointing survey every N hours" mode, and it
        deliberately lets switching/VNA continue uninterrupted while
        the motors move.

        Failure handling. ``MotorClient.scan`` already halts the
        motors in its own ``finally`` block, so by the time a
        ``TimeoutError``/``RuntimeError`` reaches us the motors are
        stationary — but they may be stuck at an arbitrary grid point
        rather than at home. The failure path:

        1. Log the abort at ERROR on both channels.
        2. Attempt an inline ``home()`` to park the motors at
           ``(0, 0)`` so a subsequent power loss (batteries dying
           before the next scan) doesn't leave the rig in a random
           position that's annoying to lower.
        3. If the inline park succeeded, return to normal cadence —
           the next full scan fires at ``motor_interval``.
        4. If the inline park also failed, enter **recovery mode**:
           subsequent iterations retry ``home()`` only (no full scan)
           at ``motor_failure_retry_s`` cadence. Running a full grid
           every failure_retry_s would churn the motors and flood the
           bounded status stream during a persistent fault; once
           parked we're safe, so there's no benefit to re-running the
           scan fast. Recovery-mode park failures log at INFO locally
           only (no status push) so the status ring keeps the
           original actionable ERROR.
        5. When recovery-mode ``home()`` finally succeeds, the loop
           exits recovery and waits ``motor_interval`` before the
           next real scan.

        After a successful scan, the cadence is ``motor_interval``.

        Follow-ups (deferred; separate top-level scripts when we know
        what we want):

        * Beam mapping: scan with rfswitch pinned to RFANT for clean
          per-position corr (needs ``coord.switch_section`` + switch-
          loop pause).
        * VNA-at-positions: lockstep motor move / VNA measure for S11
          vs pointing comparisons.
        * Motion/switch sync: suppress switching while motors are
          moving if hardware interference proves to be a concern.
        """
        if self.motor_client is None:
            self._warn_with_status(
                "Motor client not initialized. Cannot execute motor scans."
            )
            return
        interval = self.cfg.get("motor_interval")
        if not isinstance(interval, (int, float)) or interval <= 0:
            self._warn_with_status(
                f"Invalid motor_interval ({interval!r}); motor_loop will "
                "not run."
            )
            return
        failure_retry_s = self.cfg.get("motor_failure_retry_s", 60)
        if (
            not isinstance(failure_retry_s, (int, float))
            or failure_retry_s <= 0
        ):
            self._warn_with_status(
                f"Invalid motor_failure_retry_s ({failure_retry_s!r}); "
                f"falling back to motor_interval ({interval}s) for "
                "post-failure retries."
            )
            failure_retry_s = interval
        scan_kwargs = self.cfg.get("motor_scan")
        if scan_kwargs is None:
            scan_kwargs = {}
        elif not isinstance(scan_kwargs, dict):
            self._warn_with_status(
                f"Invalid motor_scan ({scan_kwargs!r}); motor_loop will "
                "not run."
            )
            return

        # Push delay config once at loop entry. A failure here (motor
        # pico unreachable) is warned but not fatal — the scan call
        # below re-surfaces the same fault and drives the retry loop.
        try:
            self.motor_client.set_delay()
        except _MOTOR_LOOP_ERRORS as exc:
            self._warn_with_status(
                f"Motor set_delay failed at loop start "
                f"({type(exc).__name__}: {exc}); scans will retry."
            )

        needs_park = False
        while not self.stop_client.is_set():
            if needs_park:
                # Recovery mode: retry ``home()`` only. Do NOT run a
                # full scan — see docstring step 4.
                try:
                    self.motor_client.home()
                    needs_park = False
                    self._log_with_status(
                        "Motors parked at home after prior scan failure.",
                        logging.INFO,
                    )
                    wait_s = interval
                except _MOTOR_LOOP_ERRORS as exc:
                    # Log locally only so repeated failures during a
                    # persistent fault don't flood the bounded status
                    # stream. Operator already saw the original ERROR
                    # pair explaining that we'd retry.
                    self.logger.info(
                        f"Park retry still failing "
                        f"({type(exc).__name__}: {exc}); "
                        f"retrying in {failure_retry_s}s."
                    )
                    wait_s = failure_retry_s
            else:
                try:
                    self.motor_client.scan(
                        stop_event=self.stop_client, **scan_kwargs
                    )
                    if self.motor_homer is not None:
                        try:
                            result = self.motor_homer.home(
                                stop_event=self.stop_client
                            )
                            if result.degraded:
                                self._warn_with_status(
                                    "Post-scan homing degraded (sensor "
                                    "unavailable); affected axis skipped "
                                    "or parked unverified."
                                )
                            elif not result.converged:
                                self._warn_with_status(
                                    "Post-scan homing did not converge; "
                                    "motors left parked."
                                )
                        except MotorLimitError as guard_exc:
                            # The divergence guard / sensor fence halted
                            # a move heading the wrong way — step
                            # counter or cal is suspect, so do NOT
                            # re-drive open-loop (that is the exact
                            # dangerous move); the scan's completion
                            # park already ran, az stays halted where
                            # the guard stopped it.
                            self._warn_with_status(
                                f"Post-scan homing halted by travel "
                                f"guard ({guard_exc}); az left halted, "
                                "no re-park."
                            )
                        except _MOTOR_LOOP_ERRORS as homer_exc:
                            self._warn_with_status(
                                f"Post-scan homing failed "
                                f"({type(homer_exc).__name__}: "
                                f"{homer_exc}); "
                                "leaving open-loop park."
                            )
                            self.motor_client.home()
                    wait_s = interval
                except _MOTOR_LOOP_ERRORS as exc:
                    self._error_with_status(
                        f"Motor scan aborted ({type(exc).__name__}: {exc})."
                    )
                    try:
                        self.motor_client.home()
                        self.logger.info(
                            "Motors parked at home after scan failure."
                        )
                        wait_s = interval
                    except _MOTOR_LOOP_ERRORS as park_exc:
                        self._error_with_status(
                            f"Post-failure home() also failed "
                            f"({type(park_exc).__name__}: {park_exc}); "
                            "motors in unknown position — retrying "
                            f"park every {failure_retry_s}s (no full "
                            "scans until parked)."
                        )
                        needs_park = True
                        wait_s = failure_retry_s
            if self.stop_client.wait(wait_s):
                return

    def tempctrl_loop(self):
        """Seed firmware config once, then poll health forever.

        The first iteration calls ``apply_settings`` to push the
        yaml-configured watchdog / setpoint / enable flags to the
        tempctrl pico. Once that succeeds the loop switches to
        health-check-only mode: every ``tempctrl_interval`` seconds it
        inspects the metadata snapshot for operator-actionable faults:

        * firmware watchdog tripped (LOAD disabled by firmware),
        * ``status == "error"`` (thermistor read failed),
        * a sticky trip latch set (``sensor_tripped`` / ``stall_tripped``
          / ``runaway_tripped``) — firmware has gated drive until the
          host acks with ``LOAD_enable=true``.

        Reboot recovery is owned by picohost:
        :class:`picohost.base.PicoTempCtrl` caches the last config each
        setter pushed and replays it from ``on_reconnect``. On EIGSEP
        hardware every firmware reset path (hard watchdog, brownout,
        picotool re-flash via BOOTSEL) drops USB CDC, so the replay
        fires on the serial-link reconnect without the panda needing a
        periodic re-apply as insurance.

        If the initial ``apply_settings`` fails (proxy/manager transient
        — ``RuntimeError`` / ``TimeoutError``) it is retried on the
        same cadence until it succeeds, then the loop locks into
        health-check-only mode. A persistent command-delivery outage
        just means warnings at the loop cadence, not quadratic-blowup
        retries.
        """
        if self.tempctrl is None:
            self._warn_with_status(
                "Tempctrl not initialized. Cannot run tempctrl_loop."
            )
            return
        interval = self.cfg.get("tempctrl_interval")
        if not isinstance(interval, (int, float)) or interval <= 0:
            self._warn_with_status(
                f"Invalid tempctrl_interval ({interval!r}); tempctrl_loop "
                "will not run."
            )
            return

        applied = False
        while not self.stop_client.is_set():
            if not applied:
                try:
                    self.tempctrl.apply_settings()
                    applied = True
                except (RuntimeError, TimeoutError) as exc:
                    self._warn_with_status(
                        f"Tempctrl apply_settings failed "
                        f"({type(exc).__name__}: {exc}); will retry in "
                        f"{interval}s."
                    )
            if applied:
                status = self.tempctrl.get_status()
                if status is not None:
                    self._tempctrl_health_check(status)
            if self.stop_client.wait(interval):
                return

    def _tempctrl_health_check(self, status):
        """Emit operator-visible warnings for tempctrl fault states.

        Called once per :meth:`tempctrl_loop` iteration on the latest
        metadata snapshot. Warn conditions:

        1. ``watchdog_tripped`` — firmware disabled LOAD because
           panda-side commands stopped arriving.
        2. ``LOAD_status == "error"`` — thermistor read failed. Control
           is disabled by firmware until the sensor recovers.
        3. A sticky trip latch is set (``LOAD_sensor_tripped`` — a
           burst of implausible ADC jumps; ``LOAD_stall_tripped`` — the
           FET was on for a full window with no meaningful temperature
           rise, heater ineffective or sensor stuck; ``LOAD_runaway_
           tripped`` — temperature fell while heating, mis-wired FET/
           sensor, or the absolute safety ceiling was hit). All three
           gate drive until the host acks with ``LOAD_enable=true``.
        4. ``LNA1_status`` / ``LNA2_status`` == ``"error"`` — one of the
           LNA thermistor readouts failed a plausibility check. These
           channels are read-only telemetry (no heater, no trip
           latches, nothing to re-arm), so this is a plain "sensor is
           unhappy" warning rather than a "drive is gated" one.

        A descoped LOAD channel (``installed: false``) never warns for
        LOAD: every LOAD check here is ``.get()``-guarded and
        :meth:`TempCtrlClient.get_status` omits ``LOAD_*`` keys when
        LOAD is uninstalled. LNA1/LNA2 have no ``installed`` concept
        and are always checked when present in ``status``.
        """
        if status.get("watchdog_tripped"):
            self._warn_with_status(
                "Tempctrl firmware watchdog tripped; LOAD disabled."
            )
        if status.get("LOAD_status") == "error":
            self._warn_with_status(
                "Tempctrl LOAD thermistor in error state; firmware has "
                "disabled the channel."
            )
        else:
            for flag, reason in (
                (
                    "LOAD_sensor_tripped",
                    "rate-guard latch (implausible ADC jump burst)",
                ),
                (
                    "LOAD_stall_tripped",
                    "stall (FET on, no measurable temperature rise)",
                ),
                (
                    "LOAD_runaway_tripped",
                    "runaway (temperature moved against the drive, or "
                    "hit the absolute safety ceiling)",
                ),
            ):
                if status.get(flag):
                    self._warn_with_status(
                        f"Tempctrl LOAD {flag} set: {reason}; drive "
                        "gated until acked with LOAD_enable=true."
                    )
        for prefix in ("LNA1", "LNA2"):
            if status.get(f"{prefix}_status") == "error":
                self._warn_with_status(
                    f"Tempctrl {prefix} thermistor in error state "
                    "(plausibility check failed)."
                )
