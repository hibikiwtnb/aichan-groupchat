#!/usr/bin/env python3
"""Global start gate: existing work drains, queued work stays queued."""
import argparse
import json
import os
import subprocess
from pathlib import Path


def enabled(state):
    return (state / 'maintenance').exists()


def set_enabled(state, value):
    state.mkdir(parents=True, exist_ok=True)
    flag = state / 'maintenance'
    if value:
        flag.touch()
    else:
        flag.unlink(missing_ok=True)
        (state / 'dispatch-requested').touch()


def event_wake(state, systemctl='systemctl'):
    """Request a dispatcher run now; return the observed state for the caller."""
    if enabled(state):
        return 'waiting_maintenance'
    (state / 'dispatch-requested').touch()
    unit = os.environ.get('AICHAN_WAKE_UNIT')
    if not unit:
        return 'queued_wake_failed'
    try:
        started = subprocess.run([systemctl, '--user', 'start', '--no-block', unit],
                                 capture_output=True, timeout=15)
    except (OSError, subprocess.SubprocessError):
        return 'queued_wake_failed'
    return 'wake_requested' if started.returncode == 0 else 'queued_wake_failed'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=('on', 'off', 'status'))
    parser.add_argument('--state', type=Path,
                        default=Path(os.environ.get('XDG_STATE_HOME', str(Path.home() / '.local/state'))) / 'aichan-groupchat')
    args = parser.parse_args()
    if args.action != 'status':
        set_enabled(args.state, args.action == 'on')
    print(json.dumps({'maintenance': enabled(args.state)}))


if __name__ == '__main__':
    main()
