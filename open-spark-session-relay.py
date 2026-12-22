#!/usr/bin/env python3
"""Start or reuse the relay and open the native Spark Session Relay connection monitor."""
import argparse
import http.client
import importlib.machinery
import importlib.util
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from spark_session_relay.config import BOARD_HOST, BOARD_PORT
from spark_session_relay.desktop_feed import fetch_status, version

HERE = Path(__file__).resolve().parent
BOARD_URL = f'http://{BOARD_HOST}:{BOARD_PORT}/'
BOARD_WAIT_S = 5.0          # a relay that has just started binds its board right after its API
BOARD_STEP_S = 0.25
EXIT_NO_BOARD = 1


def load_cli():
    """The spark-session-relay script owns start-up (systemd-run, scrubbed env, ping); reuse it."""
    loader = importlib.machinery.SourceFileLoader('spark_session_relay_cli', str(HERE / 'spark-session-relay'))
    spec = importlib.util.spec_from_loader('spark_session_relay_cli', loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def _launch(argv):
    subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                     stderr=subprocess.DEVNULL, start_new_session=True)


def _runner(argv, env):
    return subprocess.run(argv, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                          text=True, timeout=20)


def open_monitor():
    # Starting the service alone never needs GTK or a graphical session.
    try:
        from spark_session_relay.desktop import run
    except (ImportError, ValueError) as exc:
        print(f'Spark Session Relay requires GTK 4, libadwaita and PyGObject for the desktop window ({exc}).', file=sys.stderr)
        return EXIT_NO_BOARD
    return run()


def _json(body):
    try:
        return json.loads(body)
    except ValueError:
        return None


def _not_v3(status, body):
    """None when the reply is the Spark Session Relay v3 board's status, else what it is instead."""
    if status != 200:
        return f'HTTP {status}'
    data = _json(body)
    if data is None:
        return 'its reply is not JSON'
    release = version(data)
    if not release:
        return 'its reply has no Spark Session Relay version'
    return None if release.startswith('3.') else f'version {release}'


def board_problem(fetch, sleep, clock):
    """None when port 7789 answers as the Spark Session Relay v3 board, else what is wrong, for the user. Waits a
    little for a board that is not answering yet (the relay may have just started)."""
    deadline = clock() + BOARD_WAIT_S
    while True:
        try:
            status, body = fetch()
            break
        except (OSError, http.client.HTTPException) as error:
            if clock() >= deadline:
                why = getattr(error, 'strerror', None) or str(error) or type(error).__name__
                return (f'Spark Session Relay is running, but nothing answers on {BOARD_URL} ({why}). If another program '
                        f'holds port {BOARD_PORT}, check which service it belongs to. Spark Session Relay tries to open its board '
                        'again every 30 s.')
            sleep(BOARD_STEP_S)
    what = _not_v3(status, body)
    if what is None:
        return None
    if status == 503 and _json(body) == {'error': 'status unavailable'}:      # the v3 board's own error
        return (f'The Spark Session Relay board answers on port {BOARD_PORT} but cannot read the relay\'s status right now '
                '(see relayd.log in ~/.local/state/spark-session-relay/logs). The monitor was not opened.')
    return (f'Port {BOARD_PORT} is answered by something that is not the Spark Session Relay v3 board ({what}), '
            'Check which service owns the port. Spark Session Relay tries again within 30 s. '
            'The monitor was not opened.')


def main(argv=None, *, cli=None, open_app=open_monitor, launch=_launch, out=sys.stdout, env=None,
         fetch_status=fetch_status, sleep=time.sleep, clock=time.monotonic):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--no-window', '--no-browser', action='store_true', help='start/check Spark Session Relay only')
    parser.add_argument('--with-codex', action='store_true', help='also open the official Codex (ChatGPT) app')
    args = parser.parse_args(argv)
    cli = cli or load_cli()
    env = dict(os.environ) if env is None else env
    if args.with_codex:
        launch(['/usr/bin/chatgpt'])
    path = cli.api_socket(env)
    if not cli.ping(path):
        failure = cli.autostart(path, env, _runner, sleep, clock)
        if failure:
            print(failure['text'], file=out)
            return failure['exit']
    if args.no_window:
        return 0
    problem = board_problem(fetch_status, sleep, clock)      # never show the user whatever holds 7789
    if problem:
        print(problem, file=out)
        return EXIT_NO_BOARD
    return open_app()


if __name__ == '__main__':
    result = main()
    if result and not sys.stdout.isatty() and not {'--no-window', '--no-browser'}.intersection(sys.argv):
        try:
            _launch(['/usr/bin/notify-send', '-a', 'Spark Session Relay', 'Spark Session Relay could not open',
                     'The local connection monitor is unavailable.'])
        except OSError:
            pass
    sys.exit(result)
