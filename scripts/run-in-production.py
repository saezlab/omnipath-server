#!/usr/bin/env python

import os
import sys
import signal
import argparse

import psutil

from omnipath_server.loader._legacy import Loader
from omnipath_server.server import _legacy as _server

__all__ = [
    'LICENSE_PW_PATH',
    'PORT',
    'POSTGRES_ADDRESS',
    'PW_PATH',
    'SERVER_PARAM',
    'kill_old',
    'parse_args',
]

#  All settings default to the omnipathdb.org production values but can be
#  overridden from the environment, so the same script drives any deployment
#  (e.g. a containerised Postgres on a host port; see docker-compose.yml).
POSTGRES_ADDRESS = {
    'user': os.environ.get('OMNIPATH_PSQL_USER', 'omnipath'),
    'password': os.environ.get('OMNIPATH_PSQL_PASSWD') or None,
    'host': os.environ.get('OMNIPATH_PSQL_HOST', '/var/run/postgresql'),
    'database': os.environ.get('OMNIPATH_PSQL_DB', 'omnipath'),
}

if _psql_port := os.environ.get('OMNIPATH_PSQL_PORT'):

    POSTGRES_ADDRESS['port'] = int(_psql_port)

PW_PATH = os.path.expanduser('~/OMNIPATH_PSQL_PASSWD')

#  Password for the `license=ignore` option. Without this, the option has no
#  effect.
LICENSE_PW_PATH = os.path.expanduser('~/OMNIPATH_LICENSE_PASSWD')

if os.path.exists(LICENSE_PW_PATH):

    with open(LICENSE_PW_PATH) as fp:

        os.environ.setdefault('OMNIPATH_LICENSE_PASSWORD', fp.read().strip())

PORT = int(os.environ.get('OMNIPATH_SERVER_PORT', 44444))

SERVER_PARAM = {
    'host': os.environ.get('OMNIPATH_SERVER_HOST', '127.0.0.1'),
    'port': PORT,
    'dev': False,
    'single_process': True,
}


def kill_old(port: int) -> bool:
    """
    If an old instance is running, kill it to free the port.
    """

    old_proc = None

    for proc in psutil.process_iter(['pid', 'name', 'net_connections']):

        try:

            for conn in proc.net_connections():

                if conn.laddr.port == port:

                    old_proc = proc
                    break

        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess):

            continue

    if old_proc is not None:

        try:

            os.killpg(os.getpgid(old_proc.pid), signal.SIGTERM)

        except OSError:

            return False

        else:

            return True

    return True


def parse_args() -> argparse.Namespace:

    parser = argparse.ArgumentParser(
        description = 'Run the OmniPath server in production mode.',
    )

    parser.add_argument(
        '--load-db',
        action = 'store_true',
        default = False,
        help = 'Populate the database (default: False)',
    )
    parser.add_argument(
        '--update-licenses',
        action = 'store_true',
        default = False,
        help = (
            'Only reload `licenses.tsv`, rebuild the license filtered tables '
            'and exit. A running server is not interrupted; restart it '
            'afterwards.'
        ),
    )

    return parser.parse_args()


if POSTGRES_ADDRESS['password'] is None:

    if not os.path.exists(PW_PATH):

        raise RuntimeError(
            'No Postgres password: set `OMNIPATH_PSQL_PASSWD` or provide the '
            f'file `{PW_PATH}`.',
        )

    with open(PW_PATH) as fp:

        POSTGRES_ADDRESS['password'] = fp.read().strip()

args = parse_args()
loader_args = False
build_dir = os.environ.get('OMNIPATH_BUILD_DIR', os.path.expanduser('~'))

if args.update_licenses:

    Loader(
        path = build_dir,
        con = POSTGRES_ADDRESS,
        exclude = [t for t in Loader._all_tables if t != 'licenses'],
        wipe = True,
    ).load()

    sys.exit(0)

if args.load_db:

    loader_args = {'path': build_dir, 'wipe': True}

app = _server.create_server(con = POSTGRES_ADDRESS, load_db = loader_args)
app.config.WORKER_START_TIMEOUT = 300


if __name__ == '__main__':

    if not kill_old(port = PORT):

        raise RuntimeError(
            f'Port {PORT} is already in use. And failed to free it.',
        )

    app.run(**SERVER_PARAM)
