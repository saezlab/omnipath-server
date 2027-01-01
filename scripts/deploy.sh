#!/bin/bash
#
# Update the production server to the head of the `deploy` branch.
#
# The `deploy` GitHub workflow runs this script on the server, as the user of
# the service, at each push to the `deploy` branch. The steps:
#
#   1. Update the checkout: fast-forward only, local files are not touched.
#   2. Install the dependencies, if they changed.
#   3. Rebuild the license filtered tables, if their definition changed.
#      This takes about 10 minutes, the old version serves meanwhile.
#   4. Stop the server process; systemd (`Restart=always`) starts the new
#      version. This way no root privileges are needed.
#   5. Wait until the new process answers.
#
# The license data is not updated from the repository. To change it, edit
# `~/licenses.tsv` and run `scripts/run-in-production.py --update-licenses`.
# The proxy cache is not cleared either: if the responses change, delete the
# outdated records. Clearing all at once overloads the server.
#

set -euo pipefail

BRANCH=deploy
PKG_DIR="$HOME/omnipath-server-git"
SERVICE=omnipath-legacy
URL=http://127.0.0.1:44444/about
# the last version that was deployed successfully
DEPLOYED="$HOME/.omnipath-server-deployed"
STOP_TIMEOUT=90
START_TIMEOUT=600


main_pid() {

    systemctl show --property MainPID --value "$SERVICE"

}


# True if any of the paths is different between the two versions. An unknown old
# version counts as different.
changed() {

    ! git diff --quiet "$OLD" "$NEW" -- "$@" 2>/dev/null

}


restart() {

    local pid deadline new_pid

    pid="$(main_pid)"

    if [ "$pid" = 0 ]; then

        echo "ERROR: $SERVICE is not running, start it by systemctl." >&2
        return 1

    fi

    echo "Stopping process $pid."
    kill -TERM "$pid"
    deadline=$((SECONDS + STOP_TIMEOUT))

    while kill -0 "$pid" 2>/dev/null; do

        if [ "$SECONDS" -ge "$deadline" ]; then

            echo "Still running after $STOP_TIMEOUT s, killing it."
            kill -KILL "$pid" || true
            break

        fi

        sleep 1

    done

    deadline=$((SECONDS + START_TIMEOUT))

    while [ "$SECONDS" -lt "$deadline" ]; do

        new_pid="$(main_pid)"

        if
            [ "$new_pid" != 0 ] && [ "$new_pid" != "$pid" ] &&
            curl -sf -m 5 -o /dev/null "$URL"
        then

            echo "Process $new_pid is up."
            return 0

        fi

        sleep 2

    done

    echo "ERROR: no answer from $URL in $START_TIMEOUT s." >&2
    return 1

}


main() {

    local python

    exec 9> "$HOME/.omnipath-server-deploy.lock"
    flock -n 9 || { echo 'ERROR: another deployment is running.' >&2; exit 1; }

    cd "$PKG_DIR"
    # after a failed deployment the checkout is already on the new version, but
    # the steps below still have to be done
    OLD="$(cat "$DEPLOYED" 2>/dev/null || git rev-parse HEAD)"
    git fetch --quiet origin "$BRANCH"
    NEW="$(git rev-parse FETCH_HEAD)"
    git checkout --quiet "$BRANCH"
    git merge --quiet --ff-only "$NEW"
    echo "Updated from ${OLD:0:7} to ${NEW:0:7}."

    if changed pyproject.toml poetry.lock; then

        poetry install --no-interaction

    fi

    if changed omnipath_server/loader/_license.py omnipath_server/loader/_license.sql; then

        python="$(poetry env info --path)/bin/python"
        PYTHONPATH="$PKG_DIR" "$python" scripts/run-in-production.py --update-licenses

    fi

    restart
    echo "$NEW" > "$DEPLOYED"

}


# The script comes on the standard input: the commands must not read that.
main < /dev/null
