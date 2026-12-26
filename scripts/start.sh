#!/usr/bin/env bash
set -Eeuo pipefail

APP_ROOT="${APP_ROOT:-/data/gtron}"
REPO_DIR="${REPO_DIR:-$APP_ROOT/go-tron}"
SERVICE_NAME="${SERVICE_NAME:-gtron.service}"
BRANCH="${BRANCH:-master}"
LOCK_FILE="${LOCK_FILE:-$APP_ROOT/start.lock}"
LOG_FILE="${LOG_FILE:-$APP_ROOT/start.log}"
SERVICE_STATE_KEY="${SERVICE_NAME%.service}"
if [[ "$SERVICE_NAME" == "gtron.service" ]]; then
  DEFAULT_STATE_FILE="$APP_ROOT/deployed-$BRANCH.rev"
  DEFAULT_HEALTH_URL="http://127.0.0.1:8090/wallet/getnowblock"
elif [[ "$SERVICE_STATE_KEY" == *nile* ]]; then
  DEFAULT_STATE_FILE="$APP_ROOT/deployed-${SERVICE_STATE_KEY}-$BRANCH.rev"
  DEFAULT_HEALTH_URL="http://127.0.0.1:8091/wallet/getnowblock"
else
  DEFAULT_STATE_FILE="$APP_ROOT/deployed-${SERVICE_STATE_KEY}-$BRANCH.rev"
  DEFAULT_HEALTH_URL="http://127.0.0.1:8090/wallet/getnowblock"
fi
STATE_FILE="${STATE_FILE:-$DEFAULT_STATE_FILE}"
RELEASE_DIR="${RELEASE_DIR:-$APP_ROOT/releases}"
HEALTH_URL="${HEALTH_URL:-$DEFAULT_HEALTH_URL}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-180}"
STAGING_HEALTH_TIMEOUT_SEC="${STAGING_HEALTH_TIMEOUT_SEC:-43200}"
CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-1}"
MAINNET_RELEASE_HELPER="/usr/local/libexec/gtron-mainnet-release.py"
MAINNET_STAGING_GUARD="/usr/local/libexec/gtron-history-staging-guard.py"
MAINNET_STAGING_REQUIRED="$APP_ROOT/main/HISTORY_STAGING_READER_REQUIRED.json"
release_health_arg=()

log() {
  printf '[%s] %s\n' "$(date '+%Y-%m-%d %H:%M:%S')" "$*"
}

die() {
  log "ERROR: $*"
  exit 1
}

need_cmd() {
  command -v "$1" >/dev/null 2>&1 ||
    die "missing required command: $1"
}

service_active() {
  sudo systemctl is-active --quiet "$SERVICE_NAME"
}

wallet_healthy() {
  curl --fail --silent --show-error --max-time 5 "$HEALTH_URL" \
    >/dev/null 2>&1
}

wait_healthy() {
  local deadline=$((SECONDS + HEALTH_TIMEOUT))
  local started=$SECONDS next_progress=$((SECONDS + 60)) pinned_pid="" state pid props

  while ((SECONDS < deadline)); do
    props="$(sudo systemctl show "$SERVICE_NAME" --property=ActiveState --property=MainPID --no-pager)" || return 1
    state="$(sed -n 's/^ActiveState=//p' <<<"$props")"
    pid="$(sed -n 's/^MainPID=//p' <<<"$props")"
    if [[ "$state" == failed || "$state" == inactive || "$state" == deactivating ]]; then
      log "$SERVICE_NAME exited during startup verification: $state"
      return 1
    fi
    if [[ "$pid" =~ ^[1-9][0-9]*$ ]]; then
      if [[ -n "$pinned_pid" && "$pid" != "$pinned_pid" ]]; then
        log "$SERVICE_NAME PID changed during startup verification: $pinned_pid -> $pid"
        return 1
      fi
      pinned_pid="$pid"
    elif [[ -n "$pinned_pid" ]]; then
      log "$SERVICE_NAME lost PID $pinned_pid during startup verification"
      return 1
    fi
    if service_active && wallet_healthy; then
      return 0
    fi
    if ((SECONDS >= next_progress)); then
      log "waiting for $SERVICE_NAME Wallet API: elapsed=$((SECONDS - started))s pid=${pinned_pid:-none} state=${state:-unknown}"
      next_progress=$((SECONDS + 60))
    fi
    sleep 2
  done

  return 1
}

show_failure_context() {
  sudo systemctl --no-pager --full status "$SERVICE_NAME" || true
  sudo journalctl -u "$SERVICE_NAME" -n 100 --no-pager || true
}

for cmd in git go make cargo cc curl sudo systemctl flock install mktemp; do
  need_cmd "$cmd"
done

case "$HEALTH_TIMEOUT" in
  ''|*[!0-9]*) die "HEALTH_TIMEOUT must be a positive integer" ;;
esac
((HEALTH_TIMEOUT > 0)) || die "HEALTH_TIMEOUT must be greater than zero"

mkdir -p "$APP_ROOT" "$RELEASE_DIR"
exec > >(tee -a "$LOG_FILE") 2>&1

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  log "another deploy is already running; skipping"
  exit 0
fi

if [[ "$SERVICE_NAME" == "gtron.service" ]]; then
  # This check runs before fetch, build, the unhealthy-service restart path,
  # and publication through the root-owned helper. A prepared but unmigrated
  # source is pinned to its old reader even if the timer fires unexpectedly.
  staging_guard_status=0
  sudo -n /usr/bin/python3 "$MAINNET_STAGING_GUARD" check-deploy || staging_guard_status=$?
  case "$staging_guard_status" in
    0) ;;
    3) log "history-staging stop intent: skipping mainnet deployment"; exit 0 ;;
    *) die "history-staging deployment fence denied mainnet deployment (status $staging_guard_status)" ;;
  esac
  if [[ -f "$MAINNET_STAGING_REQUIRED" ]]; then
    HEALTH_TIMEOUT="$(sudo -n /usr/bin/python3 "$MAINNET_RELEASE_HELPER" staging-timeout \
      --staging-health-timeout-sec "$STAGING_HEALTH_TIMEOUT_SEC")" ||
      die "staging health timeout or effective deploy unit timeout is invalid"
    log "staging startup health timeout: ${HEALTH_TIMEOUT}s"
    release_health_arg=(--staging-health-timeout-sec "$HEALTH_TIMEOUT")
  fi
fi

[[ -d "$REPO_DIR/.git" ]] ||
  die "repo not found: $REPO_DIR"

cd "$REPO_DIR"

if [[ -n "$(git status --porcelain --untracked-files=no --ignore-submodules=dirty)" ]]; then
  log "tracked local changes found; refusing to deploy"
  git status --short
  exit 1
fi

log "checking origin/$BRANCH"
remote_ref="refs/remotes/origin/$BRANCH"
# Older Git releases only update FETCH_HEAD for `git fetch origin <branch>`;
# they leave origin/<branch> stale. Fetch into the remote-tracking ref
# explicitly so revision comparison and the later fast-forward use the commit
# that was actually advertised by the remote on every supported server.
git fetch --prune --tags --recurse-submodules origin \
  "+refs/heads/$BRANCH:$remote_ref"

remote_rev="$(git rev-parse "$remote_ref")"
deployed_rev=""
if [[ -f "$STATE_FILE" ]]; then
  deployed_rev="$(tr -d '[:space:]' <"$STATE_FILE")"
fi

log "remote revision:   $remote_rev"
log "deployed revision: ${deployed_rev:-unknown}"

if [[ "$SERVICE_NAME" == "gtron.service" ]]; then
  [[ "$BRANCH" == "master" ]] || die "mainnet deployment requires master"
  # The on-disk revision may be stale after an independently verified release.
  # Match the root-owned guard/marker and the running executable before
  # recording it; this path does not restart an already healthy mainnet.
  if sudo -n /usr/bin/python3 "$MAINNET_RELEASE_HELPER" verify --source "$remote_rev"; then
    state_tmp="$STATE_FILE.tmp.$$"
    printf '%s\n' "$remote_rev" >"$state_tmp"
    mv -f "$state_tmp" "$STATE_FILE"
    log "$SERVICE_NAME already runs verified $remote_rev"
    exit 0
  else
    verify_status=$?
    case "$verify_status" in
      3) log "running source differs; building $remote_rev" ;;
      4)
        log "verified source is unhealthy; restarting guarded service"
        sudo systemctl restart "$SERVICE_NAME"
        if wait_healthy && sudo -n /usr/bin/python3 "$MAINNET_RELEASE_HELPER" verify --source "$remote_rev"; then
          state_tmp="$STATE_FILE.tmp.$$"
          printf '%s\n' "$remote_rev" >"$state_tmp"
          mv -f "$state_tmp" "$STATE_FILE"
          log "$SERVICE_NAME recovered verified $remote_rev"
          exit 0
        fi
        show_failure_context
        die "$SERVICE_NAME did not recover verified $remote_rev"
        ;;
      *) die "mainnet release verification failed (status $verify_status)" ;;
    esac
  fi
fi

if [[ "$SERVICE_NAME" != "gtron.service" && "$remote_rev" == "$deployed_rev" ]]; then
  if service_active && wallet_healthy; then
    log "$SERVICE_NAME is already up to date and healthy"
    exit 0
  fi

  log "$SERVICE_NAME is up to date but unhealthy; restarting"
  sudo systemctl restart "$SERVICE_NAME"
  if wait_healthy; then
    log "$SERVICE_NAME recovered and is healthy"
    exit 0
  fi

  show_failure_context
  die "$SERVICE_NAME did not become healthy after restart"
fi

current_branch="$(git symbolic-ref --short HEAD)"
if [[ "$current_branch" != "$BRANCH" ]]; then
  log "switching branch: $current_branch -> $BRANCH"
  git checkout "$BRANCH"
fi

log "fast-forwarding source to $remote_rev"
git merge --ff-only "$remote_rev"
built_rev="$(git rev-parse HEAD)"
git submodule sync --recursive
git submodule update --init --recursive

export CARGO_BUILD_JOBS

log "building librustzcash with CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS"
make zksnark-deps

mkdir -p "$REPO_DIR/build/bin"
deploy_build_dir="$(mktemp -d "$REPO_DIR/build/deploy.XXXXXX")"
binary_path="$REPO_DIR/build/bin/gtron"
new_release="$RELEASE_DIR/gtron.$built_rev"
previous_release=""

cleanup() {
  if [[ -n "${deploy_build_dir:-}" && -d "$deploy_build_dir" ]]; then
    rm -rf -- "$deploy_build_dir"
  fi
  rm -f -- "$binary_path.new" "$binary_path.rollback"
}
trap cleanup EXIT

log "building Sapling-enabled gtron"
make GOBIN="$deploy_build_dir" gtron-sapling

[[ -x "$deploy_build_dir/gtron" ]] ||
  die "binary missing: $deploy_build_dir/gtron"

if [[ "$SERVICE_NAME" == "gtron.service" ]]; then
  need_cmd sha256sum
  candidate_sha="$(sha256sum "$deploy_build_dir/gtron")"
  candidate_sha="${candidate_sha%% *}"
  log "publishing root-owned mainnet release for $remote_rev"
  # Bash before 4.4 treats an empty array as unset under nounset. The guarded
  # expansion emits zero optional arguments, or the original quoted elements.
  sudo -n /usr/bin/python3 "$MAINNET_RELEASE_HELPER" deploy \
    --source "$remote_rev" --candidate "$deploy_build_dir/gtron" --sha256 "$candidate_sha" \
    ${release_health_arg[@]+"${release_health_arg[@]}"}
  # The helper returns only after the effective systemd command, configured
  # reader guards, process executable SHA, and Wallet API have been verified.
  state_tmp="$STATE_FILE.tmp.$$"
  printf '%s\n' "$remote_rev" >"$state_tmp"
  mv -f "$state_tmp" "$STATE_FILE"
  log "successfully deployed root-owned mainnet release $remote_rev"
  exit 0
fi

# Preserve the exact currently installed binary. The source tree may already
# point at origin/master after an earlier failed deployment, so git HEAD is not
# a reliable rollback identifier.
if [[ -x "$binary_path" ]]; then
  if [[ -n "$deployed_rev" ]]; then
    previous_release="$RELEASE_DIR/gtron.$deployed_rev"
  else
    previous_release="$RELEASE_DIR/gtron.bootstrap.$(date '+%Y%m%d%H%M%S')"
  fi

  install -m 0755 "$binary_path" "$previous_release"
fi

log "saving release: $new_release"
install -m 0755 "$deploy_build_dir/gtron" "$new_release"

log "installing binary"
install -m 0755 "$new_release" "$binary_path.new"
mv -f "$binary_path.new" "$binary_path"

deployment_failed=0
log "restarting $SERVICE_NAME"
if ! sudo systemctl restart "$SERVICE_NAME"; then
  deployment_failed=1
elif ! wait_healthy; then
  deployment_failed=1
fi

if ((deployment_failed != 0)); then
  log "deployment health check failed"
  show_failure_context

  if [[ -n "$previous_release" && -x "$previous_release" ]]; then
    log "rolling back binary to: $previous_release"
    install -m 0755 "$previous_release" "$binary_path.rollback"
    mv -f "$binary_path.rollback" "$binary_path"

    if sudo systemctl restart "$SERVICE_NAME" && wait_healthy; then
      log "rollback succeeded; previous deployment remains active"
    else
      log "ERROR: rollback did not restore a healthy service"
      show_failure_context
    fi
  else
    log "ERROR: no previous binary is available for rollback"
  fi

  exit 1
fi

state_tmp="$STATE_FILE.tmp.$$"
printf '%s\n' "$built_rev" >"$state_tmp"
mv -f "$state_tmp" "$STATE_FILE"

log "successfully deployed $built_rev"
log "$SERVICE_NAME is active and Wallet API is healthy"
sudo systemctl --no-pager --full status "$SERVICE_NAME" | sed -n '1,16p'

# Keep the five newest release binaries. The current and immediately previous
# releases are among the newest after a successful deployment.
ls -1t "$RELEASE_DIR"/gtron.* 2>/dev/null |
  tail -n +6 |
  xargs -r rm -f --
