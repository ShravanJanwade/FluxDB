#!/usr/bin/env bash
# Data-directory persistence for scale-to-zero hosting.
#
# Azure Container Apps stops the container when nobody is using the app and starts
# a fresh one on the next visit, so the container's own disk is empty every time
# it wakes. The engine keeps working on that fast local disk, and this wrapper
# keeps an archive of the data directory in Azure Blob Storage, in the container
# whose signed URL is PERSIST_URL:
#
#   on start     restore the newest readable archive
#   every 5 min  archive again if anything changed
#   on stop      archive once more after the server has flushed and exited
#
# Archives travel over plain HTTPS: a mounted file share would have to be attached
# before the container could start, with a visitor waiting.
#
# A periodic archive is taken with the server paused (SIGSTOP), so the copy is
# exactly what a crash at that instant would leave on disk, and the engine is
# built to recover from that: the WAL tail is repaired on open, and SSTables and
# the manifest are written to `.pending` files and renamed into place. The pause
# lasts as long as a local `tar` of the directory, well under a second for a
# demo-sized dataset.
#
# The showcase bucket is never archived. The server re-seeds an empty showcase
# on every start, which keeps its incident 90 minutes before "now" instead of
# days in the past.
#
# Without PERSIST_URL the wrapper simply runs the server, so `docker run`,
# Compose and Render behave exactly as before.
set -uo pipefail

if [ -z "${PERSIST_URL:-}" ]; then
  exec "$@"
fi

# https://<account>.blob.core.windows.net/<container>?<signature>. Anyone holding
# it can read and replace the data, so it is not passed on to the server.
container="${PERSIST_URL%%\?*}"
signature="${PERSIST_URL#*\?}"
unset PERSIST_URL

data_dir="${FLUXDB_DATA_DIR:-/app/data}"
interval="${PERSIST_INTERVAL_SECONDS:-300}"
# The platform kills the container 30 seconds after asking it to stop, so the
# server gets half of that to exit and the last archive has the rest.
stop_timeout="${PERSIST_STOP_TIMEOUT_SECONDS:-15}"
archive="fluxdb-data.tar.gz"
scratch="${TMPDIR:-/tmp}/fluxdb-data"
# Engine database of the shared showcase: t{DEMO_PROJECT_ID}_{DEMO_BUCKET}.
showcase="tdemofluxdb99_production"

log() { echo "[persist] $*"; }

# Download a blob. 0: done, 1: there is no such blob, 2: storage did not answer.
# A container that has only just started may not have a network yet, so failures
# are retried for 20 seconds, and a lost DNS query is repeated after one.
fetch() {
  local status
  status="$(RES_OPTIONS='timeout:1 attempts:5' curl --silent --show-error --output "$2" --write-out '%{http_code}' \
    --connect-timeout 5 --max-time 15 --retry 30 --retry-delay 1 --retry-max-time 20 --retry-all-errors \
    "$container/$1?$signature")"
  case "$status" in
    200) return 0 ;;
    404) return 1 ;;
    *) log "could not read $1 from storage (HTTP $status)"; return 2 ;;
  esac
}

# Upload a file. A blob is only replaced once all of it has arrived, so an
# interrupted upload leaves the previous one as it was.
store() {
  local status
  status="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' \
    --connect-timeout 5 --max-time 12 --retry 1 --retry-delay 1 --retry-all-errors \
    --header 'x-ms-version: 2021-12-02' --header 'x-ms-blob-type: BlockBlob' --header 'Expect:' \
    --upload-file "$1" "$container/$2?$signature")"
  [ "$status" = "201" ] || { log "could not write $2 to storage (HTTP $status)"; return 1; }
}

# Copy one blob to another inside the storage account.
duplicate() {
  local status
  status="$(curl --silent --show-error --output /dev/null --write-out '%{http_code}' \
    --connect-timeout 5 --max-time 5 --request PUT --data '' \
    --header 'x-ms-version: 2021-12-02' --header 'x-ms-requires-sync: true' \
    --header "x-ms-copy-source: $container/$1?$signature" "$container/$2?$signature")"
  [ "$status" = "202" ] || log "could not keep $1 as $2 (HTTP $status)"
}

# Off when the stored archive could not be read: this run then starts without it
# and must not replace it.
saving=1
# The archive this run started from, and the name its first save keeps that under.
restored=
keep_as="$archive.prev"
restore() {
  local candidate
  for candidate in "$archive" "$archive.prev"; do
    fetch "$candidate" "$scratch.restore"
    case $? in
      0)
        rm -rf "$data_dir.restoring"
        mkdir -p "$data_dir.restoring"
        if tar -xzf "$scratch.restore" -C "$data_dir.restoring"; then
          rm -rf "$data_dir"
          mv "$data_dir.restoring" "$data_dir"
          restored="$candidate"
          log "restored $(stat -c %s "$scratch.restore") bytes from $candidate"
          break
        fi
        log "skipping unreadable archive $candidate"
        ;;
      2)
        saving=0
        log "starting with an empty data directory; the stored archive is left as it is, and nothing is saved over it"
        break
        ;;
    esac
  done
  rm -rf "$data_dir.restoring" "$scratch.restore"
  mkdir -p "$data_dir"
  if [ -z "$restored" ] && [ "$saving" -eq 1 ]; then
    log "no archive in storage yet; starting with an empty data directory"
  fi
}

# Size and modification time of every file an archive would contain.
fingerprint() {
  find "$data_dir" \( -path "$data_dir/$showcase" -o -name '.deleted-*' \) -prune -o \
    -type f ! -name '.lock' ! -name '*.pending' -printf '%T@ %s %p\n' 2>/dev/null |
    sort | md5sum
}

# Pass "pause" to freeze the running server while its files are copied.
save() {
  local paused=0 copied=0 size
  [ "$saving" -eq 1 ] || return 0
  if [ "${1:-}" = "pause" ] && kill -STOP "$app_pid" 2>/dev/null; then paused=1; fi
  tar -cf "$scratch.tar" -C "$data_dir" \
    --exclude="./$showcase" --exclude='.lock' --exclude='*.pending' --exclude='./.deleted-*' . &&
    copied=1
  if [ "$paused" -eq 1 ]; then kill -CONT "$app_pid" 2>/dev/null; fi
  if [ "$copied" -ne 1 ]; then
    log "archive failed: could not read $data_dir"
    rm -f "$scratch.tar"
    return 1
  fi
  # Compress and upload once the server is running again.
  if ! gzip -f "$scratch.tar"; then
    log "archive failed: could not compress it"
    rm -f "$scratch.tar" "$scratch.tar.gz"
    return 1
  fi
  if [ -n "$restored" ] && [ "$restored" != "$keep_as" ]; then duplicate "$restored" "$keep_as"; fi
  restored=
  size="$(stat -c %s "$scratch.tar.gz")"
  store "$scratch.tar.gz" "$archive" || { rm -f "$scratch.tar.gz"; return 1; }
  rm -f "$scratch.tar.gz"
  log "saved $size bytes to $archive"
}

stopping=0
app_pid=
sleep_pid=
stop_deadline=0
request_stop() {
  stopping=1
  stop_deadline=$((SECONDS + stop_timeout))
  log "stop requested; waiting for the server to flush and exit"
  if [ -n "$app_pid" ]; then kill -TERM "$app_pid" 2>/dev/null; fi
  if [ -n "$sleep_pid" ]; then kill "$sleep_pid" 2>/dev/null; fi
}
trap request_stop TERM INT

# Wait until the server exits, killing it if it outlives a stop request, and
# leave its exit status in $status.
wait_for_server() {
  while kill -0 "$app_pid" 2>/dev/null; do
    if [ "$stopping" -eq 1 ] && [ "$SECONDS" -ge "$stop_deadline" ]; then
      log "server did not exit within ${stop_timeout}s; killing it"
      kill -KILL "$app_pid" 2>/dev/null
    fi
    sleep 0.2
  done
  wait "$app_pid"
  status=$?
}

restore
if [ "$stopping" -eq 1 ]; then exit 0; fi
rm -rf "${data_dir:?}/$showcase"

fallback=0
while :; do
  "$@" &
  app_pid=$!
  started=$SECONDS
  last="$(fingerprint)"
  next_save=$((SECONDS + interval))
  # Short sleeps so a crashed server is noticed within seconds.
  while [ "$stopping" -eq 0 ] && kill -0 "$app_pid" 2>/dev/null; do
    sleep 5 &
    sleep_pid=$!
    wait "$sleep_pid" 2>/dev/null
    sleep_pid=
    [ "$stopping" -eq 0 ] && [ "$SECONDS" -ge "$next_save" ] || continue
    next_save=$((SECONDS + interval))
    current="$(fingerprint)"
    if [ "$current" != "$last" ] && save pause; then
      last="$current"
    fi
  done
  wait_for_server

  # A server that dies within seconds of opening restored data may be unable to
  # read it. Try once with an empty data directory, so a bad archive cannot keep
  # the demo down; the first save then keeps that archive under another name. If
  # an empty start fails as well, the archive was not the problem: give up, with
  # nothing in storage changed.
  early=$((SECONDS - started < 30))
  if [ "$stopping" -eq 0 ] && [ "$status" -ne 0 ] && [ "$early" -eq 1 ]; then
    if [ -n "$restored" ] && [ "$fallback" -eq 0 ]; then
      log "server exited ($status) right after restoring; starting empty, and keeping the archive as $archive.quarantined"
      rm -rf "$data_dir"
      mkdir -p "$data_dir"
      keep_as="$archive.quarantined"
      fallback=1
      continue
    fi
    exit "$status"
  fi
  break
done

# The shutdown flush usually changes something; an untouched directory is
# already in the archive.
if [ "$(fingerprint)" != "$last" ]; then
  save
fi
exit "$status"
