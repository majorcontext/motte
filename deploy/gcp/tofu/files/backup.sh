set -euo pipefail
umask 077

field() {
  sed -n "s/.*\"$1\" *: *\"\([^\"]*\)\".*/\1/p" | sed 1q
}

call() {
  token=$(wget -q -O - --header 'Metadata-Flavor: Google' \
    http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token | field access_token)
  wget -q -O - --header "Authorization: Bearer $token" --header 'Content-Type: application/json' "$@"
}

sql="https://sqladmin.googleapis.com/v1/projects/$PROJECT"

export_database() {
  operation=$(call --post-data "{\"exportContext\":{\"fileType\":\"SQL\",\"uri\":\"gs://$EXPORTS/$1\",\"databases\":[\"$DATABASE\"]$2}}" \
    "$sql/instances/$INSTANCE/export" | field name)
  test -n "$operation"
  while :; do
    answer=$(call "$sql/operations/$operation")
    case $(printf '%s' "$answer" | field status) in
      DONE) break ;;
      PENDING | RUNNING) sleep 5 ;;
      *) echo "the export has no known state: $answer" >&2; exit 1 ;;
    esac
  done
  case $answer in
    *'"error"'*) echo "the export failed: $answer" >&2; exit 1 ;;
  esac
}

deleted_repositories() {
  rclone cat "google:$EXPORTS/$1" | gunzip | awk -F '\t' '
    /^COPY public\.repo_deletions / { found = 1; rows = 1; next }
    rows && $0 == "\\." { rows = 0 }
    rows { print $1 }
    END { exit !found }' | sort
}

key=$(call "https://secretmanager.googleapis.com/v1/$KEY_SECRET/versions/latest:access" | field data)
printf '%s' "$key" | base64 -d > /tmp/key
export RCLONE_CONFIG_OUTSIDE_SHARED_CREDENTIALS_FILE=/tmp/key

# The database comes first: a commit that it names then has its objects in the copy.
stamp=$(date -u +%Y%m%dT%H%M%SZ)
export_database "$stamp.sql.gz" ''

rclone copyto "google:$EXPORTS/$stamp.sql.gz" "$OUTSIDE/database/$stamp.sql.gz"
# An object never changes under its name, except a kept commit walk, and an old copy of a walk is as good as a new one.
# So a name that is outside already needs no second copy, and the lock of the outside bucket refuses none.
rclone copy --ignore-existing --fast-list --transfers 16 --stats 1m --stats-one-line --log-level INFO \
  "google:$OBJECTS" "$OUTSIDE/objects"

# The server deletes the objects of a deleted repository at once, so a delete after the export can leave a repository in
# the export without its objects.
export_database "$stamp-deletions.sql.gz" ',"sqlExportOptions":{"tables":["repo_deletions"]}'
deleted_repositories "$stamp.sql.gz" > /tmp/before
deleted_repositories "$stamp-deletions.sql.gz" > /tmp/after
if ! cmp -s /tmp/before /tmp/after; then
  echo "a repository was deleted during the backup, so $stamp is not complete" >&2
  exit 1
fi

# Only a dump with this mark has all of its objects outside.
date -u +%Y%m%dT%H%M%SZ | rclone rcat "$OUTSIDE/complete/$stamp"
echo "backup $stamp is complete"
