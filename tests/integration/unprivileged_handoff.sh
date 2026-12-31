#!/bin/sh
# Unprivileged handoff integration test.
#
# Runs inside the tests/integration/Dockerfile image, as root. Sets up two
# throwaway POSIX accounts (writer, archive), records a synthetic store as the
# unprivileged writer, seals it as the archive account with --owner-user archive,
# and verifies the owner, group and access of sealed files and their parent
# directories. Exits non-zero on the first failed assertion.
set -eu

STORE=/srv/rawseal
export PATH=/opt/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }

# --- fresh accounts ---------------------------------------------------------------------------------
for user in writer archive; do
  id -u "$user" >/dev/null 2>&1 && { echo "FAIL: $user already exists" >&2; exit 1; }
done
useradd --system --create-home --home-dir /home/$user --shell /usr/sbin/nologin writer
useradd --system --create-home --home-dir /home/$user --shell /usr/sbin/nologin archive
usermod --append --group archive writer
ok "separate writer and archive accounts created"

# --- store root handed to the archive account -------------------------------------------------------
mkdir -p "$STORE"
chown archive:archive "$STORE"
# Mode 2 (setgid) means everything the writer creates inherits the archive group.
chmod 2770 "$STORE"
# The archive account owns the raw root and its parents; the writer gets only the
# directory access it needs (group write on the store root).
install -d -o archive -g archive -m 2770 "$STORE/raw" "$STORE/state"

# --- record as the unprivileged writer --------------------------------------------------------------
# umask 002 so everything the writer creates inherits the archive group with group write.
runuser -u writer -- sh -c 'umask 002 && exec /opt/venv/bin/python /src/examples/record_feed.py --store "$1"' sh "$STORE" \
  || fail "record_feed.py failed"
ok "writer recorded a synthetic store"

# --- seal and hand off to the archive account ------------------------------------------------------
# The seal runs as root so it can hand the sealed files and their parent directories over to the
# archive account, which is what README/SECURITY describe for an ownership handoff. The recording
# writer stays unprivileged throughout.
/opt/venv/bin/rawseal seal --store "$STORE" --owner-user archive --owner-group archive \
  || fail "rawseal seal failed"
ok "seal completed with --owner-user archive --owner-group archive"

# --- assertions --------------------------------------------------------------------------------------
sealed=$(find "$STORE/raw" -name '*.jsonl.zst' | sort)
[ -n "$sealed" ] || fail "no sealed .jsonl.zst files found under $STORE/raw"
ok "$(echo "$sealed" | wc -l | tr -d ' ') sealed file(s) found"

found_dirs=$(mktemp)
for file in $sealed; do
  day_dir=$(dirname "$file")
  key_dir=$(dirname "$day_dir")
  stream_dir=$(dirname "$key_dir")

  # Sealed .zst and its .seal.json sidecar: owned by the archive account, read-only.
  for target in "$file" "$(dirname "$file")/$(basename "$file" | sed 's/\.jsonl\.zst$/.seal.json/')"; do
    [ -f "$target" ] || fail "missing sealed sidecar or file: $target"
    stat -c '%U:%G %a' "$target" | grep -q '^archive:archive 444$' \
      || fail "$target is not owned by archive:archive with mode 0444"
  done

  # Parent dirs: owner/group archive, mode 01775 (rwx + sticky).
  for dir in "$day_dir" "$key_dir" "$stream_dir"; do
    stat -c '%U:%G %a' "$dir" | grep -q '^archive:archive 1775$' \
      || fail "$dir is not owned by archive:archive with mode 01775"
  done
  echo "$day_dir" >> "$found_dirs"
  echo "$key_dir" >> "$found_dirs"
done
sort -u "$found_dirs" > "$found_dirs.u"
mv "$found_dirs.u" "$found_dirs"

# The store root itself stays owned by the archive account, setgid.
stat -c '%U:%G %a' "$STORE" | grep -q '^archive:archive 2770$' \
  || fail "store root is not owned by archive:archive with mode 02770"
ok "store root is archive:archive 02770"

# Parent directories are shared across the whole run; every unique dir found above is checked above.
# Writer can still read a sealed file (0444 is world-readable)...
sample=$(echo "$sealed" | head -1)
runuser -u writer -- test -r "$sample" \
  || fail "writer cannot read sealed file $sample"
ok "writer can read sealed files"

# ...but cannot rename or unlink a sealed file from its sticky day directory...
for file in $sealed; do
  day_dir=$(dirname "$file")
  name=$(basename "$file")
  target="$day_dir/.writer-moved.zst"
  if runuser -u writer -- mv "$file" "$target" >/dev/null 2>&1; then
    fail "writer was allowed to move a sealed file"
  fi
  if runuser -u writer -- rm -f "$file" >/dev/null 2>&1; then
    fail "writer was allowed to remove a sealed file"
  fi
done
ok "writer cannot move or remove sealed files"

# ...and cannot rename or delete the key/day directories under the sticky root.
for dir in $(cat "$found_dirs"); do
  if runuser -u writer -- mv "$dir" "$dir.writer-moved" >/dev/null 2>&1; then
    fail "writer was allowed to rename a parent directory: $dir"
  fi
done
ok "writer cannot rename handed-off parent directories"

# Writer is not the owner of the sealed files and cannot replace them with its own file.
for file in $sealed; do
  if runuser -u writer -- test -w "$file" >/dev/null 2>&1; then
    fail "writer has write access to sealed file $file"
  fi
done
ok "writer has no write access to sealed files"

echo
echo "unprivileged handoff: all checks passed"
