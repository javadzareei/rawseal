#!/bin/sh
# Unprivileged handoff integration test.
#
# Runs inside the tests/integration/Dockerfile image, as root. Sets up two
# throwaway POSIX accounts (writer, archive), records a synthetic store as the
# unprivileged writer, seals it as root with --owner-user archive, and verifies
# the owner, group and access of sealed files and their parent directories.
# Exits non-zero on the first failed assertion.
set -eu

STORE=/srv/rawseal
export PATH=/opt/venv/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin

fail() { echo "FAIL: $*" >&2; exit 1; }
ok() { echo "ok: $*"; }

# Runs a command as the writer and requires the kernel to refuse it with EPERM, which is what the
# sticky bit returns. Any other failure, such as a missing path, fails the test.
refused() {
  what=$1
  shift
  if err=$(LC_ALL=C runuser -u writer -- "$@" 2>&1); then
    fail "writer was allowed to $what"
  fi
  case $err in
    *"Operation not permitted"*) ;;
    *) fail "wrong reason for refusing to $what: $err" ;;
  esac
}

# --- fresh accounts ---------------------------------------------------------------------------------
for user in writer archive; do
  id -u "$user" >/dev/null 2>&1 && { echo "FAIL: $user already exists" >&2; exit 1; }
done
useradd --system --create-home --home-dir /home/writer --shell /usr/sbin/nologin writer
useradd --system --create-home --home-dir /home/archive --shell /usr/sbin/nologin archive
usermod --append --groups archive writer
ok "separate writer and archive accounts created"

# --- store root handed to the archive account -------------------------------------------------------
# Setgid: everything the writer creates inherits the archive group. Sticky: the writer can add
# entries through the group, but cannot rename or remove the ones the archive account owns.
install -d -o archive -g archive -m 3770 "$STORE"
# The archive account owns the raw root and its parents; the writer gets only the
# directory access it needs. raw/ is sticky too, or the writer could rename whole stream directories.
install -d -o archive -g archive -m 3770 "$STORE/raw"
install -d -o archive -g archive -m 2770 "$STORE/state"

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
  echo "$stream_dir" >> "$found_dirs"
done
sort -u "$found_dirs" > "$found_dirs.u"
mv "$found_dirs.u" "$found_dirs"

# The store and raw roots stay owned by the archive account, setgid and sticky.
for dir in "$STORE" "$STORE/raw"; do
  stat -c '%U:%G %a' "$dir" | grep -q '^archive:archive 3770$' \
    || fail "$dir is not owned by archive:archive with mode 03770"
done
ok "store and raw roots are archive:archive 03770"

# The writer can list and enter every directory, so the refusals below come from ownership and the
# sticky bit, not from a directory it cannot reach.
for dir in "$STORE" "$STORE/raw" $(cat "$found_dirs"); do
  runuser -u writer -- sh -c 'cd "$1" && ls' sh "$dir" >/dev/null \
    || fail "writer cannot list $dir"
done
ok "writer can list the store directories"

# Parent directories are shared across the whole run; every unique dir found above is checked above.
# Writer can still read a sealed file (0444 is world-readable)...
sample=$(echo "$sealed" | head -1)
runuser -u writer -- test -r "$sample" \
  || fail "writer cannot read sealed file $sample"
ok "writer can read sealed files"

# ...but cannot rename or unlink a sealed file from its sticky day directory...
for file in $sealed; do
  day_dir=$(dirname "$file")
  target="$day_dir/.writer-moved.zst"
  refused "move a sealed file: $file" mv "$file" "$target"
  refused "remove a sealed file: $file" rm -f "$file"
  [ -f "$file" ] && [ ! -e "$target" ] || fail "sealed file changed after a refused move or remove: $file"
done
ok "writer cannot move or remove sealed files"

# ...and cannot rename the raw root or the stream, key and day directories below it.
for dir in "$STORE/raw" $(cat "$found_dirs"); do
  refused "rename a parent directory: $dir" mv "$dir" "$dir.writer-moved"
  [ -d "$dir" ] && [ ! -e "$dir.writer-moved" ] || fail "parent directory changed after a refused rename: $dir"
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
