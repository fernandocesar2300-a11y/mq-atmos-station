#!/usr/bin/env bash
# ∆ DS² · ATMOS · publish_pages.sh
# WHAT:  second publication target for the engine products (the first is FTPS).
#        Copies output/<slug>/{status.json,field.json,*.png} to the gh-pages branch
#        under /<slug>/, plus web/pages/* (status page, icons), CNAME and events.json at the root.
# WHERE: served by GitHub Pages at https://atmos.ds2.run/<slug>/status.json
# HOW:   bash scripts/publish_pages.sh events/mq.yaml [events/terranorte.yaml ...]   (one commit for all)
# NOTES: gh-pages always holds ONE commit (rewritten every cycle, no history growth).
#        Other events' folders already on the branch are preserved.
#        Never fails the engine loop: the caller ignores a non-zero exit.
set -euo pipefail

[ "$#" -ge 1 ] || { echo "usage: publish_pages.sh events/<name>.yaml [...]" >&2; exit 1; }
REMOTE="${PAGES_REMOTE:-origin}"
BRANCH="${PAGES_BRANCH:-gh-pages}"
DOMAIN="${PAGES_DOMAIN:-atmos.ds2.run}"
OUT_ROOT="${ATMOS_OUT:-output}"

# Events with products on disk. One without products is skipped: its folder on gh-pages stays as it was.
SLUGS=()
for EVENT in "$@"; do
  SLUG="$(python -c 'import sys; from atmos.config import load_event; print(load_event(sys.argv[1]).slug)' "$EVENT")" || { echo "pages: cannot read $EVENT" >&2; continue; }
  case "$SLUG" in ""|*[!a-z0-9_-]*) echo "pages: invalid slug '$SLUG'" >&2; continue;; esac
  if [ -f "$OUT_ROOT/$SLUG/status.json" ] || [ -f "$OUT_ROOT/$SLUG/field.json" ]; then SLUGS+=("$SLUG")
  else echo "pages: nothing to publish for $SLUG" >&2; fi
done
[ "${#SLUGS[@]}" -gt 0 ] || { echo "pages: nothing to publish" >&2; exit 1; }

export GIT_AUTHOR_NAME="atmos-engine" GIT_AUTHOR_EMAIL="atmos-engine@users.noreply.github.com"
export GIT_COMMITTER_NAME="$GIT_AUTHOR_NAME" GIT_COMMITTER_EMAIL="$GIT_AUTHOR_EMAIL"

add_file() {   # add_file <local path> <path in branch>
  local blob
  blob="$(git hash-object -w "$1")" || return 1
  git update-index --add --cacheinfo "100644,$blob,$2" || return 1
}

# errexit is off inside a function called as `f || ...`, so every step that matters returns explicitly.
build_and_push() {   # build_and_push <base sha or empty>
  local base="$1" tree commit tmp name SLUG SRC
  if [ -n "$base" ]; then git read-tree "$base" || return 1; else git read-tree --empty || return 1; fi

  # each published event's folder is rebuilt from scratch; events not in this call are left as they are
  for SLUG in "${SLUGS[@]}"; do
    SRC="$OUT_ROOT/$SLUG"
    git rm -r -q --cached --ignore-unmatch -- "$SLUG" >/dev/null || return 1
    for name in status.json field.json banner.png; do
      if [ -f "$SRC/$name" ]; then add_file "$SRC/$name" "$SLUG/$name" || return 1; fi
    done
    for name in "$SRC"/sector_*.png; do
      if [ -f "$name" ]; then add_file "$name" "$SLUG/${name##*/}" || return 1; fi
    done
  done

  # root: status page, custom domain, no Jekyll, list of events present
  tmp="$(mktemp -d)" || return 1
  # every file under web/pages/ goes to the root (status page, favicon, icons)
  while IFS= read -r name; do
    add_file "web/pages/$name" "$name" || return 1
  done < <(cd web/pages && find . -type f | sed 's|^\./||' | sort)
  printf '%s\n' "$DOMAIN" > "$tmp/CNAME" && add_file "$tmp/CNAME" CNAME || return 1
  : > "$tmp/.nojekyll" && add_file "$tmp/.nojekyll" .nojekyll || return 1
  tree="$(git write-tree)" || return 1
  # an event is a top-level folder holding status.json or field.json (icons/ and others are not)
  git ls-tree -r --name-only "$tree" \
    | python -c 'import sys,json; print(json.dumps({"events":sorted({l.split("/")[0] for l in sys.stdin if l.count("/")==1 and l.strip().split("/")[1] in ("status.json","field.json")})}))' > "$tmp/events.json" || return 1
  add_file "$tmp/events.json" events.json || return 1
  tree="$(git write-tree)" || return 1
  rm -rf "$tmp"

  commit="$(git commit-tree "$tree" -m "atmos: ${SLUGS[*]} $(date -u +%Y-%m-%dT%H:%M:%SZ)")" || return 1
  git push -q --force-with-lease="$BRANCH:$base" "$REMOTE" "$commit:refs/heads/$BRANCH" || return 1
  echo "pages: ${SLUGS[*]} -> $BRANCH ($(git rev-parse --short "$commit"))"
}

publish_once() {
  local base="" rc=0
  git ls-remote --exit-code --heads "$REMOTE" "$BRANCH" >/dev/null 2>&1 || rc=$?
  if [ "$rc" -eq 0 ]; then
    git fetch -q --depth=1 "$REMOTE" "$BRANCH" || return 1
    base="$(git rev-parse FETCH_HEAD)" || return 1
  elif [ "$rc" -ne 2 ]; then
    echo "pages: cannot reach $REMOTE" >&2; return 1     # a network error is not "branch missing"
  fi
  # private index: the checkout's own index and working tree are never touched
  local idx; idx="$(mktemp -u)"
  GIT_INDEX_FILE="$idx" build_and_push "$base"; rc=$?
  rm -f "$idx"
  return "$rc"
}

# one retry: another event's loop may have pushed between our fetch and our push
publish_once || { sleep "${PAGES_RETRY_SLEEP:-5}"; publish_once; }
