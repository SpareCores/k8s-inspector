#!/usr/bin/env bash
# Deploys web/ to the site bucket, invalidates the CDN cache and runs the post-deploy test. Used by CI.
# Needs AWS credentials (the deploy role) and: SITE_BUCKET, SITE_DISTRIBUTION_ID, SITE_URL.
#
# The collector owns data/status.json: it is excluded from every sync, so --delete never touches it. Content types
# are set per file type, never guessed, and a file of any other type fails the deploy.
set -euo pipefail
cd "$(dirname "$0")"
: "${SITE_BUCKET:?}" "${SITE_DISTRIBUTION_ID:?}" "${SITE_URL:?}"

PAGE_CACHE="public, max-age=300"
ASSET_CACHE="public, max-age=86400"
# pattern|content type|cache control, in upload order: assets first, then css and js, then html last, so a page that
# goes live never points at a file that is not there yet.
TYPES=(
  "assets/*.png|image/png|$ASSET_CACHE"
  "assets/*.svg|image/svg+xml|$ASSET_CACHE"
  "assets/*.woff2|font/woff2|$ASSET_CACHE"
  "assets/*.txt|text/plain; charset=utf-8|$ASSET_CACHE"  # font licenses
  "*.css|text/css; charset=utf-8|$PAGE_CACHE"
  "*.js|text/javascript; charset=utf-8|$PAGE_CACHE"
  "*.html|text/html; charset=utf-8|$PAGE_CACHE"
)

# Only regular files and directories: a symlink could point at a file outside web/.
if [[ -n $(cd web && find . ! -type d ! -type f) ]]; then
  echo "web/ may hold only regular files and directories (no symlinks)" >&2
  exit 1
fi

# Every file must match exactly one type, or it would be uploaded with a guessed Content-Type.
while IFS= read -r file; do
  hits=0
  for t in "${TYPES[@]}"; do
    # shellcheck disable=SC2053
    [[ $file == ${t%%|*} ]] && hits=$((hits + 1))
  done
  [[ $hits -eq 1 ]] || { echo "no unique content type for web/$file" >&2; exit 1; }
done < <(cd web && find . -type f | sed 's|^\./||')

# The upload passes never delete, so a failure part-way leaves the old site complete, never a half-deleted one.
for t in "${TYPES[@]}"; do
  IFS='|' read -r pattern ctype cache <<<"$t"
  aws s3 sync web "s3://$SITE_BUCKET" --no-follow-symlinks --exclude "*" --include "$pattern" --exclude "data/*" \
    --content-type "$ctype" --cache-control "$cache"
done
# Last: delete what is no longer in web/. Everything is uploaded already, so this pass finds nothing to upload.
aws s3 sync web "s3://$SITE_BUCKET" --no-follow-symlinks --delete --exclude "data/*"

invalidation=$(aws cloudfront create-invalidation --distribution-id "$SITE_DISTRIBUTION_ID" --paths "/*" --query Invalidation.Id --output text)
aws cloudfront wait invalidation-completed --distribution-id "$SITE_DISTRIBUTION_ID" --id "$invalidation"
python3 -I tests/post_deploy.py "$SITE_URL"
