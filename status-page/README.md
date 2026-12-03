# Benchmark status page

A public, read-only page (https://benchmark-status.sparecores.net) that shows what the benchmark cluster is running
now and what it has benchmarked so far: running and queued runs, finished runs per day, coverage by cloud, each
cloud's server provisioning over the last 30 days (start times, spot wait, spot availability, interruptions, capacity
refusals), a timeline of every benchmark server of the last 7 days, new server types and the latest runs. [DESIGN.md](DESIGN.md) has the page contents, the output allowlist, the hardening and the
threat model.

## Data flow

```
Kubernetes API (BenchmarkRuns, offered-type ConfigMaps) ─┐
sc-inspector-data (public git) ──────────────────────────┼─► collector ──PutObject──► s3://<site bucket>/data/status.json
Keeper vendor names ─────────────────────────────────────┘   (every 60 s)                         │
                                                                                                  ▼
web/ ──CI: deploy.sh──► s3://<site bucket>/  ◄── CloudFront ◄── browser (fetches data/status.json)
```

- `collector.py`: one standard-library Python file plus the `git` binary. It builds one sanitized JSON document (every
  field is allowlisted and pattern-checked) and uploads it with a SigV4-signed PUT, using the Pod's IAM role through
  the cluster's OIDC provider. It reads `SITE_DATA_URL` (the object URL), `AWS_REGION`, `AWS_ROLE_ARN`,
  `AWS_WEB_IDENTITY_TOKEN_FILE`, and optionally `VENDORS` and `KEEPER_BASE`.
- `Dockerfile`: Alpine, Python and git, non-root (`USER 10001`), writes only under `/scratch`, so the root filesystem
  can be read-only. Published as `ghcr.io/sparecores/benchmark-status-collector:main` (amd64 and arm64).
- `web/`: the static page (`index.html`, `app.js`, `timeline.js`, `style.css`, `404.html`, `assets/`, which holds the fonts). No inline code. Images load from sparecores.com (Keeper's vendor `logo` field); fonts are in the site.
- The infrastructure (bucket, CloudFront, IAM roles, the collector's app definition) is in sc-infra.

## Local preview

With the sample document (a copy of real sanitized output):

```sh
python3 serve_preview.py 8088      # http://127.0.0.1:8088, with the response headers CloudFront adds
```

The page fetches `data/status.json`; the preview server answers that path with the sample (or `STATUS_FILE`). It moves the
sample's timeline forward so that it ends now, since the page draws the timeline relative to the current time. The
finished servers of the sample come from real run records; its live rows are hand-made (plausible, not real).

With your own data, from `kubectl get -o json` dumps (`br.json` for the BenchmarkRuns and `offered-<vendor>.json` for
each offered-type ConfigMap's `types.json.gz` content), writing the document locally instead of to S3:

```sh
python3 collector.py --dump-dir DUMPS --out data/status.json --workdir WORKDIR --interval 0
STATUS_FILE=data/status.json python3 serve_preview.py 8088
```

The same works in the image: `docker run --rm -v DUMPS:/dump:ro -v OUT:/scratch <image> --out /scratch/status.json
--dump-dir /dump --interval 0`.

## Tests

From this directory, with the standard library only (the results-repo test needs `git`):

```sh
python3 -I -m unittest discover -s tests -v
```

They cover the sanitizers against poisoned input, the output allowlist, the size cap, the provisioning statistics
(percentiles, missing timestamps, on-demand-only clouds, the spot-type and capacity-launch rules), the timeline (finished
and live servers, the 7-day cutoff, fallbacks, dedup, invalid values, the cap), the
worst-case document size, the results-repo reader (against a local repository), and the S3 URL check. `tests/sigv4_vs_botocore.py` compares the SigV4 signer with botocore's; run
it in a throwaway virtualenv with `botocore` installed (the command is in the file). botocore is never in the image.
CI (`.github/workflows/status-page.yml`) runs all of it, and builds the image on pull requests.

## Deploy

- The collector image is built and pushed on every push to `main` and rebuilt without the layer cache every week;
  sc-infra pins its digest.
- The site is deployed by the `deploy-site` job on a push to `main` or a manual run of the workflow on `main`, in the
  GitHub environment `benchmark-status`, with the
  environment variables `AWS_ROLE_ARN`, `AWS_REGION`, `SITE_BUCKET`, `SITE_DISTRIBUTION_ID` and `SITE_URL`. While
  `AWS_ROLE_ARN` is unset, the job's steps are skipped.
- `deploy.sh` syncs `web/` to the bucket with explicit content types and cache lifetimes (300 s for the page, JS and
  CSS; one day for `assets/`), never touching `data/`, in the order assets, CSS and JS, HTML, then deletes what is gone
  from `web/` and refuses symlinks. It invalidates the CDN, waits for the invalidation, then runs
  `python3 tests/post_deploy.py $SITE_URL`, which checks the security headers on every known path, a missing path, a
  query string and a POST, and that `/data/status.json` is JSON with the sandbox CSP and a short cache lifetime.
