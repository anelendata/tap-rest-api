## History

### 0.2.25 (unreleased)
- feature: `{tie_datetime_next}` in `tie_urls`, one second after the tie value, for APIs
  whose end bound is exclusive (`end_datetime={tie_datetime_next}`).
- fix: a tie URL that returns fewer records on its first pass than the full cursor page
  found at the tie value now raises. With an exclusive end bound at `{tie_datetime}`,
  0.2.24 read nothing, finished the tie after two empty passes and moved the cursor one
  second on, losing the tied records past the first cursor page without an error.
- feature: a stuck stream fails the run. When a read is cut short (`global_timeout` or
  `max_page`) and the bookmark is still where the run started, the tap writes the state
  and raises, so the run exits non-zero. Covers cursor, page, offset and token paging,
  and windowed streams (no window fully drained). A read that reaches the end of the data
  never fails this way.

### 0.2.24 (2026-11-19)
- feature: cursor paging reads a bookmark value shared by more records than fit on a
  page. Tap 0.2.23 raised there, and the next run raised again at the same value. With
  `tie_urls` set for the stream, the tap reads that value through the tie URL instead
  (`{tie_datetime}` and `{tie_page}`; the URL returns only records at that value, in a
  fixed order such as by id), repeats the read until a pass finds nothing new, and then
  moves the cursor one second on. Without `tie_urls` it raises as before. A timeout
  during the tie read leaves the cursor at the tie value. New option `tie_max_passes`
  (default 3).

### 0.2.23 (2026-11-06)
- feature: cursor paging on a datetime bookmark (#45). With `{last_update}` in the URL
  in place of the start bound and a fixed page (`...start_datetime={last_update}&page=1`),
  each request starts at the last record written, so records moving during the read
  can't be skipped. Records already written at the cursor value are not written again,
  and a full page that can't move the cursor raises instead of repeating the request.
  Page, offset and token paging are unchanged, except that exact duplicates of records
  already written at the current bookmark value in the run are skipped.
- python: drop Python 3.9 (end of life; GitHub's latest Ubuntu runners no longer provide it).
  Requires Python 3.10 or newer; CI tests 3.10-3.12 on the latest Ubuntu, like handoff.

### 0.2.22 (2026-10-23)
- fix: token pagination exited 0 on an incomplete extraction. A later page that still
  fails after the retries, or a repeated next page token, now raises, so the process
  exits non-zero (records already fetched are still written). Offset/page paging keeps
  its existing behavior.

### 0.2.21 (2026-10-23)
- feature: token (cursor) pagination. `next_page_token_level` (jsonpath to the token in
  the raw response, per-stream dict allowed) turns it on; `next_page_url` /
  `next_page_urls` is a Jinja2 template for page 2+ with `endpoint` (the first page URL)
  and `next_page_token` (URL-quoted). Paging ends when no token is returned. Applies to
  sync and `--infer_schema`. Needed for APIs that dropped offset paging, e.g. Jira
  Software's `/rest/software/1.0/sprint/{id}/issue` (`nextPageToken`).
- fix: without `--state`, sync never ran and the tap exited 0 having extracted nothing
  (regression since 0.2.15: the `sync` call was nested under the `--state` check).
- fix: `--infer_schema` with `safe_schema_update` (the default) crashed when the stream
  had no schema file yet (`'NoneType' object has no attribute 'items'`).
- fix: `tap-rest-api --help` crashed on the literal `%` in a help string.
- ci: GitHub Actions `tests` (unit tests, Python 3.9-3.12) and `release` (tag-triggered
  build, install smoke test, PyPI Trusted Publishing, post-publish verify).
- dependency: `jinja2>=3.1`; `getschema>=0.2.12` (null / empty-object inference fixes that
  `--infer_schema` needs for APIs whose object fields are sometimes null).

### 0.2.20 (2026-08-05)
- fix: `multipleOf` validation no longer drops records due to IEEE-754 rounding.
  jsonschema's default `multipleOf` divides two floats and checks the quotient is
  integral, which false-rejects ordinary decimals against a small divisor (e.g.
  `4281.23` is rejected by `multipleOf: 1e-10` because `4281.23 / 1e-10` ==
  `42812299999999.99`). Validation now checks `multipleOf` with exact `Decimal`
  arithmetic; genuine violations are still reported. This eliminates silent record
  loss for inferred schemas that pin decimal precision via `multipleOf`.

### 0.2.19 (2026-07-13)
- feature: per-stream replication windows via `window_sizes` (a dict of stream ID ->
  window size in hours) that overrides the `window_size_hours`/`window_size_seconds`
  default; `0`/`null` disables windowing for that stream. Lets a multi-stream tap
  window only the streams that need it instead of all datetime/timestamp streams.

### 0.2.18 (2026-07-11)
- feature: bounded, fully-drained time windows (`window_size_seconds`/`window_size_hours`).
  With a datetime/timestamp bookmark, replicate in contiguous half-open windows and
  checkpoint the bookmark only after a window fully drains, so a timeout cannot leapfrog
  past unfetched records. Opt-in; unset keeps the existing single-request behavior.
- fix: log schema-validation failures with the reason and the offending record.
- fix (#38): `get_end()` now uses a UTC "now" instead of naive local `datetime.now()`,
  and the windowing param builder converts window epochs as UTC — the incremental end
  bound no longer skews on a non-UTC host.
- fix (#39): the bookmark-key type-validation asserts now actually run; they were
  written as `assert(cond, "msg")` (a always-true tuple) and never fired.
- fix (#40): popping the extract-timestamp before persisting `last_record_extracted`
  no longer raises `KeyError` when the stream's schema does not declare `_sdc_extracted_at`.

### 0.2.17 (2026-03-30)
- fix: Unblock other streams after one experiences an error

### 0.2.16 (2025-10-30)
- fix: ensure the correcte datetime format when the last record timestamp did not proceed

### 0.2.15 (2025-10-27)
- feature: safe exit after global timeout

### 0.2.14 (2025-10-22)
- fix stream_id bug in infer_schema
- fix: config unnest and bookmark key type check
- improve safe scheme update log

### 0.2.13 (2025-09-23)
- feature: Safely update schema with infer_schema run when the schema exists under schema_dir.
- Refactor schema.py with class

### 0.2.12 (2025-09-10)
Modernize the package with project.toml (#32)
- feature: Option to read sample records from the files instead of API to infer schema
- fix: infer_schema not picking up offset_start and page_start from the config

### 0.2.11 (2025-09-02)
- fix dependency versions

### 0.2.10 (2025-09-02)

- New feature: unnest a sub-field in a struct
- Set bookmark key per stream
- url_param_ options for datetime format and isoformat flavors (see default_spec.json)

### 0.2.9 (2024-07-16)

- Config switch to drop unknown (sub-)properties.
  See https://github.com/anelendata/tap-rest-api#schema-validation-and-cleanups


### 0.2.8 (2023-10-20)

- Multiple stream sync
  Support URLs and parameters per stream
  See https://github.com/anelendata/tap-rest-api#multiple-streams

### 0.2.7 (2022-03-11)

- Use digest for dup check instead of raw record enhancement #24
- Wrong params for singer.utils.backoff decorator bug #27

### 0.2.6 (2021-07-11)

- Update getschema to 0.2.6 to fix a wrong rejection of null object when it's allowed.


### 0.2.5 (2021-06-04)

- Update getschema to 0.2.5 to fix a bad null conversion

### 0.2.4 (2021-05-25)

- fix: Infer schema mode produces null record that causes "CRITICAL list index out of range" (#16)

### 0.2.3 (2021-05-06)

- fix: missing variable for max_page logging

### 0.2.2 (2021-05-03)

- fix: end_datetime is not honored when timestamp_key is used #12

### 0.2.1 (2021-05-02)

- doc: add missing release history entry

### 0.2.0 (2021-05-02)

- feature: Set record_list_level and record_level, index_key, datetime_key, and timestamp_key with jsonpath.

### 0.1.3 (2020-12-22)

- Bump getschema version to 0.1.2 so it allows empty object (dict) entries

### 0.1.2 (2020-12-05)

- When filter_by_schema: true in config, clean the record and filter out
  invalid record against the schema.
- Externalized json2schema.py as [getschema](https://pypi.org/project/getschema/)

### 0.1.1 (2020-11-08)

- Custom header (See README.md)
- Raise when an invalid type is set in schema
- Treat numbers with leading zeros as string

### 0.1.0b2 (2020-08-12)

Project description update only.

### 0.1.0b1 (2020-08-12)

Change repository and command name to tap-rest-api (from underscore)

### 0.1.0b0 (2020-08-11)

Beta release. The first pypi package build.
