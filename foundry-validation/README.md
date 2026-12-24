# Foundry validation

Runs the [ADBC Driver Foundry](https://github.com/adbc-drivers/validation) type and feature suite,
adapted to GoogleSQL, against the shared library.

[`run-foundry-validation.sh`](../scripts/run-foundry-validation.sh) builds the driver, installs the
pinned suite and runs it. The script's header lists its options. It needs Rust, git and Python 3.13+
with pip, and `PYTHON` selects the interpreter. It uses the same
[backends](../docs/testing.md#backends) as the integration tests, and starts an emulator if none is
set. A Cloud Spanner database must already exist. The tests expect the database to be called
`adbc-test`.

After installing the suite, these run without a database:

```sh
python -m pytest foundry-validation/tests --collect-only -q
python -m pytest foundry-validation/tests/test_query.py -k lint_query -q
python -m pytest foundry-validation/harness_tests -q  # tests the skip checks below
```

To run other tests with pytest directly, set `ADBC_SPANNER_URI`, and `ADBC_SPANNER_LIBRARY` if the
library isn't in `target/debug/`.

## Adaptations

- [`tests/spanner.py`](tests/spanner.py) declares the driver's capabilities and SQL dialect.
- [`queries/spanner/`](queries/spanner/) overrides upstream queries. The `.txtcase` files hold the
  expected schemas and the reasons for skips.
- [`tests/test_ingest.py`](tests/test_ingest.py) and [`tests/test_query.py`](tests/test_query.py)
  add dictionaries, long values and streams of several batches to the upstream tests.

No schema or value comparison is disabled: where Spanner widens a type, the test expects the wider
one.

## Skips

Every case must pass or be listed in [`skip_baseline.txt`](skip_baseline.txt). CI fails when an
unlisted case skips or a listed one doesn't. After an expected change, regenerate the list with a
full run and review the diff:

```sh
FOUNDRY_UPDATE_SKIP_BASELINE=1 scripts/run-foundry-validation.sh
```

A case skipped in its `.txtcase` file never runs, so nothing reports when it would pass. Review
those reasons when the driver gains features.
