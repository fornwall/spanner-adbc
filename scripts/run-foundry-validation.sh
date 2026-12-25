#!/usr/bin/env bash
# Run the ADBC Driver Foundry validation suite (https://github.com/adbc-drivers/validation) against
# the driver, on the configured backend or a new emulator. See foundry-validation/README.md.
#
#   scripts/run-foundry-validation.sh -k connection        # pass extra pytest args
#   scripts/run-foundry-validation.sh --prepare           # build/install without a server
#   scripts/run-foundry-validation.sh --no-prepare        # reuse a prepared environment
set -euo pipefail

PYTHON="${PYTHON:-python3}"
if [[ $PYTHON == */* && $PYTHON != /* ]]; then
  PYTHON="$PWD/$PYTHON"
fi
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [ "${1:-}" = --no-prepare ]; then
  shift
else
  cargo build
  suite="git+https://github.com/${ADBC_VALIDATION_REPO:-adbc-drivers/validation}"
  suite+="@${ADBC_VALIDATION_REF:-e679886ef6a1d3d9ed7f57922b6d44e96c0aff37}"
  # Every revision has the same version, so pip can't tell that another one is installed.
  if ! "$PYTHON" -m pip freeze | grep -F "$suite" >/dev/null; then
    "$PYTHON" -m pip install --force-reinstall "adbc_drivers_validation @ $suite"
  fi
fi
if [ "${1:-}" = --prepare ]; then
  exit
fi

source scripts/backend.sh
select_database
cd foundry-validation
"$PYTHON" -m pytest -p no:cacheprovider "$@"
