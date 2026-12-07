#!/usr/bin/env bash

set -euo pipefail

# Get Airflow version from Pipfile
AIRFLOW_VERSION=$(sed -nE 's/^apache-airflow[[:space:]]*=[[:space:]]*"==([^\"]+)".*$/\1/p' Pipfile)
if [[ -z "$AIRFLOW_VERSION" ]]; then
  echo "Unable to determine the Airflow version from Pipfile" >&2
  exit 1
fi
echo "Airflow version: $AIRFLOW_VERSION"

# Get Python version from .python-version (first two parts)
PYTHON_VERSION=$(cut -d'.' -f1-2 .python-version)
echo "Python version: $PYTHON_VERSION"

# Download the Airflow constraints file
CONSTRAINTS_FILE="constraints-$PYTHON_VERSION.txt"
curl --fail --location --silent --show-error \
  --output "$CONSTRAINTS_FILE" \
  "https://raw.githubusercontent.com/apache/airflow/constraints-$AIRFLOW_VERSION/$CONSTRAINTS_FILE"


# Generate the list of exactly pinned packages from the Pipfile
packages=$(sed -nE 's/^([[:alnum:]_.-]+)[[:space:]]*=[[:space:]]*"==[^\"]+".*$/\1==/p' Pipfile)

# Create a new empty requirements.txt file
> requirements.txt

# Loop through each package and check if it's in the constraints file
while IFS= read -r package; do
  match=$(awk -v prefix="$package" 'index($0, prefix) == 1 { print; exit }' "$CONSTRAINTS_FILE")
  if [ "$match" != "" ]; then
    echo "$match" >> requirements.txt
  fi
done <<< "$packages"
