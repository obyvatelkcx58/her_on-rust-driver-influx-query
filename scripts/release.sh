#!/usr/bin/env bash
# Publishes the crates of version VERSION that are not on crates.io yet, once VERSION is the version of the
# crates, of their dependencies on each other and of a section of CHANGELOG.md. The arguments after VERSION go to
# cargo publish (--dry-run); the token is of CARGO_REGISTRY_TOKEN or of cargo login.
set -euo pipefail

version=${1:?usage: scripts/release.sh VERSION [arguments of cargo publish]}
shift
cd "$(dirname "$0")/.."

metadata=$(cargo metadata --no-deps --format-version 1)

errors=()
while read -r crate crate_version; do
  [[ $crate_version == "$version" ]] || errors+=("$crate is of version $crate_version")
done < <(jq -r '.packages[] | "\(.name) \(.version)"' <<<"$metadata")
while read -r crate requirement; do
  [[ $requirement == "^$version" ]] || errors+=("the dependency on $crate is of version $requirement")
done < <(jq -r '[.packages[].name] as $crates
  | .packages[].dependencies[] | select(.name | IN($crates[])) | "\(.name) \(.req)"' <<<"$metadata")
grep -qF "## [$version] - " CHANGELOG.md || errors+=("CHANGELOG.md has no section ## [$version]")
if ((${#errors[@]})); then
  echo "not a release of $version:" >&2
  printf '  %s\n' "${errors[@]}" >&2
  exit 1
fi

repository=$(jq -r '.packages[0].repository' <<<"$metadata")
mapfile -t crates < <(jq -r '.packages[].name' <<<"$metadata")
packages=()
for crate in "${crates[@]}"; do
  if curl --silent --fail --output /dev/null --user-agent "release.sh ($repository)" \
    "https://crates.io/api/v1/crates/$crate/$version"; then
    echo "$crate $version is on crates.io already"
  else
    packages+=(--package "$crate")
  fi
done
if ((${#packages[@]})); then
  cargo publish "${packages[@]}" "$@"
fi
