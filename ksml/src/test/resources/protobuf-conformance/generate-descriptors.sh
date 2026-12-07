#!/usr/bin/env bash
# Makes descriptor.pb.base64 in every schema set of the Protobuf conformance suite.
# A schema set is a folder with .proto files whose parent folder has none.
# The suite decodes KSML output with these protoc descriptors, so run this script
# after a change to a .proto file here, and commit the result.
set -euo pipefail

root="$(cd "$(dirname "$0")" && pwd)"

find "$root" -name '*.proto' -exec dirname {} \; | sort -u | while read -r dir; do
  parent="$(dirname "$dir")"
  if compgen -G "$parent/*.proto" > /dev/null; then
    continue
  fi
  files=()
  while IFS= read -r file; do
    files+=("${file#"$dir"/}")
  done < <(find "$dir" -name '*.proto' | sort)
  tmp="$(mktemp)"
  protoc -I "$dir" --include_imports --descriptor_set_out="$tmp" "${files[@]}"
  # ConformanceDescriptorsTest computes the same hash, to find a descriptor that is older than its .proto files
  hash="$(cd "$dir" && find . -name '*.proto' | sed 's|^\./||' | LC_ALL=C sort \
    | while IFS= read -r file; do printf '%s\n' "$file"; cat "$file"; done | shasum -a 256 | cut -d ' ' -f 1)"
  echo "# proto-sha256: $hash" > "$dir/descriptor.pb.base64"
  base64 < "$tmp" | tr -d '\n' | fold -w 76 >> "$dir/descriptor.pb.base64"
  echo >> "$dir/descriptor.pb.base64"
  rm "$tmp"
  echo "${dir#"$root"/}: ${#files[@]} files"
done
