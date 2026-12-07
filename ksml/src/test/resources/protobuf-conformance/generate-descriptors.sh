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
  base64 < "$tmp" | tr -d '\n' | fold -w 76 > "$dir/descriptor.pb.base64"
  echo >> "$dir/descriptor.pb.base64"
  rm "$tmp"
  echo "${dir#"$root"/}: ${#files[@]} files"
done
