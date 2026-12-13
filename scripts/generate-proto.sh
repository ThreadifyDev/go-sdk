#!/usr/bin/env bash
set -euo pipefail

# Keep standalone SDK releases reproducible from the canonical Engine contract.
# Install with: go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
sdk_dir="$(cd "$(dirname "$0")/.." && pwd)"
check=false
if [[ "${1:-}" == "--check" ]]; then
  check=true
  shift
fi
schema="${1:-$sdk_dir/../proto/threadify/v1/sdk.proto}"
generator="${PROTOC_GEN_GO:-$(command -v protoc-gen-go || true)}"
if [[ -z "$generator" ]] || [[ "$("$generator" --version)" != "protoc-gen-go v1.36.12" ]]; then
  echo 'protoc-gen-go v1.36.12 is required; set PROTOC_GEN_GO or install the pinned version.' >&2
  exit 1
fi
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/proto/threadify/v1" "$work/output"
cp "$schema" "$work/proto/threadify/v1/sdk.proto"
"${PROTOC:-protoc}" -I "$work/proto" \
  --plugin="protoc-gen-go=$generator" \
  --go_out="$work/output" \
  --go_opt=module=github.com/ThreadifyDev/go-sdk \
  --go_opt=Mthreadify/v1/sdk.proto=github.com/ThreadifyDev/go-sdk/internal/sdkpb \
  threadify/v1/sdk.proto
generated="$work/output/internal/sdkpb/sdk.pb.go"
target="$sdk_dir/internal/sdkpb/sdk.pb.go"
if $check; then
  diff -u "$target" "$generated"
else
  mkdir -p "$(dirname "$target")"
  cp "$generated" "$target"
fi
