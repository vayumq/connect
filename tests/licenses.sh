#!/bin/bash
# SPDX-License-Identifier: AGPL-3.0-only
# Copyright (c) 2026 Cubiconix Technologies Private Limited
#
# Fails if a Go package linked into vayu-flow has a license we can't ship under AGPL-3.0, then
# rewrites bento/THIRD_PARTY.csv (package, license URL, license). Needs go-licenses v2:
#   go install github.com/google/go-licenses/v2@v2.0.1
# Checked by hand and ignored below (the scanner can't classify them):
#   github.com/vayumq/connect/bento     ours, AGPL-3.0-only (LICENSE at the repo root)
#   github.com/apache/arrow/go/v15      Apache-2.0; its LICENSE.txt also carries notices for
#                                       Arrow's C++ code (OpenSSL, zlib, NCSA...), not in Go
#   github.com/eclipse/paho.*           EPL-2.0 or EDL-1.0 (BSD-3-Clause); we take EDL-1.0
#   github.com/segmentio/asm            MIT-0
#   github.com/jmespath/go-jmespath     Apache-2.0
#   github.com/dop251/goja/ftoa         Lucent dtoa notice (permissive, keep the notice)
#   go.opentelemetry.io/.../thrift      Apache-2.0 plus an all-permissive notice
# Dropped: Bento's couchbase component; it links github.com/couchbase/goprotostellar v1.0.2,
# which has no license (a LICENSE was added in v1.0.3, which gocb v2.9.2 can't build with).
set -eu
cd "$(dirname "$0")/../bento"
export CGO_ENABLED=0
go-licenses check ./cmd/vayu-flow \
  --allowed_licenses=Apache-2.0,MIT,BSD-2-Clause,BSD-3-Clause,ISC,MPL-2.0 \
  --ignore github.com/vayumq/connect/bento \
  --ignore github.com/apache/arrow/go/v15 \
  --ignore github.com/eclipse/paho.golang \
  --ignore github.com/eclipse/paho.mqtt.golang \
  --ignore github.com/segmentio/asm \
  --ignore github.com/jmespath/go-jmespath \
  --ignore github.com/dop251/goja/ftoa \
  --ignore go.opentelemetry.io/otel/exporters/jaeger/internal/third_party/thrift 2>/dev/null
go-licenses report ./cmd/vayu-flow 2>/dev/null | grep -v '^github.com/vayumq/' | sort > THIRD_PARTY.csv
echo "licenses ok: $(cut -d, -f1 THIRD_PARTY.csv | wc -l) packages"
