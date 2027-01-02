// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 The VayuMQ Authors

// vayu-flow: Bento (MIT) with all its components, for VayuMQ.
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/warpstreamlabs/bento/public/service"

	// Bento's components (its public/components/all list), except couchbase: the
	// goprotostellar version it links has no license (see NOTICE).
	_ "github.com/warpstreamlabs/bento/public/components/amqp09"
	_ "github.com/warpstreamlabs/bento/public/components/amqp1"
	_ "github.com/warpstreamlabs/bento/public/components/avro"
	_ "github.com/warpstreamlabs/bento/public/components/aws"
	_ "github.com/warpstreamlabs/bento/public/components/azure"
	_ "github.com/warpstreamlabs/bento/public/components/beanstalkd"
	_ "github.com/warpstreamlabs/bento/public/components/cassandra"
	_ "github.com/warpstreamlabs/bento/public/components/changelog"
	_ "github.com/warpstreamlabs/bento/public/components/cockroachdb"
	_ "github.com/warpstreamlabs/bento/public/components/confluent"
	_ "github.com/warpstreamlabs/bento/public/components/crypto"
	_ "github.com/warpstreamlabs/bento/public/components/cypher"
	_ "github.com/warpstreamlabs/bento/public/components/datadog"
	_ "github.com/warpstreamlabs/bento/public/components/dgraph"
	_ "github.com/warpstreamlabs/bento/public/components/discord"
	_ "github.com/warpstreamlabs/bento/public/components/elasticsearch"
	_ "github.com/warpstreamlabs/bento/public/components/etcd"
	_ "github.com/warpstreamlabs/bento/public/components/gcp"
	_ "github.com/warpstreamlabs/bento/public/components/grpc"
	_ "github.com/warpstreamlabs/bento/public/components/hdfs"
	_ "github.com/warpstreamlabs/bento/public/components/huggingface"
	_ "github.com/warpstreamlabs/bento/public/components/influxdb"
	_ "github.com/warpstreamlabs/bento/public/components/io"
	_ "github.com/warpstreamlabs/bento/public/components/jaeger"
	_ "github.com/warpstreamlabs/bento/public/components/javascript"
	_ "github.com/warpstreamlabs/bento/public/components/kafka"
	_ "github.com/warpstreamlabs/bento/public/components/kubernetes"
	_ "github.com/warpstreamlabs/bento/public/components/maxmind"
	_ "github.com/warpstreamlabs/bento/public/components/memcached"
	_ "github.com/warpstreamlabs/bento/public/components/mongodb"
	_ "github.com/warpstreamlabs/bento/public/components/mqtt"
	_ "github.com/warpstreamlabs/bento/public/components/msgpack"
	_ "github.com/warpstreamlabs/bento/public/components/nanomsg"
	_ "github.com/warpstreamlabs/bento/public/components/nats"
	_ "github.com/warpstreamlabs/bento/public/components/nsq"
	_ "github.com/warpstreamlabs/bento/public/components/opensearch"
	_ "github.com/warpstreamlabs/bento/public/components/opensnowcat"
	_ "github.com/warpstreamlabs/bento/public/components/otlp"
	_ "github.com/warpstreamlabs/bento/public/components/prometheus"
	_ "github.com/warpstreamlabs/bento/public/components/pulsar"
	_ "github.com/warpstreamlabs/bento/public/components/pure"
	_ "github.com/warpstreamlabs/bento/public/components/pure/extended"
	_ "github.com/warpstreamlabs/bento/public/components/pusher"
	_ "github.com/warpstreamlabs/bento/public/components/python"
	_ "github.com/warpstreamlabs/bento/public/components/questdb"
	_ "github.com/warpstreamlabs/bento/public/components/redis"
	_ "github.com/warpstreamlabs/bento/public/components/s2"
	_ "github.com/warpstreamlabs/bento/public/components/sentry"
	_ "github.com/warpstreamlabs/bento/public/components/sftp"
	_ "github.com/warpstreamlabs/bento/public/components/slack"
	_ "github.com/warpstreamlabs/bento/public/components/snowflake"
	_ "github.com/warpstreamlabs/bento/public/components/splunk"
	_ "github.com/warpstreamlabs/bento/public/components/sql"
	_ "github.com/warpstreamlabs/bento/public/components/statsd"
	_ "github.com/warpstreamlabs/bento/public/components/twitter"
	_ "github.com/warpstreamlabs/bento/public/components/wasm"
	_ "github.com/warpstreamlabs/bento/public/components/zeromq"
	// Bento's WASM plugin extension, also in its own binary.
	_ "github.com/warpstreamlabs/bento/public/plugin/wazero_v1_beta"
)

// Set at build time with -ldflags "-X main.Version=... -X main.DateBuilt=...".
var (
	Version   string
	DateBuilt string
)

func main() {
	if err := checkPolicy(os.Args[1:], list(os.Getenv("VAYU_FLOW_ALLOW")), list(os.Getenv("VAYU_FLOW_DENY"))); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := loadSecrets(list(os.Getenv("VAYU_FLOW_SECRETS"))); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	service.RunCLI(
		context.Background(),
		service.CLIOptSetVersion(Version, DateBuilt),
		service.CLIOptSetBinaryName("vayu-flow"),
		service.CLIOptSetProductName("VayuMQ Connect"),
		service.CLIOptSetDocumentationURL("https://warpstreamlabs.github.io/bento/docs"),
		service.CLIOptSetShowRunCommand(true),
		// The metrics and health endpoint listens on loopback unless http.address says otherwise
		// (Bento's default is 0.0.0.0:4195).
		service.CLIOptSetMainSchemaFrom(func() *service.ConfigSchema {
			s := service.GlobalEnvironment().FullConfigSchema(Version, DateBuilt)
			s.SetFieldDefault("127.0.0.1:4195", "http", "address")
			return s
		}),
	)
}
