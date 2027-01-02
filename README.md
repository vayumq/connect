# VayuMQ Connect

Two programs for moving data in and out of VayuMQ and other Kafka-compatible clusters:

- `vayu-connect` streams Postgres changes into topics, exactly once.
  Config, guarantees and failure handling: [docs/DESIGN.md](docs/DESIGN.md).

  ```sh
  vayu-connect run --config vayu-connect.toml
  ```

- `vayu-flow` runs pipelines between topics and other systems, about 140 inputs and outputs (HTTP, files, S3,
  SQL databases, Elasticsearch, OpenSearch, MQTT, NATS, Redis, ...). It is built on
  [Bento](https://github.com/warpstreamlabs/bento) (MIT) with Bento's own components; `vayu-flow list`
  shows them. Configs for common jobs: [bento/examples](bento/examples).

  ```sh
  VAYU_BROKERS=localhost:9092 TOPIC=events vayu-flow -c bento/examples/http-to-vayu.yaml
  ```

  Limit what a deployment may run, and take passwords from a secrets store:

  ```sh
  VAYU_FLOW_DENY=command,subprocess,socket*   # or VAYU_FLOW_ALLOW=kafka,http_server,mapping
  VAYU_FLOW_SECRETS=file:/run/secrets,aws:prod/vayu-flow   # each file / JSON key sets ${NAME}
  ```

Apache Kafka® is a registered trademark of the Apache Software Foundation.

AGPL-3.0-only. © 2027 The VayuMQ Authors. Third-party notices for
`vayu-flow`: [bento/NOTICE](bento/NOTICE).
