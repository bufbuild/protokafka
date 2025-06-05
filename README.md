# stream-proto

[![Build](https://github.com/bufbuild/stream-proto/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/bufbuild/stream-proto/actions/workflows/ci.yaml)
[![BSR](https://img.shields.io/badge/BSR-Module-0C65EC)](https://buf.build/bufbuild/stream)
![License](https://img.shields.io/github/license/bufbuild/stream-proto)
[![Slack](https://img.shields.io/badge/Slack-Buf-%23e01563)](https://buf.build/links/slack)

This is the public API for the [Bufstream](https://buf.build/product/bufstream).

## Getting started

- [Browse the module documentation](https://buf.build/bufbuild/stream) to learn how to use the API.
- [Use a Generated SDK](https://buf.build/bufbuild/stream/sdks) for your language.
- [Generate a client locally](https://buf.build/docs/generate/overview) using the `buf` CLI.

## Producing records

To produce records, use the `RecordService`. This provides the singular `ProduceRecord` for the simplest cases, and the plural `ProduceRecords` for efficient batch production. The base case is as simple as:

```bash
curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.RecordService/ProduceRecord <<EOF
{
    "topic": {
        "name": "topic-1"
    },
    "record": {
        "key": "key-1",
        "value": "value-1"
    }
}
EOF
```

This will publish a record to a partition based on the hash of the record key - it's that easy. What if you want to specify a specific partition:

```bash
curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.RecordService/ProduceRecord <<EOF
{
    "topic": {
        "name": "topic-1"
    },
    "record": {
        "key": "key-1",
        "value": "value-1"
    },
    "partition_number": 1
}
EOF
```

If you want to use transactions to guarantee idempotency and atomicity, it's also just as simple as using the `TransactionService` to begin and end a transaction:

```bash
TRANSACTION_ID=$(
    curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.TransactionService/BeginTransaction <<EOF
    {
        "fence_id": "client-1"
    }
    EOF
)

curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.RecordService/ProduceRecord <<EOF
{
    "topic": {
        "name": "topic-1"
    },
    "record": {
        "key": "key-1",
        "value": "value-1"
    },
    "partition_number": 1,
    "transaction_id": "${TRANSACTION_ID}"
}
EOF

curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.RecordService/ProduceRecord <<EOF
{
    "topic": {
        "name": "topic-1"
    },
    "record": {
        "key": "key-1",
        "value": "value-1"
    },
    "partition_number": 1,
    "transaction_id": "${TRANSACTION_ID}",
    "sequence_number": 1
}
EOF

curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.TransactionService/EndTransaction <<EOF
{
    "transaction_id": "${TRANSACTION_ID}"
}
EOF
```

Idempotency without atomicity is also supported using the `IdempotentService`.

For more information, see the `RecordService` documentation.

## Clusters

Protokafka's supports the concept of `cluster_id` throughout it's APIs. A cluster is a logically distinct Kafka instance. Many Kafka implementations allow for multi-tenancy, or virtual clusters on top of the same instance, and `cluster_id` provides a mechanism to support this. This field should be used to specify the specific cluster that the caller wants to operate on, and entity IDs are generally only unique within a given cluster. It is up to each Kafka implementation as to whether
clusters are supported, and a given Kafka implementation may choose to make `cluster_id` a required field, or require `cluster_id` to be empty.

## Status: Beta

This API is in beta, and is subject to change.

## Feedback

If you have a question, issue, feature request, or any other feedback about this API, please let us know!

You can:

- [File an issue](https://github.com/bufbuild/stream-proto/issues)
- [Ask a question in Slack](https://buf.build/links/slack)
- [Email us](mailto:feedback@buf.build)

## Legal

Offered under the [Apache 2 license](https://github.com/bufbuild/stream-proto/blob/main/LICENSE)
