# Protokafka

[![Build](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml)
[![BSR](https://img.shields.io/badge/BSR-Module-0C65EC)](https://buf.build/bufbuild/protokafka)
![License](https://img.shields.io/github/license/bufbuild/protokafka)
[![Slack](https://img.shields.io/badge/Slack-Buf-%23e01563)](https://buf.build/links/slack)


## Motivation

The Kafka protocol is a disaster. No one wants to use raw TCP and poorly-maintained clients. We want HTTP and the entire ecosystem around it. We should be able to `curl` Kafka endpoints, and use a modern RPC framework with it. We should get consistent SDKs in every language we care about out of the box. And this should come with no performance penalty.

Enter Protokafka: the definitive Protobuf API for Kafka. Buf decided that this is something the world needs, so it took its decades of Protobuf expertise and just built it.

Protokafka has **all** of the power of the Kafka API: all of the admin API, and full transaction and EOS support. No compromises, yet so much simpler. Protokafka works using [Connect](https://connectrpc.com), meaning Protokafka endpoints can be called either using gRPC or simple HTTP/1.1 with JSON.

Buf has released [protokafka-proxy](TODO) alongside Protokafka to give users the power of this API with any Kafka implementation. However, proxies are brittle and have a performance cost. As such, Buf has built Protokafka directly into Bufstream, and it is just as performant as the Kafka protocol itself.

## Getting started

- [Browse the module documentation](https://buf.build/bufbuild/protokafka) to learn how to use the API.
- [Use a Generated SDK](https://buf.build/bufbuild/protokafka/sdks) for your language.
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

If you want to use transactions to guarantee idempotency and atomicity, Protokafka makes it simple. The full power of the Kafka protocol is distilled down into two concepts: idempotent and transaction IDs. Use the `TransactionService` to begin and end a transaction:

```bash
TRANSACTION_ID=$(
    curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.TransactionService/BeginTransaction <<EOF
    {
        "fence_id": "client-1"
    }
    EOF | jq -r '.transaction_id'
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

## Fetching Records

Fetching records typically involves starting a new group session and then fetching the records for that session. Starting a new group session is the equivalent of joining a consumer group - you specify what topics you'd like to subscribe to, and then heartbeat the session until you are done fetching Records. Protokafka takes care of all the nitty gritty of membership, generations, etc. behind the scenes for you via sessions.


```bash
GROUP_SESSION_ID=$(
    curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.GroupSessionService/BeginGroupSession <<EOF
    {
        "group_id": "group-1",
        "topic-name-pattern": "foo-.*",
        "timeout": "45s"
    }
    EOF | jq -r '.group_session_id'
)
```

In a separate thread (or terminal), heartbeat the group session less than every 45 seconds:

```bash
while true; do
    curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.GroupSessionService/HeartbeatGroupSession <<EOF
    {
        "group_session_id": "${GROUP_SESSION_ID}"
    }
    # 3 seconds is less than 45.
    sleep 3
done
```

Then, consume the records via `FetchGroupSessionRecords`:

```bash
while true; do
    # A list of Topic/Partition to Records is returned.
    curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.RecordService/FetchGroupSessionRecords <<EOF
    {
      "group_session_id": "${GROUP_SESSION_ID}",
      "max_bytes": 1048576
    } | jq '.values[]'
done
```

When done, stop heartbeating. Then, it is good practice to explicitly end your session instead of waiting for it to timeout via no heartbeats:

```
curl -X POST -d @- https://localhost:9092/buf.kafka.v1beta1.GroupSessionService/EndGroupSession <<EOF
{
    "group_session_id": "${GROUP_SESSION_ID}"
}
```

For more information, see the `RecordService` documentation.

## Clusters

Protokafka supports the concept of `cluster_id` throughout its APIs. A cluster is a logically distinct Kafka instance. Many Kafka implementations allow for multi-tenancy, or virtual clusters on top of the same instance, and `cluster_id` provides a mechanism to support this. This field should be used to specify the specific cluster that the caller wants to operate on, and entity IDs are generally only unique within a given cluster. It is up to each Kafka implementation as to whether
clusters are supported, and a given Kafka implementation may choose to make `cluster_id` a required field, or require `cluster_id` to be empty.

## HTTP vs Kafka Protocol

The Kafka protocol is a disaster for both maintainers and consumers. And it's not the Kafka teams' fault. Like other design decisions in 2010 – such as `Brokers` exposing their physical `rack` – writing a custom binary protocol on top of TCP made some sense the time of Kafka's creation.

However, a lot has changed in the last 15 years. Of course, we no longer talk about what rack our brokers are on, as cloud computing has largely deprecated the concept of physical servers. Cloud computing has also had another effect: the complete and utter dominance of HTTP as the protocol of choice. While HTTP was always ubiquitous, cloud computing's rise has led to an ecosystem of libraries, frameworks, and services completely reliant on HTTP as the singular choice for network communications. When attempting to use anything else, you almost immediately run into roadblocks:

- Infrastructure: proxies, load balancers, serverless, you name it – all standard infrastructure relies on HTTP. Exposing Kafka outside of an internal network is a nightmare.
- Tooling: debugging, testing, monitoring and observability, interception – all reliant on HTTP
- Library support: HTTP libraries are some of the best-tested in any language
- Developer knowledge: Engineers understand HTTP and how to tune it.
- TODO all of the above. Flesh it out and make the argument better.

The real pain, however, lies in Kafka's custom wire protocol. Instead of using a modern standard like Protobuf or OpenAPI, Kafka's protocol is effectively defined in the Apache Kafka codebase:

- Message types are defined in [custom JSON files](https://github.com/apache/kafka/tree/trunk/clients/src/main/resources/common/message) that require specialized parsing by downstream tools.
- Serialization is defined in the [protocol package](https://github.com/apache/kafka/tree/trunk/clients/src/main/java/org/apache/kafka/common/protocol).
- An attempt has been made to provide [English-language documentation](https://kafka.apache.org/protocol) for the protocol, but this documentation is incomplete.

This leaves the ecosystem in a lurch. The only well-supported client library for the Kafka protocol is the library that Apache Kafka exposes itself, from its Java codebase. If you're trying to interact with Kafka using a well-maintained and tested library outside of Java, you'll need some luck. The system is fragmented, and is largely held up on the whims of volunteers. The best-in-class library for Go, for example, is maintained by a [Redpanda engineer](https://github.com/twmb/franz-go) from his own personal GitHub account. Because of the custom nature of its definition, and its direct use of TCP, maintaining a Kafka library (and keepin up with Kafka protocol changes) is too onerous to make quality Kafka libraries ubiquitous.

This inevitably leads to quality and performance issues across the ecosystem - performance issues that the Kafka protocol was intended to solve.

## Status: Beta

This API is in beta, and is subject to change.

## Feedback

If you have a question, issue, feature request, or any other feedback about this API, please let us know!

You can:

- [File an issue](https://github.com/bufbuild/protokafka/issues)
- [Ask a question in Slack](https://buf.build/links/slack)
- [Email us](mailto:feedback@buf.build)

## Legal

Offered under the [Apache 2 license](https://github.com/bufbuild/protokafka/blob/main/LICENSE)
