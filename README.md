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

## Common complaints about HTTP

- Complaint: HTTP has a high level of overhead. Every request/response has headers etc, so if you are sending a bunch of tiny messages, your network bandwidth can be 2-3x.
- Response: Do you care about latency, or throughput? All existing Kafka clients today already linger and store incoming tiny messages for a linger period, which defaults to 25ms - we're already outside of "use TCP" land. This already negates any latency win at the protocol level. On bandwidth, everyone ends up batching. No one is sending single tiny messages at high throughput. And even if you are, you are going to use streams with gRPC nowadays, which gets rid of the HTTP overhead.

- Complaint: HTTP/1.1 does not allow multiplexing.
- Response: Yes it does, HTTP/2. Kafka doesn't have real multiplexing: requests have to be sent sequentially, and then responded to in-order. With HTTP/2, I can send separate requests per partition, actually in parallel. In Kafka, you have head-of-line blocking, isolation between partitions. Starvation and fairness issues. Ideally, you'd open up a stream per partition, and just stream you back the data whenever it is ready for that partition.

- Complaint: HTTP does not allow parallelization across partitions since you can't do multiplexing.
- Response: Kafka opens TCP connections to several brokers. Those brokers are leaders for their given partitions. You have to talk to those brokers. If a broker supports many partitions, you re-use the same TCP connection to produce and fetch for all of those partitions. This means that I do 1 fetch request for 10 partitions -> Bufstream gets a result for 1 of the partitions, sends that back, then re-sends the request for all 10 partitions comes in again. You're constantly re-sending all of the requests (all of the things you're interested in). There's starvation problems, fairness problems. Kafka has all kinds of things to solve this. In reality, they should just have a different stream open for each partition.

- Q: What are Kafka's fairness and performance problems?

Scenario:

- Partitions A and B.
- Publishers to A publish in 1KB batches at a rate of 1MB/s (1000 batches/second).
- Publishers to B publish in 1MB batches at a rate of 1MB/s (1 batch/second).
- Consumer sends a fetch request at t=0 for A and B with max-wait=500ms, min-size=250KB.
    - This means it will wait up to 500ms for any new data that appears before responding to the request.
    - A response will be send sooner than 500ms if other conditions are met
        - Min size: if we go over the minimum size in less than 500ms, we respond.
        - Max size: if we go over the maximum size in less than 500ms, we respond.
    - In this case, we will respond if we go over 250KB.
- Every 1ms there is new data available for A, and this data is small (1KB).
- At t=250ms, we have met our min-size, a fetch response will be sent with 250 batches from A.
- At t=255ms, we get a new fetch request from the consumer with same parameters (max-wait=500ms, min-size=250KB).
- At t=505ms, a fetch response will be sent with 250 batches from A.
- At t=510ms, new request.
- At t=760ms, new response.
- At t=765ms, new request.
- At t=1015ms, we finally have some data for B! However, reading 250KB from disk for A is 4x quicker than reading the 1MB batch for B. The response has the data for A available before the data from B can even reach the server. The 250 batches from A are sent back.

A common reason that Kafka protocol defenders give to its necessity is HTTP's lack of multiplexing and consequent inability to perform operations in parallel across a single connection. Not only is this no longer an issue - HTTP/2 introduced multiplexing over a decade ago, and is now widely available - but Kafka's implementation of "multiplexing" is so compromised that HTTP/2 actually *wins* on performance over Kafka's custom protocol. In our own testing, when performing massively parallel tasks, Protokafka performs *better* than the Kafka protocol for massively parallel operations, while also having lower latency. All of this without Kafka's notorious fairness and starvation problems. The Kafka protocol performance win has been completely debunked, you're welcome.

## Notes

- TCP wins when you need *ultra* low latency – when microseconds matter. However, in this world, you're not even talking about TCP, and as of 10-15 years ago you're likely moving to a reliable UDP abstraction.
- HTTP itself is moving in a reliable UDP direction via HTTP/3. The network effects (pun intended) of the world moving in this direction will overtake any performance advances of the Kafka protocol itself.
- TCP vs HTTP/3: TCP benefits from decades of kernel optimization and hardware acceleration. NIC often have TIC-offboarding capabilities. Unfortunately, HTTP/3 is new, meaning more userspace handling.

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
