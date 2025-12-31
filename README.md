# Protokafka

[![Build](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml)
[![BSR](https://img.shields.io/badge/BSR-Module-0C65EC)](https://buf.build/bufbuild/protokafka)
![License](https://img.shields.io/github/license/bufbuild/protokafka)
[![Slack](https://img.shields.io/badge/Slack-Buf-%23e01563)](https://buf.build/links/slack)

## Motivation

The Kafka protocol is a disaster. No one wants to use raw TCP and poorly-maintained clients. We want HTTP and the entire ecosystem around it. We should be able to `curl` Kafka endpoints, and use a modern RPC framework with it. We should get consistent SDKs in every language we care about out of the box. And this should come with no performance penalty.

Enter Protokafka: the definitive Protobuf API for Kafka. Buf decided that this is something the world needs, so it took its decades of Protobuf expertise and just built it.

Protokafka has **all** of the power of the Kafka API: all of the admin API, and full transaction and EOS support. No compromises, yet so much simpler. Protokafka works using [Connect](https://connectrpc.com), meaning Protokafka endpoints can be called either using gRPC or simple HTTP/1.1 with JSON.

More Information:

- [HTTP vs Kafka Protocol Notes](./docs/http-vs-kafka-protocol-notes.md)
- [HTTP vs Kafka Protocol Claude Edition](./docs/http-vs-kafka-protocol-claude-edition.md)


## Getting Started

- [buf](./buf) contains the actual Protobuf APIs, also available for perusal at [buf.build/bufbuild/protokafka](https://buf.build/bufbuild/protokafka).
- [docs](./docs) contains additional documentation.
- [internal/examples](./internal/examples) contains example usage.

## Status: Alpha

This API is in alpha, and is subject to change.

## Feedback

If you have a question, issue, feature request, or any other feedback about this API, please let us know!

You can:

- [File an issue](https://github.com/bufbuild/protokafka/issues)
- [Ask a question in Slack](https://buf.build/links/slack)
- [Email us](mailto:feedback@buf.build)

## Legal

Offered under the [Apache 2 license](https://github.com/bufbuild/protokafka/blob/main/LICENSE)
