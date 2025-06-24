# Protokafka

[![Build](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/bufbuild/protokafka/actions/workflows/ci.yaml)
[![BSR](https://img.shields.io/badge/BSR-Module-0C65EC)](https://buf.build/bufbuild/protokafka)
![License](https://img.shields.io/github/license/bufbuild/protokafka)
[![Slack](https://img.shields.io/badge/Slack-Buf-%23e01563)](https://buf.build/links/slack)

**CONFIDENTIAL**
**DO NOT SHARE**

## Motivation

The Kafka protocol is a disaster. No one wants to use raw TCP and poorly-maintained clients. We want HTTP and the entire ecosystem around it. We should be able to `curl` Kafka endpoints, and use a modern RPC framework with it. We should get consistent SDKs in every language we care about out of the box. And this should come with no performance penalty.

Enter Protokafka: the definitive Protobuf API for Kafka. Buf decided that this is something the world needs, so it took its decades of Protobuf expertise and just built it.

Protokafka has **all** of the power of the Kafka API: all of the admin API, and full transaction and EOS support. No compromises, yet so much simpler. Protokafka works using [Connect](https://connectrpc.com), meaning Protokafka endpoints can be called either using gRPC or simple HTTP/1.1 with JSON.

Buf has released [protokafka-proxy](TODO) alongside Protokafka to give users the power of this API with any Kafka implementation. However, proxies are brittle and have a performance cost. As such, Buf has built Protokafka directly into Bufstream, and it is just as performant as the Kafka protocol itself.

## Getting started

- [Read the docs](./docs) in this repository.
- [Browse the module documentation](https://buf.build/bufbuild/protokafka) to learn how to use the API.
- [Use a Generated SDK](https://buf.build/bufbuild/protokafka/sdks) for your language.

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
