# Why Kafka's Custom Protocol Is Holding Back Performance (And Why HTTP/2 Is the Answer)

For over a decade, the Kafka community has operated under a fundamental assumption: that Kafka's custom binary protocol is necessary for performance. This assumption made sense in 2010 when Kafka was created, but it's not just outdated—it's actively hurting both performance and usability. After years of working with Kafka's protocol limitations, it's time to acknowledge an uncomfortable truth: **the Kafka protocol has become a performance bottleneck, not an advantage**.

## The Usability Crisis No One Talks About

Before diving into performance, let's address the elephant in the room: Kafka's custom protocol creates an ecosystem nightmare that affects every organization using it.

When you choose Kafka, you're not just choosing a message broker—you're accepting that your entire infrastructure stack will need special accommodations:

**Infrastructure becomes a minefield.** Standard cloud infrastructure assumes HTTP. Proxies, load balancers, serverless functions, API gateways—none of them understand Kafka's protocol. Exposing Kafka outside your internal network requires custom solutions, additional hops, and often significant architectural compromises.

**Developer tooling breaks down.** The rich ecosystem of HTTP-based debugging, testing, monitoring, and observability tools becomes useless. You can't `curl` a Kafka broker to debug a connection issue. Every tool in your monitoring stack needs special Kafka plugins, if they exist at all.

**Library quality becomes a lottery.** Outside of Java, well-maintained Kafka client libraries are scarce. The best Go client is maintained by a single engineer on their personal GitHub account. Python clients lag behind protocol changes. JavaScript support is fragmented. This isn't because other languages lack good networking libraries—HTTP clients in every major language are battle-tested and feature-complete.

The root cause? Kafka's protocol is effectively defined in the Apache Kafka codebase itself, using custom JSON message definitions and Java serialization code. There's no standard specification like OpenAPI or Protobuf. This makes maintaining protocol-compatible clients an enormous undertaking that few are willing to tackle.

## The Performance Myth: How Kafka's Protocol Actually Hurts Speed

The conventional wisdom is that Kafka's custom protocol provides better performance than HTTP. This was arguably true in 2010, but the landscape has fundamentally changed. Today, **Kafka's protocol design creates performance problems that HTTP/2 solves elegantly**.

### The Multiplexing Illusion

Kafka appears to support multiplexing—you can send multiple requests before receiving responses. But this is multiplexing in name only. Responses must be returned in the exact order requests were sent, creating severe head-of-line blocking. If one large response is being processed, all subsequent responses are blocked, regardless of whether they're ready.

HTTP/2, by contrast, provides true multiplexing through stream fragmentation. Multiple logical streams can be interleaved over a single TCP connection, with responses arriving as soon as they're ready, in any order.

### The Fairness and Starvation Problem

This is where Kafka's limitations become most apparent. Consider a realistic scenario that many of you have likely encountered:

**The Setup:**
- Two partitions: A and B
- Partition A: High-frequency, small messages (1KB batches at 1000/second)
- Partition B: Low-frequency, large messages (1MB batches at 1/second)
- Consumer fetch request: max-wait=500ms, min-size=250KB

**What Actually Happens:**

At t=0ms, the consumer sends a fetch request for both partitions. Partition A quickly accumulates data—by t=250ms, it has 250KB ready and triggers a response. The consumer gets 250 batches from A.

At t=255ms, a new fetch request arrives. By t=505ms, another 250KB from A is ready, triggering another response. This pattern continues.

At t=1015ms, partition B finally has data ready (1MB). But here's the critical problem: Kafka kicks off parallel disk reads for both partitions, and A's 250KB read completes faster than B's 1MB read. **The B read is cancelled, and only A's data is returned.**

This continues indefinitely. Partition B never gets served despite having data ready. This is a fundamental fairness problem built into the protocol design.

### The "Solution" That Proves the Problem

The Kafka ecosystem has developed workarounds for this problem, but they reveal just how broken the underlying design is. Since fetch requests use an ordered list of partitions, clients can manipulate this ordering to influence priority. Advanced clients like `kgo` randomize partition ordering across requests to try to achieve fairness.

Think about this: we're using **randomization and client-side heuristics** to work around fundamental protocol limitations. This complexity is pushed into every client implementation, creating inconsistency across languages and making bugs inevitable.

Meanwhile, if you prioritize partition B by putting it first in the request, you solve the starvation problem but destroy latency for partition A—now A waits up to 1000ms instead of 250ms for its data.

## What HTTP/2 Gets Right

HTTP/2 solves these problems elegantly through true parallelism:

**Independent streams per partition.** Each partition gets its own logical stream over the same TCP connection. Data flows independently—when partition A has data ready, it's sent immediately without waiting for partition B.

**No head-of-line blocking.** Responses arrive as soon as they're ready, in any order. A slow response on one stream doesn't block fast responses on others.

**No fairness hacks needed.** The protocol itself ensures fair access to all streams without client-side manipulation.

**Optimized batching.** Batch sizes can scale naturally with round-trip time rather than being dictated by protocol limitations.

## The Performance Data

In our testing, HTTP/2-based implementations consistently outperform Kafka's custom protocol for parallel operations while maintaining lower latency. This shouldn't be surprising—HTTP/2 represents the accumulated engineering effort of the entire web industry over 15+ years, while Kafka's protocol represents the heroic but ultimately limited efforts of one team.

The overhead argument against HTTP doesn't hold up either. Yes, HTTP has headers, but Kafka's protocol sends redundant data in every request too—hostnames, partition information, and metadata are repeated constantly. When you factor in HTTP/2's compression and the elimination of Kafka's chatty request/response cycles, the overhead difference is minimal to nonexistent.

More importantly, **no one sends tiny unary messages at high throughput anyway**. Everyone batches. And for batched workloads, HTTP/2's stream multiplexing provides superior performance characteristics.

## The Path Forward

The solution isn't to build yet another proxy layer on top of Kafka's protocol—that just adds latency and reduces reliability. The solution is to implement HTTP/2 support directly in Kafka brokers themselves.

This would provide:

- **Better performance** through true multiplexing and elimination of fairness problems
- **Universal tooling compatibility** with the entire HTTP ecosystem
- **High-quality client libraries** in every language, maintained by large communities
- **Standard specifications** using tools like OpenAPI instead of custom protocol definitions
- **Operational simplicity** with standard load balancers, proxies, and monitoring tools

## The Uncomfortable Truth

Kafka's custom protocol made sense in 2010 when HTTP/1.1 was the standard and custom TCP protocols could provide real advantages. But the world has moved on. HTTP/2 and HTTP/3 now provide superior performance characteristics while maintaining universal compatibility.

The performance argument for Kafka's custom protocol isn't just outdated—it's backwards. The protocol limitations are forcing the ecosystem into increasingly complex workarounds that hurt both performance and reliability. Meanwhile, the usability costs compound daily as teams struggle with infrastructure compatibility, tooling gaps, and library quality issues.

It's time to acknowledge that Kafka's greatest strength—its custom protocol—has become its greatest weakness. The path to better performance **and** better usability runs through HTTP, not around it.

The only question is: how much longer will we cling to 2010's assumptions while HTTP continues to leave Kafka's protocol in the dust?
