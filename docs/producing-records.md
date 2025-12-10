## Producing Records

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
