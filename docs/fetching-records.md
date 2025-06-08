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
