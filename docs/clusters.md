## Clusters

Protokafka supports the concept of `cluster_id` throughout its APIs. A cluster is a logically distinct Kafka instance. Many Kafka implementations allow for multi-tenancy, or virtual clusters on top of the same instance, and `cluster_id` provides a mechanism to support this. This field should be used to specify the specific cluster that the caller wants to operate on, and entity IDs are generally only unique within a given cluster. It is up to each Kafka implementation as to whether
clusters are supported, and a given Kafka implementation may choose to make `cluster_id` a required field, or require `cluster_id` to be empty.
