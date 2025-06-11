// Copyright 2025 Buf Technologies, Inc.
//
// All rights reserved.

// Package main produces a record to a specific partition.
package main

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	kafkav1beta1 "github.com/bufbuild/protokafka/gen/go/buf/kafka/v1beta1"
	kafkav1beta1connect "github.com/bufbuild/protokafka/gen/go/buf/kafka/v1beta1/kafkav1beta1connect"
	"github.com/bufbuild/protokafka/internal/examples/internal"
	"google.golang.org/protobuf/proto"
)

func main() {
	internal.Main(run)
}

func run(ctx context.Context) error {
	baseURL, err := internal.GetBaseURL()
	if err != nil {
		return err
	}
	recordServiceClient := kafkav1beta1connect.NewRecordServiceClient(http.DefaultClient, baseURL)

	if _, err := recordServiceClient.ProduceRecord(
		ctx,
		connect.NewRequest(
			&kafkav1beta1.ProduceRecordRequest{
				TopicRef: &kafkav1beta1.TopicRef{
					Value: &kafkav1beta1.TopicRef_Name{
						Name: "topic-1",
					},
				},
				Record: &kafkav1beta1.Record{
					Key:   []byte("key-1"),
					Value: []byte("value-1"),
				},
				PartitionNumber: proto.Int32(0),
			},
		),
	); err != nil {
		return err
	}
	return nil
}
