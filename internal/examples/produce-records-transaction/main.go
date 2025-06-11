// Copyright 2025 Buf Technologies, Inc.
//
// All rights reserved.

// Package main produces multiple records within a transaction.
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
	transactionServiceClient := kafkav1beta1connect.NewTransactionServiceClient(http.DefaultClient, baseURL)
	recordServiceClient := kafkav1beta1connect.NewRecordServiceClient(http.DefaultClient, baseURL)

	beginTransactionResponse, err := transactionServiceClient.BeginTransaction(
		ctx,
		connect.NewRequest(
			&kafkav1beta1.BeginTransactionRequest{
				FenceId: "client-1",
			},
		),
	)
	if err != nil {
		return err
	}
	transactionID := beginTransactionResponse.Msg.GetTransactionId()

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
				Safety: &kafkav1beta1.ProduceRecordRequest_TransactionId{
					TransactionId: transactionID,
				},
			},
		),
	); err != nil {
		return err
	}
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
					Key:   []byte("key-2"),
					Value: []byte("value-2"),
				},
				PartitionNumber: proto.Int32(1),
				Safety: &kafkav1beta1.ProduceRecordRequest_TransactionId{
					TransactionId: transactionID,
				},
			},
		),
	); err != nil {
		return err
	}
	return err

	if _, err := transactionServiceClient.EndTransaction(
		ctx,
		connect.NewRequest(
			&kafkav1beta1.EndTransactionRequest{
				TransactionId: transactionID,
			},
		),
	); err != nil {
		return err
	}
	return nil
}
