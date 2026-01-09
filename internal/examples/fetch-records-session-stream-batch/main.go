// Copyright 2025-2026 Buf Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package main implements fetching of records using StreamGroupSession.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"

	"connectrpc.com/connect"
	"github.com/bufbuild/protokafka/internal/examples/internal"
	kafkav1beta1 "github.com/bufbuild/protokafka/internal/gen/go/buf/kafka/v1beta1"
	kafkav1beta1connect "github.com/bufbuild/protokafka/internal/gen/go/buf/kafka/v1beta1/kafkav1beta1connect"
)

func main() {
	internal.Main(run)
}

func run(ctx context.Context) (retErr error) {
	baseURL, err := internal.GetBaseURL()
	if err != nil {
		return err
	}
	groupSessionServiceClient := kafkav1beta1connect.NewGroupSessionServiceClient(http.DefaultClient, baseURL)
	recordServiceClient := kafkav1beta1connect.NewRecordServiceClient(http.DefaultClient, baseURL)

	groupSessionStream, err := groupSessionServiceClient.StreamGroupSession(
		ctx,
		connect.NewRequest(
			&kafkav1beta1.StreamGroupSessionRequest{
				GroupId:          "group-1",
				TopicNamePattern: "topic-foo-.*",
			},
		),
	)
	if err != nil {
		return err
	}
	defer func() {
		retErr = errors.Join(retErr, groupSessionStream.Close())
	}()
	if !groupSessionStream.Receive() {
		return groupSessionStream.Err()
	}
	groupSessionID := groupSessionStream.Msg().GetGroupSessionId()

	for i := 0; i < 10; i++ {
		fetchGroupSessionRecordsResponse, err := recordServiceClient.FetchGroupSessionRecords(
			ctx,
			connect.NewRequest(
				&kafkav1beta1.FetchGroupSessionRecordsRequest{
					GroupSessionId: groupSessionID,
				},
			),
		)
		if err != nil {
			return err
		}
		for _, value := range fetchGroupSessionRecordsResponse.Msg.GetValues() {
			for _, record := range value.GetRecords() {
				if err := processRecord(
					value.GetTopicId(),
					value.GetTopicName(),
					int(value.GetPartitionNumber()),
					record,
				); err != nil {
					return err
				}
			}
		}
		if _, err := recordServiceClient.CommitFetchRecordBatch(
			ctx,
			connect.NewRequest(
				&kafkav1beta1.CommitFetchRecordBatchRequest{
					GroupSessionId: groupSessionID,
					BatchId:        fetchGroupSessionRecordsResponse.Msg.GetBatchId(),
				},
			),
		); err != nil {
			return err
		}
	}

	return nil
}

func processRecord(
	topicID string,
	topicName string,
	partitionNumber int,
	record *kafkav1beta1.Record,
) error {
	log.Printf("topicID=%s topicName=%s partitionNumber=%d record=%v\n", topicID, topicName, partitionNumber, record)
	return nil
}
