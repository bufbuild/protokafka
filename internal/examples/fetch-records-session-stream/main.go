// Copyright 2025 Buf Technologies, Inc.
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
	kafkav1beta1 "github.com/bufbuild/protokafka/gen/go/buf/kafka/v1beta1"
	kafkav1beta1connect "github.com/bufbuild/protokafka/gen/go/buf/kafka/v1beta1/kafkav1beta1connect"
	"github.com/bufbuild/protokafka/internal/examples/internal"
)

func main() {
	internal.Main(run)
}

func run(ctx context.Context) (retErr error) {
	baseURL, err := internal.GetBaseURL()
	if err != nil {
		return err
	}
	groupOffsetServiceClient := kafkav1beta1connect.NewGroupOffsetServiceClient(http.DefaultClient, baseURL)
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

	// Track offsets: topicID -> partitionNumber -> nextOffset
	offsetMap := make(map[string]map[int32]int64)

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

			// Track the next offset for this topic/partition
			topicID := value.GetTopicId()
			partitionNumber := value.GetPartitionNumber()
			nextOffset := value.GetNextOffset()

			if offsetMap[topicID] == nil {
				offsetMap[topicID] = make(map[int32]int64)
			}
			offsetMap[topicID][partitionNumber] = nextOffset
		}
	}

	// Update group offsets with all collected offsets
	if len(offsetMap) > 0 {
		var updateValues []*kafkav1beta1.UpdateGroupOffsetsRequest_Value
		for topicID, partitionOffsets := range offsetMap {
			for partitionNumber, nextOffset := range partitionOffsets {
				updateValues = append(updateValues, &kafkav1beta1.UpdateGroupOffsetsRequest_Value{
					GroupId: "group-1",
					TopicRef: &kafkav1beta1.TopicRef{
						Value: &kafkav1beta1.TopicRef_Id{
							Id: topicID,
						},
					},
					PartitionNumber: partitionNumber,
					Offset:          nextOffset,
					GroupSessionId:  groupSessionID,
				})
			}
		}
		if _, err := groupOffsetServiceClient.UpdateGroupOffsets(
			ctx,
			connect.NewRequest(
				&kafkav1beta1.UpdateGroupOffsetsRequest{
					Values: updateValues,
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
