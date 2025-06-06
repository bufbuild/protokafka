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

// Package main implements the simplest possible call to produce a record.
//
// The record will be sent to a partition based on a hash of its key, or to a
// random partition if no key is present.
package main

import (
	"context"
	"net/http"

	"connectrpc.com/connect"
	kafkav1beta1 "github.com/bufbuild/protokafka/internal/examples/gen/go/buf/kafka/v1beta1"
	kafkav1beta1connect "github.com/bufbuild/protokafka/internal/examples/gen/go/buf/kafka/v1beta1/kafkav1beta1connect"
	"github.com/bufbuild/protokafka/internal/examples/internal"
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
			},
		),
	); err != nil {
		return err
	}
	return nil
}
