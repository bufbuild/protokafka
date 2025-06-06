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

package main

import (
	"context"

	kafkav1beta1 "github.com/bufbuild/protokafka/internal/examples/gen/go/buf/kafka/v1beta1"
	kafkav1beta1connect "github.com/bufbuild/protokafka/internal/examples/gen/go/buf/kafka/v1beta1/kafkav1beta1connect"
	"github.com/bufbuild/protokafka/internal/examples/internal"
)

var _ = kafkav1beta1.ACL{}
var _ kafkav1beta1connect.ACLServiceClient

func main() {
	internal.Main(run)
}

func run(ctx context.Context) error {
	return nil
}
