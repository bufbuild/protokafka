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

package internal

import (
	"context"
	"fmt"
	"os"

	"buf.build/go/interrupt"
)

// DefaultBaseAddress is the default address for a Connect client to connect to.
const DefaultBaseAddress = "localhost:9092"

// Main is a convenience function to setup a main for our examples.
//
// It handles interrupts and passes a context to a run function.
func Main(run func(context.Context) error) {
	if err := run(interrupt.Handle(context.Background())); err != nil {
		if errString := err.Error(); errString != "" {
			_, _ = fmt.Fprintln(os.Stderr, errString)
		}
		os.Exit(1)
	}
}

// GetBaseURL gets a base HTTP URL for a Connect client to connect to.
//
// If there is one argument, this returns "http://arg". Otherwise, this returns
// "http://DefaultServerAddress".
func GetBaseURL() (string, error) {
	switch len(os.Args) {
	case 1:
		return "http://" + DefaultBaseAddress, nil
	case 2:
		return "http://" + os.Args[1], nil
	default:
		return "", fmt.Errorf("expected at most one arg (address) but got %d", len(os.Args)-1)
	}
}
