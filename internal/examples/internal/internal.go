// Copyright 2025-2026 Buf Technologies, Inc.
//
// All rights reserved.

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
