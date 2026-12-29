// Copyright 2026 The Erigon Authors
// This file is part of Erigon.
//
// Erigon is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// Erigon is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with Erigon. If not, see <http://www.gnu.org/licenses/>.

package eth

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

// A component that dies for good must end Serve with its cause, not leave the
// caller told only that the node stopped.
func TestShutdownOnFatalQueuesTheCause(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(context.Background())
	fatal := make(chan error, 1)
	cause := errors.New("checkpoint sync failed")

	shutdownOnFatal(cancel, fatal, log.New())(cause)

	require.ErrorIs(t, <-fatal, cause)
	require.Error(t, ctx.Err(), "backend context must be cancelled")
}

// An exit with no error of its own is still an exit: Serve waits on the queued
// cause, so without one the node serves nothing and never returns.
func TestShutdownOnFatalQueuesACauseForASilentExit(t *testing.T) {
	t.Parallel()
	_, cancel := context.WithCancel(context.Background())
	defer cancel()
	fatal := make(chan error, 1)

	shutdownOnFatal(cancel, fatal, log.New())(nil)

	require.Error(t, <-fatal)
}

// A cancelled launch is the shutdown the caller asked for, so Serve must end on
// its own terms rather than report the cancellation as a failure.
func TestShutdownOnFatalQueuesNothingForACancelledLaunch(t *testing.T) {
	t.Parallel()
	_, cancel := context.WithCancel(context.Background())
	defer cancel()
	fatal := make(chan error, 1)

	shutdownOnFatal(cancel, fatal, log.New())(context.Canceled)

	require.Empty(t, fatal)
}
