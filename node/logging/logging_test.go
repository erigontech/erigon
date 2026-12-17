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

package logging

import (
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"

	"github.com/erigontech/erigon/common/log/v3"
)

func TestSetupLoggerCmdVerbosity(t *testing.T) {
	previousHandler := log.Root().GetHandler()
	t.Cleanup(func() { log.Root().SetHandler(previousHandler) })

	tests := []struct {
		name           string
		args           []string
		consoleDefault string
		want           log.Lvl
	}{
		{name: "default", want: log.LvlInfo},
		{name: "legacy debug", args: []string{"--verbosity", "debug"}, want: log.LvlDebug},
		{name: "legacy error", args: []string{"--verbosity", "error"}, want: log.LvlError},
		{name: "console only", args: []string{"--log.console.verbosity", "debug"}, want: log.LvlDebug},
		{name: "explicit console default wins", args: []string{"--verbosity", "debug", "--log.console.verbosity", "info"}, want: log.LvlInfo},
		{name: "command default", consoleDefault: "warn", want: log.LvlWarn},
		{name: "legacy overrides command default", args: []string{"--verbosity", "debug"}, consoleDefault: "warn", want: log.LvlDebug},
		{name: "invalid console falls back to legacy", args: []string{"--log.console.verbosity", "invalid", "--verbosity", "error"}, want: log.LvlError},
		{name: "invalid legacy falls back to console default", args: []string{"--verbosity", "invalid"}, consoleDefault: "warn", want: log.LvlWarn},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := &cobra.Command{}
			flags := cmd.PersistentFlags()
			consoleDefault := tt.consoleDefault
			if consoleDefault == "" {
				consoleDefault = LogConsoleVerbosityFlag.Value
			}
			flags.String(LogConsoleVerbosityFlag.Name, consoleDefault, "")
			flags.String(LogVerbosityFlag.Name, LogVerbosityFlag.Value, "")
			flags.String(LogDirVerbosityFlag.Name, LogDirVerbosityFlag.Value, "")
			flags.Bool(LogDirDisableFlag.Name, true, "")
			require.NoError(t, cmd.ParseFlags(tt.args))

			handler := SetupLoggerCmd("test", cmd).GetHandler()
			require.True(t, handler.Enabled(t.Context(), tt.want), "%s logs should be enabled", tt.want)
			require.False(t, handler.Enabled(t.Context(), tt.want+1), "logs more verbose than %s should be filtered out", tt.want)
		})
	}
}
