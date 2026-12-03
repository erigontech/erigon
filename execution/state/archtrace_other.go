//go:build !linux

package state

func threadUsage() TraceIO { return TraceIO{} }
