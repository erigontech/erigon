// Copyright 2013 The Go Authors. All rights reserved.
// Use of this source code is governed by a BSD-style
// license that can be found in the LICENSE file.

// Adapted from: https://golang.org/src/crypto/cipher/xor_test.go

package bitutil

import (
	"testing"
)

// Benchmarks the potentially optimized bit testing performance.
func BenchmarkFastTest1KB(b *testing.B) { benchmarkFastTest(b, 1024) }

func BenchmarkFastTest2KB(b *testing.B) { benchmarkFastTest(b, 2048) }

func BenchmarkFastTest4KB(b *testing.B) { benchmarkFastTest(b, 4096) }

// Benchmarks the baseline bit testing performance.
func BenchmarkBaseTest1KB(b *testing.B) { benchmarkBaseTest(b, 1024) }

func BenchmarkBaseTest2KB(b *testing.B) { benchmarkBaseTest(b, 2048) }

func BenchmarkBaseTest4KB(b *testing.B) { benchmarkBaseTest(b, 4096) }

func benchmarkFastTest(b *testing.B, size int) {
	b.Helper()
	p := make([]byte, size)
	a := false
	for b.Loop() {
		a = a != TestBytes(p)
	}
	GloBool = a // Use of benchmark "result" to prevent total dead code elimination.
}

func benchmarkBaseTest(b *testing.B, size int) {
	b.Helper()
	p := make([]byte, size)
	a := false
	for b.Loop() {
		a = a != safeTestBytes(p)
	}
	GloBool = a // Use of benchmark "result" to prevent total dead code elimination.
}
