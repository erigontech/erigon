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

// Package mapreduce maps block partitions through external processes and reduces their partials.
package mapreduce

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// Range is the blocks [From, To) of a partition.
type Range struct{ From, To uint64 }

// Runner runs a map or a reduce: it reads its input on stdin and writes its output on stdout.
type Runner interface {
	// Identity names what the runner computes, so that a partial records what made it.
	Identity() (string, error)
	Run(ctx context.Context, stdin io.Reader, stdout io.Writer) error
}

// Subprocess runs a local binary with an empty environment. It is not sandboxed.
type Subprocess struct {
	Path string
	Args []string
}

// Identity hashes the binary and its arguments.
func (s Subprocess) Identity() (string, error) {
	f, err := os.Open(s.Path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	for _, arg := range s.Args {
		hashField(h, arg)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s Subprocess) Run(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	cmd := exec.CommandContext(ctx, s.Path, s.Args...)
	cmd.Env = []string{}
	return run(cmd, s.Path, stdin, stdout)
}

// Container runs an image, pinned by digest, with no network, a read-only root filesystem and no
// capabilities.
type Container struct {
	Image string // repository@sha256:<digest>, or the image ID sha256:<digest>
	Args  []string
}

// Identity hashes the image digest and the arguments.
func (c Container) Identity() (string, error) {
	digest := c.Image
	if _, d, ok := strings.Cut(c.Image, "@"); ok {
		digest = d
	}
	hexDigest, ok := strings.CutPrefix(digest, "sha256:")
	if _, err := hex.DecodeString(hexDigest); !ok || err != nil || len(hexDigest) != 2*sha256.Size {
		return "", fmt.Errorf("image %s is not pinned by a sha256 digest", c.Image)
	}
	h := sha256.New()
	hashField(h, digest)
	for _, arg := range c.Args {
		hashField(h, arg)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (c Container) Run(ctx context.Context, stdin io.Reader, stdout io.Writer) error {
	args := append([]string{"run", "--rm", "-i", "--network", "none", "--read-only", "--cap-drop", "ALL",
		"--security-opt", "no-new-privileges", c.Image}, c.Args...)
	return run(exec.CommandContext(ctx, "docker", args...), c.Image, stdin, stdout)
}

func run(cmd *exec.Cmd, name string, stdin io.Reader, stdout io.Writer) error {
	var stderr bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%s: %w: %s", name, err, bytes.TrimSpace(stderr.Bytes()))
	}
	return nil
}

func PartialName(r Range, id string) string {
	return fmt.Sprintf("%012d-%012d-%s.arrow", r.From, r.To, id)
}

// Map runs m over the partition r that input writes and returns the path of its partial in dir.
// An existing partial of the same partition and map is returned without running m.
func Map(ctx context.Context, m Runner, r Range, input Input, dir string) (string, error) {
	id, err := m.Identity()
	if err != nil {
		return "", err
	}
	return reuseOrWrite(filepath.Join(dir, PartialName(r, id)), func(w io.Writer) error { return feed(ctx, m, input, w) })
}

// Input writes a runner's input. It runs only when the runner does.
type Input func(w io.Writer) error

// feed runs runner on what input writes. An input that fails fails the run, whatever the runner
// made of the input it got.
func feed(ctx context.Context, runner Runner, input Input, w io.Writer) error {
	pr, pw := io.Pipe()
	written := make(chan error, 1)
	go func() {
		err := input(pw)
		pw.CloseWithError(err)
		written <- err
	}()
	runErr := runner.Run(ctx, pr, w)
	_ = pr.Close()
	if err := <-written; err != nil && !errors.Is(err, io.ErrClosedPipe) {
		return err
	}
	return runErr
}

func hashField(h hash.Hash, field string) {
	_ = binary.Write(h, binary.BigEndian, uint64(len(field)))
	h.Write([]byte(field))
}

// reuseOrWrite returns the partial at path, writing it first if it does not exist.
func reuseOrWrite(path string, write func(io.Writer) error) (string, error) {
	if _, err := os.Stat(path); err == nil {
		return path, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return path, writeAtomically(path, func(f *os.File) error {
		if err := write(f); err != nil {
			return err
		}
		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return err
		}
		return checkArrowStream(f)
	})
}

func checkArrowStream(r io.Reader) error {
	ir, err := ipc.NewReader(r)
	if err != nil {
		return fmt.Errorf("output is not an Arrow IPC stream: %w", err)
	}
	defer ir.Release()
	for ir.Next() {
	}
	if err := ir.Err(); err != nil {
		return fmt.Errorf("output is not an Arrow IPC stream: %w", err)
	}
	return nil
}

// writeAtomically makes path appear only once write has succeeded, so that a partial that exists
// is a complete one.
func writeAtomically(path string, write func(*os.File) error) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = tmp.Close()
			_ = os.Remove(tmp.Name())
		}
	}()
	err = write(tmp)
	if err != nil {
		return err
	}
	err = tmp.Sync()
	if err != nil {
		return err
	}
	err = tmp.Close()
	if err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// Reduce reduces partials with red, fanIn at a time, until one is left, and returns its path in
// dir. red must be associative and write the schema it reads, as what it writes is reduced again.
func Reduce(ctx context.Context, red Runner, partials []string, fanIn int, dir string) (string, error) {
	if fanIn < 2 {
		return "", fmt.Errorf("reduce fan-in %d: at least 2 partials must be reduced at a time", fanIn)
	}
	if len(partials) == 0 {
		return "", errors.New("no partials to reduce")
	}
	id, err := red.Identity()
	if err != nil {
		return "", err
	}
	level := partials
	for {
		var next []string
		for group := range slices.Chunk(level, fanIn) {
			reduced, err := reduceGroup(ctx, red, id, group, dir)
			if err != nil {
				return "", err
			}
			next = append(next, reduced)
		}
		if len(next) == 1 {
			return next[0], nil
		}
		level = next
	}
}

// reduceGroup names its output after the reducer and its inputs, so that an existing one is reused.
func reduceGroup(ctx context.Context, red Runner, id string, group []string, dir string) (string, error) {
	h := sha256.New()
	hashField(h, id)
	for _, p := range group {
		hashField(h, filepath.Base(p))
	}
	return reuseOrWrite(filepath.Join(dir, "reduce-"+hex.EncodeToString(h.Sum(nil))+".arrow"), func(w io.Writer) error {
		return feed(ctx, red, func(pw io.Writer) error { return concat(group, pw) }, w)
	})
}

// concat writes the record batches of the partials, which must share a schema, as one stream.
func concat(partials []string, w io.Writer) error {
	var schema *arrow.Schema
	var iw *ipc.Writer
	for _, p := range partials {
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		r, err := ipc.NewReader(f)
		if err != nil {
			_ = f.Close()
			return fmt.Errorf("%s: %w", p, err)
		}
		if schema == nil {
			schema = r.Schema()
			iw = ipc.NewWriter(w, ipc.WithSchema(schema))
		} else if !schema.Equal(r.Schema()) {
			r.Release()
			_ = f.Close()
			return fmt.Errorf("%s: schema %s differs from %s", p, r.Schema(), schema)
		}
		for r.Next() {
			if err := iw.Write(r.RecordBatch()); err != nil {
				r.Release()
				_ = f.Close()
				return err
			}
		}
		err = r.Err()
		r.Release()
		_ = f.Close()
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
	}
	return iw.Close()
}
