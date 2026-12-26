package spectest

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"

	"github.com/erigontech/erigon/cl/clparams"
	"github.com/erigontech/erigon/cl/transition/machine"
)

type TestCase struct {
	ConfigName    string
	ForkPhaseName string
	RunnerName    string
	HandlerName   string
	SuiteName     string
	CaseName      string

	Machine machine.Interface
}

func (t *TestCase) Version() clparams.StateVersion {
	v, _ := clparams.StringToClVersion(t.ForkPhaseName)
	return v
}

func (t *TestCase) path() [6]string {
	return [6]string{t.ConfigName, t.ForkPhaseName, t.RunnerName, t.HandlerName, t.SuiteName, t.CaseName}
}

func ReadTestCases(root fs.FS) (out []TestCase, err error) {
	if err := fs.WalkDir(root, ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		// Skip hidden folders (those starting with '.')
		if path != "." && strings.HasPrefix(d.Name(), ".") {
			return fs.SkipDir
		}

		// TODO: probably we can do more sanitation here
		pathList := strings.Split(path, "/")
		if len(pathList) != 6 {
			return nil
		}
		if pathList[0] != Preset {
			return fmt.Errorf("case of preset %q in a %q run: %s", pathList[0], Preset, path)
		}
		c := TestCase{
			ConfigName:    pathList[0],
			ForkPhaseName: pathList[1],
			RunnerName:    pathList[2],
			HandlerName:   pathList[3],
			SuiteName:     pathList[4],
			CaseName:      pathList[5],
		}
		out = append(out, c)
		return fs.SkipDir
	}); err != nil {
		return out, err
	}
	if len(out) == 0 {
		return nil, errors.New("no spec test cases found")
	}
	return out, nil
}
