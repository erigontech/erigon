package vm

// Layout padding for a same-layout bench pair; never merged.
var layoutPadSink []func() int

func init() { layoutPadSink = []func() int{layoutPad1, layoutPad2} }

//go:noinline
func layoutPad1() int { return 1 }

//go:noinline
func layoutPad2() int { return 2 }
