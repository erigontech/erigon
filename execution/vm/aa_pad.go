package vm

var padSink int

//go:noinline
func pad1(x int) int {
	x = x*31 + 1
	x = x*31 + 2
	return x
}

func init() { padSink = pad1(padSink) }
