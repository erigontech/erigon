package bn254

var layoutPadWords = [4]uint64{1, 2, 3, 4}

//go:noinline
func layoutPad() bool {
	return layoutPadWords[0]*layoutPadWords[1]+layoutPadWords[2]*layoutPadWords[3] == 14
}

var _ = layoutPad()
