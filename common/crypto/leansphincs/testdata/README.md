# leanSPHINCS test vectors

`reference.json` contains all 37 `test_python_*` cases from
[ethereum/lean-sphincs](https://github.com/ethereum/lean-sphincs/blob/27c690a43fef4df2077002ab50bbbd0fd5c79f49/evm/test/LeanSphincs.t.sol).
The ten `check` cases are valid. The 27 `refused` cases cover an incorrect
root or a WOTS+C digit sum one above or below the target at each layer. The
JSON omits Solidity ABI padding: the public key joins the first 20 bytes of
`P` and the first 20 bytes of `root`, the message joins `m0` and the first
eight bytes of `m1`, and each signature is copied verbatim.

`top-leaf.bin` is a separate frame-style proof produced by the reference
signer: a 32-byte sighash right-padded with eight zero bytes to the 40-byte
message, stored as `message || publicKey || signature`.

## License for reference.json

MIT License

Copyright (c) 2026

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
