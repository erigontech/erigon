.PHONY: clean setup example run clean

export GOEXPERIMENT ?= jsonv2

tests:
	$(MAKE) -C ../.. test-fixtures-cl

clean:
	rm -rf ../../test-fixtures-cache/cl_mainnet

mainnet:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/ -v --timeout 30m

whisk:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/whisk/ -v --timeout 30m

eip7594:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/eip7594/ -v --timeout 30m

capella:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/capella/ -v --timeout 30m

deneb:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/deneb/ -v --timeout 30m

electra:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=/mainnet/electra/ -v --timeout 30m

fulu:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -tags=spectest -run='^Test$$/mainnet/fulu/' -v --timeout 30m

gloas:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -tags=spectest -run='^Test$$/mainnet/gloas/' -v --timeout 30m

pq_leaf_skips = map(select(.Test? | strings | split("/") | length == 7)) | group_by(.Test) | \
	length == 1334 and all(.[]; last.Action == "skip" and \
		[.[] | .Output // empty | select(test("^\\s*(===|---) ") | not) | \
		 sub("^\\s*\\S+\\.go:[0-9]+: "; "")] == ["pq handler not implemented\n"])

.PHONY: pq
pq: SHELL := bash
pq: .SHELLFLAGS := -o pipefail -c
pq:
	go test -count=1 -tags=spectest,spectest_pq -run='^TestPQCaseCounts$$' -json . | jq -es '$(pq_leaf_skips)'
