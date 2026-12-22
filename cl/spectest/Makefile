.PHONY: clean setup example run clean

export GOEXPERIMENT ?= jsonv2

tests:
	$(MAKE) -C ../.. test-fixtures-cl

clean:
	rm -rf ../../test-fixtures-cache/cl_mainnet

mainnet: SHELL := bash
mainnet:
	set -o pipefail && CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run=Test/mainnet/ -v --timeout 30m | \
		awk -F/ '{ print } NF == 7 && $$1 ~ /--- PASS: Test$$/ && $$2 == "mainnet" { passed++ } \
			END { print passed+0, "mainnet spec cases passed"; exit !passed }'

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
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -tags=spectest -run=/mainnet/fulu/ -v --timeout 30m

gloas:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -tags=spectest -run=/mainnet/gloas/ -v --timeout 30m
