.PHONY: clean setup example run mainnet minimal tests-minimal check-mainnet-guard

export GOEXPERIMENT ?= jsonv2

tests:
	$(MAKE) -C ../.. test-fixtures-cl

tests-minimal:
	$(MAKE) -C ../.. test-fixtures-cl-minimal

clean:
	rm -rf ../../test-fixtures-cache/cl_mainnet ../../test-fixtures-cache/cl_minimal

mainnet minimal check-mainnet-guard: SHELL := bash

run-spec = CGO_CFLAGS=-D__BLST_PORTABLE__ go test -run='$(1)' -v --timeout 30m | \
	awk -F/ '{ print; fflush() } NF == 7 && $$1 ~ /--- PASS: Test$$/ { passed++ } \
		END { print passed+0, "$(2) spec cases passed"; exit !passed }'

mainnet:
	set -o pipefail && $(call run-spec,Test/mainnet/,mainnet)

minimal: export ERIGON_CL_SPECTEST_PRESET := minimal
minimal:
	set -o pipefail && $(call run-spec,Test/minimal/$(FORK),$(strip minimal $(FORK)))

check-mainnet-guard:
	@$(call run-spec,^$$,mainnet); \
		status="$${PIPESTATUS[*]}"; \
		[[ "$$status" == "0 1" ]] || { echo "Expected Go to pass and the empty run to fail, got $$status"; exit 1; }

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

izar:
	CGO_CFLAGS=-D__BLST_PORTABLE__ go test -tags=spectest -run=/mainnet/izar/ -v --timeout 30m
