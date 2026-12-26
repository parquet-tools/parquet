.DEFAULT_GOAL=help

# Required for globs to work correctly
SHELL:=/bin/bash

BUILD_TIME  = $(shell date +%FT%T%z)
BUILD_DIR   = $(CURDIR)/build
GIT_HASH    = $(shell git rev-parse --short HEAD)
PKG_PREFIX  = github.com/parquet-tools/parquet
VERSION     = $(shell git describe --tags --always)

PAGES_DIR    = $(BUILD_DIR)/pages
COVERAGE_CSV ?= $(BUILD_DIR)/coverage.csv
COLLECT_ARGS ?=

# Test files come from pinned commits, so an upstream change cannot alter them unseen.
# TESTDATA_MANIFEST keys both the local copies and the CI cache.
TESTDATA_DIR           = $(BUILD_DIR)/testdata
PARQUET_TESTING_COMMIT = dd09f3582a7aa86ad6cc6d8445972c845b7b9698
PARQUET_TOOLS_COMMIT   = 0ec3f8e0e9a52996b363c4ce064b6f6871cc2618
PARQUET_TESTING_DATA   = https://raw.githubusercontent.com/apache/parquet-testing/$(PARQUET_TESTING_COMMIT)/data
PARQUET_TOOLS_DATA     = https://raw.githubusercontent.com/hangxie/parquet-tools/$(PARQUET_TOOLS_COMMIT)/testdata
TESTDATA_URLS          = $(PARQUET_TESTING_DATA)/bloom_filter.xxhash.bin \
                         $(PARQUET_TESTING_DATA)/datapage_v1-uncompressed-checksum.parquet \
                         $(PARQUET_TESTING_DATA)/data_index_bloom_encoding_stats.parquet \
                         $(PARQUET_TESTING_DATA)/data_index_bloom_encoding_with_length.parquet \
                         $(PARQUET_TESTING_DATA)/old_list_structure.parquet \
                         $(PARQUET_TESTING_DATA)/datapage_v1-corrupt-checksum.parquet \
                         $(PARQUET_TESTING_DATA)/encrypt_columns_and_footer.parquet.encrypted \
                         $(PARQUET_TESTING_DATA)/encrypt_columns_and_footer_ctr.parquet.encrypted \
                         $(PARQUET_TESTING_DATA)/encrypt_columns_and_footer_disable_aad_storage.parquet.encrypted \
                         $(PARQUET_TESTING_DATA)/encrypt_columns_plaintext_footer.parquet.encrypted \
                         $(PARQUET_TESTING_DATA)/uniform_encryption.parquet.encrypted \
                         $(PARQUET_TOOLS_DATA)/dict-page.parquet
# The shredded_variant cases come whole, from a tarball of the same parquet-testing commit.
SHREDDED_VARIANT_URL   = https://codeload.github.com/apache/parquet-testing/tar.gz/$(PARQUET_TESTING_COMMIT)
TESTDATA_MANIFEST      = $(TESTDATA_URLS) $(SHREDDED_VARIANT_URL)
# GitHub's CDN answers some cache misses with a 503, and a download can fail outright; retries back off from 1 s.
# A stalled attempt times out and is retried, and retries stop after five minutes per file.
CURL                   = curl -sSfL --connect-timeout 10 --max-time 120 --retry 10 --retry-all-errors --retry-max-time 300

# go option
CGO_ENABLED := 0
GO          ?= go
PYTHON      ?= python3
GOBIN       = $(shell go env GOPATH)/bin
GOFLAGS     := -trimpath
GOSOURCES   := $(shell find . -type f -name '*.go')
LDFLAGS     := -w -s
SUBMODULES  := source/azblob source/gcs source/gocloud source/hdfs source/http source/s3 source/swift
ALL_MODULES := . $(SUBMODULES)

.EXPORT_ALL_VARIABLES:

.PHONY: all
all: deps tools format lint test example  ## Build all common targets

.PHONY: format
format: tools  ## Format all go code
	@echo "==> Formatting all go code"
	@$(GOBIN)/gofumpt -w -extra $(GOSOURCES)
	@$(GOBIN)/goimports -w -local $(PKG_PREFIX) $(GOSOURCES)

.PHONY: lint
lint: work tools  ## Run static code analysis
	@echo "==> Running static code analysis"
	@$(GOBIN)/golangci-lint cache clean
	@set -euo pipefail; \
	for m in $(ALL_MODULES); do \
		echo "    ==> $$m"; \
		(cd "$$m" && $(GOBIN)/golangci-lint run -c $(CURDIR)/.golangci.yml ./... --timeout 5m); \
	done
	@# Each sub-module ships its own copy of NOTICE, since a module zip only holds its own directory.
	@for m in $(SUBMODULES); do \
		cmp -s NOTICE "$$m/NOTICE" || { echo "$$m/NOTICE is missing or differs from NOTICE"; exit 1; }; \
	done

.PHONY: work
work:  ## Generate go.work for local multi-module development
	@echo "==> Generating go.work"
	@{ \
		echo "go $$(awk '/^go /{print $$2}' go.mod)"; \
		echo ""; \
		echo "use ("; \
		for m in $(ALL_MODULES) example; do \
			if [ "$$m" = "." ]; then \
				printf '\t.\n'; \
			else \
				printf '\t./%s\n' "$$m"; \
			fi; \
		done; \
		echo ")"; \
	} > go.work

.PHONY: deps
deps: work  ## Install prerequisite for build
	@echo "==> Installing prerequisite for build"
	@set -euo pipefail; \
	for m in $(ALL_MODULES) example; do \
		(cd "$$m" && $(GO) mod download); \
	done

.PHONY: tools
tools:  ## Install build tools
	@echo "==> Installing build tools"
	@(cd /tmp; \
		go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.14.0; \
		go install mvdan.cc/gofumpt@latest; \
		go install golang.org/x/tools/cmd/goimports@latest; \
	)

.PHONY: clean
clean:  ## Clean up the build dirs
	@echo "==> Cleaning up build dirs"
	@rm -rf $(BUILD_DIR) vendor .venv go.work go.work.sum
	@find . -name *.parquet | xargs -r rm

.PHONY: testdata
testdata:  ## Download test data from pinned commits of apache/parquet-testing and the parquet-tools CLI
	@set -euo pipefail; \
	if [ "$$(cat $(TESTDATA_DIR)/MANIFEST 2>/dev/null)" != "$(TESTDATA_MANIFEST)" ]; then \
		rm -rf $(TESTDATA_DIR); \
		mkdir -p $(TESTDATA_DIR); \
		echo "$(TESTDATA_MANIFEST)" > $(TESTDATA_DIR)/MANIFEST; \
	fi; \
	cd $(TESTDATA_DIR); \
	for u in $(TESTDATA_URLS); do \
		f="$$(basename $$u)"; \
		if [ ! -f "$$f" ]; then \
			echo "    ==> Downloading $$f"; \
			$(CURL) -o "$$f.part" "$$u" || { rm -f "$$f.part"; exit 1; }; \
			mv "$$f.part" "$$f"; \
		fi; \
	done; \
	if [ ! -d shredded_variant ]; then \
		echo "    ==> Downloading shredded_variant"; \
		$(CURL) -o shredded_variant.tar.gz.part "$(SHREDDED_VARIANT_URL)" || { rm -f shredded_variant.tar.gz.part; exit 1; }; \
		rm -rf shredded_variant.part; \
		mkdir shredded_variant.part; \
		tar -xzf shredded_variant.tar.gz.part -C shredded_variant.part --strip-components=2 \
			"parquet-testing-$(PARQUET_TESTING_COMMIT)/shredded_variant"; \
		rm -f shredded_variant.tar.gz.part; \
		mv shredded_variant.part shredded_variant; \
	fi

# CI-only: prints what make testdata downloads, for the cache key.
.PHONY: testdata-manifest
testdata-manifest:
	@echo "$(TESTDATA_MANIFEST)"

# CI-only: the Go version matrix pays for the tests alone, skipping the coverage
# reports that only matter locally; the published badge and charts are built by
# the pages workflow. Intentionally undocumented in help.
.PHONY: compat-test
compat-test: deps testdata
	@echo "==> Running unit tests"
	@set -euo pipefail; \
	for m in $(ALL_MODULES); do \
		echo "    ==> $$m"; \
		(cd "$$m" && CGO_ENABLED=1 go test -race -count 1 -trimpath ./...); \
	done

# Test the library and adapters against published dependencies. Examples use the workspace.
.PHONY: standalone-test
standalone-test: testdata
	@echo "==> Running standalone module checks (GOWORK=off)"
	@set -euo pipefail; \
	for m in $(ALL_MODULES); do \
		echo "    ==> $$m"; \
		(cd "$$m" && GOWORK=off CGO_ENABLED=1 $(GO) test -mod=readonly -count 1 -trimpath ./...); \
	done

# CI-only: a 32-bit build, where int, uint and uintptr are 32 bits wide; the race detector needs a 64-bit target.
.PHONY: test-386
test-386: deps testdata
	@echo "==> Running unit tests for GOARCH=386"
	@set -euo pipefail; \
	for m in $(ALL_MODULES); do \
		echo "    ==> $$m"; \
		(cd "$$m" && CGO_ENABLED=0 GOARCH=386 go test -count 1 -trimpath ./...); \
	done

.PHONY: test
test: deps testdata  ## Run unit tests and build coverage reports
	@echo "==> Running unit tests with coverage"
	@mkdir -p $(BUILD_DIR)/test
	@set -euo pipefail ; \
		echo "mode: atomic" > $(BUILD_DIR)/test/coverage.out.tmp ; \
		for m in $(ALL_MODULES); do \
			(cd "$$m" && CGO_ENABLED=1 $(GO) test -race -count 1 -trimpath \
				-coverprofile=$(BUILD_DIR)/test/mod.out ./...) ; \
			tail -n +2 $(BUILD_DIR)/test/mod.out >> $(BUILD_DIR)/test/coverage.out.tmp ; \
		done ; \
		rm -f $(BUILD_DIR)/test/mod.out ; \
		grep -v '^$(PKG_PREFIX)/format/' $(BUILD_DIR)/test/coverage.out.tmp > $(BUILD_DIR)/test/coverage.out ; \
		$(GO) tool cover -html=$(BUILD_DIR)/test/coverage.out -o $(BUILD_DIR)/test/coverage.html ; \
		$(GO) tool cover -func=$(BUILD_DIR)/test/coverage.out -o $(BUILD_DIR)/test/coverage.txt ; \
		cat $(BUILD_DIR)/test/coverage.txt

.PHONY: pages
pages: pages-coverage  ## Generate all GitHub Pages content to build/pages/

.PHONY: pages-coverage
pages-coverage: deps testdata  ## Collect coverage history and build charts (COLLECT_ARGS="--start 2024-01-01 --end 2024-06-01")
	@echo "==> Generating coverage history page"
	@mkdir -p $(PAGES_DIR)
	@$(PYTHON) scripts/coverage-history.py $(COLLECT_ARGS) $(PAGES_DIR)/coverage-history.html $(COVERAGE_CSV)
	@echo "==> Generating Go coverage report"
	@mkdir -p $(BUILD_DIR)/test
	@set -euo pipefail ; \
		echo "mode: set" > $(BUILD_DIR)/test/coverage.out.tmp ; \
		for m in $(ALL_MODULES); do \
			(cd "$$m" && CGO_ENABLED=1 $(GO) test -parallel 4 -count 1 -trimpath \
				-coverprofile=$(BUILD_DIR)/test/mod.out ./...) ; \
			tail -n +2 $(BUILD_DIR)/test/mod.out >> $(BUILD_DIR)/test/coverage.out.tmp ; \
		done ; \
		rm -f $(BUILD_DIR)/test/mod.out ; \
		grep -v '^$(PKG_PREFIX)/format/' $(BUILD_DIR)/test/coverage.out.tmp > $(BUILD_DIR)/test/coverage.out ; \
		$(GO) tool cover -html=$(BUILD_DIR)/test/coverage.out -o $(PAGES_DIR)/coverage.html

.PHONY: example
example: deps  ## Build all examples against the current checkout
	@echo "==> Compiling all examples"
	@mkdir -p build/example
	@set -euo pipefail; \
	    cd example; \
	    for DIR in *; do \
	        if [ -d "$${DIR}" ]; then \
	            (go build -tags example -o $(CURDIR)/build/example/ ./$${DIR}); \
	            echo "    ==> example/$${DIR}"; \
	        fi; \
	    done

.PHONY: benchmark
benchmark: work  ## Run benchmark
	@echo "==> Running benchmark"
	@set -euo pipefail; \
	for m in $(ALL_MODULES); do \
		(cd "$$m" && go test -bench ^Benchmark -run=^$$ -count 1 -benchtime 3x -benchmem ./...); \
	done

# Per-target fuzz duration. Override for deeper runs, e.g. make fuzz FUZZTIME=120s
FUZZTIME ?= 10s
# Time to shrink each new interesting input; Go's 60s default can take a whole nightly run.
FUZZMINIMIZETIME ?= 5s
# Packages to fuzz, and a regex of package paths (whole-path match) to leave out.
FUZZ_PKGS ?= ./...
FUZZ_SKIP ?=

.PHONY: fuzz
fuzz: deps  ## Run every fuzz test for FUZZTIME each (default 10s; runs nightly in CI)
	@echo "==> Running fuzz tests (FUZZTIME=$(FUZZTIME) each)"
	@rc=0; \
	for m in $(ALL_MODULES); do \
		for pkg in $$(cd "$$m" && $(GO) list $(FUZZ_PKGS) 2>/dev/null | grep -vxE '$(FUZZ_SKIP)'); do \
			for fn in $$(cd "$$m" && $(GO) test -list '^Fuzz' $$pkg 2>/dev/null | grep '^Fuzz'); do \
				echo "--> $$pkg $$fn"; \
				(cd "$$m" && $(GO) test -run='^$$' -fuzz="^$$fn$$" -fuzztime=$(FUZZTIME) -fuzzminimizetime=$(FUZZMINIMIZETIME) $$pkg 2>&1) | grep -vE "^(fuzz: |PASS$$|ok )"; \
				s=$${PIPESTATUS[0]}; \
				if [ $$s -ne 0 ]; then rc=$$s; fi; \
			done; \
		done; \
	done; \
	exit $$rc

.PHONY: help
help:  ## Print list of Makefile targets
	@grep -E '^[a-zA-Z0-9_-]+:.*?## .*$$' $(MAKEFILE_LIST) | \
	  cut -d ":" -f1- | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}'
