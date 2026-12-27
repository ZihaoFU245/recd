GO ?= go
TEST_FLAGS ?=

.PHONY: build test race vet check bench clean media-tools

build:
	$(GO) build -o ./recd .

test:
	$(GO) test $(TEST_FLAGS) ./...

race:
	$(GO) test -race -count=1 $(TEST_FLAGS) ./...

vet:
	$(GO) vet ./...

# Require the media tests to run during the pre-commit check.
check: media-tools build vet race

media-tools:
	@command -v ffmpeg >/dev/null || { echo "ffmpeg is required for make check" >&2; exit 1; }
	@command -v ffprobe >/dev/null || { echo "ffprobe is required for make check" >&2; exit 1; }

bench:
	$(GO) test ./recorder -run '^$$' -bench SingleFragment -benchmem

clean:
	$(RM) ./recd
