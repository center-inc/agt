# agt build + install.
#
#   make              build ./bin/agt, ./bin/agtd and ./bin/agtop
#   make install      install them into $(BINDIR) (default ~/.local/bin, no sudo),
#                     plus an `atop` -> agtop symlink (set ALIASES= to skip)
#   make uninstall    remove them again
#
# Override the location with PREFIX or BINDIR, e.g.
#   make install PREFIX=/usr/local        (may need sudo)
#   make install BINDIR=~/bin

PREFIX ?= $(HOME)/.local
BINDIR ?= $(PREFIX)/bin

GO      ?= go
GOFLAGS ?= -trimpath
# Override for releases: make install VERSION=v0.1.0
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
LDFLAGS := -X github.com/center-inc/agt/internal/version.Version=$(VERSION)
BINS    := agt agtd agtop
# Local-only convenience links (name=target). Not for distro packages: Linux
# already has an unrelated `atop`.
ALIASES ?= atop=agtop

.PHONY: all build install uninstall test vet clean $(addprefix bin/,$(BINS))

all: build

build: $(addprefix bin/,$(BINS))

# Always defer to the Go build cache rather than tracking sources in make.
$(addprefix bin/,$(BINS)): bin/%:
	$(GO) build $(GOFLAGS) -ldflags '$(LDFLAGS)' -o $@ ./cmd/$*

# Copy to a temp name and rename into place: replacing a binary's inode in place
# can get it SIGKILLed by macOS code-signing checks if it's currently running.
install: build
	@mkdir -p "$(BINDIR)"
	@for b in $(BINS); do \
		install -m 0755 "bin/$$b" "$(BINDIR)/.$$b.tmp" && \
		mv -f "$(BINDIR)/.$$b.tmp" "$(BINDIR)/$$b" && \
		echo "installed $(BINDIR)/$$b"; \
	done
	@for a in $(ALIASES); do \
		ln -sfn "$${a#*=}" "$(BINDIR)/$${a%%=*}" && echo "linked $(BINDIR)/$${a%%=*} -> $${a#*=}"; \
	done
	@case ":$$PATH:" in *":$(BINDIR):"*) ;; \
		*) echo "note: $(BINDIR) is not on your PATH; add it to your shell profile." ;; \
	esac

uninstall:
	@for b in $(BINS) $(foreach a,$(ALIASES),$(firstword $(subst =, ,$(a)))); do \
		rm -f "$(BINDIR)/$$b" && echo "removed $(BINDIR)/$$b"; \
	done

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

clean:
	rm -rf bin
