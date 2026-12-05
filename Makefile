GO ?= go
GOOS ?= linux
GOARCH ?= $(shell $(GO) env GOARCH)

.PHONY: build check
build:
	mkdir -p bin
	CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(GOARCH) $(GO) build -trimpath -o bin/ychebka-controller ./cmd/controller
	CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(GOARCH) $(GO) build -trimpath -o bin/ychebka-agent ./cmd/agent
	CGO_ENABLED=0 GOOS=$(GOOS) GOARCH=$(GOARCH) $(GO) build -trimpath -o bin/ychebka-workload ./cmd/workload

check:
	$(GO) vet ./...
	$(GO) test -race ./...
	bash -n deploy/install.sh
	bash -n deploy/pki.sh
	bash -n scripts/lima-deploy.sh
	bash -n scripts/lima-demo.sh
