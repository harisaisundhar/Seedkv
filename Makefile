.PHONY: build test race lint vet sim sweep bugs proto cluster bench docker clean

SEEDS ?= 1000
NODES ?= 3,5
PAR   ?= 8
VERSION ?= $(shell git describe --tags --always 2>/dev/null || echo dev)
LDFLAGS := -s -w -X main.version=$(VERSION)

build:
	go build -trimpath -ldflags "$(LDFLAGS)" -o bin/ ./cmd/...

test:
	go vet ./...
	go test -short ./...

race:
	go test -race -short ./...

vet:
	go vet ./...

lint: vet
	test -z "$$(gofmt -l .)" || (gofmt -l . && false)
	staticcheck ./...

# The unmutated build must stay clean: exits non-zero on any violation.
sim: build
	./bin/seedkv-sim sweep --seeds $(SEEDS) --nodes $(NODES) --parallel $(PAR) > results/sweep-$(SEEDS).json

sweep: sim

# Plant each of the 17 corpus bugs (build tags), hunt it, minimize, replay 3x.
bugs: build
	./bin/seedkv-sim bugs --parallel $(PAR)

proto:
	protoc --go_out=. --go_opt=module=github.com/harisaisundhar/seedkv \
	  --go-grpc_out=. --go-grpc_opt=module=github.com/harisaisundhar/seedkv api/seedkvpb/*.proto

cluster:
	cluster/run.sh

# Smoke load only. The YCSB module (bench/) is not written yet: see docs/ISSUES.md.
bench: build
	./bin/seedkvctl bench --ops 10000 --conc 32

docker:
	docker build -t seedkv:dev --build-arg VERSION=$(VERSION) .

clean:
	rm -rf bin tmp dist artifacts
