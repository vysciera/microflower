.PHONY: test build static-image install uninstall
VERSION ?= 0.3.0
PREFIX ?= /usr/local

test:
	go test ./...

build:
	CGO_ENABLED=1 go build -trimpath -ldflags="-s -w -X main.version=$(VERSION)" -o bin/microflower ./cmd/microflower

static-image:
	docker build -f Dockerfile.static -t microflower-static:local .

install: build
	sudo install -m 0755 bin/microflower $(PREFIX)/bin/microflower
	sudo install -d -m 0755 /etc/microflower /run/microflower /run/microflower/caddy
	sudo install -m 0644 systemd/microflower.service /etc/systemd/system/microflower.service
	@if [ ! -f /etc/microflower/microflower.env ]; then sudo install -m 0600 microflower.env.example /etc/microflower/microflower.env; fi
	sudo systemctl daemon-reload
	sudo systemctl enable microflower

uninstall:
	sudo systemctl disable --now microflower || true
	sudo rm -f /etc/systemd/system/microflower.service $(PREFIX)/bin/microflower
	sudo systemctl daemon-reload
