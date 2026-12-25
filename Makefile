GOLANGCI_LINT ?= $(shell command -v golangci-lint 2>/dev/null || echo $(shell go env GOPATH)/bin/golangci-lint)
CLANG_FORMAT   ?= $(shell command -v clang-format 2>/dev/null || echo $(HOME)/.local/bin/clang-format)
CLANG_TIDY     ?= $(shell command -v clang-tidy 2>/dev/null || echo $(HOME)/.local/bin/clang-tidy)
SHELLCHECK     ?= $(shell command -v shellcheck 2>/dev/null || echo $(HOME)/.local/bin/shellcheck)
CARGO          ?= $(shell command -v cargo 2>/dev/null || echo $(HOME)/.cargo/bin/cargo)
CLANG_BUILTIN_INC ?= $(shell \
	if command -v clang >/dev/null 2>&1; then \
		echo "$$(clang -print-resource-dir)/include"; \
	elif d=$$(ls -d /usr/lib/llvm-*/lib/clang/*/include 2>/dev/null | sort -V | tail -n 1); [ -n "$$d" ]; then \
		echo "$$d"; \
	elif command -v g++ >/dev/null 2>&1; then \
		g++ -print-file-name=include; \
	fi)

CPP_FILES := vecstore/include/*.h vecstore/src/*.h vecstore/src/*.cpp vecstore/cmd/*.cpp vecstore/test/*.cpp
CPP_SRCS  := vecstore/src/*.cpp vecstore/cmd/*.cpp
SH_FILES  := scripts/*.sh scripts/ops/*.sh integration/docker/entrypoint-storage.sh

.PHONY: lint lint-go lint-web lint-rust lint-sh lint-cpp arch-test fmt test

lint: lint-go lint-web lint-rust lint-sh lint-cpp

arch-test:
	go test -v ./archtest -count=1
	python3 scripts/check-cpp-arch.py

lint-go:
	@unformatted="$$(gofmt -l .)"; \
	if [ -n "$$unformatted" ]; then \
		echo "以下文件未按 gofmt 格式化："; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	go vet -tags=docker ./...
	@if [ ! -x "$(GOLANGCI_LINT)" ]; then \
		echo "golangci-lint 未安装，请运行: go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@latest"; \
		exit 1; \
	fi
	"$(GOLANGCI_LINT)" run ./...

lint-web:
	cd web && npm run lint

lint-rust:
	@if [ ! -x "$(CARGO)" ]; then \
		echo "cargo 未安装"; \
		exit 1; \
	fi
	PATH="$(HOME)/.cargo/bin:$$PATH" "$(CARGO)" fmt --manifest-path web/src-tauri/Cargo.toml --check
	PATH="$(HOME)/.cargo/bin:$$PATH" "$(CARGO)" clippy --manifest-path web/src-tauri/Cargo.toml --all-targets -- -D warnings

lint-sh:
	@if [ ! -x "$(SHELLCHECK)" ]; then \
		echo "shellcheck 未安装，请运行: uv tool install shellcheck-py"; \
		exit 1; \
	fi
	"$(SHELLCHECK)" -x -P SCRIPTDIR -S info $(SH_FILES)

lint-cpp:
	python3 scripts/check-cpp-arch.py
	@if [ ! -x "$(CLANG_FORMAT)" ]; then \
		echo "clang-format 未安装，请运行: uv tool install clang-format"; \
		exit 1; \
	fi
	"$(CLANG_FORMAT)" --dry-run --Werror $(CPP_FILES)
	@if [ ! -f build/compile_commands.json ]; then \
		echo "跳过 clang-tidy：未找到 build/compile_commands.json（可运行 cmake -S . -B build -DCMAKE_EXPORT_COMPILE_COMMANDS=ON 生成）"; \
	elif [ ! -x "$(CLANG_TIDY)" ]; then \
		echo "clang-tidy 未安装，请运行: uv tool install clang-tidy"; \
		exit 1; \
	else \
		"$(CLANG_TIDY)" -p build $(if $(CLANG_BUILTIN_INC),--extra-arg=-I$(CLANG_BUILTIN_INC)) $(CPP_SRCS); \
	fi

fmt:
	gofmt -w .
	@if [ -x "$(CARGO)" ]; then PATH="$(HOME)/.cargo/bin:$$PATH" "$(CARGO)" fmt --manifest-path web/src-tauri/Cargo.toml; fi
	@if [ -x "$(CLANG_FORMAT)" ]; then "$(CLANG_FORMAT)" -i $(CPP_FILES); fi

test:
	go test $$(go list ./... | grep -v '/integration') -timeout 180s -count=1
	cd web && npm test
