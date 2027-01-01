// Package archtest enforces Stratum's Go architectural boundaries and
// structural invariants via static AST inspection (go/parser + go/ast).
//
// Unlike import-only linters (e.g. depguard), these tests also verify deeper
// semantic contracts directly from the AST:
//   - Go layered dependency boundaries across the entire module
//   - ControlPlane / DataPlane interface purity (no physical leakage)
//   - Raft state machine apply-path purity (ADR-0011: no RPC/IO/goroutines/sleep)
//   - Centralized gRPC dialing via internal/rpcpool
//   - Castagnoli CRC-32C uniformity for persistence checksums (ADR-0019)
//   - Zero hidden func init() side effects and zero testing imports in prod code
package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

const modulePrefix = "stratum/"

type parsedFile struct {
	relPath string
	pkgDir  string // slash-separated dir relative to repo root
	isTest  bool
	fset    *token.FileSet
	file    *ast.File
}

// repoRoot walks upward from the test working directory until it locates go.mod.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not locate go.mod above %s", dir)
		}
		dir = parent
	}
}

// parseGoFiles parses Go files under the specified repo-relative root directories
// (or the entire repo when subdirs is empty), skipping generated and non-Go trees.
func parseGoFiles(t *testing.T, mode parser.Mode, includeTests bool, subdirs ...string) []parsedFile {
	t.Helper()
	root := repoRoot(t)
	if len(subdirs) == 0 {
		subdirs = []string{"."}
	}

	skipDirs := map[string]bool{
		".git":         true,
		".idea":        true,
		".agents":      true,
		".codex":       true,
		".reasonix":    true,
		"build":        true,
		"docs":         true,
		"faiss":        true,
		"run":          true,
		"tmp":          true,
		"vecstore":     true,
		"web":          true,
		"node_modules": true,
	}

	var out []parsedFile
	for _, sub := range subdirs {
		base := filepath.Join(root, sub)
		if _, err := os.Stat(base); os.IsNotExist(err) {
			continue
		}
		err := filepath.WalkDir(base, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			name := d.Name()
			if d.IsDir() {
				if skipDirs[name] || strings.HasPrefix(name, "docs.bak") {
					return filepath.SkipDir
				}
				return nil
			}
			if !strings.HasSuffix(name, ".go") {
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rel = filepath.ToSlash(rel)
			// Skip protobuf generated files.
			if strings.HasPrefix(rel, "api/proto/") && strings.HasSuffix(name, ".pb.go") {
				return nil
			}
			isTest := strings.HasSuffix(name, "_test.go")
			if isTest && !includeTests {
				return nil
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, path, nil, mode)
			if err != nil {
				return fmt.Errorf("parse %s: %w", rel, err)
			}
			out = append(out, parsedFile{
				relPath: rel,
				pkgDir:  filepath.ToSlash(filepath.Dir(rel)),
				isTest:  isTest,
				fset:    fset,
				file:    f,
			})
			return nil
		})
		if err != nil {
			t.Fatalf("walk %s: %v", sub, err)
		}
	}
	return out
}

func importPathOf(spec *ast.ImportSpec) string {
	p, err := strconv.Unquote(spec.Path.Value)
	if err != nil {
		return strings.Trim(spec.Path.Value, `"`)
	}
	return p
}

func importAliasFor(f *ast.File, targetPath string) (alias string, found bool) {
	for _, imp := range f.Imports {
		if importPathOf(imp) != targetPath {
			continue
		}
		if imp.Name != nil {
			return imp.Name.Name, true
		}
		parts := strings.Split(targetPath, "/")
		return parts[len(parts)-1], true
	}
	return "", false
}

func matchesPrefix(pkg, prefix string) bool {
	return pkg == prefix || strings.HasPrefix(pkg, prefix+"/")
}

// TestArch_GoLayerDependencies verifies the module's layered dependency rules
// directly from the Go AST import graph (mirrors and complements .golangci.yml depguard).
func TestArch_GoLayerDependencies(t *testing.T) {
	foundationPkgs := []string{
		"internal/types",
		"internal/errors",
		"internal/fsutil",
		"internal/pebbleutil",
		"internal/bloom",
		"internal/authmeta",
		"internal/nodestate",
		"internal/owner",
		"internal/gcbarrier",
	}
	storageDataPkgs := []string{
		"internal/storage",
		"internal/wal",
		"internal/kvstorage",
		"internal/chunkdoc",
		"internal/docstore",
		"internal/tombstone",
		"internal/versiondoc",
		"internal/versionview",
		"internal/rpcpool",
		"internal/chunkstore",
		"internal/embed",
		"internal/splitter",
		"internal/wire",
		"internal/index",
	}
	upperClusterImports := []string{
		"stratum/internal/raft",
		"stratum/internal/kvraft",
		"stratum/internal/plane",
		"stratum/internal/router",
		"stratum/internal/sync",
	}

	// Explicit, reviewed exceptions for black-box *_test.go files that verify
	// cross-package invariants (e.g. hash consistency across layers).
	allowedTestImports := map[string]map[string]bool{
		"internal/versionview/store_test.go": {
			"stratum/internal/sync": true, // ComputeDocIDSetHash 跨包一致性校验
		},
	}

	files := parseGoFiles(t, parser.ImportsOnly, true)
	var violations []string

	check := func(pf parsedFile, imp *ast.ImportSpec, impPath string) {
		if pf.isTest && allowedTestImports[pf.relPath][impPath] {
			return
		}
		pos := pf.fset.Position(imp.Pos())
		report := func(rule, reason string) {
			violations = append(violations, fmt.Sprintf("%s:%d [%s]: imports %q — %s", pf.relPath, pos.Line, rule, impPath, reason))
		}

		// 1. No package may import cmd/
		if matchesPrefix(impPath, modulePrefix+"cmd") {
			report("no-cmd-import", "禁止任何包反向依赖 cmd/ 入口层")
		}

		// 2. api/ boundary
		if matchesPrefix(pf.pkgDir, "api") {
			for _, deny := range []string{"stratum/internal", "stratum/service", "stratum/client"} {
				if matchesPrefix(impPath, deny) {
					report("api-boundary", "api/ 协议层禁止依赖内部实现、服务端或 SDK")
				}
			}
		}

		// 3. examples/ boundary
		if matchesPrefix(pf.pkgDir, "examples") {
			for _, deny := range []string{"stratum/internal", "stratum/service"} {
				if matchesPrefix(impPath, deny) {
					report("examples-boundary", "examples/ 只能通过 client/ 调用，禁止依赖 internal/ 或 service/")
				}
			}
		}

		// 4. client/ boundary (non-test files)
		if matchesPrefix(pf.pkgDir, "client") && !pf.isTest {
			if matchesPrefix(impPath, "stratum/service") {
				report("client-boundary", "client/ SDK 禁止依赖 service/ 服务端实现")
			}
			if matchesPrefix(impPath, "stratum/internal") && !matchesPrefix(impPath, "stratum/internal/rpcpool") {
				report("client-boundary", "client/ SDK 除 internal/rpcpool 外禁止依赖服务端内部包")
			}
		}

		// 5. internal/ isolation
		if matchesPrefix(pf.pkgDir, "internal") {
			for _, deny := range []string{"stratum/service", "stratum/client", "stratum/examples"} {
				if matchesPrefix(impPath, deny) {
					report("internal-isolation", "internal/ 禁止反向依赖 service/、client/ 或 examples/")
				}
			}
			// 6. no-coordinator-upward
			if !matchesPrefix(pf.pkgDir, "internal/coordinator") && matchesPrefix(impPath, "stratum/internal/coordinator") {
				report("no-coordinator-upward", "除 coordinator 自身外，internal/ 其他包禁止反向依赖 internal/coordinator")
			}
		}

		// 7. foundation-isolation
		for _, fp := range foundationPkgs {
			if matchesPrefix(pf.pkgDir, fp) && matchesPrefix(impPath, "stratum/internal") && !matchesPrefix(impPath, modulePrefix+fp) {
				report("foundation-isolation", "基础底层包禁止依赖其他 internal/ 模块")
			}
		}

		// 8. storage-no-upward
		for _, sp := range storageDataPkgs {
			if matchesPrefix(pf.pkgDir, sp) {
				for _, upper := range upperClusterImports {
					if matchesPrefix(impPath, upper) {
						report("storage-no-upward", "底层存储/数据组件禁止依赖 raft/kvraft/plane/router/sync")
					}
				}
			}
		}
	}

	for _, pf := range files {
		for _, imp := range pf.file.Imports {
			check(pf, imp, importPathOf(imp))
		}
	}

	if len(violations) > 0 {
		t.Fatalf("检测到 %d 处 Go 分层依赖违规:\n  - %s", len(violations), strings.Join(violations, "\n  - "))
	}
}

// TestArch_PlaneContractPurity verifies that internal/plane/plane.go carries
// logical objects only and never leaks physical storage/topology details into
// DataPlane or ControlPlane interface signatures.
func TestArch_PlaneContractPurity(t *testing.T) {
	root := repoRoot(t)
	planeFile := filepath.Join(root, "internal", "plane", "plane.go")
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, planeFile, nil, parser.ParseComments)
	if err != nil {
		t.Fatalf("parse internal/plane/plane.go: %v", err)
	}

	// 1. Strict import allowlist for the contract file itself.
	allowedImports := []string{"context", "stratum/internal/types"}
	for _, imp := range f.Imports {
		p := importPathOf(imp)
		if !slices.Contains(allowedImports, p) {
			pos := fset.Position(imp.Pos())
			t.Errorf("internal/plane/plane.go:%d: 契约文件禁止引入 %q（仅允许 %v）", pos.Line, p, allowedImports)
		}
	}

	// 2. Inspect DataPlane & ControlPlane interface method signatures.
	forbiddenTokens := []string{
		"nodeid", "replica", "path", "filepath", "addr", "endpoint",
		"pebble", "rocksdb", "wal", "grpc", "pb", "snapshot",
	}

	foundInterfaces := map[string]bool{
		"DataPlane":    false,
		"ControlPlane": false,
	}

	for _, decl := range f.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.TYPE {
			continue
		}
		for _, spec := range gen.Specs {
			ts, ok := spec.(*ast.TypeSpec)
			if !ok {
				continue
			}
			if _, want := foundInterfaces[ts.Name.Name]; !want {
				continue
			}
			iface, ok := ts.Type.(*ast.InterfaceType)
			if !ok {
				t.Errorf("internal/plane/plane.go: %s 必须是 interface 类型", ts.Name.Name)
				continue
			}
			foundInterfaces[ts.Name.Name] = true
			for _, method := range iface.Methods.List {
				ft, ok := method.Type.(*ast.FuncType)
				if !ok {
					continue
				}
				methodName := "<embedded>"
				if len(method.Names) > 0 {
					methodName = method.Names[0].Name
				}
				inspectFields := func(fl *ast.FieldList) {
					if fl == nil {
						return
					}
					for _, field := range fl.List {
						for _, name := range field.Names {
							low := strings.ToLower(name.Name)
							for _, bad := range forbiddenTokens {
								if strings.Contains(low, bad) {
									pos := fset.Position(name.Pos())
									t.Errorf("internal/plane/plane.go:%d: %s.%s 参数名 %q 泄漏了物理层概念(%s)", pos.Line, ts.Name.Name, methodName, name.Name, bad)
								}
							}
						}
						ast.Inspect(field.Type, func(n ast.Node) bool {
							id, ok := n.(*ast.Ident)
							if !ok {
								return true
							}
							low := strings.ToLower(id.Name)
							for _, bad := range forbiddenTokens {
								if strings.Contains(low, bad) {
									pos := fset.Position(id.Pos())
									t.Errorf("internal/plane/plane.go:%d: %s.%s 类型标识 %q 泄漏了物理层概念(%s)", pos.Line, ts.Name.Name, methodName, id.Name, bad)
								}
							}
							return true
						})
					}
				}
				inspectFields(ft.Params)
				inspectFields(ft.Results)
			}
		}
	}

	for name, ok := range foundInterfaces {
		if !ok {
			t.Errorf("internal/plane/plane.go 缺少核心契约接口 %s", name)
		}
	}
}

// TestArch_RaftStateMachinePurity enforces ADR-0011 on internal/raft/sm_*.go:
// the Raft state machine must never import network/RPC/OS packages, nor spawn
// goroutines or call time.Sleep inside apply* methods.
func TestArch_RaftStateMachinePurity(t *testing.T) {
	files := parseGoFiles(t, 0, false, "internal/raft")
	forbiddenImportPrefixes := []string{
		"net",
		"os",
		"google.golang.org/grpc",
		"stratum/api/proto",
		"stratum/internal/sync",
		"stratum/internal/rpcpool",
		"stratum/internal/chunkstore",
		"stratum/internal/router",
		"stratum/internal/plane",
	}

	checked := 0
	for _, pf := range files {
		if !strings.HasPrefix(filepath.Base(pf.relPath), "sm_") {
			continue
		}
		checked++

		for _, imp := range pf.file.Imports {
			p := importPathOf(imp)
			for _, bad := range forbiddenImportPrefixes {
				if matchesPrefix(p, bad) {
					pos := pf.fset.Position(imp.Pos())
					t.Errorf("%s:%d [ADR-0011]: Raft 状态机禁止引入网络/RPC/OS/上层包 %q", pf.relPath, pos.Line, p)
				}
			}
		}

		timeAlias, hasTime := importAliasFor(pf.file, "time")

		for _, decl := range pf.file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil || fn.Recv == nil {
				continue
			}
			if !strings.HasPrefix(fn.Name.Name, "apply") {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch node := n.(type) {
				case *ast.GoStmt:
					pos := pf.fset.Position(node.Pos())
					t.Errorf("%s:%d [ADR-0011]: %s 禁止在 Raft apply 路径启动 goroutine", pf.relPath, pos.Line, fn.Name.Name)
				case *ast.CallExpr:
					if !hasTime {
						return true
					}
					sel, ok := node.Fun.(*ast.SelectorExpr)
					if !ok {
						return true
					}
					pkgIdent, ok := sel.X.(*ast.Ident)
					if ok && pkgIdent.Name == timeAlias && sel.Sel.Name == "Sleep" {
						pos := pf.fset.Position(node.Pos())
						t.Errorf("%s:%d [ADR-0011]: %s 禁止在 Raft apply 路径调用 time.Sleep", pf.relPath, pos.Line, fn.Name.Name)
					}
				}
				return true
			})
		}
	}

	if checked == 0 {
		t.Fatalf("未找到 internal/raft/sm_*.go 文件，请检查目录结构")
	}
}

// TestArch_GRPCDialCentralizedInRPCPool ensures all production gRPC client
// dialing inside internal/ and service/ goes through internal/rpcpool so
// connection reuse, keepalive, and connect timeouts (2s) stay uniform.
func TestArch_GRPCDialCentralizedInRPCPool(t *testing.T) {
	files := parseGoFiles(t, 0, false, "internal", "service")
	forbiddenCalls := map[string]bool{
		"NewClient":   true,
		"Dial":        true,
		"DialContext": true,
	}

	for _, pf := range files {
		if matchesPrefix(pf.pkgDir, "internal/rpcpool") {
			continue
		}
		grpcAlias, ok := importAliasFor(pf.file, "google.golang.org/grpc")
		if !ok {
			continue
		}
		ast.Inspect(pf.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkgIdent, ok := sel.X.(*ast.Ident); ok && pkgIdent.Name == grpcAlias && forbiddenCalls[sel.Sel.Name] {
				pos := pf.fset.Position(call.Pos())
				t.Errorf("%s:%d: 禁止直接调用 %s.%s，请统一经由 internal/rpcpool 建连", pf.relPath, pos.Line, pkgIdent.Name, sel.Sel.Name)
			}
			return true
		})
	}
}

// TestArch_PersistenceUsesCRC32C enforces ADR-0019: all persistence checksums
// in production Go code must use CRC-32C (Castagnoli) rather than CRC-32 IEEE.
func TestArch_PersistenceUsesCRC32C(t *testing.T) {
	files := parseGoFiles(t, 0, false, "internal", "service", "cmd")
	forbiddenCRC := map[string]bool{
		"IEEE":         true,
		"IEEETable":    true,
		"ChecksumIEEE": true,
		"NewIEEE":      true,
	}

	for _, pf := range files {
		crcAlias, ok := importAliasFor(pf.file, "hash/crc32")
		if !ok {
			continue
		}
		ast.Inspect(pf.file, func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkgIdent, ok := sel.X.(*ast.Ident); ok && pkgIdent.Name == crcAlias && forbiddenCRC[sel.Sel.Name] {
				pos := pf.fset.Position(sel.Pos())
				t.Errorf("%s:%d [ADR-0019]: 禁止使用 %s.%s，持久化校验统一采用 crc32.Castagnoli (CRC-32C)", pf.relPath, pos.Line, pkgIdent.Name, sel.Sel.Name)
			}
			return true
		})
	}
}

// TestArch_NoInitSideEffects ensures production packages under internal/ and
// service/ never rely on hidden func init() side effects; all wiring belongs
// explicitly in cmd/.
func TestArch_NoInitSideEffects(t *testing.T) {
	files := parseGoFiles(t, 0, false, "internal", "service")
	for _, pf := range files {
		for _, decl := range pf.file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil {
				continue
			}
			if fn.Name.Name == "init" {
				pos := pf.fset.Position(fn.Pos())
				t.Errorf("%s:%d: 禁止在 internal/ 或 service/ 生产代码中使用 func init() 隐式副作用", pf.relPath, pos.Line)
			}
		}
	}
}

// TestArch_NoTestingImportInProduction guarantees production Go files never
// import testing or the shared test fixtures.
func TestArch_NoTestingImportInProduction(t *testing.T) {
	files := parseGoFiles(t, parser.ImportsOnly, false, "cmd", "client", "service", "internal")
	for _, pf := range files {
		for _, imp := range pf.file.Imports {
			if path := importPathOf(imp); path == "testing" || path == modulePrefix+"testutil" {
				pos := pf.fset.Position(imp.Pos())
				t.Errorf("%s:%d: 生产代码禁止引入 %s 包", pf.relPath, pos.Line, path)
			}
		}
	}
}

// TestArch_StructuredLoggingOnly ensures production code under internal/ and
// service/ uses structured zap logging instead of stdout fmt.Print* or stdlib log.
func TestArch_StructuredLoggingOnly(t *testing.T) {
	files := parseGoFiles(t, 0, false, "internal", "service")
	forbiddenFmt := map[string]bool{
		"Print":   true,
		"Printf":  true,
		"Println": true,
	}

	for _, pf := range files {
		for _, imp := range pf.file.Imports {
			if importPathOf(imp) == "log" {
				pos := pf.fset.Position(imp.Pos())
				t.Errorf("%s:%d: internal/ 与 service/ 生产代码禁止引入标准库 log，请使用 zap.Logger", pf.relPath, pos.Line)
			}
		}

		fmtAlias, hasFmt := importAliasFor(pf.file, "fmt")
		if !hasFmt {
			continue
		}
		ast.Inspect(pf.file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			if pkgIdent, ok := sel.X.(*ast.Ident); ok && pkgIdent.Name == fmtAlias && forbiddenFmt[sel.Sel.Name] {
				pos := pf.fset.Position(call.Pos())
				t.Errorf("%s:%d: internal/ 与 service/ 生产代码禁止调用 %s.%s，请使用 zap.Logger", pf.relPath, pos.Line, pkgIdent.Name, sel.Sel.Name)
			}
			return true
		})
	}
}
