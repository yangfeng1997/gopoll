//go:build linux && amd64

package api_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"gopoll/network/handler"
	"gopoll/network/option"
	"gopoll/network/packet"
	"gopoll/network/reactor"
)

func TestHandlerFacadePhysicalLayoutFromExternalPackage(t *testing.T) {
	captured := make(chan handler.Connection, 1)
	opt := option.DefaultNetworkOption().Normalize()
	opt.EventLoop.NumEventLoop = 1
	opt.Listener.Network = "tcp"
	opt.Listener.Address = "127.0.0.1:0"
	r := reactor.New(opt, handler.HandlerFunc(func(c handler.Connection, _ packet.PacketView) {
		captured <- c
	}))
	addr, err := r.Listen()
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = r.Shutdown(); _ = r.Wait() }()

	conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer conn.Close()
	if _, err := conn.Write([]byte{0, 0, 0, 2, 0, 1}); err != nil {
		t.Fatalf("Write: %v", err)
	}
	select {
	case facade := <-captured:
		assertFacadeLayout(t, reflect.ValueOf(facade))
	case <-time.After(time.Second):
		t.Fatal("handler did not receive facade")
	}
}

func assertFacadeLayout(t *testing.T, value reflect.Value) {
	t.Helper()
	if value.Kind() == reflect.Pointer || value.Kind() == reflect.Interface {
		t.Fatalf("facade dynamic kind = %s, want non-pointer value", value.Kind())
	}
	typ := value.Type()
	for i := 0; i < value.NumField(); i++ {
		field := value.Field(i)
		name := strings.ToLower(typ.Field(i).Name)
		if strings.Contains(name, "fd") || strings.Contains(name, "buffer") || strings.Contains(name, "owner") || strings.Contains(name, "ops") {
			t.Fatalf("facade field %q exposes runtime state", name)
		}
		switch field.Kind() {
		case reflect.Pointer, reflect.UnsafePointer, reflect.Interface, reflect.Func,
			reflect.Slice, reflect.Map, reflect.Chan, reflect.Array, reflect.Struct,
			reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
			t.Fatalf("facade field %q has forbidden physical kind %s", name, field.Kind())
		case reflect.Uint8, reflect.Uint64:
			_ = field.Uint()
		default:
			t.Fatalf("facade field %q has unexpected kind %s", name, field.Kind())
		}
	}
}

func TestPublicAPIDoesNotExposeOwnerOrTestHooks(t *testing.T) {
	_, here, _, _ := runtime.Caller(0)
	networkDir := filepath.Dir(filepath.Dir(here))
	for _, dirName := range []string{"connection", "acceptor", "eventloop", "reactor", "handler"} {
		entries, err := os.ReadDir(filepath.Join(networkDir, dirName))
		if err != nil {
			t.Fatalf("ReadDir %s: %v", dirName, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
				continue
			}
			path := filepath.Join(networkDir, dirName, entry.Name())
			file, err := parser.ParseFile(token.NewFileSet(), path, nil, 0)
			if err != nil {
				t.Fatalf("ParseFile %s: %v", path, err)
			}
			for _, decl := range file.Decls {
				var names []*ast.Ident
				switch d := decl.(type) {
				case *ast.FuncDecl:
					names = append(names, d.Name)
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch s := spec.(type) {
						case *ast.TypeSpec:
							names = append(names, s.Name)
						case *ast.ValueSpec:
							names = append(names, s.Names...)
						}
					}
				}
				for _, name := range names {
					for _, forbidden := range []string{
						"BindAccepted", "NewAccepted", "OwnerOps", "SetAcceptHooksForTest", "RunOnceForTest", "CloseDirectForOwner",
						// Phase 8 cleanup: module-internal wiring must not leak as exported symbols.
						"Dependencies", "NewWithDependencies", "UsesFallbackForTest",
					} {
						if name.Name == forbidden {
							t.Errorf("public production symbol %s in %s", forbidden, path)
						}
					}
					// No exported symbol may carry the ForTest suffix: test-only
					// seams must be unexported or live in _test.go files.
					if strings.HasSuffix(name.Name, "ForTest") {
						t.Errorf("exported ForTest symbol %s in %s must be unexported or moved to a _test.go file", name.Name, path)
					}
				}
			}
		}
	}
}
