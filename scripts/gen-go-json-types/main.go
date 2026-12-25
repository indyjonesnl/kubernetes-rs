// Writes go_json_types.txt: the JSON shape of every upstream API type, for the
// api-server's decode of bodies with duplicated keys.
//
//	GO111MODULE=off go run scripts/gen-go-json-types/main.go ../kubernetes \
//	  > crates/apiserver-endpoints/src/endpoints/handlers/go_json_types.txt
package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
)

type pkg struct {
	path, group string
	types       map[string]*decl
}

type decl struct {
	pkg     *pkg
	name    string
	expr    ast.Expr
	imports map[string]string
}

var pkgs = map[string]*pkg{}

// custom types have their own UnmarshalJSON. JSON is apiextensions/v1
// types_jsonschema.go:328, a struct; the `interface{}` of that name is the
// internal type, which no request is decoded into.
var custom = map[string]string{
	"Time": "t", "MicroTime": "t", "Quantity": "q", "IntOrString": "i",
	"RawExtension": "r", "FieldsV1": "r", "JSON": "r",
	"JSONSchemaPropsOrBool": "r", "JSONSchemaPropsOrArray": "r", "JSONSchemaPropsOrStringArray": "r",
}

func load(root, importPath string) {
	dir := filepath.Join(root, "staging/src", importPath)
	p := &pkg{path: importPath, types: map[string]*decl{}}
	files, _ := filepath.Glob(filepath.Join(dir, "*.go"))
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			panic(err)
		}
		imports := map[string]string{}
		for _, i := range f.Imports {
			path, _ := strconv.Unquote(i.Path.Value)
			name := filepath.Base(path)
			if i.Name != nil {
				name = i.Name.Name
			}
			imports[name] = path
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch s := n.(type) {
			case *ast.TypeSpec:
				p.types[s.Name.Name] = &decl{p, s.Name.Name, s.Type, imports}
			case *ast.ValueSpec:
				for i, name := range s.Names {
					if name.Name == "GroupName" && i < len(s.Values) {
						if lit, ok := s.Values[i].(*ast.BasicLit); ok {
							p.group, _ = strconv.Unquote(lit.Value)
						}
					}
				}
			}
			return true
		})
	}
	if len(p.types) > 0 {
		pkgs[importPath] = p
	}
}

var ids = map[*decl]int{}
var lines []string

func shape(d *decl, e ast.Expr) string {
	switch t := e.(type) {
	case *ast.StarExpr:
		return "*" + shape(d, t.X)
	case *ast.ArrayType:
		if id, ok := t.Elt.(*ast.Ident); ok && (id.Name == "byte" || id.Name == "uint8") {
			return "b"
		}
		return "[" + shape(d, t.Elt)
	case *ast.MapType:
		return "{" + shape(d, t.Value)
	case *ast.Ident:
		if next, ok := d.pkg.types[t.Name]; ok {
			return named(next)
		}
		return scalar(t.Name)
	case *ast.SelectorExpr:
		if p, ok := pkgs[d.imports[t.X.(*ast.Ident).Name]]; ok {
			if next, ok := p.types[t.Sel.Name]; ok {
				return named(next)
			}
		}
		return "v"
	}
	return "v"
}

func scalar(name string) string {
	switch {
	case name == "string":
		return "s"
	case name == "bool":
		return "o"
	case strings.HasPrefix(name, "int"), strings.HasPrefix(name, "uint"), strings.HasPrefix(name, "float"):
		return "n"
	}
	return "v"
}

func named(d *decl) string {
	if c, ok := custom[d.name]; ok {
		return c
	}
	s, ok := d.expr.(*ast.StructType)
	if !ok {
		return shape(d, d.expr)
	}
	if id, ok := ids[d]; ok {
		return strconv.Itoa(id)
	}
	id := len(lines)
	ids[d] = id
	lines = append(lines, "")
	lines[id] = strings.Join(fields(d, s), ",")
	return strconv.Itoa(id)
}

func fields(d *decl, s *ast.StructType) []string {
	var out []string
	for _, f := range s.Fields.List {
		tag := ""
		if f.Tag != nil {
			raw, _ := strconv.Unquote(f.Tag.Value)
			tag = reflect.StructTag(raw).Get("json")
		}
		name := strings.Split(tag, ",")[0]
		if name == "-" {
			continue
		}
		if name == "" && len(f.Names) == 0 {
			// Embedded: its fields are promoted.
			inner := shape(d, f.Type)
			if id, err := strconv.Atoi(strings.TrimPrefix(inner, "*")); err == nil && lines[id] != "" {
				out = append(out, strings.Split(lines[id], ",")...)
			}
			continue
		}
		if name == "" || (len(f.Names) > 0 && !f.Names[0].IsExported()) {
			continue
		}
		out = append(out, name+":"+shape(d, f.Type))
	}
	return out
}

func isObject(d *decl) bool {
	s, ok := d.expr.(*ast.StructType)
	if !ok {
		return false
	}
	for _, f := range s.Fields.List {
		if sel, ok := f.Type.(*ast.SelectorExpr); ok && len(f.Names) == 0 && sel.Sel.Name == "TypeMeta" {
			return true
		}
	}
	return false
}

func main() {
	root := os.Args[1]
	for _, base := range []string{"k8s.io/api", "k8s.io/apimachinery/pkg", "k8s.io/apiextensions-apiserver/pkg/apis", "k8s.io/kube-aggregator/pkg/apis"} {
		filepath.WalkDir(filepath.Join(root, "staging/src", base), func(path string, e fs.DirEntry, err error) error {
			if err == nil && e.IsDir() {
				rel, _ := filepath.Rel(filepath.Join(root, "staging/src"), path)
				load(root, rel)
			}
			return nil
		})
	}
	var paths []string
	for path := range pkgs {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	var roots []string
	for _, path := range paths {
		p := pkgs[path]
		served := strings.HasPrefix(path, "k8s.io/api/") || strings.Contains(path, "/pkg/apis/api")
		// Internal packages are not served.
		if !served || !strings.HasPrefix(filepath.Base(path), "v") {
			continue
		}
		version := filepath.Base(path)
		apiVersion := version
		if p.group != "" {
			apiVersion = p.group + "/" + version
		}
		var names []string
		for name, d := range p.types {
			if isObject(d) {
				names = append(names, name)
			}
		}
		sort.Strings(names)
		for _, name := range names {
			roots = append(roots, "="+apiVersion+" "+name+" "+named(p.types[name]))
		}
	}
	fmt.Println(strings.Join(roots, "\n"))
	for _, line := range lines {
		fmt.Println(line)
	}
}
