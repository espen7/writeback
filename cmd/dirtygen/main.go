// dirtygen is a zero-dependency go/ast code generator for writeback entities.
//
// Usage:
//
//	go run github.com/espen7/writeback/cmd/dirtygen -type=UserProfile
//
// Supported struct tags:
//   - db:"col" / db:"col,pk"   Single or composite primary keys (int64/uint64/string/int32/int).
//   - codec:"json"             Lazy encoding/json marshaling on Snapshot/ChangedValues.
//   - codec:"binary"           Lazy encoding.BinaryMarshaler marshaling on Snapshot/ChangedValues.
//   - codec:"proto"            Lazy google.golang.org/protobuf/proto.Marshal on Snapshot/ChangedValues.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"text/template"
)

type fieldSpec struct {
	GoName     string
	ExportName string
	GoType     string
	Column     string
	IsPK       bool
	IsBytes    bool
	Codec      string // "", "json", "binary", "proto"
	PKExpr     string
	BitIndex   int
}

type entitySpec struct {
	Package       string
	TypeName      string
	SchemaVar     string
	TableName     string
	PKFields      []fieldSpec
	Fields        []fieldSpec
	HasBytes      bool
	HasCodecJSON  bool
	HasCodecProto bool
	HasAnyCodec   bool
	NeedStrconv   bool
	NeedStrings   bool
	ConstPrefix   string
}

func main() {
	typeName := flag.String("type", "", "target entity struct name (required)")
	srcDir := flag.String("dir", ".", "directory to scan (default: current directory)")
	outFile := flag.String("out", "", "output file name (default: <snake_type>_gen.go)")
	flag.Parse()

	if *typeName == "" {
		fmt.Fprintln(os.Stderr, "dirtygen: -type is required")
		os.Exit(2)
	}

	spec, err := parseEntity(*srcDir, *typeName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dirtygen: %v\n", err)
		os.Exit(1)
	}

	code, err := render(spec)
	if err != nil {
		fmt.Fprintf(os.Stderr, "dirtygen: %v\n", err)
		os.Exit(1)
	}

	target := *outFile
	if target == "" {
		target = toSnake(*typeName) + "_gen.go"
	}
	targetPath := filepath.Join(*srcDir, target)
	if err := os.WriteFile(targetPath, code, 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "dirtygen: write %s: %v\n", targetPath, err)
		os.Exit(1)
	}
}

func parseEntity(dir, targetType string) (entitySpec, error) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, func(info os.FileInfo) bool {
		return !strings.HasSuffix(info.Name(), "_gen.go") && !strings.HasSuffix(info.Name(), "_test.go")
	}, parser.ParseComments)
	if err != nil {
		return entitySpec{}, fmt.Errorf("parse dir %s: %w", dir, err)
	}

	for pkgName, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				genDecl, ok := decl.(*ast.GenDecl)
				if !ok || genDecl.Tok != token.TYPE {
					continue
				}
				tableName := extractTableName(genDecl.Doc)
				for _, s := range genDecl.Specs {
					ts, ok := s.(*ast.TypeSpec)
					if !ok || ts.Name.Name != targetType {
						continue
					}
					st, ok := ts.Type.(*ast.StructType)
					if !ok {
						return entitySpec{}, fmt.Errorf("%s is not a struct type", targetType)
					}
					if tableName == "" {
						tableName = extractTableName(ts.Doc)
					}
					if tableName == "" {
						tableName = toSnake(targetType)
					}
					return buildSpec(pkgName, targetType, tableName, st)
				}
			}
		}
	}
	return entitySpec{}, fmt.Errorf("type %s not found in %s", targetType, dir)
}

func buildSpec(pkgName, typeName, tableName string, st *ast.StructType) (entitySpec, error) {
	spec := entitySpec{
		Package:     pkgName,
		TypeName:    typeName,
		SchemaVar:   lowerFirst(typeName) + "Schema",
		TableName:   tableName,
		ConstPrefix: "Col" + typeName,
	}

	for _, field := range st.Fields.List {
		if field.Tag == nil || len(field.Names) == 0 {
			continue
		}
		rawTag, err := strconv.Unquote(field.Tag.Value)
		if err != nil {
			return entitySpec{}, fmt.Errorf("unquote tag %s: %w", field.Tag.Value, err)
		}
		tag := reflect.StructTag(rawTag)
		dbTag := tag.Get("db")
		if dbTag == "" || dbTag == "-" {
			continue
		}
		col, isPK := parseDBTag(dbTag)
		if col == "" {
			continue
		}
		codec := strings.TrimSpace(tag.Get("codec"))
		switch codec {
		case "", "json", "binary", "proto":
		default:
			return entitySpec{}, fmt.Errorf("field %s unsupported codec %q (supported: json, binary, proto)", identNames(field.Names), codec)
		}
		if codec != "" && isPK {
			return entitySpec{}, fmt.Errorf("primary key field %s cannot use codec=%s", identNames(field.Names), codec)
		}
		goType := exprToString(field.Type)
		isBytes := goType == "[]byte"
		if isBytes {
			spec.HasBytes = true
		}
		if codec != "" {
			spec.HasAnyCodec = true
		}
		if codec == "json" {
			spec.HasCodecJSON = true
		}
		if codec == "proto" {
			spec.HasCodecProto = true
		}

		for _, ident := range field.Names {
			fs := fieldSpec{
				GoName:     ident.Name,
				ExportName: exportName(ident.Name),
				GoType:     goType,
				Column:     col,
				IsPK:       isPK,
				IsBytes:    isBytes,
				Codec:      codec,
				BitIndex:   len(spec.Fields),
			}
			if isPK {
				pkExpr, needStrconv, err := formatPKExpr(fs.GoName, fs.GoType)
				if err != nil {
					return entitySpec{}, fmt.Errorf("field %s: %w", fs.GoName, err)
				}
				fs.PKExpr = pkExpr
				if needStrconv {
					spec.NeedStrconv = true
				}
				spec.PKFields = append(spec.PKFields, fs)
			}
			spec.Fields = append(spec.Fields, fs)
		}
	}

	if len(spec.PKFields) == 0 {
		return entitySpec{}, fmt.Errorf("%s has no primary key field tagged with db:\"col,pk\"", typeName)
	}
	if len(spec.PKFields) > 1 {
		spec.NeedStrings = true
	}
	return spec, nil
}

func formatPKExpr(goName, goType string) (expr string, needStrconv bool, err error) {
	switch goType {
	case "int64":
		return "strconv.FormatInt(e." + goName + ", 10)", true, nil
	case "int32":
		return "strconv.FormatInt(int64(e." + goName + "), 10)", true, nil
	case "int":
		return "strconv.Itoa(e." + goName + ")", true, nil
	case "uint64":
		return "strconv.FormatUint(e." + goName + ", 10)", true, nil
	case "uint32":
		return "strconv.FormatUint(uint64(e." + goName + "), 10)", true, nil
	case "string":
		return "e." + goName, false, nil
	default:
		return "", false, fmt.Errorf("unsupported primary key type %s", goType)
	}
}

func extractTableName(cg *ast.CommentGroup) string {
	if cg == nil {
		return ""
	}
	for _, c := range cg.List {
		line := strings.TrimSpace(strings.TrimPrefix(c.Text, "//"))
		if !strings.HasPrefix(line, "writeback:entity") {
			continue
		}
		for _, part := range strings.Fields(line) {
			if strings.HasPrefix(part, "table=") {
				return strings.TrimPrefix(part, "table=")
			}
		}
	}
	return ""
}

func parseDBTag(dbTag string) (col string, isPK bool) {
	parts := strings.Split(dbTag, ",")
	col = strings.TrimSpace(parts[0])
	for _, opt := range parts[1:] {
		if strings.TrimSpace(opt) == "pk" {
			isPK = true
		}
	}
	return col, isPK
}

func identNames(idents []*ast.Ident) string {
	names := make([]string, 0, len(idents))
	for _, id := range idents {
		names = append(names, id.Name)
	}
	return strings.Join(names, ",")
}

func exprToString(expr ast.Expr) string {
	var buf bytes.Buffer
	if err := format.Node(&buf, token.NewFileSet(), expr); err != nil {
		return fmt.Sprintf("%T", expr)
	}
	return buf.String()
}

func toSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func lowerFirst(s string) string {
	if s == "" {
		return ""
	}
	return strings.ToLower(s[:1]) + s[1:]
}

func exportName(s string) string {
	if s == "" {
		return ""
	}
	switch strings.ToLower(s) {
	case "id", "url", "uri", "uid", "api", "sql":
		return strings.ToUpper(s)
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

func marshalExpr(f fieldSpec) string {
	switch f.Codec {
	case "json":
		return "json.Marshal(&e." + f.GoName + ")"
	case "binary":
		return "e." + f.GoName + ".MarshalBinary()"
	case "proto":
		if strings.HasPrefix(f.GoType, "*") {
			return "proto.Marshal(e." + f.GoName + ")"
		}
		return "proto.Marshal(&e." + f.GoName + ")"
	default:
		return ""
	}
}

func render(spec entitySpec) ([]byte, error) {
	funcs := template.FuncMap{
		"marshalExpr": marshalExpr,
		"isComposite": func(codec string) bool { return codec != "" },
		"isPtr":       func(goType string) bool { return strings.HasPrefix(goType, "*") },
		"trimPtr":     func(goType string) string { return strings.TrimPrefix(goType, "*") },
	}
	tmpl, err := template.New("entity").Funcs(funcs).Parse(entityTemplate)
	if err != nil {
		return nil, fmt.Errorf("parse template: %w", err)
	}
	var raw bytes.Buffer
	if err := tmpl.Execute(&raw, spec); err != nil {
		return nil, fmt.Errorf("execute template: %w", err)
	}
	formatted, err := format.Source(raw.Bytes())
	if err != nil {
		return nil, fmt.Errorf("gofmt generated code: %w\n%s", err, raw.String())
	}
	return formatted, nil
}

const entityTemplate = `// Code generated by dirtygen; DO NOT EDIT.

package {{.Package}}

import (
{{- if .HasBytes}}
	"bytes"
{{- end}}
{{- if .HasCodecJSON}}
	"encoding/json"
{{- end}}
{{- if .HasAnyCodec}}
	"fmt"
{{- end}}
{{- if .HasBytes}}
	"slices"
{{- end}}
{{- if .NeedStrconv}}
	"strconv"
{{- end}}
{{- if .NeedStrings}}
	"strings"
{{- end}}

	"github.com/espen7/writeback/pkg/writeback"
{{- if .HasCodecProto}}
	"google.golang.org/protobuf/proto"
{{- end}}
)

const (
{{- range .Fields}}
	{{$.ConstPrefix}}{{.ExportName}} = {{.BitIndex}}
{{- end}}
)

var {{.SchemaVar}} = &writeback.Schema{
	Table: "{{.TableName}}",
	PKFields: []writeback.Field{
{{- range .PKFields}}
		{BitIndex: {{$.ConstPrefix}}{{.ExportName}}, Column: "{{.Column}}", IsPK: true},
{{- end}}
	},
	Fields: []writeback.Field{
{{- range .Fields}}
		{BitIndex: {{$.ConstPrefix}}{{.ExportName}}, Column: "{{.Column}}", IsPK: {{.IsPK}}},
{{- end}}
	},
}

// Table returns the database table name.
func (e *{{.TypeName}}) Table() string {
	return "{{.TableName}}"
}

// PrimaryKey returns the canonical string key (composite keys joined by ":").
func (e *{{.TypeName}}) PrimaryKey() string {
{{- if eq (len .PKFields) 1}}
	return {{(index .PKFields 0).PKExpr}}
{{- else}}
	return strings.Join([]string{
{{- range .PKFields}}
		{{.PKExpr}},
{{- end}}
	}, ":")
{{- end}}
}

// PKValues returns typed primary key values aligned with Schema.PKFields.
func (e *{{.TypeName}}) PKValues() []any {
	return []any{
{{- range .PKFields}}
		e.{{.GoName}},
{{- end}}
	}
}

// Schema returns the shared table metadata.
func (e *{{.TypeName}}) Schema() *writeback.Schema {
	return {{.SchemaVar}}
}

// Dirty returns a cloned snapshot of pending dirty bits.
func (e *{{.TypeName}}) Dirty() writeback.BitSet {
	return e.dirty.Clone()
}

// ClearDirty resets dirty bits without shrinking capacity.
func (e *{{.TypeName}}) ClearDirty() {
	e.dirty.Reset()
}
{{range .Fields}}
{{- if not .IsPK}}
{{- if isComposite .Codec}}
{{- if isPtr .GoType}}
// Set{{.ExportName}} replaces {{.GoName}} and marks its dirty bit.
func (e *{{$.TypeName}}) Set{{.ExportName}}(v {{.GoType}}) {
	e.{{.GoName}} = v
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}

// Mutate{{.ExportName}} mutates {{.GoName}} in place (initializing if nil) and marks it dirty once.
func (e *{{$.TypeName}}) Mutate{{.ExportName}}(fn func({{.GoType}})) {
	if e.{{.GoName}} == nil {
		e.{{.GoName}} = new({{trimPtr .GoType}})
	}
	fn(e.{{.GoName}})
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}
{{- else}}
// Mutate{{.ExportName}} mutates {{.GoName}} in place and marks its dirty bit once.
// Encoding ({{.Codec}}) is deferred until Snapshot / ChangedValues runs at flush time.
func (e *{{$.TypeName}}) Mutate{{.ExportName}}(fn func(*{{.GoType}})) {
	fn(&e.{{.GoName}})
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}
{{- end}}

// Mark{{.ExportName}}Dirty explicitly marks {{.GoName}} dirty.
func (e *{{$.TypeName}}) Mark{{.ExportName}}Dirty() {
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}
{{- else}}
// Set{{.ExportName}} updates {{.GoName}} and marks it dirty when the value changes.
func (e *{{$.TypeName}}) Set{{.ExportName}}(v {{.GoType}}) {
{{- if .IsBytes}}
	if bytes.Equal(e.{{.GoName}}, v) {
		return
	}
	e.{{.GoName}} = slices.Clone(v)
{{- else}}
	if e.{{.GoName}} == v {
		return
	}
	e.{{.GoName}} = v
{{- end}}
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}
{{- end}}
{{- end}}
{{end}}
// Snapshot returns an immutable full-row snapshot aligned with Schema.Fields.
func (e *{{.TypeName}}) Snapshot() ([]any, error) {
{{- range .Fields}}
{{- if isComposite .Codec}}
	{{.GoName}}Raw, err := {{marshalExpr .}}
	if err != nil {
		return nil, fmt.Errorf("marshal {{$.TypeName}}.{{.GoName}}: %w", err)
	}
{{- end}}
{{- end}}
	return []any{
{{- range .Fields}}
{{- if isComposite .Codec}}
		{{.GoName}}Raw,
{{- else if .IsBytes}}
		slices.Clone(e.{{.GoName}}),
{{- else}}
		e.{{.GoName}},
{{- end}}
{{- end}}
	}, nil
}

// ChangedValues returns only the values for bits set in mask (ascending BitIndex order).
func (e *{{.TypeName}}) ChangedValues(mask writeback.BitSet) ([]any, error) {
	vals := make([]any, 0, mask.Count())
{{- range .Fields}}
	if mask.Has({{$.ConstPrefix}}{{.ExportName}}) {
{{- if isComposite .Codec}}
		raw, err := {{marshalExpr .}}
		if err != nil {
			return nil, fmt.Errorf("marshal {{$.TypeName}}.{{.GoName}}: %w", err)
		}
		vals = append(vals, raw)
{{- else if .IsBytes}}
		vals = append(vals, slices.Clone(e.{{.GoName}}))
{{- else}}
		vals = append(vals, e.{{.GoName}})
{{- end}}
	}
{{- end}}
	return vals, nil
}
`
