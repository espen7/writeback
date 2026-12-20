// dirtygen 是一个零外部依赖的轻量 go/ast 代码生成器（纯 MySQL 版）。
// 用法：在含 //writeback:entity 注释的 Go 文件所在目录执行：
//
//	go run ../../cmd/dirtygen -type=PlayerProfile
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
	GoName      string
	ExportName  string
	GoType      string
	Column      string
	IsPK        bool
	IsBytes     bool
	IsCodecJSON bool
	BitIndex    int
}

type entitySpec struct {
	Package      string
	TypeName     string
	SchemaVar    string
	TableName    string
	PKField      fieldSpec
	Fields       []fieldSpec
	HasBytes     bool
	HasCodecJSON bool
	NeedStrconv  bool
	PKFormat     string
	ConstPrefix  string
}

func main() {
	typeName := flag.String("type", "", "目标实体 struct 名称（必填）")
	srcDir := flag.String("dir", ".", "扫描目录（默认为当前目录）")
	outFile := flag.String("out", "", "输出文件名（默认为 <snake_type>_gen.go）")
	flag.Parse()

	if *typeName == "" {
		fmt.Fprintln(os.Stderr, "dirtygen: -type 参数不能为空")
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
						return entitySpec{}, fmt.Errorf("%s 不是 struct 类型", targetType)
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
	return entitySpec{}, fmt.Errorf("在目录 %s 中未找到类型 %s", dir, targetType)
}

func buildSpec(pkgName, typeName, tableName string, st *ast.StructType) (entitySpec, error) {
	spec := entitySpec{
		Package:     pkgName,
		TypeName:    typeName,
		SchemaVar:   lowerFirst(typeName) + "Schema",
		TableName:   tableName,
		ConstPrefix: "Col" + typeName,
	}

	pkFound := false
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
		if codec != "" && codec != "json" {
			return entitySpec{}, fmt.Errorf("字段 %s 不支持的 codec %q（当前仅支持 \"json\"）", identNames(field.Names), codec)
		}
		isCodecJSON := codec == "json"
		if isCodecJSON && isPK {
			return entitySpec{}, fmt.Errorf("主键字段 %s 不允许使用 codec=json", identNames(field.Names))
		}
		goType := exprToString(field.Type)
		isBytes := goType == "[]byte"
		if isBytes {
			spec.HasBytes = true
		}
		if isCodecJSON {
			spec.HasCodecJSON = true
		}

		for _, ident := range field.Names {
			fs := fieldSpec{
				GoName:      ident.Name,
				ExportName:  exportName(ident.Name),
				GoType:      goType,
				Column:      col,
				IsPK:        isPK,
				IsBytes:     isBytes,
				IsCodecJSON: isCodecJSON,
				BitIndex:    len(spec.Fields),
			}
			spec.Fields = append(spec.Fields, fs)
			if isPK {
				if pkFound {
					return entitySpec{}, fmt.Errorf("%s 暂仅支持单主键字段", typeName)
				}
				pkFound = true
				spec.PKField = fs
			}
		}
	}

	if !pkFound {
		return entitySpec{}, fmt.Errorf("%s 缺少带 pk 标记的 db tag 主键字段", typeName)
	}
	switch spec.PKField.GoType {
	case "int64":
		spec.NeedStrconv = true
		spec.PKFormat = "strconv.FormatInt(e." + spec.PKField.GoName + ", 10)"
	case "uint64":
		spec.NeedStrconv = true
		spec.PKFormat = "strconv.FormatUint(e." + spec.PKField.GoName + ", 10)"
	case "string":
		spec.PKFormat = "e." + spec.PKField.GoName
	default:
		return entitySpec{}, fmt.Errorf("不支持的主键类型 %s（仅支持 int64 / uint64 / string）", spec.PKField.GoType)
	}
	return spec, nil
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

func render(spec entitySpec) ([]byte, error) {
	tmpl, err := template.New("entity").Parse(entityTemplate)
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
	"fmt"
{{- end}}
{{- if .HasBytes}}
	"slices"
{{- end}}
{{- if .NeedStrconv}}
	"strconv"
{{- end}}

	"github.com/espen7/writeback/pkg/writeback"
)

const (
{{- range .Fields}}
	{{$.ConstPrefix}}{{.ExportName}} = {{.BitIndex}}
{{- end}}
)

var {{.SchemaVar}} = &writeback.Schema{
	Table: "{{.TableName}}",
	PKField: writeback.Field{
		BitIndex: {{$.ConstPrefix}}{{.PKField.ExportName}},
		Column:   "{{.PKField.Column}}",
		IsPK:     true,
	},
	Fields: []writeback.Field{
{{- range .Fields}}
		{BitIndex: {{$.ConstPrefix}}{{.ExportName}}, Column: "{{.Column}}", IsPK: {{.IsPK}}},
{{- end}}
	},
}

// Table 返回对应的 MySQL 表名。
func (e *{{.TypeName}}) Table() string {
	return "{{.TableName}}"
}

// PrimaryKey 返回字符串形式的主键，供 writeback 追踪与哈希分片使用。
func (e *{{.TypeName}}) PrimaryKey() string {
	return {{.PKFormat}}
}

// Schema 返回表的列元数据。
func (e *{{.TypeName}}) Schema() *writeback.Schema {
	return {{.SchemaVar}}
}

// Dirty 返回当前实体尚未消费的脏位图快照。
func (e *{{.TypeName}}) Dirty() writeback.BitSet {
	return e.dirty.Clone()
}

// ClearDirty 清零当前实体的脏位图。
func (e *{{.TypeName}}) ClearDirty() {
	e.dirty.Reset()
}
{{range .Fields}}
{{- if not .IsPK}}
{{- if .IsCodecJSON}}
// Mutate{{.ExportName}} 在回调内直接修改 {{.GoName}}，结束时仅置 1 位脏位。
// 序列化推迟到 Snapshot / ChangedValues（Flush 阶段）统一执行，避免高频修改反复 Marshal。
func (e *{{$.TypeName}}) Mutate{{.ExportName}}(fn func(*{{.GoType}})) {
	fn(&e.{{.GoName}})
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}

// Mark{{.ExportName}}Dirty 显式将 {{.GoName}} 标记为脏。
func (e *{{$.TypeName}}) Mark{{.ExportName}}Dirty() {
	e.dirty.Set({{$.ConstPrefix}}{{.ExportName}})
}
{{- else}}
// Set{{.ExportName}} 更新 {{.GoName}} 字段并在值变化时置脏位。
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
// Snapshot 生成不可变的全量字段快照（与 Schema.Fields 顺序一一对应）。
func (e *{{.TypeName}}) Snapshot() ([]any, error) {
{{- range .Fields}}
{{- if .IsCodecJSON}}
	{{.GoName}}Raw, err := json.Marshal(&e.{{.GoName}})
	if err != nil {
		return nil, fmt.Errorf("marshal {{$.TypeName}}.{{.GoName}}: %w", err)
	}
{{- end}}
{{- end}}
	return []any{
{{- range .Fields}}
{{- if .IsCodecJSON}}
		{{.GoName}}Raw,
{{- else if .IsBytes}}
		slices.Clone(e.{{.GoName}}),
{{- else}}
		e.{{.GoName}},
{{- end}}
{{- end}}
	}, nil
}

// ChangedValues 仅拷贝 mask 置脏位的字段值（按 BitIndex 升序排列）。
func (e *{{.TypeName}}) ChangedValues(mask writeback.BitSet) ([]any, error) {
	vals := make([]any, 0, mask.Count())
{{- range .Fields}}
	if mask.Has({{$.ConstPrefix}}{{.ExportName}}) {
{{- if .IsCodecJSON}}
		raw, err := json.Marshal(&e.{{.GoName}})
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
