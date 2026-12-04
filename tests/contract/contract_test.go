//go:build integration

// Package contract checks the OpenAPI document against the implementation.
//
// The contract test proves that the documented routes and the registered
// routes do not diverge: a route without a document and a document without a
// route are both failures (SPEC §20 CONN-002, §30 ACC-002).
package contract

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/taskmesh/taskmesh/internal/httpapi"
)

// document is the part of the OpenAPI document the test reads.
type document struct {
	// OpenAPI is the version of the document.
	OpenAPI string `yaml:"openapi"`
	// Paths are the documented paths.
	Paths map[string]map[string]yaml.Node `yaml:"paths"`
	// Components holds the reusable schemas.
	Components struct {
		Schemas map[string]yaml.Node `yaml:"schemas"`
	} `yaml:"components"`
}

// methods are the HTTP methods of the OpenAPI operations.
var methods = []string{"get", "put", "post", "delete", "patch", "head", "options"}

// openAPIPath returns the path of the OpenAPI document.
func openAPIPath() string {
	return filepath.Join("..", "..", "api", "openapi.yaml")
}

// loadDocument reads the OpenAPI document.
func loadDocument(t *testing.T) document {
	t.Helper()

	raw, err := os.ReadFile(openAPIPath())
	if err != nil {
		t.Fatalf("read openapi document: %v", err)
	}

	var parsed document
	if err := yaml.Unmarshal(raw, &parsed); err != nil {
		t.Fatalf("parse openapi document: %v", err)
	}
	return parsed
}

// documentedRoutes returns the routes of the OpenAPI document.
func documentedRoutes(t *testing.T) []string {
	t.Helper()

	parsed := loadDocument(t)
	routes := make([]string, 0, len(parsed.Paths))
	for path, operations := range parsed.Paths {
		for method := range operations {
			if !isMethod(method) {
				continue
			}
			routes = append(routes, strings.ToUpper(method)+" "+toRouterPath(path))
		}
	}
	sort.Strings(routes)
	return routes
}

// isMethod reports whether the key of an operation is an HTTP method.
func isMethod(key string) bool {
	for _, method := range methods {
		if key == method {
			return true
		}
	}
	return false
}

// toRouterPath converts the path of the document into the pattern of the
// router.
func toRouterPath(path string) string {
	return strings.ReplaceAll(path, "{id}", "{id}")
}

// TestOpenAPIDocumentMatchesTheRoutes проверяет, что документ и реализация
// описывают один и тот же набор маршрутов.
func TestOpenAPIDocumentMatchesTheRoutes(t *testing.T) {
	documented := documentedRoutes(t)
	registered := httpapi.Routes(httpapi.Dependencies{})

	documentedSet := make(map[string]bool, len(documented))
	for _, route := range documented {
		documentedSet[route] = true
	}
	registeredSet := make(map[string]bool, len(registered))
	for _, route := range registered {
		registeredSet[route] = true
	}

	for _, route := range registered {
		if !documentedSet[route] {
			t.Errorf("the route %q is not documented", route)
		}
	}
	for _, route := range documented {
		if !registeredSet[route] {
			t.Errorf("the documented route %q is not registered", route)
		}
	}
}

// TestOpenAPIDocumentIsValid проверяет базовую целостность документа.
func TestOpenAPIDocumentIsValid(t *testing.T) {
	parsed := loadDocument(t)

	if !strings.HasPrefix(parsed.OpenAPI, "3.") {
		t.Fatalf("the document must use the OpenAPI 3 version, got %q", parsed.OpenAPI)
	}
	if len(parsed.Paths) == 0 {
		t.Fatal("the document must describe the paths of the API")
	}
	for path, operations := range parsed.Paths {
		if !strings.HasPrefix(path, "/") {
			t.Errorf("the path %q must start with a slash", path)
		}
		if len(operations) == 0 {
			t.Errorf("the path %q has no operations", path)
		}
		for method, operation := range operations {
			if !isMethod(method) {
				continue
			}
			var content struct {
				Summary   string               `yaml:"summary"`
				Responses map[string]yaml.Node `yaml:"responses"`
			}
			if err := operation.Decode(&content); err != nil {
				t.Errorf("the operation %s %s is invalid: %v", method, path, err)
				continue
			}
			if strings.TrimSpace(content.Summary) == "" {
				t.Errorf("the operation %s %s has no summary", method, path)
			}
			if len(content.Responses) == 0 {
				t.Errorf("the operation %s %s has no responses", method, path)
			}
		}
	}
}

// TestErrorSchemaIsDocumented проверяет, что схема ошибки документирована и
// содержит стабильный код.
func TestErrorSchemaIsDocumented(t *testing.T) {
	parsed := loadDocument(t)

	schema, ok := parsed.Components.Schemas["Error"]
	if !ok {
		t.Fatal("the error schema must be documented")
	}

	var decoded struct {
		Required   []string       `yaml:"required"`
		Properties map[string]any `yaml:"properties"`
	}
	if err := schema.Decode(&decoded); err != nil {
		t.Fatalf("decode error schema: %v", err)
	}
	if _, ok := decoded.Properties["code"]; !ok {
		t.Fatal("the error schema must have the field code")
	}
	found := false
	for _, field := range decoded.Required {
		if field == "code" {
			found = true
		}
	}
	if !found {
		t.Fatal("the field code must be required")
	}
}

// TestRequestBodiesMatchTheDocument проверяет, что сервер принимает все
// поля, которые документирует контракт.
//
// Расхождение такого рода не видно по маршрутам: документ может обещать
// поле, которое сервер отвергнет с invalid_request.
func TestRequestBodiesMatchTheDocument(t *testing.T) {
	parsed := loadDocument(t)
	bodies := httpapi.RequestBodies()

	for operation, fields := range bodies {
		path, method, ok := splitOperation(operation)
		if !ok {
			t.Fatalf("the operation %q is malformed", operation)
		}
		operations, ok := parsed.Paths[path]
		if !ok {
			t.Errorf("the path %q is not documented", path)
			continue
		}
		node, ok := operations[method]
		if !ok {
			t.Errorf("the operation %q is not documented", operation)
			continue
		}

		documented := documentedRequestFields(t, node)
		if len(documented) == 0 {
			continue
		}

		accepted := make(map[string]bool, len(fields))
		for _, field := range fields {
			accepted[field] = true
		}
		for _, field := range documented {
			if !accepted[field] {
				t.Errorf("the operation %s documents the field %q, the server does not accept it",
					operation, field)
			}
		}
	}
}

// splitOperation splits an operation into its path and its method.
func splitOperation(operation string) (string, string, bool) {
	parts := strings.SplitN(operation, " ", 2)
	if len(parts) != 2 {
		return "", "", false
	}
	return parts[1], strings.ToLower(parts[0]), true
}

// documentedRequestFields returns the fields of the JSON body of an
// operation.
func documentedRequestFields(t *testing.T, node yaml.Node) []string {
	t.Helper()

	var operation struct {
		RequestBody struct {
			Content map[string]struct {
				Schema struct {
					Ref string `yaml:"$ref"`
				} `yaml:"schema"`
			} `yaml:"content"`
		} `yaml:"requestBody"`
	}
	if err := node.Decode(&operation); err != nil {
		t.Fatalf("decode operation: %v", err)
	}

	jsonBody, ok := operation.RequestBody.Content["application/json"]
	if !ok {
		return nil
	}
	ref := jsonBody.Schema.Ref
	if ref == "" {
		return nil
	}

	name := ref[strings.LastIndex(ref, "/")+1:]
	parsed := loadDocument(t)
	schema, ok := parsed.Components.Schemas[name]
	if !ok {
		t.Fatalf("the schema %q is not documented", name)
	}

	var decoded struct {
		Properties map[string]yaml.Node `yaml:"properties"`
	}
	if err := schema.Decode(&decoded); err != nil {
		t.Fatalf("decode schema %q: %v", name, err)
	}

	fields := make([]string, 0, len(decoded.Properties))
	for field := range decoded.Properties {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	return fields
}

// TestRequestBodiesAreDocumented проверяет, что сервер не принимает поля,
// которых нет в контракте.
//
// Клиент должен знать о каждом поле, которое сервер понимает: иначе агент
// не сможет опереться на документ.
func TestRequestBodiesAreDocumented(t *testing.T) {
	parsed := loadDocument(t)
	bodies := httpapi.RequestBodies()

	for operation, fields := range bodies {
		path, method, ok := splitOperation(operation)
		if !ok {
			t.Fatalf("the operation %q is malformed", operation)
		}
		operations, ok := parsed.Paths[path]
		if !ok {
			continue
		}
		node, ok := operations[method]
		if !ok {
			continue
		}

		documented := documentedRequestFields(t, node)
		if len(documented) == 0 {
			continue
		}

		known := make(map[string]bool, len(documented))
		for _, field := range documented {
			known[field] = true
		}
		for _, field := range fields {
			if !known[field] {
				t.Errorf("the operation %s accepts the field %q, the contract does not document it",
					operation, field)
			}
		}
	}
}
