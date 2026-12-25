package config_test

import (
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/config"
)

func s3Env() map[string]string {
	return map[string]string{
		"TASKMESH_DATABASE_DSN":                   "postgres://localhost/db",
		"TASKMESH_ARTIFACTS_BACKEND":              "s3",
		"TASKMESH_ARTIFACTS_S3_ENDPOINT":          "https://s3.example.com",
		"TASKMESH_ARTIFACTS_S3_BUCKET":            "taskmesh-artifacts",
		"TASKMESH_ARTIFACTS_S3_REGION":            "eu-central-1",
		"TASKMESH_ARTIFACTS_S3_ACCESS_KEY_ID":     "access-value",
		"TASKMESH_ARTIFACTS_S3_SECRET_ACCESS_KEY": "secret-value",
		"TASKMESH_ARTIFACTS_S3_FORCE_PATH_STYLE":  "true",
	}
}

func TestS3ConfigLoadsWithDefaults(t *testing.T) {
	cfg, err := config.LoadFrom(envFrom(s3Env()))
	if err != nil {
		t.Fatalf("LoadFrom s3: %v", err)
	}
	if cfg.Artifacts.Backend != "s3" {
		t.Fatalf("backend = %q", cfg.Artifacts.Backend)
	}
	if cfg.Artifacts.S3MultipartThresholdBytes != 16<<20 {
		t.Fatalf("threshold = %d", cfg.Artifacts.S3MultipartThresholdBytes)
	}
	if cfg.Artifacts.S3PartSizeBytes != 8<<20 {
		t.Fatalf("part size = %d", cfg.Artifacts.S3PartSizeBytes)
	}
	if cfg.Artifacts.S3Concurrency != 4 {
		t.Fatalf("concurrency = %d", cfg.Artifacts.S3Concurrency)
	}
	if !cfg.Artifacts.S3ForcePathStyle {
		t.Fatal("force path style must be parsed")
	}
	// The artifact size limit is unchanged by the S3 backend.
	if cfg.Artifacts.MaxArtifactBytes != 16<<20 {
		t.Fatalf("max artifact bytes = %d", cfg.Artifacts.MaxArtifactBytes)
	}
}

func TestS3ConfigLoopbackHTTPAllowed(t *testing.T) {
	env := s3Env()
	env["TASKMESH_ARTIFACTS_S3_ENDPOINT"] = "http://127.0.0.1:9000"
	if _, err := config.LoadFrom(envFrom(env)); err != nil {
		t.Fatalf("loopback MinIO endpoint must be accepted: %v", err)
	}
}

func TestS3ConfigValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(map[string]string)
	}{
		{"missing secret", func(e map[string]string) { delete(e, "TASKMESH_ARTIFACTS_S3_SECRET_ACCESS_KEY") }},
		{"missing bucket", func(e map[string]string) { delete(e, "TASKMESH_ARTIFACTS_S3_BUCKET") }},
		{"missing region", func(e map[string]string) { delete(e, "TASKMESH_ARTIFACTS_S3_REGION") }},
		{"missing endpoint", func(e map[string]string) { delete(e, "TASKMESH_ARTIFACTS_S3_ENDPOINT") }},
		{"missing access key", func(e map[string]string) { delete(e, "TASKMESH_ARTIFACTS_S3_ACCESS_KEY_ID") }},
		{"plain http remote", func(e map[string]string) {
			e["TASKMESH_ARTIFACTS_S3_ENDPOINT"] = "http://s3.example.com"
		}},
		{"unknown backend", func(e map[string]string) {
			e["TASKMESH_ARTIFACTS_BACKEND"] = "tape"
		}},
		{"part size below provider minimum", func(e map[string]string) {
			e["TASKMESH_ARTIFACTS_S3_PART_SIZE_BYTES"] = "1024"
		}},
		{"zero threshold", func(e map[string]string) {
			e["TASKMESH_ARTIFACTS_S3_MULTIPART_THRESHOLD_BYTES"] = "0"
		}},
		{"zero concurrency", func(e map[string]string) {
			e["TASKMESH_ARTIFACTS_S3_CONCURRENCY"] = "0"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			env := s3Env()
			tc.mutate(env)
			_, err := config.LoadFrom(envFrom(env))
			if err == nil {
				t.Fatal("invalid S3 configuration must be rejected")
			}
			// Secrets never appear in validation errors.
			if strings.Contains(err.Error(), "secret-value") ||
				strings.Contains(err.Error(), "access-value") {
				t.Fatalf("error leaks a credential value: %v", err)
			}
		})
	}
}

func TestFilesystemBackendIgnoresS3Secrets(t *testing.T) {
	env := s3Env()
	env["TASKMESH_ARTIFACTS_BACKEND"] = "filesystem"
	env["TASKMESH_ARTIFACTS_ROOT_DIR"] = t.TempDir()
	cfg, err := config.LoadFrom(envFrom(env))
	if err != nil {
		t.Fatalf("filesystem config: %v", err)
	}
	if cfg.Artifacts.Backend != "filesystem" {
		t.Fatalf("backend = %q", cfg.Artifacts.Backend)
	}
}

func TestFilesystemBackendRequiresRoot(t *testing.T) {
	env := map[string]string{
		"TASKMESH_DATABASE_DSN":       "postgres://localhost/db",
		"TASKMESH_ARTIFACTS_ROOT_DIR": "",
	}
	// LoadFrom only overrides present keys; an empty root must fail.
	if _, err := config.LoadFrom(envFrom(env)); err == nil {
		t.Fatal("empty filesystem root must be rejected")
	}
}
