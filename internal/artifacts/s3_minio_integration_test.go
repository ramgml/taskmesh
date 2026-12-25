//go:build minio

package artifacts_test

// Optional MinIO integration profile (S3_ARTIFACTS_PROPOSAL §9.4).
//
// Run manually against a disposable MinIO:
//
//	docker run -d -p 59000:9000 -e MINIO_ROOT_USER=minioadmin \
//	  -e MINIO_ROOT_PASSWORD=minioadmin minio/minio server /data
//	go test -tags minio ./internal/artifacts/ -run TestMinIOProfile -v
//
// The profile is skipped when the endpoint is unreachable, so ordinary
// test runs never depend on it. It does not replace the fake S3 tests.

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/domain"
)

func minioEnv(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func TestMinIOProfile(t *testing.T) {
	endpoint := minioEnv("TASKMESH_MINIO_ENDPOINT", "http://127.0.0.1:59000")
	bucket := minioEnv("TASKMESH_MINIO_BUCKET", "taskmesh-test-minio")
	access := minioEnv("TASKMESH_MINIO_ACCESS_KEY", "minioadmin")
	secret := minioEnv("TASKMESH_MINIO_SECRET_KEY", "minioadmin")

	host := strings.TrimPrefix(endpoint, "http://")
	host = strings.TrimPrefix(host, "https://")
	conn, err := net.DialTimeout("tcp", host, 2*time.Second)
	if err != nil {
		t.Skipf("MinIO endpoint %s unreachable: %v", endpoint, err)
	}
	_ = conn.Close()

	ctx := context.Background()
	awsCfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(access, secret, ""),
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{
		Bucket: aws.String(bucket),
	}); err != nil && !strings.Contains(err.Error(), "AlreadyOwned") &&
		!strings.Contains(err.Error(), "BucketAlreadyExists") {
		t.Fatalf("create bucket: %v", err)
	}

	storage, err := artifacts.NewS3Storage(artifacts.S3Options{
		Endpoint:                endpoint,
		Bucket:                  bucket,
		Region:                  "us-east-1",
		AccessKeyID:             access,
		SecretAccessKey:         secret,
		ForcePathStyle:          true,
		MultipartThresholdBytes: 1024,
		PartSizeBytes:           1024,
		Concurrency:             2,
	})
	if err != nil {
		t.Fatalf("NewS3Storage: %v", err)
	}

	artifactID := domain.ArtifactID(uuid.NewString())
	content := bytes.Repeat([]byte("0123456789abcdef"), 512)
	ref, size, err := storage.Put(ctx, string(artifactID), bytes.NewReader(content))
	if err != nil {
		t.Fatalf("Put: %v", err)
	}
	if size != int64(len(content)) {
		t.Fatalf("size = %d", size)
	}
	body, err := storage.Open(ctx, ref)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	data, _ := io.ReadAll(body)
	_ = body.Close()
	if !bytes.Equal(data, content) {
		t.Fatalf("content mismatch: got %d bytes", len(data))
	}
	if err := storage.Remove(ctx, ref); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	head, err := storage.Head(ctx, ref)
	if err != nil || head.Exists {
		t.Fatalf("Head after remove = %+v, %v", head, err)
	}
}
