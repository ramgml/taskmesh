package artifacts

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/domain"
)

// ErrObjectNotFound reports that a storage object does not exist.
var ErrObjectNotFound = errors.New("artifacts: object not found")

// ErrChecksumMismatch reports that stored content does not match the
// expected size or SHA-256.
var ErrChecksumMismatch = errors.New("artifacts: stored content checksum mismatch")

const (
	// s3KeyPrefix is the fixed namespace of artifact objects.
	s3KeyPrefix = "artifacts/v1/"
	// maxParts is the S3 multipart part limit.
	maxParts = 10000
)

// S3KeyForArtifact builds the canonical object key of an artifact.
//
// The key depends only on the artifact identity:
// artifacts/v1/<first two hex characters>/<artifact_id>. The name, the run
// and user-controlled strings never enter the key.
func S3KeyForArtifact(artifactID domain.ArtifactID) (string, error) {
	parsed, err := uuid.Parse(string(artifactID))
	if err != nil {
		return "", fmt.Errorf("artifacts: invalid artifact id: %w", err)
	}
	canonical := parsed.String()
	return s3KeyPrefix + canonical[:2] + "/" + canonical, nil
}

// ArtifactIDFromS3Key extracts the artifact identity from a canonical key.
func ArtifactIDFromS3Key(key string) (domain.ArtifactID, bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "artifacts" || parts[1] != "v1" {
		return "", false
	}
	parsed, err := uuid.Parse(parts[3])
	if err != nil {
		return "", false
	}
	canonical := parsed.String()
	if parts[2] != canonical[:2] || parts[3] != canonical {
		return "", false
	}
	return domain.ArtifactID(canonical), true
}

// S3Options configures the S3 storage. Credentials are static and
// env-only by construction: no shared config, metadata service or
// request data is ever consulted.
type S3Options struct {
	Endpoint                string
	Bucket                  string
	Region                  string
	AccessKeyID             string
	SecretAccessKey         string
	SessionToken            string
	ForcePathStyle          bool
	MultipartThresholdBytes int64
	PartSizeBytes           int64
	Concurrency             int
}

// S3Storage stores artifact content in an S3-compatible bucket.
//
// The reference stored in PostgreSQL is the object key. Bucket versioning
// and lifecycle (abort of incomplete multipart uploads) are the operator's
// responsibility; see docs/S3_ARTIFACTS_OPERATIONS.md. The provider must
// give strong read-after-write consistency for newly written objects.
type S3Storage struct {
	client      *s3.Client
	bucket      string
	threshold   int64
	partSize    int64
	concurrency int
}

// NewS3Storage creates an S3 artifact storage from static credentials.
func NewS3Storage(opts S3Options) (*S3Storage, error) {
	for name, value := range map[string]string{
		"bucket": opts.Bucket, "region": opts.Region,
		"endpoint": opts.Endpoint, "access key": opts.AccessKeyID,
		"secret access key": opts.SecretAccessKey,
	} {
		if strings.TrimSpace(value) == "" {
			return nil, fmt.Errorf("artifacts: s3 %s must not be empty", name)
		}
	}
	if parsed, err := url.Parse(opts.Endpoint); err != nil || parsed.Host == "" ||
		(parsed.Scheme != "https" && parsed.Scheme != "http") {
		return nil, errors.New("artifacts: s3 endpoint must be an http(s) URL with a host")
	}
	threshold := opts.MultipartThresholdBytes
	if threshold <= 0 {
		threshold = 16 << 20
	}
	partSize := opts.PartSizeBytes
	if partSize <= 0 {
		partSize = 8 << 20
	}
	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = 4
	}
	if concurrency > 32 {
		concurrency = 32
	}
	awsCfg := aws.Config{
		Region: opts.Region,
		Credentials: credentials.NewStaticCredentialsProvider(
			opts.AccessKeyID, opts.SecretAccessKey, opts.SessionToken),
		Retryer: func() aws.Retryer {
			return retry.NewStandard(func(o *retry.StandardOptions) {
				o.MaxAttempts = 3
			})
		},
	}
	client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(opts.Endpoint)
		o.UsePathStyle = opts.ForcePathStyle
		// Checksums are appended only when a provider requires them:
		// MinIO-compatible fakes and providers then receive plain bodies.
		o.RequestChecksumCalculation = aws.RequestChecksumCalculationWhenRequired
	})
	return &S3Storage{
		client: client, bucket: opts.Bucket,
		threshold: threshold, partSize: partSize, concurrency: concurrency,
	}, nil
}

// NewConfiguredStorage builds the storage selected by the configuration.
// The filesystem backend stays the default.
func NewConfiguredStorage(cfg config.ArtifactConfig) (Storage, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.Backend)) {
	case "", BackendFilesystem:
		return NewLocalStorage(cfg.RootDir)
	case BackendS3:
		return NewS3Storage(S3Options{
			Endpoint:                cfg.S3Endpoint,
			Bucket:                  cfg.S3Bucket,
			Region:                  cfg.S3Region,
			AccessKeyID:             cfg.S3AccessKeyID,
			SecretAccessKey:         cfg.S3SecretAccessKey,
			SessionToken:            cfg.S3SessionToken,
			ForcePathStyle:          cfg.S3ForcePathStyle,
			MultipartThresholdBytes: cfg.S3MultipartThresholdBytes,
			PartSizeBytes:           cfg.S3PartSizeBytes,
			Concurrency:             cfg.S3Concurrency,
		})
	default:
		return nil, fmt.Errorf("artifacts: unknown storage backend %q", cfg.Backend)
	}
}

// Backend returns the backend name recorded for this storage.
func (s *S3Storage) Backend() string { return BackendS3 }

// Bucket returns the configured bucket.
func (s *S3Storage) Bucket() string { return s.bucket }

// resolvePutKey maps the service key (run_id/artifact_id) or a canonical
// S3 key to the canonical object key.
func (s *S3Storage) resolvePutKey(key string) (string, error) {
	if strings.HasPrefix(key, s3KeyPrefix) {
		if _, ok := ArtifactIDFromS3Key(key); !ok {
			return "", fmt.Errorf("artifacts: invalid s3 object key %q", key)
		}
		return key, nil
	}
	parts := strings.FieldsFunc(strings.ReplaceAll(key, "\\", "/"),
		func(r rune) bool { return r == '/' })
	if len(parts) == 0 {
		return "", errors.New("artifacts: empty storage key")
	}
	return S3KeyForArtifact(domain.ArtifactID(parts[len(parts)-1]))
}

// parseRef resolves a stored reference to an object key. A plain key is
// accepted; an s3://bucket/key reference must name the configured bucket.
func (s *S3Storage) parseRef(ref string) (string, error) {
	key := ref
	if strings.HasPrefix(ref, "s3://") {
		rest := strings.TrimPrefix(ref, "s3://")
		bucket, restKey, found := strings.Cut(rest, "/")
		if !found {
			return "", fmt.Errorf("artifacts: invalid s3 reference %q", ref)
		}
		if bucket != s.bucket {
			return "", fmt.Errorf("artifacts: s3 reference names a foreign bucket")
		}
		key = restKey
	}
	if _, ok := ArtifactIDFromS3Key(key); !ok {
		return "", fmt.Errorf("artifacts: invalid s3 object key %q", key)
	}
	return key, nil
}

func s3Metadata(artifactID domain.ArtifactID, sha string) map[string]string {
	metadata := map[string]string{
		"taskmesh-artifact-id": string(artifactID),
		"taskmesh-state":       "staged",
	}
	if sha != "" {
		metadata["taskmesh-sha256"] = sha
	}
	return metadata
}

// Put writes exactly one immutable object and then verifies it by reading
// it back fully and comparing size and SHA-256. A mismatch deletes the
// object and fails. The returned reference is the object key.
func (s *S3Storage) Put(ctx context.Context, key string, content io.Reader) (string, int64, error) {
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	objectKey, err := s.resolvePutKey(key)
	if err != nil {
		return "", 0, err
	}
	artifactID, _ := ArtifactIDFromS3Key(objectKey)

	// Buffer at most threshold+1 bytes to choose single vs multipart
	// without holding a whole oversized object in memory.
	prefix, err := io.ReadAll(io.LimitReader(content, s.threshold+1))
	if err != nil {
		return "", 0, fmt.Errorf("artifacts: s3 read content: %w", err)
	}
	if int64(len(prefix)) <= s.threshold {
		return s.putSingle(ctx, objectKey, artifactID, prefix)
	}
	return s.putMultipart(ctx, objectKey, artifactID,
		io.MultiReader(bytes.NewReader(prefix), content))
}

func (s *S3Storage) putSingle(ctx context.Context, key string,
	artifactID domain.ArtifactID, body []byte) (string, int64, error) {

	digest := sha256.Sum256(body)
	sha := hex.EncodeToString(digest[:])
	_, err := s.client.PutObject(ctx, &s3.PutObjectInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(key),
		Body:          bytes.NewReader(body),
		ContentLength: aws.Int64(int64(len(body))),
		ContentType:   aws.String("application/octet-stream"),
		Metadata:      s3Metadata(artifactID, sha),
		IfNoneMatch:   aws.String("*"),
	})
	if err != nil {
		if isPreconditionFailed(err) {
			if verifyErr := s.Verify(ctx, key, int64(len(body)), sha); verifyErr == nil {
				return key, int64(len(body)), nil
			}
		}
		return "", 0, fmt.Errorf("artifacts: s3 put object: %w", err)
	}
	if err := s.verifyAfterPut(ctx, key, int64(len(body)), sha); err != nil {
		return "", 0, err
	}
	return key, int64(len(body)), nil
}

// putMultipart streams multipart upload. The SHA-256 metadata cannot be
// set at creation time (it is known only at the end of the stream), so the
// authoritative check is the full read-back verification after Complete.
func (s *S3Storage) putMultipart(ctx context.Context, key string,
	artifactID domain.ArtifactID, content io.Reader) (string, int64, error) {

	created, err := s.client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
		Bucket:      aws.String(s.bucket),
		Key:         aws.String(key),
		ContentType: aws.String("application/octet-stream"),
		Metadata:    s3Metadata(artifactID, ""),
	})
	if err != nil {
		return "", 0, fmt.Errorf("artifacts: s3 create multipart upload: %w", err)
	}
	uploadID := aws.ToString(created.UploadId)

	uploadCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	fail := func(err error) (string, int64, error) {
		cancel()
		abortCtx, abortCancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer abortCancel()
		_, _ = s.client.AbortMultipartUpload(abortCtx, &s3.AbortMultipartUploadInput{
			Bucket: aws.String(s.bucket), Key: aws.String(key),
			UploadId: aws.String(uploadID),
		})
		return "", 0, err
	}

	digest := sha256.New()
	counter := &countingWriter{}
	stream := io.TeeReader(content, io.MultiWriter(digest, counter))

	var (
		mu      sync.Mutex
		parts   []types.CompletedPart
		partErr error
		wg      sync.WaitGroup
		sem     = make(chan struct{}, s.concurrency)
	)
	setErr := func(err error) {
		mu.Lock()
		if partErr == nil {
			partErr = err
		}
		mu.Unlock()
		cancel()
	}

	var partNumber int32
	buf := make([]byte, s.partSize)
	for {
		n, readErr := io.ReadFull(stream, buf)
		if n == 0 && (readErr == io.EOF || readErr == io.ErrUnexpectedEOF) {
			break
		}
		if readErr != nil && readErr != io.ErrUnexpectedEOF {
			wg.Wait()
			return fail(fmt.Errorf("artifacts: s3 read content: %w", readErr))
		}
		partNumber++
		if partNumber > maxParts {
			wg.Wait()
			return fail(errors.New("artifacts: s3 multipart upload exceeds 10000 parts"))
		}
		chunk := append([]byte(nil), buf[:n]...)
		number := partNumber
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			out, err := s.client.UploadPart(uploadCtx, &s3.UploadPartInput{
				Bucket:        aws.String(s.bucket),
				Key:           aws.String(key),
				UploadId:      aws.String(uploadID),
				PartNumber:    aws.Int32(number),
				Body:          bytes.NewReader(chunk),
				ContentLength: aws.Int64(int64(len(chunk))),
			})
			if err != nil {
				setErr(fmt.Errorf("artifacts: s3 upload part %d: %w", number, err))
				return
			}
			mu.Lock()
			parts = append(parts, types.CompletedPart{
				ETag: out.ETag, PartNumber: aws.Int32(number),
			})
			mu.Unlock()
		}()
		if readErr == io.ErrUnexpectedEOF {
			break
		}
	}
	wg.Wait()
	if partErr != nil {
		return fail(partErr)
	}
	if len(parts) == 0 {
		return fail(errors.New("artifacts: s3 multipart upload has no parts"))
	}
	sort.Slice(parts, func(i, j int) bool {
		return aws.ToInt32(parts[i].PartNumber) < aws.ToInt32(parts[j].PartNumber)
	})
	if _, err := s.client.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
		Bucket:          aws.String(s.bucket),
		Key:             aws.String(key),
		UploadId:        aws.String(uploadID),
		IfNoneMatch:     aws.String("*"),
		MultipartUpload: &types.CompletedMultipartUpload{Parts: parts},
	}); err != nil {
		if isPreconditionFailed(err) {
			sha := hex.EncodeToString(digest.Sum(nil))
			if verifyErr := s.Verify(ctx, key, counter.n, sha); verifyErr == nil {
				return key, counter.n, nil
			}
		}
		return fail(fmt.Errorf("artifacts: s3 complete multipart upload: %w", err))
	}
	sha := hex.EncodeToString(digest.Sum(nil))
	if err := s.verifyAfterPut(ctx, key, counter.n, sha); err != nil {
		return "", 0, err
	}
	return key, counter.n, nil
}

type countingWriter struct{ n int64 }

func (c *countingWriter) Write(p []byte) (int, error) {
	c.n += int64(len(p))
	return len(p), nil
}

func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "PreconditionFailed"
}

func isNotFound(err error) bool {
	var notFound *types.NotFound
	var noSuchKey *types.NoSuchKey
	var noSuchBucket *types.NoSuchBucket
	return errors.As(err, &notFound) || errors.As(err, &noSuchKey) ||
		errors.As(err, &noSuchBucket)
}

// verifyAfterPut reads the whole object back; on mismatch the object is
// removed so a later retry cannot publish corrupt content.
func (s *S3Storage) verifyAfterPut(ctx context.Context, key string,
	size int64, sha string) error {

	if err := s.Verify(ctx, key, size, sha); err != nil {
		_ = s.Remove(ctx, key)
		return err
	}
	return nil
}

// Verify fully re-reads the object and compares its size and SHA-256 with
// the expected values.
func (s *S3Storage) Verify(ctx context.Context, ref string,
	expectedSize int64, expectedSHA string) error {

	return verifyRef(ctx, s, ref, expectedSize, expectedSHA)
}

// Open returns the content of an object by key or s3:// reference.
func (s *S3Storage) Open(ctx context.Context, ref string) (io.ReadCloser, error) {
	key, err := s.parseRef(ref)
	if err != nil {
		return nil, err
	}
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return nil, fmt.Errorf("artifacts: s3 get object: %w", ErrObjectNotFound)
		}
		return nil, fmt.Errorf("artifacts: s3 get object: %w", err)
	}
	return out.Body, nil
}

// Remove deletes an object. Deleting a missing object is a success.
func (s *S3Storage) Remove(ctx context.Context, ref string) error {
	key, err := s.parseRef(ref)
	if err != nil {
		return err
	}
	if _, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	}); err != nil {
		return fmt.Errorf("artifacts: s3 delete object: %w", err)
	}
	return nil
}

// ObjectHead is the metadata reported by a storage Head.
type ObjectHead struct {
	Exists   bool
	Size     int64
	SHA256   string
	Metadata map[string]string
}

// Head returns size and metadata without reading the content. A missing
// object reports Exists=false and no error.
func (s *S3Storage) Head(ctx context.Context, ref string) (ObjectHead, error) {
	key, err := s.parseRef(ref)
	if err != nil {
		return ObjectHead{}, err
	}
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		if isNotFound(err) {
			return ObjectHead{Exists: false}, nil
		}
		return ObjectHead{}, fmt.Errorf("artifacts: s3 head object: %w", err)
	}
	head := ObjectHead{Exists: true, Metadata: map[string]string{}}
	if out.ContentLength != nil {
		head.Size = *out.ContentLength
	}
	for name, value := range out.Metadata {
		head.Metadata[strings.ToLower(name)] = value
		if strings.EqualFold(name, "taskmesh-sha256") {
			head.SHA256 = value
		}
	}
	return head, nil
}

// Head returns size information for a local file. Local metadata carries
// no checksum; the authoritative check is a full read.
func (s *LocalStorage) Head(ctx context.Context, path string) (ObjectHead, error) {
	info, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ObjectHead{Exists: false}, nil
		}
		return ObjectHead{}, fmt.Errorf("artifacts: head content: %w", err)
	}
	if !info.Mode().IsRegular() {
		return ObjectHead{}, fmt.Errorf("artifacts: head content: not a regular file")
	}
	return ObjectHead{Exists: true, Size: info.Size(), Metadata: map[string]string{}}, nil
}

// ObjectInfo is one listed object.
type ObjectInfo struct {
	Key          string
	Size         int64
	LastModified time.Time
}

// List returns every object under prefix, following pagination.
func (s *S3Storage) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	var objects []ObjectInfo
	var token *string
	for {
		out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
			Bucket:            aws.String(s.bucket),
			Prefix:            aws.String(prefix),
			ContinuationToken: token,
		})
		if err != nil {
			return nil, fmt.Errorf("artifacts: s3 list objects: %w", err)
		}
		for _, item := range out.Contents {
			info := ObjectInfo{Key: aws.ToString(item.Key)}
			if item.Size != nil {
				info.Size = *item.Size
			}
			if item.LastModified != nil {
				info.LastModified = *item.LastModified
			}
			objects = append(objects, info)
		}
		if out.IsTruncated == nil || !*out.IsTruncated {
			return objects, nil
		}
		token = out.NextContinuationToken
		if token == nil {
			return objects, nil
		}
	}
}

// verifyRef fully reads a reference and compares size and SHA-256.
func verifyRef(ctx context.Context, storage Storage, ref string,
	expectedSize int64, expectedSHA string) error {

	body, err := storage.Open(ctx, ref)
	if err != nil {
		return fmt.Errorf("artifacts: verify open: %w", err)
	}
	defer func() { _ = body.Close() }()
	digest := sha256.New()
	size, err := io.Copy(digest, body)
	if err != nil {
		return fmt.Errorf("artifacts: verify read: %w", err)
	}
	actualSHA := hex.EncodeToString(digest.Sum(nil))
	if size != expectedSize || !strings.EqualFold(actualSHA, expectedSHA) {
		return fmt.Errorf("%w: expected size=%d sha256=%s, got size=%d sha256=%s",
			ErrChecksumMismatch, expectedSize, expectedSHA, size, actualSHA)
	}
	return nil
}
