package lianjia

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/lizongying/go-crawler/pkg"
)

// RawStore archives gzipped raw HTTP responses into MinIO/S3 via pkg.Store or local disk.
type RawStore struct {
	store     pkg.Store
	bucket    string
	localRoot string
}

// NewRawStore creates a RawStore backed by go-crawler's pkg.Store with local fallback.
func NewRawStore(store pkg.Store, bucket string) *RawStore {
	if bucket == "" {
		bucket = "lianjia-raw"
	}
	return &RawStore{
		store:     store,
		bucket:    bucket,
		localRoot: filepath.Join("tmp", "raw_store"),
	}
}

// SaveRaw compresses body with gzip and stores it under a deterministic date-partitioned key.
func (r *RawStore) SaveRaw(cityCode, pageType, idOrSlug, traceID string, observedAt time.Time, body []byte) (string, error) {
	if len(body) == 0 {
		return "", nil
	}

	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(body); err != nil {
		return "", err
	}
	if err := gw.Close(); err != nil {
		return "", err
	}

	safeID := strings.NewReplacer("/", "_", "\\", "_", ":", "_").Replace(idOrSlug)
	if safeID == "" {
		safeID = "unknown"
	}
	if traceID == "" {
		traceID = fmt.Sprintf("%d", observedAt.UnixNano())
	}
	key := fmt.Sprintf("%s/%s/%s/%s_%s.html.gz",
		cityCode,
		observedAt.UTC().Format("2006-01-02"),
		pageType,
		safeID,
		traceID,
	)

	if r.store != nil {
		path, err := r.store.Save(r.bucket, key, buf.Bytes())
		if err == nil {
			return path, nil
		}
	}

	// Local fallback so raw archival still succeeds when external object storage is not configured.
	fullPath := filepath.Join(r.localRoot, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(fullPath), 0o755); err != nil {
		return "", err
	}
	if err := os.WriteFile(fullPath, buf.Bytes(), 0o644); err != nil {
		return "", err
	}
	return "file://" + filepath.ToSlash(fullPath), nil
}

// LoadRaw reads and gunzips a previously archived response by raw_object_key.
func (r *RawStore) LoadRaw(ctx context.Context, rawObjectKey string) ([]byte, error) {
	if rawObjectKey == "" {
		return nil, fmt.Errorf("empty raw_object_key")
	}

	var compressed []byte
	if strings.HasPrefix(rawObjectKey, "file://") {
		p := strings.TrimPrefix(rawObjectKey, "file://")
		p = filepath.FromSlash(p)
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		compressed = data
	} else if strings.HasPrefix(rawObjectKey, "file:/") {
		p := strings.TrimPrefix(rawObjectKey, "file:")
		data, err := os.ReadFile(filepath.FromSlash(p))
		if err != nil {
			return nil, err
		}
		compressed = data
	} else if r.store != nil && r.store.S3Client() != nil {
		bucket, key := splitStoreURI(rawObjectKey, r.bucket)
		out, err := r.store.S3Client().GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(bucket),
			Key:    aws.String(key),
		})
		if err != nil {
			return nil, err
		}
		defer out.Body.Close()
		data, err := io.ReadAll(out.Body)
		if err != nil {
			return nil, err
		}
		compressed = data
	} else {
		return nil, fmt.Errorf("unsupported raw_object_key %q", rawObjectKey)
	}

	gr, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, err
	}
	defer gr.Close()
	return io.ReadAll(gr)
}

func splitStoreURI(uri, defaultBucket string) (string, string) {
	// Expected format from pkg/db/store.go: "<type>://<bucket>/<key>"
	if idx := strings.Index(uri, "://"); idx != -1 {
		rest := uri[idx+3:]
		parts := strings.SplitN(rest, "/", 2)
		if len(parts) == 2 {
			return parts[0], parts[1]
		}
	}
	return defaultBucket, strings.TrimLeft(uri, "/")
}
