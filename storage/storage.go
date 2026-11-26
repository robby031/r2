package storage

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	storagecache "r2/storage_cache"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const DefaultFreeLimitBytes int64 = 9_500_000_000

type StorageConfig struct {
	AccountID       string
	AccessKeyID     string
	AccessKeySecret string
	BucketName      string
	Region          string
	MaxStorageBytes int64
}

type UploadOptions struct {
	ContentType       string
	CacheControl      string
	ChecksumAlgorithm types.ChecksumAlgorithm
	FileSize          int64
}

type FileItem struct {
	Key            string    `json:"key"`
	Size           int64     `json:"size"`
	LastModified   time.Time `json:"last_modified"`
	ChecksumSHA256 string    `json:"checksum_sha256,omitempty"`
	URL            string    `json:"url"`
}

type UploadResult struct {
	Key            string `json:"key"`
	ETag           string `json:"etag,omitempty"`
	ChecksumSHA256 string `json:"checksum_sha256,omitempty"`
}

type VerifyResult struct {
	Key            string `json:"key"`
	Valid          bool   `json:"valid"`
	StoredChecksum string `json:"stored_checksum"`
	InputChecksum  string `json:"input_checksum"`
}

type GetResult struct {
	Key            string `json:"key"`
	URL            string `json:"url"`
	ChecksumSHA256 string `json:"checksum_sha256,omitempty"`
}

type UsageInfo struct {
	TotalObjects   int     `json:"total_objects"`
	UsedBytes      int64   `json:"used_bytes"`
	LimitBytes     int64   `json:"limit_bytes"`
	RemainingBytes int64   `json:"remaining_bytes"`
	UsedMB         float64 `json:"used_mb"`
	RemainingMB    float64 `json:"remaining_mb"`
	UsagePercent   float64 `json:"usage_percent"`
}

type Client struct {
	s3Client        *s3.Client
	presignClient   *s3.PresignClient
	bucket          string
	maxStorageBytes int64
	cache           *storagecache.Store
}

func New(ctx context.Context, cfg StorageConfig) (*Client, error) {
	if cfg.AccountID == "" || cfg.AccessKeyID == "" || cfg.AccessKeySecret == "" || cfg.BucketName == "" || cfg.Region == "" {
		return nil, fmt.Errorf("kredensial tidak lengkap")
	}

	maxStorage := cfg.MaxStorageBytes
	if maxStorage <= 0 {
		maxStorage = DefaultFreeLimitBytes
	}

	awsCfg, err := config.LoadDefaultConfig(
		ctx,
		config.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider(
				cfg.AccessKeyID,
				cfg.AccessKeySecret,
				"",
			),
		),
		config.WithRegion(cfg.Region),
	)
	if err != nil {
		return nil, fmt.Errorf("gagal load config: %w", err)
	}

	s3Client := s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(fmt.Sprintf("https://%s.r2.cloudflarestorage.com", cfg.AccountID))
	})

	return &Client{
		s3Client:        s3Client,
		presignClient:   s3.NewPresignClient(s3Client),
		bucket:          cfg.BucketName,
		maxStorageBytes: maxStorage,
		cache:           storagecache.NewStore(),
	}, nil
}

func (c *Client) Upload(ctx context.Context, key string, body io.Reader, opts []UploadOptions) (*UploadResult, error) {
	var incomingSize int64
	if len(opts) > 0 {
		incomingSize = max(opts[0].FileSize, 0)
	}

	if c.maxStorageBytes > 0 {
		usage, err := c.GetUsage(ctx, true)
		if err != nil {
			return nil, err
		}
		if usage.UsedBytes+incomingSize > c.maxStorageBytes {
			return nil, fmt.Errorf(
				"kapasitas storage penuh: terpakai %.2f MB dari batas %.2f MB",
				usage.UsedMB,
				float64(c.maxStorageBytes)/1_000_000,
			)
		}
	}

	input := &s3.PutObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
		Body:   body,
	}

	if len(opts) > 0 {
		opt := opts[0]
		if opt.ContentType != "" {
			input.ContentType = aws.String(opt.ContentType)
		}
		if opt.CacheControl != "" {
			input.CacheControl = aws.String(opt.CacheControl)
		}
		if opt.ChecksumAlgorithm != "" {
			input.ChecksumAlgorithm = opt.ChecksumAlgorithm
		}
	}

	out, err := c.s3Client.PutObject(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("gagal upload (%s): %w", key, err)
	}

	c.cache.InvalidateBucket(c.bucket)

	return &UploadResult{
		Key:            key,
		ETag:           strings.Trim(aws.ToString(out.ETag), `"`),
		ChecksumSHA256: aws.ToString(out.ChecksumSHA256),
	}, nil
}

func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.s3Client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(c.bucket),
		Key:    aws.String(key),
	})
	if err != nil {
		return fmt.Errorf("gagal hapus (%s): %w", key, err)
	}
	c.cache.InvalidateBucket(c.bucket)
	return nil
}

func (c *Client) Get(ctx context.Context, key string, expires time.Duration) (*GetResult, error) {
	resKey := fmt.Sprintf("get:%s", key)
	ttl := max(expires/2, 5*time.Second)

	return storagecache.GetOrLoad(ctx, c.cache, c.bucket, resKey, ttl, func() (*GetResult, error) {
		head, err := c.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket:       aws.String(c.bucket),
			Key:          aws.String(key),
			ChecksumMode: types.ChecksumModeEnabled,
		})
		if err != nil {
			return nil, fmt.Errorf("gagal mengambil metadata file (%s): %w", key, err)
		}

		req, err := c.presignClient.PresignGetObject(ctx, &s3.GetObjectInput{
			Bucket:       aws.String(c.bucket),
			Key:          aws.String(key),
			ChecksumMode: types.ChecksumModeEnabled,
		}, s3.WithPresignExpires(expires))
		if err != nil {
			return nil, fmt.Errorf("gagal generate URL: %w", err)
		}

		return &GetResult{
			Key:            key,
			URL:            req.URL,
			ChecksumSHA256: aws.ToString(head.ChecksumSHA256),
		}, nil
	})
}

func (c *Client) List(ctx context.Context, bucketName, prefix string, expires time.Duration) ([]FileItem, error) {

	targetBucket := c.bucket
	if bucketName != "" {
		targetBucket = bucketName
	}

	resKey := fmt.Sprintf("list:%s:%s", targetBucket, prefix)
	ttl := max(expires/2, 5*time.Second)

	return storagecache.GetOrLoad(ctx, c.cache, targetBucket, resKey, ttl, func() ([]FileItem, error) {

		input := &s3.ListObjectsV2Input{
			Bucket: aws.String(targetBucket),
		}
		if prefix != "" {
			input.Prefix = aws.String(prefix)
		}

		var results []FileItem
		paginator := s3.NewListObjectsV2Paginator(c.s3Client, input)

		for paginator.HasMorePages() {
			page, err := paginator.NextPage(ctx)
			if err != nil {
				return nil, fmt.Errorf("gagal list object: %w", err)
			}

			for _, obj := range page.Contents {
				key := aws.ToString(obj.Key)
				if strings.HasSuffix(key, "/") {
					continue
				}

				var checksum string
				if head, err := c.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
					Bucket:       aws.String(targetBucket),
					Key:          aws.String(key),
					ChecksumMode: types.ChecksumModeEnabled,
				}); err == nil {
					checksum = aws.ToString(head.ChecksumSHA256)
				}

				req, err := c.presignClient.PresignGetObject(ctx, &s3.GetObjectInput{
					Bucket: aws.String(targetBucket),
					Key:    aws.String(key),
				}, s3.WithPresignExpires(expires))
				if err != nil {
					return nil, fmt.Errorf("gagal generate URL (%s): %w", key, err)
				}

				results = append(results, FileItem{
					Key:            key,
					Size:           aws.ToInt64(obj.Size),
					LastModified:   aws.ToTime(obj.LastModified),
					ChecksumSHA256: checksum,
					URL:            req.URL,
				})
			}
		}

		return results, nil
	})
}

func (c *Client) VerifyChecksum(ctx context.Context, key string, expectedChecksum string) (*VerifyResult, error) {
	head, err := c.s3Client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(c.bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return nil, fmt.Errorf("gagal mengambil metadata object (%s): %w", key, err)
	}

	storedBase64 := aws.ToString(head.ChecksumSHA256)
	if storedBase64 == "" {
		return nil, fmt.Errorf("object (%s) tidak memiliki metadata ChecksumSHA256", key)
	}

	normalizedInput := strings.TrimSpace(expectedChecksum)
	if len(normalizedInput) == sha256.Size*2 {
		if rawBytes, err := hex.DecodeString(normalizedInput); err == nil {
			normalizedInput = base64.StdEncoding.EncodeToString(rawBytes)
		}
	}

	return &VerifyResult{
		Key:            key,
		Valid:          storedBase64 == normalizedInput,
		StoredChecksum: storedBase64,
		InputChecksum:  normalizedInput,
	}, nil
}

func (c *Client) GetUsage(ctx context.Context, allBuckets bool) (*UsageInfo, error) {
	resKey := fmt.Sprintf("usage:%t", allBuckets)

	return storagecache.GetOrLoad(ctx, c.cache, c.bucket, resKey, 30*time.Second, func() (*UsageInfo, error) {
		limitBytes := c.maxStorageBytes
		if limitBytes <= 0 {
			limitBytes = DefaultFreeLimitBytes
		}

		buckets := []string{c.bucket}
		if allBuckets {
			listOut, err := c.s3Client.ListBuckets(ctx, &s3.ListBucketsInput{})
			if err != nil {
				return nil, fmt.Errorf("gagal mengambil daftar bucket: %w", err)
			}
			buckets = nil
			for _, b := range listOut.Buckets {
				buckets = append(buckets, aws.ToString(b.Name))
			}
		}

		var totalBytes int64
		var totalObjects int

		for _, bName := range buckets {
			paginator := s3.NewListObjectsV2Paginator(c.s3Client, &s3.ListObjectsV2Input{
				Bucket: aws.String(bName),
			})
			for paginator.HasMorePages() {
				page, err := paginator.NextPage(ctx)
				if err != nil {
					return nil, fmt.Errorf("gagal menghitung ukuran bucket (%s): %w", bName, err)
				}
				for _, obj := range page.Contents {
					totalBytes += aws.ToInt64(obj.Size)
					totalObjects++
				}
			}
		}

		remaining := limitBytes - totalBytes
		if remaining < 0 {
			remaining = 0
		}

		return &UsageInfo{
			TotalObjects:   totalObjects,
			UsedBytes:      totalBytes,
			LimitBytes:     limitBytes,
			RemainingBytes: remaining,
			UsedMB:         float64(totalBytes) / 1_000_000,
			RemainingMB:    float64(remaining) / 1_000_000,
			UsagePercent:   (float64(totalBytes) / float64(limitBytes)) * 100,
		}, nil
	})
}
