package config

import (
	"context"
	"fmt"
	"os"
	"r2/storage"
	"strconv"
	"strings"
)

type AppConfig struct {
	Port    string
	Storage storage.StorageConfig
}

func Load() AppConfig {
	port := os.Getenv("PORT")
	if port == "" {
		port = "8080"
	}

	rawMaxBytes := strings.NewReplacer(".", "", "_", "", ",", "").Replace(os.Getenv("MAX_STORAGE_BYTES"))
	maxStorage, _ := strconv.ParseInt(strings.TrimSpace(rawMaxBytes), 10, 64)

	return AppConfig{
		Port: port,
		Storage: storage.StorageConfig{
			AccountID:       os.Getenv("ACCOUNT_ID"),
			AccessKeyID:     os.Getenv("ACCESS_KEY"),
			AccessKeySecret: os.Getenv("ACCESS_SECRET"),
			BucketName:      os.Getenv("BUCKET_NAME"),
			Region:          os.Getenv("REGION"),
			MaxStorageBytes: maxStorage,
		},
	}
}

func (c AppConfig) InitStorage(ctx context.Context) (*storage.Client, error) {
	client, err := storage.New(ctx, c.Storage)
	if err != nil {
		return nil, fmt.Errorf("gagal inisialisasi storage client: %w", err)
	}
	return client, nil
}
