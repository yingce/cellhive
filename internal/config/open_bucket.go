package config

import (
	"context"
	"fmt"
	"strings"

	"cellhive/internal/bucket"
)

// OpenBucket opens the configured data and object-authority backend.
func OpenBucket(ctx context.Context, cfg Config) (bucket.Bucket, error) {
	if cfg.BucketURL == "" {
		return bucket.NewFSBucket(cfg.BucketDir)
	}
	if strings.HasPrefix(cfg.BucketURL, "s3://") {
		name := strings.TrimPrefix(cfg.BucketURL, "s3://")
		data, err := bucket.NewS3Bucket(ctx, bucket.S3Options{
			Endpoint:  cfg.S3Endpoint,
			Region:    cfg.S3Region,
			AccessKey: cfg.S3AccessKey,
			SecretKey: cfg.S3SecretKey,
			Bucket:    name,
			PathStyle: cfg.S3PathStyle,
		})
		if err != nil {
			return nil, err
		}
		return bucket.NewS3ControlBucket(data), nil
	}
	if strings.HasPrefix(cfg.BucketURL, "oss://") || strings.HasPrefix(cfg.BucketURL, "cos://") {
		name := cfg.BucketURL[6:]
		if name == "" || strings.Contains(name, "/") {
			return nil, fmt.Errorf("invalid provider bucket name %q", name)
		}
		endpoint, access, secret := cfg.S3Endpoint, cfg.S3AccessKey, cfg.S3SecretKey
		var appender bucket.PositionAppender
		var err error
		if strings.HasPrefix(cfg.BucketURL, "oss://") {
			if cfg.OSSEndpoint == "" {
				return nil, fmt.Errorf("OSS_ENDPOINT is required")
			}
			endpoint = cfg.OSSEndpoint
			if !strings.Contains(endpoint, "://") {
				endpoint = "https://" + endpoint
			}
			access, secret = cfg.OSSAccessKey, cfg.OSSSecretKey
			appender, err = bucket.NewOSSAppender(endpoint, name, access, secret)
		} else {
			endpoint = cfg.COSEndpoint
			access, secret = cfg.COSAccessKey, cfg.COSSecretKey
			if cfg.COSEndpoint == "" {
				return nil, fmt.Errorf("COS_ENDPOINT is required")
			}
			appender, err = bucket.NewCOSAppender(endpoint, access, secret)
		}
		if err != nil {
			return nil, err
		}
		region := cfg.S3Region
		if strings.HasPrefix(cfg.BucketURL, "cos://") {
			endpoint, region, err = bucket.COSServiceEndpoint(endpoint, name)
			if err != nil {
				return nil, err
			}
		}
		data, err := bucket.NewS3Bucket(ctx, bucket.S3Options{Endpoint: endpoint, Region: region, AccessKey: access, SecretKey: secret, Bucket: name, PathStyle: false, DisableOptionalChecksums: true})
		if err != nil {
			return nil, err
		}
		return bucket.NewProviderBucket(data, appender, bucket.AuthorityOptions{ValidateRoots: cfg.AuthorityMode == "validate" || cfg.AuthorityMode == "reclaim", ReclaimRetired: cfg.AuthorityMode == "reclaim"}), nil
	}
	scheme := cfg.BucketURL
	if i := strings.Index(scheme, "://"); i >= 0 {
		scheme = scheme[:i]
	}
	return nil, fmt.Errorf("unsupported bucket scheme %q: authority storage must implement atomic create, CAS, and conditional delete", scheme)
}
