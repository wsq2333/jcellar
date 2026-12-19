/*
 * JuiceFS, Copyright 2022 Juicedata, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package auth

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss/credentials"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

// OSSConfig specifies one HTTPS service endpoint and the independently
// provisioned read-only IAM identity for one volume prefix.
type OSSConfig struct {
	Identity                           PeerIdentity
	Bucket, Volume, Endpoint, Region   string
	AccessKey, SecretKey, SessionToken string
	Expiry                             time.Time
}

// OSSSource never falls back to the process environment or the volume administrator.
func OSSSource(c OSSConfig) (*ReadOnlySource, error) {
	u, err := url.Parse(c.Endpoint)
	if err != nil || u.Scheme != "https" || u.Host == "" || u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, cg.Invalid
	}
	if !c.Identity.valid() || !bucketName.MatchString(c.Bucket) || !label.MatchString(c.Volume) || c.Region == "" || c.AccessKey == "" || c.SecretKey == "" || (c.SessionToken != "" && c.Expiry.IsZero()) {
		return nil, cg.Invalid
	}
	cfg := oss.LoadDefaultConfig().WithEndpoint(c.Endpoint).WithRegion(c.Region).WithCredentialsProvider(credentials.NewStaticCredentialsProvider(c.AccessKey, c.SecretKey, c.SessionToken)).WithRetryMaxAttempts(1)
	cfg.UsePathStyle = oss.Ptr(strings.Contains(u.Hostname(), ".privatelink."))
	client := oss.NewClient(cfg)
	bucket := c.Bucket
	prefix := c.Volume + "/chunks/"
	getRange := func(ctx context.Context, key string, span cg.BlockRange, total uint32) ([]byte, error) {
		if !strings.HasPrefix(key, prefix) {
			return nil, cg.Denied
		}
		end := uint64(span.Offset) + uint64(span.Length) - 1
		recordGet(ctx)
		res, err := client.GetObject(ctx, &oss.GetObjectRequest{Bucket: &bucket, Key: &key, Range: oss.Ptr(fmt.Sprintf("bytes=%d-%d", span.Offset, end)), RangeBehavior: oss.Ptr("standard")})
		if err != nil {
			return nil, ossReadError(err)
		}
		defer res.Body.Close()
		if res.StatusCode != http.StatusPartialContent || res.ContentLength != int64(span.Length) || oss.ToString(res.ContentRange) != fmt.Sprintf("bytes %d-%d/%d", span.Offset, end, total) {
			return nil, cg.Corrupt
		}
		data, err := io.ReadAll(io.LimitReader(meteredBody(ctx, res.Body, res.ContentLength), int64(span.Length)+1))
		if err != nil {
			return nil, sourceError(err)
		}
		if len(data) != int(span.Length) {
			return nil, cg.Corrupt
		}
		return data, nil
	}
	return &ReadOnlySource{getRange: getRange, identity: c.Identity, endpointHost: u.Host, bucket: bucket, prefix: prefix, expires: c.Expiry, get: func(ctx context.Context, key string) (io.ReadCloser, error) {
		if !strings.HasPrefix(key, prefix) {
			return nil, cg.Denied
		}
		recordGet(ctx)
		res, err := client.GetObject(ctx, &oss.GetObjectRequest{Bucket: &bucket, Key: &key})
		if err != nil {
			return nil, ossReadError(err)
		}
		return meteredBody(ctx, res.Body, res.ContentLength), nil
	}}, nil
}

func ossReadError(err error) error {
	var svc *oss.ServiceError
	if errors.As(err, &svc) {
		switch svc.StatusCode {
		case http.StatusForbidden, http.StatusUnauthorized:
			return cg.Denied
		case http.StatusNotFound:
			return errors.Join(cg.SourceError, os.ErrNotExist)
		default:
			return cg.SourceError
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return sourceError(err)
	}
	if sourceTransportFailure(err) {
		return cg.Unavailable
	}
	// Preserve terminal handling without exposing a signed request in errors.
	return cg.SourceError
}

// Both GetObject and subsequent reads of its body can lose the connection.
// A short reply alone is not sufficient to authorize a fallback.
func sourceTransportFailure(err error) bool {
	var op *net.OpError
	if !errors.As(err, &op) {
		return false
	}
	if op.Timeout() || errors.Is(op, syscall.ECONNRESET) || errors.Is(op, syscall.EPIPE) {
		return true
	}
	return op.Op == "dial" && (errors.Is(op, syscall.ECONNREFUSED) || errors.Is(op, syscall.ENETUNREACH) || errors.Is(op, syscall.EHOSTUNREACH))
}
