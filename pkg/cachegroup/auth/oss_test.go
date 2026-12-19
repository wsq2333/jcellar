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
	"net"
	"syscall"
	"testing"

	"github.com/aliyun/alibabacloud-oss-go-sdk-v2/oss"
	cg "github.com/wsq2333/jcellar/pkg/cachegroup"
)

func TestExplicitOSSSource(t *testing.T) {
	self := PeerIdentity{"train", Mount, "reader"}
	t.Setenv("ALIBABA_CLOUD_ACCESS_KEY_ID", "unused")
	cfg := OSSConfig{Identity: self, Bucket: "infra", Volume: "clips", Endpoint: "https://oss.example", Region: "region"}
	if _, err := OSSSource(cfg); err != cg.Invalid {
		t.Fatal(err)
	}
	cfg.AccessKey = "id"
	cfg.SecretKey = "secret"
	s, err := OSSSource(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = s.get(context.Background(), "other/chunks/1"); err != cg.Denied {
		t.Fatal(err)
	}
	for _, tc := range []struct{ err, errorClass error }{
		{&oss.ServiceError{StatusCode: 403}, cg.Denied}, {&oss.ServiceError{StatusCode: 401}, cg.Denied}, {&oss.ServiceError{StatusCode: 404}, cg.SourceError}, {&oss.ServiceError{StatusCode: 500}, cg.SourceError}, {&net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, cg.Unavailable}, {errors.New("unknown"), cg.SourceError},
	} {
		err := ossReadError(tc.err)
		if !errors.Is(err, tc.errorClass) {
			t.Fatal(err)
		}
	}
}

func TestObjectTransportErrors(t *testing.T) {
	for _, err := range []error{&net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ETIMEDOUT}} {
		for _, classify := range []func(error) error{ossReadError, sourceError} {
			if got := classify(err); got != cg.Unavailable {
				t.Errorf("%v: %v", err, got)
			}
		}
	}
}
