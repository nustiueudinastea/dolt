//go:build !js || !wasm

// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dbfactory

import (
	"context"
	"net/url"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/nustiueudinastea/dolt/go/libraries/doltcore/memlimit"
	"github.com/nustiueudinastea/dolt/go/libraries/utils/netretry"
	"github.com/nustiueudinastea/dolt/go/store/blobstore"
	"github.com/nustiueudinastea/dolt/go/store/datas"
	"github.com/nustiueudinastea/dolt/go/store/nbs"
	"github.com/nustiueudinastea/dolt/go/store/prolly/tree"
	"github.com/nustiueudinastea/dolt/go/store/types"
)

// S3Factory is a DBFactory implementation for databases backed by generic
// S3-compatible object stores (AWS S3, Cloudflare R2, MinIO, ...) that
// support conditional writes (If-Match / If-None-Match on PutObject).
//
// Unlike the aws:// scheme, which pairs an S3 bucket with a DynamoDB table
// for the manifest, s3:// stores the manifest as an ordinary object and
// relies on conditional PutObject for the atomic check-and-set. Credentials
// come from the standard AWS SDK chain (environment variables, shared
// config/credentials files, SSO, IMDS).
//
// Provider routing travels in the url's query string rather than in creation
// params, so a repository can address two providers at once and so the values
// survive wherever the url does. Credentials are never accepted there.
//
// URL format: s3://bucket/path/to/db[?endpoint=...&region=...&path-style=true]
type S3Factory struct {
}

// PrepareDB validates the url so a malformed one is reported before any
// request is attempted.
func (fact S3Factory) PrepareDB(ctx context.Context, nbf *types.NomsBinFormat, urlObj *url.URL, params map[string]interface{}) error {
	_, _, _, err := parseS3Url(urlObj)
	return err
}

// CreateDB creates a database backed by a generic S3-compatible object store
func (fact S3Factory) CreateDB(ctx context.Context, nbf *types.NomsBinFormat, urlObj *url.URL, params map[string]interface{}) (datas.Database, types.ValueReadWriter, tree.NodeStore, error) {
	bucket, prefix, routing, err := parseS3Url(urlObj)
	if err != nil {
		return nil, nil, nil, err
	}

	client, err := newS3Client(ctx, routing)
	if err != nil {
		return nil, nil, nil, err
	}

	bs := blobstore.NewS3Blobstore(client, bucket, prefix)

	q := nbs.NewUnlimitedMemQuotaProvider()
	// The S3 blobstore has no server-side compose operation, so use the
	// no-conjoin store: table files are written whole and never concatenated
	// through the blobstore.
	s3Store, err := nbs.NewNoConjoinBSStore(ctx, nbf.VersionString(), bs, memlimit.MemtableSize(), q)
	if err != nil {
		return nil, nil, nil, err
	}

	vrw := types.NewValueStore(s3Store)
	ns := tree.NewNodeStore(s3Store)
	db := datas.NewTypesDatabase(vrw, ns)

	return db, vrw, ns, nil
}

func newS3Client(ctx context.Context, routing s3Routing) (*s3.Client, error) {
	var loadOpts []func(*config.LoadOptions) error
	if routing.region != "" {
		loadOpts = append(loadOpts, config.WithRegion(routing.region))
	}

	cfg, err := config.LoadDefaultConfig(ctx, loadOpts...)
	if err != nil {
		return nil, err
	}

	return s3.NewFromConfig(cfg, netretry.WithS3Retryer, func(o *s3.Options) {
		if routing.endpoint != "" {
			o.BaseEndpoint = aws.String(routing.endpoint)
		}
		o.UsePathStyle = routing.pathStyle
	}), nil
}
