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
	"errors"
	"fmt"
	"net/url"
	"strconv"

	"github.com/nustiueudinastea/dolt/go/libraries/utils/earl"
)

const (
	s3EndpointQuery  = "endpoint"
	s3RegionQuery    = "region"
	s3PathStyleQuery = "path-style"
)

// s3Routing is the provider addressing an s3:// url may carry. None of it is
// authentication: credentials always come from the AWS SDK chain. endpoint and
// region fall back to the SDK's own resolution when empty; pathStyle has no
// ambient equivalent, so the url is the only way to ask for it.
type s3Routing struct {
	endpoint  string
	region    string
	pathStyle bool
}

// ValidateS3Url reports whether |urlStr| is a usable s3:// url. Commands that
// take a url from the user should call this so a mistake surfaces when the
// remote is added rather than at first push.
func ValidateS3Url(urlStr string) error {
	urlObj, err := earl.Parse(urlStr)
	if err != nil {
		return err
	}

	_, _, _, err = parseS3Url(urlObj)
	return err
}

func parseS3Url(urlObj *url.URL) (bucket, prefix string, routing s3Routing, err error) {
	bucket = urlObj.Hostname()
	if bucket == "" {
		return "", "", routing, errors.New("s3 url must be of the form s3://bucket/path")
	}

	if urlObj.User != nil {
		return "", "", routing, errors.New("s3 urls must not embed credentials: they would be stored in plaintext with the remote. Use the standard AWS credential chain instead")
	}

	for key, vals := range urlObj.Query() {
		if len(vals) != 1 || vals[0] == "" {
			return "", "", routing, fmt.Errorf("s3 url parameter %q needs exactly one non-empty value", key)
		}

		switch key {
		case s3EndpointQuery:
			routing.endpoint = vals[0]
		case s3RegionQuery:
			routing.region = vals[0]
		case s3PathStyleQuery:
			routing.pathStyle, err = strconv.ParseBool(vals[0])
			if err != nil {
				return "", "", routing, fmt.Errorf("s3 url parameter %q must be true or false, got %q", key, vals[0])
			}
		default:
			return "", "", routing, fmt.Errorf("unknown s3 url parameter %q; supported parameters are %q, %q and %q",
				key, s3EndpointQuery, s3RegionQuery, s3PathStyleQuery)
		}
	}

	return bucket, urlObj.Path, routing, nil
}
