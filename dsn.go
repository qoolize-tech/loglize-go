package loglize

import (
	"errors"
	"fmt"
	"net/url"
	"strings"
)

// Dsn is a parsed data source name: https://<public_key>@<host>/<project_id> (docs/PROTOCOL.md section 1).
type Dsn struct {
	Scheme    string
	PublicKey string
	Host      string // host[:port]
	Path      string // prefix before the project id, without trailing slash
	ProjectID string
}

// ParseDsn parses a DSN string.
func ParseDsn(raw string) (*Dsn, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return nil, fmt.Errorf("loglize: invalid DSN: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("loglize: DSN must start with https:// or http://")
	}
	if u.User == nil || u.User.Username() == "" {
		return nil, errors.New("loglize: DSN has no key (https://<key>@host/<project>)")
	}
	if u.Host == "" {
		return nil, errors.New("loglize: DSN has no host")
	}
	path := strings.Trim(u.Path, "/")
	if path == "" {
		return nil, errors.New("loglize: DSN has no project id")
	}
	prefix, project := "", path
	if i := strings.LastIndex(path, "/"); i >= 0 {
		prefix, project = "/"+path[:i], path[i+1:]
	}
	return &Dsn{Scheme: u.Scheme, PublicKey: u.User.Username(), Host: u.Host, Path: prefix, ProjectID: project}, nil
}

// EnvelopeURL is where envelopes are posted.
func (d *Dsn) EnvelopeURL() string {
	return fmt.Sprintf("%s://%s%s/api/%s/envelope/", d.Scheme, d.Host, d.Path, d.ProjectID)
}

// AuthHeader is the X-Loglize-Auth value.
func (d *Dsn) AuthHeader() string {
	return fmt.Sprintf("Loglize key=%s, version=1, client=%s/%s", d.PublicKey, SDKName, Version)
}

func (d *Dsn) String() string {
	return fmt.Sprintf("%s://%s@%s%s/%s", d.Scheme, d.PublicKey, d.Host, d.Path, d.ProjectID)
}
