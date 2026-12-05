package clientidentity

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
)

type release struct {
	TagName    string `json:"tag_name"`
	Draft      bool   `json:"draft"`
	Prerelease bool   `json:"prerelease"`
}

type stableRelease struct {
	version string
	major   int
	minor   int
	patch   int
}

// lookupGitHub selects the stable release Lag places behind the latest.
func (r *Resolver) lookupGitHub(ctx context.Context) (Identity, error) {
	versions, err := r.fetchStableVersions(ctx)
	if err != nil {
		return Identity{}, err
	}
	if r.cfg.Lag >= len(versions) {
		return Identity{}, fmt.Errorf("only %d stable releases available, lag is %d", len(versions), r.cfg.Lag)
	}
	return r.makeIdentity(versions[r.cfg.Lag].version, "github", Metadata{}), nil
}

func (r *Resolver) fetchStableVersions(ctx context.Context) ([]stableRelease, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.deps.ReleasesURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "fluffled-client-identity")
	if token := strings.TrimSpace(r.deps.Getenv("GITHUB_TOKEN")); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}

	resp, err := r.deps.HTTPClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		return nil, fmt.Errorf("GitHub releases returned %s", resp.Status)
	}

	var releases []release
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&releases); err != nil {
		return nil, err
	}

	seen := map[string]bool{}
	out := make([]stableRelease, 0, len(releases))
	for _, rel := range releases {
		if rel.Draft || rel.Prerelease {
			continue
		}
		sr, ok := parseStableTag(rel.TagName)
		if !ok || seen[sr.version] {
			continue
		}
		seen[sr.version] = true
		out = append(out, sr)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].major != out[j].major {
			return out[i].major > out[j].major
		}
		if out[i].minor != out[j].minor {
			return out[i].minor > out[j].minor
		}
		return out[i].patch > out[j].patch
	})
	return out, nil
}

// parseStableTag accepts only plain vX.Y.Z tags. Prefixes such as
// process-daemon-v0.6.0 and prerelease/build tags are not OpenCode releases.
func parseStableTag(tag string) (stableRelease, bool) {
	s := strings.TrimSpace(tag)
	if !strings.HasPrefix(s, "v") {
		return stableRelease{}, false
	}
	s = strings.TrimPrefix(s, "v")
	if strings.ContainsAny(s, "-+") {
		return stableRelease{}, false
	}
	major, minor, patch, ok := parseCoreVersion(s)
	if !ok {
		return stableRelease{}, false
	}
	return stableRelease{
		version: fmt.Sprintf("%d.%d.%d", major, minor, patch),
		major:   major,
		minor:   minor,
		patch:   patch,
	}, true
}
