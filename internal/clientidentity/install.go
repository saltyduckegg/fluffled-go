package clientidentity

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

// Metadata is the JSON schema written by the deployment agent or by an
// installation sidecar. Version is required; the other fields are optional.
type Metadata struct {
	Version  string `json:"version"`
	Build    string `json:"build"`
	Platform string `json:"platform"`
	Client   string `json:"client"`
}

type packageManifest struct {
	Name    string `json:"name"`
	Version string `json:"version"`
}

func lookPath(name string) (string, error) {
	return exec.LookPath(name)
}

func filepathEvalSymlinks(path string) (string, error) {
	return filepath.EvalSymlinks(path)
}

func readMetadata(readFile func(string) ([]byte, error), path string) (Metadata, bool) {
	b, err := readFile(path)
	if err != nil {
		return Metadata{}, false
	}
	var md Metadata
	if err := json.Unmarshal(b, &md); err != nil {
		return Metadata{}, false
	}
	md.Version = normalizeVersion(md.Version)
	if !validVersion(md.Version) {
		return Metadata{}, false
	}
	if !validBuild(strings.TrimSpace(md.Build)) {
		md.Build = ""
	}
	if !validBuild(strings.TrimSpace(md.Client)) {
		md.Client = ""
	}
	md.Platform = strings.TrimSpace(md.Platform)
	return md, true
}

func readVersionFile(readFile func(string) ([]byte, error), path string) (string, bool) {
	b, err := readFile(path)
	if err != nil {
		return "", false
	}
	v := normalizeVersion(string(b))
	if !validVersion(v) {
		return "", false
	}
	return v, true
}

func readPackageManifest(readFile func(string) ([]byte, error), path, client string) (Metadata, bool) {
	b, err := readFile(path)
	if err != nil {
		return Metadata{}, false
	}
	var m packageManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return Metadata{}, false
	}
	v := normalizeVersion(m.Version)
	if !validVersion(v) {
		return Metadata{}, false
	}
	if strings.Contains(strings.ToLower(m.Name), "desktop") {
		client = "desktop"
	}
	return Metadata{Version: v, Client: client}, true
}

// detectInstall looks for read-only installation metadata. It never executes
// the OpenCode binary or a package manager.
func (r *Resolver) detectInstall() (Identity, bool) {
	if path, err := r.deps.LookPath("opencode"); err == nil && strings.TrimSpace(path) != "" {
		if id, ok := r.fromInstallPath(path, "cli"); ok {
			return id, true
		}
	}
	for _, path := range r.defaultBinPaths() {
		if id, ok := r.fromInstallPath(path, "cli"); ok {
			return id, true
		}
	}
	if id, ok := r.desktopInstall(); ok {
		return id, true
	}
	for _, path := range r.packageManifestPaths() {
		if md, ok := readPackageManifest(r.deps.ReadFile, path, "cli"); ok {
			return r.makeIdentity(md.Version, "install", md), true
		}
	}
	return Identity{}, false
}

// fromInstallPath reads sidecars beside a binary and one directory above it.
// The one-above case covers package layouts such as bin/opencode plus the
// package.json in the package root.
func (r *Resolver) fromInstallPath(path, client string) (Identity, bool) {
	if real, err := r.deps.EvalSymlinks(path); err == nil {
		path = real
	}
	dir := filepath.Dir(path)
	for _, candidate := range []string{dir, filepath.Dir(dir)} {
		mdPath := filepath.Join(candidate, "client-identity.json")
		if md, ok := readMetadata(r.deps.ReadFile, mdPath); ok {
			return r.makeIdentity(md.Version, "install", md), true
		}

		versionPath := filepath.Join(candidate, "opencode-cli.version")
		if v, ok := readVersionFile(r.deps.ReadFile, versionPath); ok {
			return r.makeIdentity(v, "install", Metadata{Client: client}), true
		}

		packagePath := filepath.Join(candidate, "package.json")
		if md, ok := readPackageManifest(r.deps.ReadFile, packagePath, client); ok {
			return r.makeIdentity(md.Version, "install", md), true
		}
	}
	return Identity{}, false
}

func (r *Resolver) defaultBinPaths() []string {
	home, err := r.deps.UserHomeDir()
	if err != nil || home == "" {
		return nil
	}
	return []string{
		filepath.Join(home, ".opencode", "bin", "opencode"),
		filepath.Join(home, ".opencode", "bin", "opencode.exe"),
	}
}

func (r *Resolver) desktopInstall() (Identity, bool) {
	for _, path := range r.desktopVersionFiles() {
		if v, ok := readVersionFile(r.deps.ReadFile, path); ok {
			return r.makeIdentity(v, "install", Metadata{Client: "desktop"}), true
		}
	}
	for _, dir := range r.desktopCLIDirs() {
		entries, err := r.deps.ReadDir(dir)
		if err != nil {
			continue
		}
		best := ""
		for _, entry := range entries {
			if !entry.IsDir() {
				continue
			}
			version := entry.Name()
			if i := strings.IndexByte(version, '-'); i > 0 {
				version = version[:i]
			}
			if !validVersion(version) {
				continue
			}
			if !hasOpenCodeCLI(r.deps.ReadDir, filepath.Join(dir, entry.Name())) {
				continue
			}
			if best == "" || compareVersions(version, best) > 0 {
				best = version
			}
		}
		if best != "" {
			return r.makeIdentity(best, "install", Metadata{Client: "desktop"}), true
		}
	}
	return Identity{}, false
}

func hasOpenCodeCLI(readDir func(string) ([]os.DirEntry, error), dir string) bool {
	entries, err := readDir(dir)
	if err != nil {
		return false
	}
	for _, entry := range entries {
		name := strings.ToLower(entry.Name())
		if name == "opencode-cli" || name == "opencode-cli.exe" {
			return true
		}
	}
	return false
}

func (r *Resolver) desktopVersionFiles() []string {
	var out []string
	if local := r.deps.Getenv("LOCALAPPDATA"); local != "" {
		out = append(out, filepath.Join(local, "Programs", "ai.opencode.desktop", "resources", "opencode-cli.version"))
	}
	if home, err := r.deps.UserHomeDir(); err == nil && home != "" {
		out = append(out,
			filepath.Join(home, "Library", "Application Support", "ai.opencode.desktop", "resources", "opencode-cli.version"),
			filepath.Join(home, ".local", "share", "ai.opencode.desktop", "resources", "opencode-cli.version"),
			filepath.Join(home, ".config", "ai.opencode.desktop", "resources", "opencode-cli.version"),
		)
	}
	return out
}

func (r *Resolver) desktopCLIDirs() []string {
	var out []string
	if appData := r.deps.Getenv("APPDATA"); appData != "" {
		out = append(out, filepath.Join(appData, "ai.opencode.desktop", "cli"))
	}
	if local := r.deps.Getenv("LOCALAPPDATA"); local != "" {
		out = append(out, filepath.Join(local, "ai.opencode.desktop", "cli"))
	}
	if home, err := r.deps.UserHomeDir(); err == nil && home != "" {
		out = append(out,
			filepath.Join(home, "Library", "Application Support", "ai.opencode.desktop", "cli"),
			filepath.Join(home, ".local", "share", "ai.opencode.desktop", "cli"),
			filepath.Join(home, ".config", "ai.opencode.desktop", "cli"),
		)
	}
	return out
}

func (r *Resolver) packageManifestPaths() []string {
	var out []string
	add := func(path string) {
		if path != "" {
			out = append(out, path)
		}
	}
	npmPackage := func(prefix string) {
		add(filepath.Join(prefix, "node_modules", "opencode-ai", "package.json"))
	}

	if appData := r.deps.Getenv("APPDATA"); appData != "" {
		npmPackage(filepath.Join(appData, "npm"))
	}
	if local := r.deps.Getenv("LOCALAPPDATA"); local != "" {
		npmPackage(filepath.Join(local, "npm"))
	}
	if programFiles := r.deps.Getenv("ProgramFiles"); programFiles != "" {
		npmPackage(filepath.Join(programFiles, "nodejs"))
	}
	if prefix := r.deps.Getenv("npm_config_prefix"); prefix != "" {
		npmPackage(prefix)
	}
	if bunInstall := r.deps.Getenv("BUN_INSTALL"); bunInstall != "" {
		add(filepath.Join(bunInstall, "install", "global", "node_modules", "opencode-ai", "package.json"))
	}
	for _, dir := range strings.Split(r.deps.Getenv("NODE_PATH"), string(filepath.ListSeparator)) {
		if strings.TrimSpace(dir) != "" {
			add(filepath.Join(dir, "opencode-ai", "package.json"))
		}
	}

	if home, err := r.deps.UserHomeDir(); err == nil && home != "" {
		npmPackage(filepath.Join(home, "AppData", "Roaming", "npm"))
		npmPackage(filepath.Join(home, ".npm-global", "lib"))
		npmPackage(filepath.Join(home, ".local", "lib"))
		npmPackage(filepath.Join(home, ".npm", "lib"))
		add(filepath.Join(home, ".bun", "install", "global", "node_modules", "opencode-ai", "package.json"))
	}

	for _, prefix := range []string{"/usr/local/lib", "/usr/lib", "/opt/homebrew/lib"} {
		npmPackage(prefix)
	}
	return out
}

func compareVersions(a, b string) int {
	amaj, amin, apat, aok := parseCoreVersion(a)
	bmaj, bmin, bpat, bok := parseCoreVersion(b)
	if !aok || !bok {
		return strings.Compare(a, b)
	}
	switch {
	case amaj != bmaj:
		return amaj - bmaj
	case amin != bmin:
		return amin - bmin
	default:
		return apat - bpat
	}
}

func parseCoreVersion(v string) (int, int, int, bool) {
	v = normalizeVersion(v)
	if i := strings.IndexAny(v, "-+"); i >= 0 {
		v = v[:i]
	}
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return 0, 0, 0, false
	}
	out := [3]int{}
	for i, part := range parts {
		n, err := strconv.Atoi(part)
		if err != nil || n < 0 {
			return 0, 0, 0, false
		}
		out[i] = n
	}
	return out[0], out[1], out[2], true
}
