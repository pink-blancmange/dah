package main

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"debug/elf"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

//go:embed web/index.html
var webFS embed.FS

var (
	pkgNameRe   = regexp.MustCompile(`^[a-zA-Z0-9._+-]+$`)
	ghRepoRe    = regexp.MustCompile(`^[a-zA-Z0-9._-]+/[a-zA-Z0-9._-]+$`)
	kernelHoldP = []string{"linux-image-amd64", "linux-headers-amd64"}
)

type AppConfig struct {
	AppImageDir string   `json:"appImageDir"`
	DKMSModules []string `json:"dkmsModules"`
}

type AppImageMeta struct {
	SourceURL  string `json:"sourceUrl,omitempty"`
	GitHubRepo string `json:"githubRepo,omitempty"`
	Tag        string `json:"tag,omitempty"`
	Title      string `json:"title,omitempty"`
	IconPath   string `json:"iconPath,omitempty"`
	Size       int64  `json:"size,omitempty"`
	ModTime    int64  `json:"modTime,omitempty"`
}

type PackageItem struct {
	Name        string `json:"name"`
	Title       string `json:"title,omitempty"`
	Version     string `json:"version,omitempty"`
	NewVersion  string `json:"newVersion,omitempty"`
	Source      string `json:"source"` // "apt", "custom-repo", "flatpak", "snap", "appimage"
	Origin      string `json:"origin,omitempty"`
	Description string `json:"description,omitempty"`
	UpdateState string `json:"updateState,omitempty"` // "up-to-date", "update-available", "no-metadata"
	UpdateURL   string `json:"updateUrl,omitempty"`
	MenuAdded   bool   `json:"menuAdded,omitempty"`
	Installed   bool   `json:"installed,omitempty"`
	Protected   bool   `json:"protected,omitempty"`
	Verified    bool   `json:"verified,omitempty"`
	VerifiedBy  string `json:"verifiedBy,omitempty"`
}

type UpdatesResponse struct {
	CheckedAt        string        `json:"checkedAt"`
	Apt              []PackageItem `json:"apt"`
	CustomRepo       []PackageItem `json:"customRepo"`
	Flatpak          []PackageItem `json:"flatpak"`
	Snap             []PackageItem `json:"snap"`
	AppImage         []PackageItem `json:"appimage"`
	AppImageDir      string        `json:"appImageDir"`
	FlatpakInstalled bool          `json:"flatpakInstalled"`
	FlathubEnabled   bool          `json:"flathubEnabled"`
	SnapInstalled    bool          `json:"snapInstalled"`
	Errors           []string      `json:"errors,omitempty"`
}

type KernelCheck struct {
	Version    string          `json:"version"`
	Branch     string          `json:"branch"`
	Running    bool            `json:"running"`
	Held       bool            `json:"held"`
	ModuleOK   map[string]bool `json:"moduleOk"`
	Healthy    bool            `json:"healthy"`
	Issues     []string        `json:"issues,omitempty"`
}

type KernelAvailable struct {
	HasUpdate        bool   `json:"hasUpdate"`
	InstalledMeta    string `json:"installedMeta,omitempty"`
	CandidateMeta    string `json:"candidateMeta,omitempty"`
	CandidateImage   string `json:"candidateImage,omitempty"`
	CandidateHeaders string `json:"candidateHeaders,omitempty"`
	TargetUname      string `json:"targetUname,omitempty"`
	AlreadyStaged    bool   `json:"alreadyStaged"`
	StagedDKMSReady  bool   `json:"stagedDkmsReady"`
}

type KernelReport struct {
	CheckedAt       string          `json:"checkedAt"`
	RunningKernel   string          `json:"runningKernel"`
	RunningBranch   string          `json:"runningBranch"`
	AllowedBranch   string          `json:"allowedBranch"`
	BranchHeld      bool            `json:"branchHeld"`
	HeldPackages    []string        `json:"heldPackages,omitempty"`
	HeldKernel      string          `json:"heldKernel,omitempty"`
	TrackedModules  []string        `json:"trackedModules"`
	ConfiguredMods  []string        `json:"configuredModules"`
	AllHealthy      bool            `json:"allHealthy"`
	Kernels         []KernelCheck   `json:"kernels"`
	Available       KernelAvailable `json:"available"`
	Flagged         []string        `json:"flagged,omitempty"`
	Errors          []string        `json:"errors,omitempty"`
}

type ActionRequest struct {
	Action  string `json:"action"`
	Source  string `json:"source"`
	Target  string `json:"target"`
	Replace string `json:"replace,omitempty"`
	Extra   string `json:"extra,omitempty"`
}

type JobState struct {
	mu      sync.Mutex
	Running bool
	Label   string
	Lines   []string
	Subs    map[chan string]struct{}
}

func (j *JobState) start(label string) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.Running {
		return false
	}
	j.Running = true
	j.Label = label
	j.Lines = nil
	return true
}

func (j *JobState) appendLine(line string) {
	j.mu.Lock()
	j.Lines = append(j.Lines, line)
	if len(j.Lines) > 2000 {
		j.Lines = j.Lines[len(j.Lines)-2000:]
	}
	for ch := range j.Subs {
		select {
		case ch <- line:
		default:
		}
	}
	j.mu.Unlock()
}

func (j *JobState) finish(finalMsg string) {
	j.mu.Lock()
	if finalMsg != "" {
		j.Lines = append(j.Lines, finalMsg)
	}
	j.Running = false
	for ch := range j.Subs {
		if finalMsg != "" {
			select {
			case ch <- finalMsg:
			default:
			}
		}
		close(ch)
		delete(j.Subs, ch)
	}
	j.mu.Unlock()
}

func (j *JobState) subscribe() ([]string, bool, chan string) {
	j.mu.Lock()
	defer j.mu.Unlock()
	snap := append([]string(nil), j.Lines...)
	if !j.Running {
		return snap, false, nil
	}
	ch := make(chan string, 256)
	if j.Subs == nil {
		j.Subs = map[chan string]struct{}{}
	}
	j.Subs[ch] = struct{}{}
	return snap, true, ch
}

func (j *JobState) unsubscribe(ch chan string) {
	if ch == nil {
		return
	}
	j.mu.Lock()
	if _, ok := j.Subs[ch]; ok {
		delete(j.Subs, ch)
		close(ch)
	}
	j.mu.Unlock()
}

var (
	activeJob  JobState
	kernelMu   sync.RWMutex
	lastKernel KernelReport
)

func hasCmd(name string) bool {
	_, err := exec.LookPath(name)
	return err == nil
}

func privilegePrefix() []string {
	if os.Geteuid() == 0 {
		return nil
	}
	if hasCmd("sudo") {
		return []string{"sudo", "-n"}
	}
	return nil
}

func configFilePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".config", "dah", "config.json")
}

func stateFilePath() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", "dah", "appimages.json")
}

func appImageIconsDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".local", "state", "dah", "icons")
}

func desktopFilePath(appImageName string) string {
	home, _ := os.UserHomeDir()
	base := strings.TrimSuffix(filepath.Base(appImageName), filepath.Ext(appImageName))
	clean := regexp.MustCompile(`[^a-zA-Z0-9._-]+`).ReplaceAllString(base, "-")
	return filepath.Join(home, ".local", "share", "applications", "dah-appimage-"+strings.ToLower(clean)+".desktop")
}

func expandHome(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	if p == "~" || strings.HasPrefix(p, "~/") {
		home, _ := os.UserHomeDir()
		if p == "~" {
			return home
		}
		return filepath.Join(home, p[2:])
	}
	return p
}

func normalizeModules(mods []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, m := range mods {
		clean := strings.ToLower(strings.TrimSpace(m))
		if clean == "" || !pkgNameRe.MatchString(clean) {
			continue
		}
		if strings.HasPrefix(clean, "broadcom-sta") {
			clean = "wl"
		}
		if !seen[clean] {
			seen[clean] = true
			out = append(out, clean)
		}
	}
	return out
}

func loadConfig() AppConfig {
	home, _ := os.UserHomeDir()
	cfg := AppConfig{
		AppImageDir: filepath.Join(home, "Applications"),
	}
	if b, err := os.ReadFile(configFilePath()); err == nil {
		var disk AppConfig
		if json.Unmarshal(b, &disk) == nil {
			if strings.TrimSpace(disk.AppImageDir) != "" {
				cfg.AppImageDir = expandHome(disk.AppImageDir)
			}
			cfg.DKMSModules = normalizeModules(disk.DKMSModules)
		}
	}
	_ = os.MkdirAll(cfg.AppImageDir, 0o755)
	return cfg
}

func saveConfig(cfg AppConfig) error {
	existing := loadConfig()
	if strings.TrimSpace(cfg.AppImageDir) != "" {
		dir := expandHome(cfg.AppImageDir)
		absDir, err := filepath.Abs(dir)
		if err != nil {
			return err
		}
		if err := os.MkdirAll(absDir, 0o755); err != nil {
			return err
		}
		existing.AppImageDir = absDir
	}
	if cfg.DKMSModules != nil {
		existing.DKMSModules = normalizeModules(cfg.DKMSModules)
	}
	_ = os.MkdirAll(filepath.Dir(configFilePath()), 0o755)
	b, _ := json.MarshalIndent(existing, "", "  ")
	return os.WriteFile(configFilePath(), b, 0o644)
}

func appImageDir() string {
	return loadConfig().AppImageDir
}

func loadAppImageMeta() map[string]AppImageMeta {
	m := map[string]AppImageMeta{}
	if b, err := os.ReadFile(stateFilePath()); err == nil {
		_ = json.Unmarshal(b, &m)
	}
	return m
}

func saveAppImageMeta(m map[string]AppImageMeta) {
	_ = os.MkdirAll(filepath.Dir(stateFilePath()), 0o755)
	b, _ := json.MarshalIndent(m, "", "  ")
	_ = os.WriteFile(stateFilePath(), b, 0o644)
}

func runShort(ctx context.Context, timeout time.Duration, name string, args ...string) (string, error) {
	cctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	cmd := exec.CommandContext(cctx, name, args...)
	cmd.Env = append(os.Environ(), "LC_ALL=C.UTF-8", "LANG=C.UTF-8", "DEBIAN_FRONTEND=noninteractive")
	out, err := cmd.CombinedOutput()
	return string(out), err
}

func firstLine(s string) string {
	for _, l := range strings.Split(s, "\n") {
		l = strings.TrimSpace(l)
		if l != "" {
			return l
		}
	}
	return s
}

func kernelBranchOf(kver string) string {
	parts := strings.SplitN(strings.TrimSpace(kver), ".", 3)
	if len(parts) < 2 {
		return ""
	}
	minStr := parts[1]
	for i, r := range minStr {
		if r < '0' || r > '9' {
			minStr = minStr[:i]
			break
		}
	}
	if parts[0] == "" || minStr == "" {
		return ""
	}
	return parts[0] + "." + minStr
}

func isKernelAtLeast612(kver string) bool {
	parts := strings.SplitN(kver, ".", 3)
	if len(parts) < 2 {
		return false
	}
	maj, err1 := strconv.Atoi(parts[0])
	minStr := parts[1]
	for i, r := range minStr {
		if r < '0' || r > '9' {
			minStr = minStr[:i]
			break
		}
	}
	min, err2 := strconv.Atoi(minStr)
	if err1 != nil || err2 != nil {
		return false
	}
	return maj > 6 || (maj == 6 && min >= 12)
}

func parseDesktopFields(path string) (name string, icon string) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", ""
	}
	inDesktopEntry := false
	var fallbackName string
	for _, raw := range strings.Split(string(b), "\n") {
		line := strings.TrimSpace(raw)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "[") && strings.HasSuffix(line, "]") {
			inDesktopEntry = (line == "[Desktop Entry]")
			continue
		}
		if !inDesktopEntry {
			continue
		}
		if strings.HasPrefix(line, "Name=") && name == "" {
			name = strings.TrimSpace(strings.TrimPrefix(line, "Name="))
		} else if strings.HasPrefix(line, "Name[en") && fallbackName == "" {
			if eq := strings.IndexByte(line, '='); eq != -1 {
				fallbackName = strings.TrimSpace(line[eq+1:])
			}
		} else if strings.HasPrefix(line, "Icon=") && icon == "" {
			icon = strings.TrimSpace(strings.TrimPrefix(line, "Icon="))
		}
	}
	if name == "" {
		name = fallbackName
	}
	return name, icon
}

func parseDesktopName(path string) string {
	n, _ := parseDesktopFields(path)
	return n
}

func cleanAppImageTitle(filename string) string {
	base := filename
	if idx := strings.LastIndex(strings.ToLower(base), ".appimage"); idx != -1 {
		base = base[:idx]
	}
	reTrim := regexp.MustCompile(`(?i)([-_](v?[0-9]+(\.[0-9]+)+.*|x86_64|amd64|aarch64|arm64|linux|appimage|portable|release))+$`)
	cleaned := reTrim.ReplaceAllString(base, "")
	cleaned = strings.ReplaceAll(cleaned, "-", " ")
	cleaned = strings.ReplaceAll(cleaned, "_", " ")
	words := strings.Fields(cleaned)
	for i, w := range words {
		if len(w) > 0 && w == strings.ToLower(w) {
			words[i] = strings.ToUpper(w[:1]) + w[1:]
		}
	}
	res := strings.Join(words, " ")
	if res == "" {
		return base
	}
	return res
}

// findAppImageSquashOffset locates the embedded SquashFS magic ("hsqs") inside an AppImage ELF binary.
func findAppImageSquashOffset(path string) int64 {
	f, err := os.Open(path)
	if err != nil {
		return -1
	}
	defer f.Close()
	buf := make([]byte, 512*1024)
	n, err := io.ReadFull(f, buf)
	if err != nil && n < 64 {
		return -1
	}
	// SquashFS superblock starts after the ELF runtime (typically >= 32KB)
	for off := 32768; off+4 <= n; off += 4 {
		if buf[off] == 'h' && buf[off+1] == 's' && buf[off+2] == 'q' && buf[off+3] == 's' {
			return int64(off)
		}
	}
	return -1
}

// inspectAppImageMetadata extracts the bundle's real .desktop Name= and icon via unsquashfs (cross-arch safe) or --appimage-extract.
func inspectAppImageMetadata(ctx context.Context, fullPath string, baseName string) (title string, savedIcon string) {
	tmpDir, err := os.MkdirTemp("", "dah-ai-*")
	if err != nil {
		return cleanAppImageTitle(baseName), ""
	}
	defer os.RemoveAll(tmpDir)

	cctx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()

	squashRoot := filepath.Join(tmpDir, "squashfs-root")
	extractedViaUnsquash := false
	if hasCmd("unsquashfs") {
		if off := findAppImageSquashOffset(fullPath); off > 0 {
			ucmd := exec.CommandContext(cctx, "unsquashfs", "-no-progress", "-f", "-o", strconv.FormatInt(off, 10), "-d", squashRoot, fullPath, "*.desktop", "usr/share/applications/*.desktop", ".DirIcon", "*.png", "*.svg")
			if ucmd.Run() == nil {
				extractedViaUnsquash = true
			}
		}
	}

	if !extractedViaUnsquash {
		_ = os.Chmod(fullPath, 0o755)
		cmd := exec.CommandContext(cctx, fullPath, "--appimage-extract", "*.desktop")
		cmd.Dir = tmpDir
		_ = cmd.Run()
	}

	var desktopFile string
	if matches, _ := filepath.Glob(filepath.Join(squashRoot, "*.desktop")); len(matches) > 0 {
		desktopFile = matches[0]
	} else {
		if !extractedViaUnsquash {
			cmd2 := exec.CommandContext(cctx, fullPath, "--appimage-extract", "usr/share/applications/*.desktop")
			cmd2.Dir = tmpDir
			_ = cmd2.Run()
		}
		if matches, _ := filepath.Glob(filepath.Join(squashRoot, "usr", "share", "applications", "*.desktop")); len(matches) > 0 {
			desktopFile = matches[0]
		}
	}

	var iconKey string
	if desktopFile != "" {
		title, iconKey = parseDesktopFields(desktopFile)
	}
	if title == "" {
		title = cleanAppImageTitle(baseName)
	}

	// Try extracting bundled icon (.DirIcon or <iconKey>.png/.svg)
	_ = os.MkdirAll(appImageIconsDir(), 0o755)
	cleanStem := strings.ToLower(regexp.MustCompile(`[^a-zA-Z0-9._-]+`).ReplaceAllString(strings.TrimSuffix(baseName, filepath.Ext(baseName)), "-"))

	patterns := []string{".DirIcon"}
	if iconKey != "" {
		patterns = append(patterns, iconKey+".png", iconKey+".svg", "usr/share/icons/**/"+iconKey+".png", "usr/share/icons/**/"+iconKey+".svg")
	}
	for _, pat := range patterns {
		icmd := exec.CommandContext(cctx, fullPath, "--appimage-extract", pat)
		icmd.Dir = tmpDir
		_ = icmd.Run()
	}

	var foundIcon string
	_ = filepath.WalkDir(squashRoot, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || foundIcon != "" {
			return nil
		}
		low := strings.ToLower(d.Name())
		if d.Name() == ".DirIcon" || strings.HasSuffix(low, ".png") || strings.HasSuffix(low, ".svg") {
			// Resolve symlink inside squashfs-root if .DirIcon points to another file
			realSrc := p
			if info, lerr := os.Lstat(p); lerr == nil && info.Mode()&os.ModeSymlink != 0 {
				if linkDest, rerr := os.Readlink(p); rerr == nil {
					cand := filepath.Join(filepath.Dir(p), linkDest)
					if _, serr := os.Stat(cand); serr == nil {
						realSrc = cand
					}
				}
			}
			if data, rerr := os.ReadFile(realSrc); rerr == nil && len(data) > 0 {
				ext := ".png"
				if bytes.HasPrefix(bytes.TrimSpace(data), []byte("<svg")) || strings.HasSuffix(low, ".svg") {
					ext = ".svg"
				}
				destIcon := filepath.Join(appImageIconsDir(), cleanStem+ext)
				if os.WriteFile(destIcon, data, 0o644) == nil {
					foundIcon = destIcon
				}
			}
		}
		return nil
	})

	return title, foundIcon
}

var (
	titleCacheMu sync.RWMutex
	titleCache   map[string]string
	titleCacheAt time.Time
)

func loadAppTitleMap(ctx context.Context) map[string]string {
	titleCacheMu.RLock()
	if titleCache != nil && time.Since(titleCacheAt) < 5*time.Minute {
		m := titleCache
		titleCacheMu.RUnlock()
		return m
	}
	titleCacheMu.RUnlock()

	titles := map[string]string{}

	var yamlStreams []io.ReadCloser
	if matches, err := filepath.Glob("/var/lib/apt/lists/*Components*.yml.gz"); err == nil {
		for _, gzPath := range matches {
			if f, err := os.Open(gzPath); err == nil {
				if gr, err := gzip.NewReader(f); err == nil {
					yamlStreams = append(yamlStreams, gr)
				} else {
					f.Close()
				}
			}
		}
	}
	if hasCmd("xzcat") {
		if matches, err := filepath.Glob("/var/lib/apt/lists/*Components*.yml.xz"); err == nil {
			for _, xzPath := range matches {
				cmd := exec.CommandContext(ctx, "xzcat", xzPath)
				if out, err := cmd.Output(); err == nil {
					yamlStreams = append(yamlStreams, io.NopCloser(bytes.NewReader(out)))
				}
			}
		}
	}
	for _, rdr := range yamlStreams {
		scanner := bufio.NewScanner(rdr)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		var curPkg, curName string
		inNameBlock := false
		flushEntry := func() {
			if curPkg != "" && curName != "" {
				if _, exists := titles[curPkg]; !exists {
					titles[curPkg] = curName
				}
			}
			curPkg, curName = "", ""
			inNameBlock = false
		}
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "---") {
				flushEntry()
				continue
			}
			trimmed := strings.TrimSpace(line)
			if strings.HasPrefix(trimmed, "Package:") {
				curPkg = strings.TrimSpace(strings.TrimPrefix(trimmed, "Package:"))
				inNameBlock = false
			} else if trimmed == "Name:" {
				inNameBlock = true
			} else if inNameBlock && strings.HasPrefix(trimmed, "C:") {
				curName = strings.Trim(strings.TrimSpace(strings.TrimPrefix(trimmed, "C:")), `"'`)
				inNameBlock = false
			} else if !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "-") {
				inNameBlock = false
			}
		}
		flushEntry()
		rdr.Close()
	}

	var desktopFiles []string
	desktopNames := map[string]string{}
	for _, dir := range []string{"/usr/share/applications", "/usr/local/share/applications"} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".desktop") {
				full := filepath.Join(dir, e.Name())
				if dn := parseDesktopName(full); dn != "" {
					desktopFiles = append(desktopFiles, full)
					desktopNames[full] = dn
				}
			}
		}
	}
	if len(desktopFiles) > 0 && hasCmd("dpkg-query") {
		args := append([]string{"-S"}, desktopFiles...)
		if out, err := runShort(ctx, 10*time.Second, "dpkg-query", args...); err == nil {
			for _, line := range strings.Split(out, "\n") {
				parts := strings.SplitN(line, ":", 2)
				if len(parts) != 2 {
					continue
				}
				pkg := strings.TrimSpace(strings.Split(parts[0], ",")[0])
				file := strings.TrimSpace(parts[1])
				if dn, ok := desktopNames[file]; ok && pkg != "" {
					titles[pkg] = dn
				}
			}
		}
	}

	if entries, err := os.ReadDir("/var/lib/snapd/desktop/applications"); err == nil {
		for _, e := range entries {
			if !e.IsDir() && strings.HasSuffix(e.Name(), ".desktop") {
				full := filepath.Join("/var/lib/snapd/desktop/applications", e.Name())
				if dn := parseDesktopName(full); dn != "" {
					snapName := strings.SplitN(e.Name(), "_", 2)[0]
					if snapName != "" {
						titles["snap:"+snapName] = dn
					}
				}
			}
		}
	}

	titleCacheMu.Lock()
	titleCache = titles
	titleCacheAt = time.Now()
	titleCacheMu.Unlock()
	return titles
}

func readAppImageUpdateInfo(path string) string {
	f, err := elf.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	sec := f.Section(".upd_info")
	if sec == nil {
		return ""
	}
	data, err := sec.Data()
	if err != nil {
		return ""
	}
	if idx := bytes.IndexByte(data, 0); idx != -1 {
		data = data[:idx]
	}
	return strings.TrimSpace(string(data))
}

func queryGitHubRelease(ctx context.Context, client *http.Client, owner, repo, pattern, localName, savedTag string) (state, origin, newVer, dlURL string) {
	origin = "github:" + owner + "/" + repo
	apiURL := fmt.Sprintf("https://api.github.com/repos/%s/%s/releases/latest", owner, repo)
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := client.Do(req)
	if err != nil || resp.StatusCode != 200 {
		if resp != nil {
			resp.Body.Close()
		}
		return "up-to-date", origin, "", ""
	}
	defer resp.Body.Close()

	var rel struct {
		TagName string `json:"tag_name"`
		Assets  []struct {
			Name               string `json:"name"`
			BrowserDownloadURL string `json:"browser_download_url"`
		} `json:"assets"`
	}
	if json.NewDecoder(resp.Body).Decode(&rel) != nil {
		return "up-to-date", origin, "", ""
	}
	for _, a := range rel.Assets {
		low := strings.ToLower(a.Name)
		if !strings.HasSuffix(low, ".appimage") {
			continue
		}
		matched := false
		if pattern != "" {
			matched, _ = filepath.Match(pattern, a.Name)
		}
		if matched || strings.Contains(low, "x86_64") || strings.Contains(low, "amd64") || !strings.Contains(low, "arm") {
			if a.Name != localName && (savedTag == "" || savedTag != rel.TagName) {
				return "update-available", origin, rel.TagName + " (" + a.Name + ")", a.BrowserDownloadURL
			}
			return "up-to-date", origin, rel.TagName, ""
		}
	}
	return "up-to-date", origin, rel.TagName, ""
}

func checkSingleAppImageUpdate(ctx context.Context, path, name string, info os.FileInfo, saved AppImageMeta) (state, origin, newVer, dlURL string) {
	upd := readAppImageUpdateInfo(path)
	client := &http.Client{Timeout: 8 * time.Second}

	if saved.GitHubRepo != "" && strings.Contains(saved.GitHubRepo, "/") {
		parts := strings.SplitN(saved.GitHubRepo, "/", 2)
		return queryGitHubRelease(ctx, client, parts[0], parts[1], "", name, saved.Tag)
	}

	if strings.HasPrefix(upd, "gh-releases-zsync|") {
		parts := strings.Split(upd, "|")
		if len(parts) >= 5 {
			pattern := strings.TrimSuffix(parts[4], ".zsync")
			return queryGitHubRelease(ctx, client, parts[1], parts[2], pattern, name, saved.Tag)
		}
	}

	if strings.HasPrefix(upd, "zsync|") {
		rawZsync := strings.TrimSpace(strings.TrimPrefix(upd, "zsync|"))
		targetURL := strings.TrimSuffix(rawZsync, ".zsync")
		if u, err := url.Parse(targetURL); err == nil && u.Host != "" {
			origin = u.Host
			req, _ := http.NewRequestWithContext(ctx, http.MethodHead, targetURL, nil)
			if resp, err := client.Do(req); err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 && info != nil && resp.ContentLength > 0 && resp.ContentLength != info.Size() {
					return "update-available", origin, fmt.Sprintf("%.1f MB", float64(resp.ContentLength)/(1024*1024)), targetURL
				}
				return "up-to-date", origin, "", ""
			}
		}
	}

	if saved.SourceURL != "" {
		if u, err := url.Parse(saved.SourceURL); err == nil && u.Host != "" {
			origin = u.Host
			req, _ := http.NewRequestWithContext(ctx, http.MethodHead, saved.SourceURL, nil)
			if resp, err := client.Do(req); err == nil {
				resp.Body.Close()
				if resp.StatusCode == 200 && info != nil && resp.ContentLength > 0 && resp.ContentLength != info.Size() {
					return "update-available", origin, fmt.Sprintf("%.1f MB", float64(resp.ContentLength)/(1024*1024)), saved.SourceURL
				}
				return "up-to-date", origin, "", ""
			}
		}
	}

	return "no-metadata", "local file", "", ""
}

func fetchAppImages(ctx context.Context, checkRemote bool) []PackageItem {
	dir := appImageDir()
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	metaMap := loadAppImageMeta()
	metaDirty := false
	var items []PackageItem
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if !strings.HasSuffix(strings.ToLower(name), ".appimage") {
			continue
		}
		fullPath := filepath.Join(dir, name)
		info, _ := e.Info()
		sizeStr := ""
		var sz, mt int64
		if info != nil {
			sz = info.Size()
			mt = info.ModTime().Unix()
			sizeStr = fmt.Sprintf("%.1f MB", float64(sz)/(1024*1024))
		}

		saved := metaMap[name]
		stem := strings.TrimSuffix(name, filepath.Ext(name))
		if saved.Title == "" || saved.Title == stem || (info != nil && (saved.Size != sz || saved.ModTime != mt)) {
			extractedTitle, extractedIcon := inspectAppImageMetadata(ctx, fullPath, name)
			saved.Title = extractedTitle
			if extractedIcon != "" {
				saved.IconPath = extractedIcon
			}
			saved.Size = sz
			saved.ModTime = mt
			metaMap[name] = saved
			metaDirty = true
		}

		state, origin, newVer, dlURL := "no-metadata", "local file", "", ""
		if checkRemote {
			state, origin, newVer, dlURL = checkSingleAppImageUpdate(ctx, fullPath, name, info, saved)
		} else if readAppImageUpdateInfo(fullPath) != "" || saved.SourceURL != "" || saved.GitHubRepo != "" {
			state = "up-to-date"
		}
		_, desktopErr := os.Stat(desktopFilePath(name))
		aiTitle := saved.Title
		if desktopErr == nil {
			if dn := parseDesktopName(desktopFilePath(name)); dn != "" && dn != stem {
				aiTitle = dn
			}
		}
		if aiTitle == "" {
			aiTitle = cleanAppImageTitle(name)
		}
		items = append(items, PackageItem{
			Name:        name,
			Title:       aiTitle,
			Version:     sizeStr,
			NewVersion:  newVer,
			Source:      "appimage",
			Origin:      origin,
			Description: fullPath,
			UpdateState: state,
			UpdateURL:   dlURL,
			MenuAdded:   desktopErr == nil,
			Installed:   true,
		})
	}
	if metaDirty {
		saveAppImageMeta(metaMap)
	}
	return items
}

func isFlathubEnabled(ctx context.Context) bool {
	if !hasCmd("flatpak") {
		return false
	}
	out, err := runShort(ctx, 10*time.Second, "flatpak", "remotes", "--columns=name")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(out, "\n") {
		if strings.EqualFold(strings.TrimSpace(line), "flathub") {
			return true
		}
	}
	return false
}

func getHeldPackages(ctx context.Context) map[string]bool {
	held := map[string]bool{}
	if !hasCmd("apt-mark") {
		return held
	}
	out, err := runShort(ctx, 10*time.Second, "apt-mark", "showhold")
	if err != nil && strings.TrimSpace(out) == "" {
		return held
	}
	for _, line := range strings.Split(out, "\n") {
		name := strings.TrimSpace(line)
		if name != "" {
			held[name] = true
		}
	}
	return held
}

func setKernelHold(ctx context.Context, hold bool) error {
	if !hasCmd("apt-mark") {
		return errors.New("apt-mark not found")
	}
	priv := privilegePrefix()
	verb := "unhold"
	if hold {
		verb = "hold"
	}
	args := append(priv, append([]string{"apt-mark", verb}, kernelHoldP...)...)
	_, err := runShort(ctx, 15*time.Second, args[0], args[1:]...)
	return err
}

func detectAvailableKernel(ctx context.Context, runningKernel string, kernels []KernelCheck) KernelAvailable {
	var avail KernelAvailable
	if !hasCmd("apt-cache") {
		return avail
	}
	out, err := runShort(ctx, 15*time.Second, "apt-cache", "policy", "linux-image-amd64")
	if err != nil && strings.TrimSpace(out) == "" {
		return avail
	}
	for _, line := range strings.Split(out, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "Installed:") {
			v := strings.TrimSpace(strings.TrimPrefix(t, "Installed:"))
			if v != "(none)" {
				avail.InstalledMeta = v
			}
		} else if strings.HasPrefix(t, "Candidate:") {
			v := strings.TrimSpace(strings.TrimPrefix(t, "Candidate:"))
			if v != "(none)" {
				avail.CandidateMeta = v
			}
		}
	}

	if avail.CandidateMeta != "" && hasCmd("apt-cache") {
		showOut, err := runShort(ctx, 15*time.Second, "apt-cache", "show", "linux-image-amd64="+avail.CandidateMeta)
		if err == nil {
			reDep := regexp.MustCompile(`linux-image-([0-9]+\.[0-9]+\.[0-9]+[^\s,)]*-amd64)`)
			if m := reDep.FindStringSubmatch(showOut); len(m) == 2 {
				avail.TargetUname = m[1]
				avail.CandidateImage = "linux-image-" + m[1]
				avail.CandidateHeaders = "linux-headers-" + m[1]
			}
		}
	}

	if avail.TargetUname != "" && avail.TargetUname != runningKernel {
		avail.HasUpdate = true
		for _, k := range kernels {
			if k.Version == avail.TargetUname {
				avail.AlreadyStaged = true
				avail.StagedDKMSReady = k.Healthy
				break
			}
		}
	} else if avail.InstalledMeta != "" && avail.CandidateMeta != "" && avail.InstalledMeta != avail.CandidateMeta {
		avail.HasUpdate = true
	}

	return avail
}

func evaluateKernelsAndDKMS(ctx context.Context, autoHold bool) KernelReport {
	cfg := loadConfig()
	rep := KernelReport{
		CheckedAt:      time.Now().Format("2006-01-02 15:04:05"),
		AllowedBranch:  ">=6.12",
		ConfiguredMods: cfg.DKMSModules,
		AllHealthy:     true,
	}

	if out, err := runShort(ctx, 5*time.Second, "uname", "-r"); err == nil {
		rep.RunningKernel = strings.TrimSpace(out)
		rep.RunningBranch = kernelBranchOf(rep.RunningKernel)
	}

	held := getHeldPackages(ctx)
	rep.BranchHeld = held["linux-image-amd64"]
	for pkg := range held {
		if strings.HasPrefix(pkg, "linux-image-") || strings.HasPrefix(pkg, "linux-headers-") {
			rep.HeldPackages = append(rep.HeldPackages, pkg)
		}
	}
	sort.Strings(rep.HeldPackages)

	modInstalled := map[string]map[string]bool{}
	detectedModsSet := map[string]bool{}
	if hasCmd("dkms") {
		out, err := runShort(ctx, 15*time.Second, "dkms", "status")
		if err != nil && strings.TrimSpace(out) == "" {
			rep.Errors = append(rep.Errors, "dkms status: "+firstLine(err.Error()))
		}
		for _, line := range strings.Split(out, "\n") {
			line = strings.TrimSpace(line)
			if line == "" {
				continue
			}
			var status string
			left := line
			if idx := strings.LastIndex(line, ":"); idx != -1 {
				left = strings.TrimSpace(line[:idx])
				status = strings.TrimSpace(line[idx+1:])
			}
			parts := strings.Split(left, ",")
			if len(parts) < 2 {
				continue
			}
			modPart := strings.TrimSpace(parts[0])
			modName := modPart
			if slash := strings.Index(modPart, "/"); slash != -1 {
				modName = strings.TrimSpace(modPart[:slash])
			}
			kver := strings.TrimSpace(parts[1])
			lowMod := strings.ToLower(modName)
			if strings.HasPrefix(lowMod, "nvidia") {
				lowMod = "nvidia"
			} else if strings.HasPrefix(lowMod, "broadcom-sta") || lowMod == "wl" {
				lowMod = "wl"
			}
			if lowMod != "" {
				detectedModsSet[lowMod] = true
			}
			if strings.EqualFold(status, "installed") && kver != "" && lowMod != "" {
				if modInstalled[kver] == nil {
					modInstalled[kver] = map[string]bool{}
				}
				modInstalled[kver][lowMod] = true
			}
		}
	} else {
		rep.Errors = append(rep.Errors, "dkms not found")
	}

	var trackedMods []string
	if len(cfg.DKMSModules) > 0 {
		trackedMods = append(trackedMods, cfg.DKMSModules...)
	} else {
		for m := range detectedModsSet {
			trackedMods = append(trackedMods, m)
		}
		sort.Strings(trackedMods)
	}
	rep.TrackedModules = trackedMods

	versionsSet := map[string]bool{}
	if rep.RunningKernel != "" {
		versionsSet[rep.RunningKernel] = true
	}
	if entries, err := os.ReadDir("/lib/modules"); err == nil {
		for _, e := range entries {
			if e.IsDir() && strings.TrimSpace(e.Name()) != "" {
				versionsSet[e.Name()] = true
			}
		}
	}
	for k := range modInstalled {
		versionsSet[k] = true
	}

	var versions []string
	for k := range versionsSet {
		versions = append(versions, k)
	}
	sort.Strings(versions)

	for _, kver := range versions {
		modStatus := map[string]bool{}
		var issues []string
		for _, mod := range trackedMods {
			ok := modInstalled[kver][mod]
			modStatus[mod] = ok
			if !ok {
				issues = append(issues, mod+" DKMS missing")
			}
		}
		if !isKernelAtLeast612(kver) {
			issues = append(issues, "below 6.12")
		}

		healthy := len(issues) == 0
		if !healthy {
			rep.AllHealthy = false
			rep.Flagged = append(rep.Flagged, fmt.Sprintf("%s (%s)", kver, strings.Join(issues, ", ")))
			if autoHold && !rep.BranchHeld {
				if err := setKernelHold(ctx, true); err == nil {
					rep.BranchHeld = true
				}
			}
		}

		kHeld := held["linux-image-"+kver] || (rep.BranchHeld && kver == rep.RunningKernel)
		if kHeld && rep.HeldKernel == "" {
			rep.HeldKernel = kver
		}

		rep.Kernels = append(rep.Kernels, KernelCheck{
			Version:  kver,
			Branch:   kernelBranchOf(kver),
			Running:  kver == rep.RunningKernel,
			Held:     kHeld,
			ModuleOK: modStatus,
			Healthy:  healthy,
			Issues:   issues,
		})
	}

	rep.Available = detectAvailableKernel(ctx, rep.RunningKernel, rep.Kernels)
	if rep.BranchHeld && rep.HeldKernel == "" {
		if rep.RunningKernel != "" {
			rep.HeldKernel = rep.RunningKernel
		} else if rep.Available.InstalledMeta != "" {
			rep.HeldKernel = rep.Available.InstalledMeta
		}
	}

	kernelMu.Lock()
	lastKernel = rep
	kernelMu.Unlock()
	return rep
}

func getCachedOrFreshKernel(ctx context.Context, maxAge time.Duration) KernelReport {
	kernelMu.RLock()
	cached := lastKernel
	kernelMu.RUnlock()
	if cached.CheckedAt != "" {
		if parsed, err := time.Parse("2006-01-02 15:04:05", cached.CheckedAt); err == nil && time.Since(parsed) <= maxAge {
			return cached
		}
	}
	return evaluateKernelsAndDKMS(ctx, true)
}

func aptPolicyDetails(ctx context.Context, pkgs []string) (map[string]string, map[string]string) {
	origins := map[string]string{}
	versions := map[string]string{}
	if len(pkgs) == 0 || !hasCmd("apt-cache") {
		return origins, versions
	}
	args := append([]string{"policy"}, pkgs...)
	out, err := runShort(ctx, 20*time.Second, "apt-cache", args...)
	if err != nil && strings.TrimSpace(out) == "" {
		return origins, versions
	}
	var curPkg string
	inCandidateTable := false
	for _, raw := range strings.Split(out, "\n") {
		line := strings.TrimRight(raw, "\r")
		if line == "" {
			continue
		}
		if !strings.HasPrefix(line, " ") && strings.HasSuffix(line, ":") {
			curPkg = strings.TrimSuffix(strings.TrimSpace(line), ":")
			inCandidateTable = false
			continue
		}
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "Candidate:") && curPkg != "" {
			cand := strings.TrimSpace(strings.TrimPrefix(trimmed, "Candidate:"))
			if cand != "" && cand != "(none)" {
				versions[curPkg] = cand
			}
			continue
		}
		if strings.HasPrefix(trimmed, "Version table:") {
			inCandidateTable = true
			continue
		}
		if inCandidateTable && curPkg != "" {
			if strings.HasPrefix(trimmed, "500 ") || strings.HasPrefix(trimmed, "100 ") || strings.HasPrefix(trimmed, "990 ") {
				fields := strings.Fields(trimmed)
				if len(fields) >= 2 {
					repoURL := fields[1]
					if strings.HasPrefix(repoURL, "http") &&
						!strings.Contains(repoURL, "deb.debian.org") &&
						!strings.Contains(repoURL, "security.debian.org") &&
						!strings.Contains(repoURL, "ftp.debian.org") {
						if u, err := url.Parse(repoURL); err == nil && u.Host != "" {
							if _, exists := origins[curPkg]; !exists {
								origins[curPkg] = u.Host
							}
						}
					}
				}
			}
		}
	}
	return origins, versions
}

func fetchAptUpdates(ctx context.Context, refreshCache bool) ([]PackageItem, []PackageItem, string) {
	if !hasCmd("apt") {
		return nil, nil, "apt not found"
	}
	if refreshCache {
		priv := privilegePrefix()
		if len(priv) > 0 {
			_, _ = runShort(ctx, 40*time.Second, priv[0], append(priv[1:], "apt-get", "update")...)
		}
	}
	out, err := runShort(ctx, 30*time.Second, "apt", "list", "--upgradable")
	if err != nil && strings.TrimSpace(out) == "" {
		return nil, nil, "apt list --upgradable: " + firstLine(err.Error())
	}

	var rawItems []PackageItem
	var names []string
	re := regexp.MustCompile(`^([^/\s]+)/(\S+)\s+(\S+)\s+\S+\s+\[upgradable from:\s+([^\]]+)\]`)
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		m := re.FindStringSubmatch(line)
		if len(m) == 5 {
			if m[1] == "linux-image-amd64" || m[1] == "linux-headers-amd64" {
				continue
			}
			rawItems = append(rawItems, PackageItem{
				Name:       m[1],
				Origin:     m[2],
				NewVersion: m[3],
				Version:    m[4],
				Source:     "apt",
				Installed:  true,
			})
			names = append(names, m[1])
		}
	}

	customMap, _ := aptPolicyDetails(ctx, names)
	titleMap := loadAppTitleMap(ctx)
	var official, custom []PackageItem
	for _, it := range rawItems {
		it.Title = titleMap[it.Name]
		if host, isCustom := customMap[it.Name]; isCustom {
			it.Source = "custom-repo"
			it.Origin = host
			custom = append(custom, it)
		} else {
			official = append(official, it)
		}
	}
	return official, custom, ""
}

func fetchFlatpakUpdates(ctx context.Context) ([]PackageItem, bool, bool, string) {
	if !hasCmd("flatpak") {
		return nil, false, false, ""
	}
	flathubOK := isFlathubEnabled(ctx)
	if !flathubOK {
		return nil, true, false, ""
	}
	out, err := runShort(ctx, 40*time.Second, "flatpak", "remote-ls", "--updates", "--columns=application,name,version,origin")
	if err != nil {
		msg := strings.TrimSpace(out)
		if msg == "" {
			msg = err.Error()
		}
		return nil, true, true, "flatpak updates: " + firstLine(msg)
	}
	var items []PackageItem
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		cols := strings.Split(line, "\t")
		appID := strings.TrimSpace(cols[0])
		if appID == "" {
			continue
		}
		title := ""
		if len(cols) > 1 {
			title = strings.TrimSpace(cols[1])
		}
		ver := ""
		if len(cols) > 2 {
			ver = strings.TrimSpace(cols[2])
		}
		origin := "flathub"
		if len(cols) > 3 && strings.TrimSpace(cols[3]) != "" {
			origin = strings.TrimSpace(cols[3])
		}
		items = append(items, PackageItem{
			Name:       appID,
			Title:      title,
			NewVersion: ver,
			Source:     "flatpak",
			Origin:     origin,
			Installed:  true,
		})
	}
	return items, true, true, ""
}

func fetchSnapUpdates(ctx context.Context) ([]PackageItem, bool, string) {
	if !hasCmd("snap") {
		return nil, false, ""
	}
	out, err := runShort(ctx, 30*time.Second, "snap", "refresh", "--list")
	if err != nil {
		low := strings.ToLower(out + err.Error())
		if strings.Contains(low, "all snaps up to date") {
			return nil, true, ""
		}
		return nil, true, "snap refresh --list: " + firstLine(strings.TrimSpace(out)+err.Error())
	}
	titleMap := loadAppTitleMap(ctx)
	var items []PackageItem
	for i, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if i == 0 || line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 {
			items = append(items, PackageItem{
				Name:       fields[0],
				Title:      titleMap["snap:"+fields[0]],
				NewVersion: fields[1],
				Source:     "snap",
				Origin:     "snapcraft",
				Installed:  true,
			})
		}
	}
	return items, true, ""
}

func installedLookup(ctx context.Context) map[string]bool {
	inst := map[string]bool{}
	if out, err := runShort(ctx, 15*time.Second, "dpkg-query", "-W", "-f=${Package}\t${Status}\n"); err == nil {
		for _, l := range strings.Split(out, "\n") {
			cols := strings.Split(l, "\t")
			if len(cols) == 2 && strings.Contains(cols[1], "install ok installed") {
				inst["apt:"+cols[0]] = true
			}
		}
	}
	if hasCmd("flatpak") {
		if out, err := runShort(ctx, 15*time.Second, "flatpak", "list", "--app", "--columns=application"); err == nil {
			for _, l := range strings.Split(out, "\n") {
				if id := strings.TrimSpace(l); id != "" {
					inst["flatpak:"+id] = true
				}
			}
		}
	}
	if hasCmd("snap") {
		if out, err := runShort(ctx, 15*time.Second, "snap", "list"); err == nil {
			for i, l := range strings.Split(out, "\n") {
				if i > 0 {
					if f := strings.Fields(l); len(f) > 0 {
						inst["snap:"+f[0]] = true
					}
				}
			}
		}
	}
	return inst
}

func fetchInstalled(ctx context.Context) ([]PackageItem, []string) {
	var list []PackageItem
	var errs []string
	titleMap := loadAppTitleMap(ctx)

	if hasCmd("apt-mark") && hasCmd("dpkg-query") {
		manualOut, _ := runShort(ctx, 15*time.Second, "apt-mark", "showmanual")
		manualSet := map[string]bool{}
		for _, l := range strings.Split(manualOut, "\n") {
			if p := strings.TrimSpace(l); p != "" {
				manualSet[p] = true
			}
		}
		out, err := runShort(ctx, 20*time.Second, "dpkg-query", "-W", "-f=${Package}\t${Version}\t${Essential}\t${Priority}\t${binary:Summary}\n")
		if err != nil && len(out) == 0 {
			errs = append(errs, "dpkg-query: "+err.Error())
		} else {
			var manualNames []string
			var aptRows []PackageItem
			for _, line := range strings.Split(out, "\n") {
				cols := strings.Split(line, "\t")
				if len(cols) < 2 || !manualSet[cols[0]] {
					continue
				}
				ess := ""
				if len(cols) > 2 {
					ess = strings.TrimSpace(cols[2])
				}
				prio := ""
				if len(cols) > 3 {
					prio = strings.TrimSpace(cols[3])
				}
				desc := ""
				if len(cols) > 4 {
					desc = strings.TrimSpace(cols[4])
				}
				isProt := strings.EqualFold(ess, "yes") ||
					prio == "required" ||
					prio == "important" ||
					cols[0] == "broadcom-sta-dkms" ||
					strings.HasPrefix(cols[0], "nvidia-") ||
					strings.HasPrefix(cols[0], "linux-image-")
				aptRows = append(aptRows, PackageItem{
					Name:        cols[0],
					Version:     cols[1],
					Source:      "apt",
					Description: desc,
					Installed:   true,
					Protected:   isProt,
				})
				manualNames = append(manualNames, cols[0])
			}
			customMap, _ := aptPolicyDetails(ctx, manualNames)
			for _, it := range aptRows {
				it.Title = titleMap[it.Name]
				if host, ok := customMap[it.Name]; ok {
					it.Source = "custom-repo"
					it.Origin = host
				}
				list = append(list, it)
			}
		}
	}

	if hasCmd("flatpak") {
		out, err := runShort(ctx, 20*time.Second, "flatpak", "list", "--app", "--columns=application,name,version,origin")
		if err != nil && strings.TrimSpace(out) == "" {
			errs = append(errs, "flatpak list: "+firstLine(strings.TrimSpace(out)+err.Error()))
		} else {
			for _, line := range strings.Split(out, "\n") {
				cols := strings.Split(strings.TrimSpace(line), "\t")
				if len(cols) == 0 || strings.TrimSpace(cols[0]) == "" {
					continue
				}
				title, ver, origin := "", "", ""
				if len(cols) > 1 {
					title = strings.TrimSpace(cols[1])
				}
				if len(cols) > 2 {
					ver = strings.TrimSpace(cols[2])
				}
				if len(cols) > 3 {
					origin = strings.TrimSpace(cols[3])
				}
				list = append(list, PackageItem{
					Name:        strings.TrimSpace(cols[0]),
					Title:       title,
					Version:     ver,
					Source:      "flatpak",
					Origin:      origin,
					Description: title,
					Installed:   true,
				})
			}
		}
	}

	if hasCmd("snap") {
		out, err := runShort(ctx, 20*time.Second, "snap", "list")
		if err == nil {
			for i, line := range strings.Split(out, "\n") {
				if i == 0 || strings.TrimSpace(line) == "" {
					continue
				}
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					list = append(list, PackageItem{
						Name:        fields[0],
						Title:       titleMap["snap:"+fields[0]],
						Version:     fields[1],
						Source:      "snap",
						Origin:      "snapcraft",
						Description: "Snap package",
						Installed:   true,
						Protected:   fields[0] == "core" || fields[0] == "snapd",
					})
				}
			}
		}
	}

	list = append(list, fetchAppImages(ctx, false)...)

	sort.Slice(list, func(i, j int) bool {
		ki := strings.ToLower(list[i].Title)
		if ki == "" {
			ki = strings.ToLower(list[i].Name)
		}
		kj := strings.ToLower(list[j].Title)
		if kj == "" {
			kj = strings.ToLower(list[j].Name)
		}
		if ki != kj {
			return ki < kj
		}
		return list[i].Source < list[j].Source
	})
	return list, errs
}

func searchPackages(ctx context.Context, query, source string) ([]PackageItem, []string) {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, nil
	}
	var results []PackageItem
	var errs []string
	instSet := installedLookup(ctx)
	titleMap := loadAppTitleMap(ctx)

	if (source == "" || source == "all" || source == "apt" || source == "custom-repo") && hasCmd("apt-cache") {
		out, err := runShort(ctx, 25*time.Second, "apt-cache", "search", query)
		if err != nil && len(out) == 0 {
			errs = append(errs, "apt-cache search: "+err.Error())
		} else {
			var aptItems []PackageItem
			var names []string
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if line == "" {
					continue
				}
				parts := strings.SplitN(line, " - ", 2)
				name := strings.TrimSpace(parts[0])
				desc := ""
				if len(parts) > 1 {
					desc = strings.TrimSpace(parts[1])
				}
				if name == "" {
					continue
				}
				aptItems = append(aptItems, PackageItem{
					Name:        name,
					Source:      "apt",
					Description: desc,
					Installed:   instSet["apt:"+name],
				})
				names = append(names, name)
				if len(aptItems) >= 80 {
					break
				}
			}
			customMap, verMap := aptPolicyDetails(ctx, names)
			for _, it := range aptItems {
				it.Title = titleMap[it.Name]
				it.Version = verMap[it.Name]
				if host, ok := customMap[it.Name]; ok {
					it.Source = "custom-repo"
					it.Origin = host
				}
				if source == "custom-repo" && it.Source != "custom-repo" {
					continue
				}
				if source == "apt" && it.Source != "apt" {
					continue
				}
				results = append(results, it)
			}
		}
	}

	if (source == "" || source == "all" || source == "flatpak") && hasCmd("flatpak") {
		var verifiedMap map[string]string
		var verWG sync.WaitGroup
		verWG.Add(1)
		go func() {
			defer verWG.Done()
			verifiedMap = fetchFlathubVerified(ctx, query)
		}()

		out, err := runShort(ctx, 25*time.Second, "flatpak", "search", "--columns=application,name,version,remotes,description", query)
		verWG.Wait()
		if err != nil && len(out) == 0 {
			errs = append(errs, "flatpak search: "+err.Error())
		} else {
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimSpace(line)
				if line == "" || strings.HasPrefix(strings.ToLower(line), "no matches") {
					continue
				}
				cols := strings.Split(line, "\t")
				appID := strings.TrimSpace(cols[0])
				if appID == "" || strings.EqualFold(appID, "application") {
					continue
				}
				title, ver, remote, desc := "", "", "", ""
				if len(cols) > 1 {
					title = strings.TrimSpace(cols[1])
				}
				if len(cols) > 2 {
					ver = strings.TrimSpace(cols[2])
				}
				if len(cols) > 3 {
					remote = strings.TrimSpace(cols[3])
				}
				if len(cols) > 4 {
					desc = strings.TrimSpace(cols[4])
				}
				vBy, isVer := verifiedMap[appID]
				results = append(results, PackageItem{
					Name:        appID,
					Title:       title,
					Version:     ver,
					Source:      "flatpak",
					Origin:      remote,
					Description: desc,
					Installed:   instSet["flatpak:"+appID],
					Verified:    isVer,
					VerifiedBy:  vBy,
				})
			}
		}
	}

	if (source == "" || source == "all" || source == "snap") && hasCmd("snap") {
		out, err := runShort(ctx, 25*time.Second, "snap", "find", query)
		if err == nil {
			for i, line := range strings.Split(out, "\n") {
				if i == 0 || strings.TrimSpace(line) == "" {
					continue
				}
				fields := strings.Fields(line)
				if len(fields) >= 5 {
					pub := fields[2]
					isVer := false
					vBy := ""
					if strings.HasSuffix(pub, "✓") || strings.HasSuffix(pub, "**") {
						isVer = true
						cleanPub := strings.TrimSuffix(strings.TrimSuffix(pub, "✓"), "**")
						vBy = fmt.Sprintf("Verified publisher on Snapcraft (%s)", cleanPub)
					}
					results = append(results, PackageItem{
						Name:        fields[0],
						Title:       titleMap["snap:"+fields[0]],
						Version:     fields[1],
						Source:      "snap",
						Origin:      "snapcraft",
						Description: strings.Join(fields[4:], " "),
						Installed:   instSet["snap:"+fields[0]],
						Verified:    isVer,
						VerifiedBy:  vBy,
					})
				}
			}
		}
	}

	if source == "" || source == "all" || source == "appimage" {
		qLow := strings.ToLower(query)
		for _, ai := range fetchAppImages(ctx, false) {
			if strings.Contains(strings.ToLower(ai.Name), qLow) || strings.Contains(strings.ToLower(ai.Title), qLow) {
				results = append(results, ai)
			}
		}
	}

	qLow := strings.ToLower(query)
	var filtered []PackageItem
	for _, it := range results {
		if strings.Contains(strings.ToLower(it.Name), qLow) ||
			strings.Contains(strings.ToLower(it.Title), qLow) ||
			strings.Contains(strings.ToLower(it.Description), qLow) {
			filtered = append(filtered, it)
		}
	}
	results = filtered

	sort.SliceStable(results, func(i, j int) bool {
		ni := strings.ToLower(results[i].Name)
		nj := strings.ToLower(results[j].Name)
		ti := strings.ToLower(results[i].Title)
		tj := strings.ToLower(results[j].Title)
		ei := ni == qLow || ti == qLow || strings.HasPrefix(ni, qLow+"-") || strings.HasPrefix(ti, qLow+" ") || strings.Contains(ni, "."+qLow)
		ej := nj == qLow || tj == qLow || strings.HasPrefix(nj, qLow+"-") || strings.HasPrefix(tj, qLow+" ") || strings.Contains(nj, "."+qLow)
		if ei != ej {
			return ei
		}
		pi := strings.Contains(ni, qLow) || strings.Contains(ti, qLow)
		pj := strings.Contains(nj, qLow) || strings.Contains(tj, qLow)
		if pi != pj {
			return pi
		}
		return false
	})

	return results, errs
}


func fetchFlathubVerified(ctx context.Context, query string) map[string]string {
	out := make(map[string]string)
	tCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()

	payload, err := json.Marshal(map[string]any{
		"query":   query,
		"filters": []any{},
	})
	if err != nil {
		return out
	}
	req, err := http.NewRequestWithContext(tCtx, http.MethodPost, "https://flathub.org/api/v2/search", bytes.NewReader(payload))
	if err != nil {
		return out
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "dah/0.1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return out
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out
	}

	var parsed struct {
		Hits []struct {
			AppID                 string `json:"app_id"`
			VerificationVerified  bool   `json:"verification_verified"`
			VerificationMethod    string `json:"verification_method"`
			VerificationWebsite   string `json:"verification_website"`
			VerificationLoginName string `json:"verification_login_name"`
			VerificationProvider  string `json:"verification_login_provider"`
		} `json:"hits"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&parsed); err != nil {
		return out
	}
	for _, h := range parsed.Hits {
		if !h.VerificationVerified || h.AppID == "" {
			continue
		}
		label := "Verified on Flathub"
		if h.VerificationWebsite != "" {
			label = fmt.Sprintf("Verified on Flathub (%s)", h.VerificationWebsite)
		} else if h.VerificationLoginName != "" {
			if h.VerificationProvider != "" {
				label = fmt.Sprintf("Verified on Flathub (@%s via %s)", h.VerificationLoginName, h.VerificationProvider)
			} else {
				label = fmt.Sprintf("Verified on Flathub (@%s)", h.VerificationLoginName)
			}
		}
		out[h.AppID] = label
	}
	return out
}

func validatePkgTarget(target string) error {
	target = strings.TrimSpace(target)
	if target == "" || !pkgNameRe.MatchString(target) {
		return errors.New("invalid package or application name")
	}
	return nil
}

func buildCommand(req ActionRequest) (string, []string, error) {
	priv := privilegePrefix()
	privStr := ""
	if len(priv) > 0 {
		privStr = strings.Join(priv, " ") + " "
	}

	switch req.Action {
	case "clean-unused":
		var script strings.Builder
		script.WriteString("set -e\n")
		script.WriteString(fmt.Sprintf("%sapt-get autoremove -y\n", privStr))
		script.WriteString(fmt.Sprintf("%sapt-get autoclean\n", privStr))
		if hasCmd("flatpak") {
			script.WriteString("flatpak uninstall --unused -y || true\n")
		}
		script.WriteString("echo 'Cleanup complete.'\n")
		return "sh", []string{"-c", script.String()}, nil

	case "setup-flatpak":
		script := fmt.Sprintf("set -e\n%sapt-get update\n%sapt-get install -y flatpak\nflatpak remote-add --if-not-exists flathub https://dl.flathub.org/repo/flathub.flatpakrepo\necho 'Flatpak installed and Flathub enabled.'", privStr, privStr)
		return "sh", []string{"-c", script}, nil

	case "setup-flathub":
		if !hasCmd("flatpak") {
			return "", nil, errors.New("flatpak is not installed yet")
		}
		return "flatpak", []string{"remote-add", "--if-not-exists", "flathub", "https://dl.flathub.org/repo/flathub.flatpakrepo"}, nil

	case "setup-snap":
		script := fmt.Sprintf("set -e\n%sapt-get update\n%sapt-get install -y snapd\n%ssnap install core\necho 'Snapd installed and core runtime initialized.'", privStr, privStr, privStr)
		return "sh", []string{"-c", script}, nil

	case "track-appimage":
		base := filepath.Base(strings.TrimSpace(req.Target))
		if !strings.HasSuffix(strings.ToLower(base), ".appimage") {
			return "", nil, errors.New("invalid AppImage name")
		}
		val := strings.TrimSpace(req.Extra)
		if val == "" {
			return "", nil, errors.New("enter owner/repo or direct .AppImage URL")
		}
		meta := loadAppImageMeta()
		entry := meta[base]
		if ghRepoRe.MatchString(val) {
			entry.GitHubRepo = val
			entry.SourceURL = ""
		} else if strings.HasPrefix(val, "http://") || strings.HasPrefix(val, "https://") {
			entry.SourceURL = val
			entry.GitHubRepo = ""
		} else {
			return "", nil, errors.New("must be GitHub owner/repo or http(s)://... URL")
		}
		meta[base] = entry
		saveAppImageMeta(meta)
		return "echo", []string{fmt.Sprintf("Saved update source (%s) for %s", val, base)}, nil

	case "desktop-appimage":
		base := filepath.Base(strings.TrimSpace(req.Target))
		fullPath := filepath.Join(appImageDir(), base)
		if _, err := os.Stat(fullPath); err != nil {
			return "", nil, errors.New("AppImage file not found")
		}
		_ = os.Chmod(fullPath, 0o755)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		dispName, extractedIcon := inspectAppImageMetadata(ctx, fullPath, base)
		cancel()

		meta := loadAppImageMeta()
		entry := meta[base]
		entry.Title = dispName
		if extractedIcon != "" {
			entry.IconPath = extractedIcon
		}
		meta[base] = entry
		saveAppImageMeta(meta)

		iconField := "application-x-executable"
		if entry.IconPath != "" {
			iconField = entry.IconPath
		}

		dPath := desktopFilePath(base)
		_ = os.MkdirAll(filepath.Dir(dPath), 0o755)
		content := fmt.Sprintf("[Desktop Entry]\nType=Application\nName=%s\nExec=%q\nIcon=%s\nTerminal=false\nCategories=Utility;\n", dispName, fullPath, iconField)
		if err := os.WriteFile(dPath, []byte(content), 0o644); err != nil {
			return "", nil, err
		}
		return "echo", []string{fmt.Sprintf("Added '%s' to application menu (%s)", dispName, dPath)}, nil

	case "launch-appimage":
		base := filepath.Base(strings.TrimSpace(req.Target))
		fullPath := filepath.Join(appImageDir(), base)
		if _, err := os.Stat(fullPath); err != nil {
			return "", nil, errors.New("AppImage file not found")
		}
		_ = os.Chmod(fullPath, 0o755)
		script := fmt.Sprintf("nohup %q >/dev/null 2>&1 &\necho 'Launched %s'", fullPath, base)
		return "sh", []string{"-c", script}, nil

	case "hold-kernel":
		args := append(priv, append([]string{"apt-mark", "hold"}, kernelHoldP...)...)
		return args[0], args[1:], nil

	case "unhold-kernel":
		args := append(priv, append([]string{"apt-mark", "unhold"}, kernelHoldP...)...)
		return args[0], args[1:], nil

	case "stage-kernel":
		kver := strings.TrimSpace(req.Target)
		if kver == "" || !pkgNameRe.MatchString(kver) {
			return "", nil, errors.New("invalid target kernel version")
		}
		cfg := loadConfig()
		imgPkg := "linux-image-" + kver
		hdrPkg := "linux-headers-" + kver
		var modChecks strings.Builder
		for _, m := range cfg.DKMSModules {
			pat := regexp.QuoteMeta(m)
			if m == "wl" {
				pat = "(broadcom-sta|wl)"
			} else if m == "nvidia" {
				pat = "nvidia[^,]*"
			}
			modChecks.WriteString(fmt.Sprintf(`  if ! printf '%%s\n' "$st" | grep -F ", %s," | grep -E "^%s/.*: installed$" >/dev/null 2>&1; then
    echo "FLAGGED: %s DKMS build missing for %s" >&2
    failed=1
  fi
`, kver, pat, m, kver))
		}
		script := fmt.Sprintf(`set -e
echo "=== Step 1: Installing %s and %s alongside current kernel ==="
%sapt-get update
%sapt-get install -y %s %s

echo "=== Step 2: Verifying DKMS builds for %s ==="
if command -v dkms >/dev/null 2>&1; then
  %sdkms autoinstall -k %s || true
  st=$(dkms status -k %s 2>/dev/null || dkms status)
  printf '%%s\n' "$st"
  failed=0
%s  if printf '%%s\n' "$st" | grep -F ", %s," | grep -viE ": installed$" >/dev/null 2>&1; then
    echo "FLAGGED: one or more DKMS modules failed to build for %s" >&2
    failed=1
  fi
  if [ "$failed" -ne 0 ]; then
    echo "Keeping linux-image-amd64 held until DKMS builds cleanly." >&2
    %sapt-mark hold linux-image-amd64 linux-headers-amd64 || true
    exit 1
  fi
fi
echo "=== Step 3: SUCCESS — %s has verified DKMS builds and is ready to boot! ==="`,
			imgPkg, hdrPkg, privStr, privStr, imgPkg, hdrPkg,
			kver, privStr, kver, kver, modChecks.String(), kver, kver, privStr, kver)
		return "sh", []string{"-c", script}, nil

	case "purge-kernel":
		kver := strings.TrimSpace(req.Target)
		if kver == "" || !pkgNameRe.MatchString(kver) {
			return "", nil, errors.New("invalid kernel version")
		}
		script := fmt.Sprintf(`set -e
running=$(uname -r)
if [ "%s" = "$running" ]; then
  echo "Refusing to remove the currently running kernel ($running)." >&2
  exit 1
fi
if command -v dkms >/dev/null 2>&1; then
  for m in $(dkms status -k %s 2>/dev/null | awk -F',' '{print $1}' | sort -u); do
    %sdkms remove "$m" -k %s --all 2>/dev/null || true
  done
fi
%sapt-get purge -y linux-image-%s linux-headers-%s || true
%sapt-get autoremove -y
%srm -rf /lib/modules/%s 2>/dev/null || true
echo "Removed kernel %s."`, kver, kver, privStr, kver, privStr, kver, kver, privStr, privStr, kver, kver)
		return "sh", []string{"-c", script}, nil

	case "update-all", "safe-update":
		var postSteps string
		if req.Action == "safe-update" {
			postSteps = fmt.Sprintf(`
if command -v dkms >/dev/null 2>&1; then
  if dkms status | grep -viE ": installed$" | grep -q .; then
    echo "FLAGGED: incomplete DKMS build detected. Holding linux-image-amd64." >&2
    %sapt-mark hold linux-image-amd64 linux-headers-amd64 || true
    exit 1
  fi
fi
echo "Update complete: DKMS verified."`, privStr)
		}

		var body string
		switch req.Source {
		case "apt", "custom-repo":
			body = fmt.Sprintf("%sapt-get update && %sapt-get upgrade -y\n", privStr, privStr)
		case "flatpak":
			body = "flatpak update -y\n"
		case "snap":
			body = fmt.Sprintf("%ssnap refresh\n", privStr)
		default:
			body += fmt.Sprintf("%sapt-get update && %sapt-get upgrade -y\n", privStr, privStr)
			if hasCmd("flatpak") {
				body += "flatpak update -y\n"
			}
			if hasCmd("snap") {
				body += fmt.Sprintf("%ssnap refresh\n", privStr)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			ais := fetchAppImages(ctx, true)
			cancel()
			dir := appImageDir()
			meta := loadAppImageMeta()
			metaChanged := false
			for _, ai := range ais {
				if ai.UpdateState == "update-available" && ai.UpdateURL != "" {
					if u, err := url.Parse(ai.UpdateURL); err == nil {
						fname := filepath.Base(u.Path)
						dest := filepath.Join(dir, fname)
						oldPath := filepath.Join(dir, ai.Name)
						body += fmt.Sprintf("curl -fL --progress-bar %q -o %q && chmod +x %q\n", u.String(), dest, dest)
						if fname != ai.Name {
							body += fmt.Sprintf("rm -f %q\n", oldPath)
							meta[fname] = meta[ai.Name]
							delete(meta, ai.Name)
							metaChanged = true
						}
					}
				}
			}
			if metaChanged {
				saveAppImageMeta(meta)
			}
		}
		return "sh", []string{"-c", "set -e\n" + body + postSteps}, nil

	case "install":
		if err := validatePkgTarget(req.Target); err != nil {
			return "", nil, err
		}
		switch req.Source {
		case "apt", "custom-repo":
			script := fmt.Sprintf("set -e\n%sapt-get update\n%sapt-get install -y %s", privStr, privStr, req.Target)
			return "sh", []string{"-c", script}, nil
		case "flatpak":
			return "flatpak", []string{"install", "-y", "flathub", req.Target}, nil
		case "snap":
			script := fmt.Sprintf(`out=$(%ssnap install %s 2>&1) && { printf '%%s\n' "$out"; exit 0; }
printf '%%s\n' "$out"
if printf '%%s\n' "$out" | grep -qi "classic"; then
  echo "Retrying with --classic confinement..."
  exec %ssnap install %s --classic
fi
exit 1`, privStr, req.Target, privStr, req.Target)
			return "sh", []string{"-c", script}, nil
		default:
			return "", nil, errors.New("specify source apt, custom-repo, flatpak, or snap")
		}

	case "install-appimage-url":
		u, err := url.Parse(strings.TrimSpace(req.Target))
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || !strings.HasSuffix(strings.ToLower(u.Path), ".appimage") {
			return "", nil, errors.New("provide a valid http(s) URL ending in .AppImage")
		}
		fname := filepath.Base(u.Path)
		if !pkgNameRe.MatchString(fname) {
			return "", nil, errors.New("invalid AppImage filename in URL")
		}
		dir := appImageDir()
		dest := filepath.Join(dir, fname)

		meta := loadAppImageMeta()
		prev := AppImageMeta{}
		if req.Replace != "" {
			prev = meta[filepath.Base(req.Replace)]
			delete(meta, filepath.Base(req.Replace))
		}
		if prev.GitHubRepo != "" {
			meta[fname] = prev
		} else {
			meta[fname] = AppImageMeta{SourceURL: u.String()}
		}
		saveAppImageMeta(meta)

		var rmOld string
		if req.Replace != "" && filepath.Base(req.Replace) != fname {
			oldPath := filepath.Join(dir, filepath.Base(req.Replace))
			rmOld = fmt.Sprintf("rm -f %q\n", oldPath)
		}
		script := fmt.Sprintf("set -e\ncurl -fL --progress-bar %q -o %q\nchmod +x %q\n%secho 'Installed AppImage to %s'", u.String(), dest, dest, rmOld, dest)
		return "sh", []string{"-c", script}, nil

	case "remove":
		if err := validatePkgTarget(req.Target); err != nil {
			return "", nil, err
		}
		switch req.Source {
		case "apt", "custom-repo":
			args := append(priv, "apt-get", "remove", "-y", req.Target)
			return args[0], args[1:], nil
		case "flatpak":
			return "flatpak", []string{"uninstall", "-y", req.Target}, nil
		case "snap":
			args := append(priv, "snap", "remove", req.Target)
			return args[0], args[1:], nil
		case "appimage":
			base := filepath.Base(req.Target)
			targetPath := filepath.Join(appImageDir(), base)
			if !strings.HasSuffix(strings.ToLower(targetPath), ".appimage") {
				return "", nil, errors.New("invalid AppImage target")
			}
			meta := loadAppImageMeta()
			if meta[base].IconPath != "" {
				_ = os.Remove(meta[base].IconPath)
			}
			delete(meta, base)
			saveAppImageMeta(meta)
			_ = os.Remove(desktopFilePath(base))
			return "rm", []string{"-fv", targetPath}, nil
		default:
			return "", nil, errors.New("unknown package source")
		}

	default:
		return "", nil, errors.New("unknown action")
	}
}

func formatCmdEcho(bin string, args []string) string {
	parts := make([]string, 0, 1+len(args))
	parts = append(parts, bin)
	for _, a := range args {
		if strings.ContainsAny(a, " \t\n'\"") {
			parts = append(parts, "'"+strings.ReplaceAll(a, "'", `'\''`)+"'")
		} else {
			parts = append(parts, a)
		}
	}
	return "$ " + strings.Join(parts, " ")
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func streamJobToResponse(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "streaming unsupported"})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	sendEvent := func(event, payload string) {
		b, _ := json.Marshal(payload)
		_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, string(b))
		flusher.Flush()
	}

	snap, running, ch := activeJob.subscribe()
	defer activeJob.unsubscribe(ch)

	for _, line := range snap {
		sendEvent("log", line)
	}
	if !running {
		sendEvent("done", "Finished.")
		return
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case line, open := <-ch:
			if !open {
				sendEvent("done", "Finished.")
				return
			}
			sendEvent("log", line)
		}
	}
}

func startBackgroundJob(req ActionRequest, bin string, args []string) bool {
	label := req.Action
	if req.Target != "" {
		label += " (" + req.Target + ")"
	}
	if !activeJob.start(label) {
		return false
	}

	go func() {
		activeJob.appendLine("--- starting " + label + " (runs in background if tab closes) ---")
		activeJob.appendLine(formatCmdEcho(bin, args))

		bgCtx, cancel := context.WithTimeout(context.Background(), 45*time.Minute)
		defer cancel()

		cmd := exec.CommandContext(bgCtx, bin, args...)
		cmd.Env = append(os.Environ(), "LC_ALL=C.UTF-8", "LANG=C.UTF-8", "DEBIAN_FRONTEND=noninteractive")
		pr, pw := io.Pipe()
		cmd.Stdout = pw
		cmd.Stderr = pw

		if err := cmd.Start(); err != nil {
			_ = pw.Close()
			_ = pr.Close()
			activeJob.finish("Failed to start command: " + err.Error())
			return
		}

		go func() {
			_ = cmd.Wait()
			_ = pw.Close()
		}()

		scanner := bufio.NewScanner(pr)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		for scanner.Scan() {
			activeJob.appendLine(scanner.Text())
		}

		if req.Action == "safe-update" || req.Action == "update-all" || req.Action == "hold-kernel" || req.Action == "unhold-kernel" || req.Action == "stage-kernel" || req.Action == "purge-kernel" {
			kctx, kcancel := context.WithTimeout(context.Background(), 20*time.Second)
			rep := evaluateKernelsAndDKMS(kctx, req.Action != "unhold-kernel" && req.Action != "hold-kernel")
			kcancel()
			if len(rep.Flagged) > 0 {
				activeJob.appendLine("FLAGGED kernels: " + strings.Join(rep.Flagged, "; "))
			}
		}

		activeJob.finish("Finished.")
	}()

	return true
}

func main() {
	addr := "127.0.0.1:8750"
	if v := strings.TrimSpace(os.Getenv("DAH_ADDR")); v != "" {
		addr = v
	}

	go func() {
		initCtx, initCancel := context.WithTimeout(context.Background(), 20*time.Second)
		evaluateKernelsAndDKMS(initCtx, true)
		initCancel()
		ticker := time.NewTicker(30 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			tctx, tcancel := context.WithTimeout(context.Background(), 20*time.Second)
			evaluateKernelsAndDKMS(tctx, true)
			tcancel()
		}
	}()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		data, err := webFS.ReadFile("web/index.html")
		if err != nil {
			http.Error(w, "failed to load UI", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(data)
	})

	mux.HandleFunc("/api/config", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			writeJSON(w, http.StatusOK, loadConfig())
			return
		}
		if r.Method == http.MethodPost {
			var cfg AppConfig
			if err := json.NewDecoder(r.Body).Decode(&cfg); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
				return
			}
			if err := saveConfig(cfg); err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
				return
			}
			kctx, kcancel := context.WithTimeout(r.Context(), 15*time.Second)
			evaluateKernelsAndDKMS(kctx, false)
			kcancel()
			writeJSON(w, http.StatusOK, loadConfig())
			return
		}
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET or POST required"})
	})

	mux.HandleFunc("/api/kernel", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 20*time.Second)
		defer cancel()
		if r.URL.Query().Get("fresh") == "1" {
			writeJSON(w, http.StatusOK, evaluateKernelsAndDKMS(ctx, true))
			return
		}
		writeJSON(w, http.StatusOK, getCachedOrFreshKernel(ctx, 25*time.Second))
	})

	mux.HandleFunc("/api/updates", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 75*time.Second)
		defer cancel()
		refresh := r.URL.Query().Get("refresh") == "1"

		var errs []string
		aptList, customList, aErr := fetchAptUpdates(ctx, refresh)
		if aErr != "" {
			errs = append(errs, aErr)
		}
		fpList, fpInst, fhEnabled, fpErr := fetchFlatpakUpdates(ctx)
		if fpErr != "" {
			errs = append(errs, fpErr)
		}
		snapList, snapInst, snapErr := fetchSnapUpdates(ctx)
		if snapErr != "" {
			errs = append(errs, snapErr)
		}

		writeJSON(w, http.StatusOK, UpdatesResponse{
			CheckedAt:        time.Now().Format("2006-01-02 15:04:05"),
			Apt:              aptList,
			CustomRepo:       customList,
			Flatpak:          fpList,
			Snap:             snapList,
			AppImage:         fetchAppImages(ctx, true),
			AppImageDir:      appImageDir(),
			FlatpakInstalled: fpInst,
			FlathubEnabled:   fhEnabled,
			SnapInstalled:    snapInst,
			Errors:           errs,
		})
	})

	mux.HandleFunc("/api/installed", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
		defer cancel()
		items, errs := fetchInstalled(ctx)
		writeJSON(w, http.StatusOK, map[string]any{
			"items":  items,
			"errors": errs,
		})
	})

	mux.HandleFunc("/api/search", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query().Get("q")
		src := r.URL.Query().Get("source")
		ctx, cancel := context.WithTimeout(r.Context(), 35*time.Second)
		defer cancel()
		items, errs := searchPackages(ctx, q, src)
		writeJSON(w, http.StatusOK, map[string]any{
			"query":  q,
			"source": src,
			"items":  items,
			"errors": errs,
		})
	})

	mux.HandleFunc("/api/stream", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			streamJobToResponse(w, r)
			return
		}
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET or POST required"})
			return
		}
		var req ActionRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
			return
		}
		bin, args, err := buildCommand(req)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !startBackgroundJob(req, bin, args) {
			streamJobToResponse(w, r)
			return
		}
		streamJobToResponse(w, r)
	})

	stateDir := filepath.Join(os.Getenv("HOME"), ".local", "state", "dah")
	_ = os.MkdirAll(stateDir, 0o755)

	log.Printf("DAH (Debian App Hub) listening on http://%s", addr)
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
