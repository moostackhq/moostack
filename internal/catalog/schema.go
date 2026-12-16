package catalog

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	SchemaVersion           = 1
	SupportedManifestSchema = 1
	MaxCatalogBytes         = 1 << 20
	MaxSignatureBytes       = 4096
	maxJSONDepth            = 32
)

//go:embed catalog.json
var embeddedCatalogJSON []byte

type Catalog struct {
	Schema      int        `json:"schema"`
	Serial      int64      `json:"serial"`
	PublishedAt string     `json:"published_at"`
	Components  Components `json:"components"`
}

type Components struct {
	K3s              Component[K3sVersion]         `json:"k3s"`
	Zot              Component[ZotVersion]         `json:"zot"`
	Console          Component[ImageVersion]       `json:"console"`
	CertManager      Component[CertManagerVersion] `json:"cert_manager"`
	MetricsServer    Component[ImageVersion]       `json:"metrics_server"`
	HetznerCSI       Component[HetznerCSIVersion]  `json:"hetzner_csi"`
	RailpackFrontend Component[ImageVersion]       `json:"railpack_frontend"`
}

type Component[T any] struct {
	Default  string       `json:"default,omitempty"`
	Versions map[string]T `json:"versions"`
}

type Compat struct {
	MinMooctl      string `json:"min_mooctl"`
	ManifestSchema int    `json:"manifest_schema"`
}

type K3sVersion struct {
	Compat
	InstallScriptSHA256 string            `json:"install_script_sha256"`
	SHA256              map[string]string `json:"sha256"`
}

type ZotVersion struct {
	Compat
	SHA256 map[string]string `json:"sha256"`
}

type ImageVersion struct {
	Compat
	Image string `json:"image"`
}

type CertManagerVersion struct {
	Compat
	Chart  string            `json:"chart"`
	Images CertManagerImages `json:"images"`
}

type CertManagerImages struct {
	Controller      string `json:"controller"`
	Webhook         string `json:"webhook"`
	CAInjector      string `json:"cainjector"`
	ACMESolver      string `json:"acmesolver"`
	StartupAPICheck string `json:"startupapicheck"`
}

type HetznerCSIVersion struct {
	Compat
	Images HetznerCSIImages `json:"images"`
}

type HetznerCSIImages struct {
	Driver              string `json:"driver"`
	Attacher            string `json:"attacher"`
	Provisioner         string `json:"provisioner"`
	Resizer             string `json:"resizer"`
	NodeDriverRegistrar string `json:"node_driver_registrar"`
	LivenessProbe       string `json:"livenessprobe"`
}

func Embedded() (Catalog, error) {
	return Decode(embeddedCatalogJSON)
}

func Decode(raw []byte) (Catalog, error) {
	if len(raw) == 0 {
		return Catalog{}, errors.New("component catalog is empty")
	}
	if len(raw) > MaxCatalogBytes {
		return Catalog{}, fmt.Errorf("component catalog exceeds maximum size of %d bytes", MaxCatalogBytes)
	}
	if err := checkStrictJSONObject(raw, nil); err != nil {
		return Catalog{}, fmt.Errorf("invalid component catalog JSON: %w", err)
	}
	schemaVal, err := readExactSchemaField(raw)
	if err != nil {
		return Catalog{}, fmt.Errorf("invalid component catalog JSON: %w", err)
	}
	if schemaVal != SchemaVersion {
		if schemaVal > SchemaVersion {
			return Catalog{}, fmt.Errorf("unsupported catalog schema %d (this mooctl supports schema %d); upgrade mooctl", schemaVal, SchemaVersion)
		}
		return Catalog{}, fmt.Errorf("invalid catalog schema %d; expected %d", schemaVal, SchemaVersion)
	}

	var c Catalog
	if err := decodeStrictJSON(raw, &c); err != nil {
		return Catalog{}, fmt.Errorf("invalid component catalog JSON: %w", err)
	}
	if err := c.validate(); err != nil {
		return Catalog{}, err
	}
	return c, nil
}

func readExactSchemaField(raw []byte) (int, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(raw, &top); err != nil {
		return 0, err
	}
	val, ok := top["schema"]
	if !ok {
		return 0, nil
	}
	var n int
	if err := json.Unmarshal(val, &n); err != nil {
		return 0, fmt.Errorf("schema: %w", err)
	}
	return n, nil
}

func decodeStrictJSON(raw []byte, dst any) error {
	t := reflect.TypeOf(dst)
	if t == nil || t.Kind() != reflect.Pointer {
		return errors.New("decode destination must be a pointer")
	}
	if err := checkStrictJSONObject(raw, t.Elem()); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	return ensureEOF(dec)
}

func checkStrictJSONObject(raw []byte, dstType reflect.Type) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return errors.New("expected JSON object")
	}
	if err := walkJSONObject(dec, 1, dstType); err != nil {
		return err
	}
	return ensureEOF(dec)
}

func structJSONFields(t reflect.Type) map[string]reflect.Type {
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil || t.Kind() != reflect.Struct {
		return nil
	}
	fields := map[string]reflect.Type{}
	var collect func(reflect.Type)
	collect = func(st reflect.Type) {
		for i := 0; i < st.NumField(); i++ {
			f := st.Field(i)
			if !f.IsExported() {
				continue
			}
			tag := f.Tag.Get("json")
			if tag == "-" {
				continue
			}
			name, _, _ := strings.Cut(tag, ",")
			if f.Anonymous && name == "" {
				ft := f.Type
				for ft.Kind() == reflect.Pointer {
					ft = ft.Elem()
				}
				if ft.Kind() == reflect.Struct {
					collect(ft)
					continue
				}
			}
			if name == "" {
				name = f.Name
			}
			fields[name] = f.Type
		}
	}
	collect(t)
	return fields
}

func walkJSONObject(dec *json.Decoder, depth int, expected reflect.Type) error {
	if depth > maxJSONDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	var allowed map[string]reflect.Type
	var mapElem reflect.Type
	if expected != nil {
		et := expected
		for et.Kind() == reflect.Pointer {
			et = et.Elem()
		}
		switch et.Kind() {
		case reflect.Struct:
			allowed = structJSONFields(et)
		case reflect.Map:
			mapElem = et.Elem()
		}
	}
	seen := map[string]struct{}{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := tok.(string)
		if !ok {
			return errors.New("expected JSON object key")
		}
		lower := strings.ToLower(key)
		if _, dup := seen[lower]; dup {
			return fmt.Errorf("duplicate JSON key %q", key)
		}
		seen[lower] = struct{}{}
		var childType reflect.Type
		if allowed != nil {
			ft, ok := allowed[key]
			if !ok {
				return fmt.Errorf("json: unknown field %q", key)
			}
			childType = ft
		} else {
			childType = mapElem
		}
		if err := walkJSONValue(dec, depth+1, childType); err != nil {
			return err
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '}' {
		return errors.New("expected end of JSON object")
	}
	return nil
}

func walkJSONArray(dec *json.Decoder, depth int) error {
	if depth > maxJSONDepth {
		return errors.New("JSON nesting depth exceeded")
	}
	for dec.More() {
		if err := walkJSONValue(dec, depth+1, nil); err != nil {
			return err
		}
	}
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != ']' {
		return errors.New("expected end of JSON array")
	}
	return nil
}

func walkJSONValue(dec *json.Decoder, depth int, expected reflect.Type) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := tok.(json.Delim); ok {
		switch delim {
		case '{':
			return walkJSONObject(dec, depth, expected)
		case '[':
			return walkJSONArray(dec, depth)
		}
	}
	return nil
}

func ensureEOF(dec *json.Decoder) error {
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return errors.New("unexpected trailing JSON token")
		}
		return fmt.Errorf("unexpected trailing JSON token: %w", err)
	}
	return nil
}

func (c Catalog) validate() error {
	if c.Schema != SchemaVersion {
		return fmt.Errorf("unsupported catalog schema %d", c.Schema)
	}
	if c.Serial < 1 {
		return fmt.Errorf("catalog serial %d must be >= 1", c.Serial)
	}
	if !isRFC3339UTC(c.PublishedAt) {
		return fmt.Errorf("catalog published_at %q must be RFC 3339 UTC ending in Z", c.PublishedAt)
	}
	if err := validateComponent("k3s", c.Components.K3s, true, validateK3sVersion); err != nil {
		return err
	}
	if err := validateComponent("zot", c.Components.Zot, true, validateZotVersion); err != nil {
		return err
	}
	if err := validateComponent("console", c.Components.Console, true, validateImageVersion); err != nil {
		return err
	}
	if err := validateComponent("cert_manager", c.Components.CertManager, true, validateCertManagerVersion); err != nil {
		return err
	}
	if err := validateComponent("metrics_server", c.Components.MetricsServer, true, validateImageVersion); err != nil {
		return err
	}
	if err := validateComponent("hetzner_csi", c.Components.HetznerCSI, true, validateHetznerCSIVersion); err != nil {
		return err
	}
	if err := validateComponent("railpack_frontend", c.Components.RailpackFrontend, false, validateImageVersion); err != nil {
		return err
	}
	return nil
}

func validateComponent[T any](name string, comp Component[T], requireDefault bool, check func(version string, entry T) error) error {
	if len(comp.Versions) == 0 {
		return fmt.Errorf("component %s has no versions", name)
	}
	if requireDefault && comp.Default == "" {
		return fmt.Errorf("component %s is missing default version", name)
	}
	if comp.Default != "" {
		if _, ok := comp.Versions[comp.Default]; !ok {
			return fmt.Errorf("component %s default version %q is not present in versions", name, comp.Default)
		}
	}
	for _, ver := range slices.Sorted(maps.Keys(comp.Versions)) {
		if !isVersionKey(ver) {
			return fmt.Errorf("component %s has invalid version key %q", name, ver)
		}
		if err := check(ver, comp.Versions[ver]); err != nil {
			return fmt.Errorf("component %s version %s: %w", name, ver, err)
		}
	}
	return nil
}

func validateCompat(c Compat) error {
	if _, err := parseSemver(c.MinMooctl); err != nil {
		return fmt.Errorf("min_mooctl %q: %w", c.MinMooctl, err)
	}
	if c.ManifestSchema < 1 {
		return fmt.Errorf("manifest_schema %d must be >= 1", c.ManifestSchema)
	}
	return nil
}

func validateK3sVersion(_ string, v K3sVersion) error {
	if err := validateCompat(v.Compat); err != nil {
		return err
	}
	if !isSHA256Hex(v.InstallScriptSHA256) {
		return fmt.Errorf("install_script_sha256 %q must be 64 lowercase hex characters", v.InstallScriptSHA256)
	}
	return validateArchSHA256(v.SHA256)
}

func validateZotVersion(_ string, v ZotVersion) error {
	if err := validateCompat(v.Compat); err != nil {
		return err
	}
	return validateArchSHA256(v.SHA256)
}

func validateArchSHA256(sums map[string]string) error {
	for _, req := range []string{"amd64", "arm64"} {
		if _, ok := sums[req]; !ok {
			return fmt.Errorf("sha256 is missing required architecture %q", req)
		}
	}
	for _, arch := range slices.Sorted(maps.Keys(sums)) {
		if !isArchKey(arch) {
			return fmt.Errorf("sha256 has invalid architecture key %q", arch)
		}
		if !isSHA256Hex(sums[arch]) {
			return fmt.Errorf("sha256[%s] %q must be 64 lowercase hex characters", arch, sums[arch])
		}
	}
	return nil
}

func validateImageVersion(_ string, v ImageVersion) error {
	if err := validateCompat(v.Compat); err != nil {
		return err
	}
	if !isImageRef(v.Image) {
		return fmt.Errorf("image %q must be repo:tag@sha256:<64hex>", v.Image)
	}
	return nil
}

func validateCertManagerVersion(_ string, v CertManagerVersion) error {
	if err := validateCompat(v.Compat); err != nil {
		return err
	}
	if !isOCIChartRef(v.Chart) {
		return fmt.Errorf("chart %q must be oci://<repo>@sha256:<64hex>", v.Chart)
	}
	checks := []struct {
		name string
		val  string
	}{
		{"controller", v.Images.Controller},
		{"webhook", v.Images.Webhook},
		{"cainjector", v.Images.CAInjector},
		{"acmesolver", v.Images.ACMESolver},
		{"startupapicheck", v.Images.StartupAPICheck},
	}
	for _, c := range checks {
		if !isSHA256Digest(c.val) {
			return fmt.Errorf("images.%s %q must be sha256:<64hex>", c.name, c.val)
		}
	}
	return nil
}

func validateHetznerCSIVersion(_ string, v HetznerCSIVersion) error {
	if err := validateCompat(v.Compat); err != nil {
		return err
	}
	checks := []struct {
		name string
		val  string
	}{
		{"driver", v.Images.Driver},
		{"attacher", v.Images.Attacher},
		{"provisioner", v.Images.Provisioner},
		{"resizer", v.Images.Resizer},
		{"node_driver_registrar", v.Images.NodeDriverRegistrar},
		{"livenessprobe", v.Images.LivenessProbe},
	}
	for _, c := range checks {
		if !isImageRef(c.val) {
			return fmt.Errorf("images.%s %q must be repo:tag@sha256:<64hex>", c.name, c.val)
		}
	}
	return nil
}

func isRFC3339UTC(s string) bool {
	if !strings.HasSuffix(s, "Z") || !strings.Contains(s, "T") || strings.ContainsAny(s, " \t\r\n") {
		return false
	}
	_, err := time.Parse(time.RFC3339Nano, s)
	return err == nil
}

func IsVersionKey(s string) bool { return isVersionKey(s) }
func IsArchKey(s string) bool    { return isArchKey(s) }
func IsSHA256Hex(s string) bool  { return isSHA256Hex(s) }
func IsSHA256Digest(s string) bool { return isSHA256Digest(s) }
func IsImageRef(s string) bool   { return isImageRef(s) }
func IsOCIChartRef(s string) bool { return isOCIChartRef(s) }

func IsDigestImageRef(s string) bool {
	if len(s) == 0 || len(s) > 512 {
		return false
	}
	repoTag, digest, ok := strings.Cut(s, "@")
	if !ok || !isSHA256Digest(digest) {
		return false
	}
	slash := strings.LastIndexByte(repoTag, '/')
	if slash <= 0 {
		return false
	}
	colon := strings.LastIndexByte(repoTag, ':')
	if colon > slash {
		return isOCIRepo(repoTag[:colon]) && isOCITag(repoTag[colon+1:])
	}
	return isOCIRepo(repoTag)
}

func isVersionKey(s string) bool {
	if len(s) == 0 || len(s) > 128 || strings.Contains(s, "..") {
		return false
	}
	first := s[0]
	if !((first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || (first >= '0' && first <= '9')) {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '-' || c == '_' || c == '+') {
			return false
		}
	}
	return true
}

func isArchKey(s string) bool {
	if len(s) == 0 || len(s) > 32 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')) {
			return false
		}
	}
	return true
}

func isSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func isSHA256Digest(s string) bool {
	hexPart, ok := strings.CutPrefix(s, "sha256:")
	return ok && isSHA256Hex(hexPart)
}

func isImageRef(s string) bool {
	if len(s) == 0 || len(s) > 512 {
		return false
	}
	repoTag, digest, ok := strings.Cut(s, "@")
	if !ok || !isSHA256Digest(digest) {
		return false
	}
	slash := strings.LastIndexByte(repoTag, '/')
	if slash <= 0 {
		return false
	}
	colon := strings.LastIndexByte(repoTag, ':')
	if colon <= slash {
		return false
	}
	repo := repoTag[:colon]
	tag := repoTag[colon+1:]
	return isOCIRepo(repo) && isOCITag(tag)
}

func isOCIChartRef(s string) bool {
	if len(s) == 0 || len(s) > 512 {
		return false
	}
	rest, ok := strings.CutPrefix(s, "oci://")
	if !ok {
		return false
	}
	repo, digest, ok := strings.Cut(rest, "@")
	if !ok || !isSHA256Digest(digest) {
		return false
	}
	return isOCIRepo(repo)
}

func isOCIRepo(repo string) bool {
	if len(repo) == 0 || strings.ContainsAny(repo, " \t\r\n?#@") {
		return false
	}
	host, path, ok := strings.Cut(repo, "/")
	if !ok || len(path) == 0 || len(path) > 255 {
		return false
	}
	if !isRegistryHost(host) {
		return false
	}
	for seg := range strings.SplitSeq(path, "/") {
		if !isRepoSegment(seg) {
			return false
		}
	}
	return true
}

func isRegistryHost(host string) bool {
	if len(host) == 0 {
		return false
	}
	if !strings.ContainsAny(host, ".:") && host != "localhost" {
		return false
	}
	hostPart := host
	if idx := strings.LastIndexByte(host, ':'); idx >= 0 {
		port := host[idx+1:]
		if len(port) == 0 || len(port) > 5 {
			return false
		}
		p, err := parseStrictUint(port)
		if err != nil || p < 1 || p > 65535 {
			return false
		}
		hostPart = host[:idx]
	}
	if len(hostPart) == 0 || hostPart[0] == '.' || hostPart[0] == '-' || hostPart[len(hostPart)-1] == '.' || hostPart[len(hostPart)-1] == '-' {
		return false
	}
	for i := 0; i < len(hostPart); i++ {
		c := hostPart[i]
		if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '-') {
			return false
		}
	}
	return !strings.Contains(hostPart, "..")
}

func isRepoSegment(seg string) bool {
	if len(seg) == 0 || !isLowerAlnum(seg[0]) || !isLowerAlnum(seg[len(seg)-1]) {
		return false
	}
	i := 0
	for i < len(seg) {
		if isLowerAlnum(seg[i]) {
			i++
			continue
		}
		switch seg[i] {
		case '.':
			i++
		case '_':
			i++
			if i < len(seg) && seg[i] == '_' {
				i++
			}
		case '-':
			for i < len(seg) && seg[i] == '-' {
				i++
			}
		default:
			return false
		}
		if i >= len(seg) || !isLowerAlnum(seg[i]) {
			return false
		}
	}
	return true
}

func isLowerAlnum(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
}

func IsOCITag(tag string) bool {
	return isOCITag(tag)
}

func isOCITag(tag string) bool {
	if len(tag) == 0 || len(tag) > 128 {
		return false
	}
	if tag[0] == '.' || tag[0] == '-' {
		return false
	}
	for i := 0; i < len(tag); i++ {
		c := tag[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

type semver struct {
	major int
	minor int
	patch int
	pre   []string
}

func parseSemver(s string) (semver, error) {
	rest, ok := strings.CutPrefix(s, "v")
	if !ok || rest == "" {
		return semver{}, errors.New("must be a SemVer starting with v (e.g. v0.1.0)")
	}
	core, preStr, hasPre := strings.Cut(rest, "-")
	if hasPre && preStr == "" {
		return semver{}, errors.New("empty prerelease identifier")
	}
	if strings.Contains(core, "+") || strings.Contains(preStr, "+") {
		return semver{}, errors.New("build metadata is not allowed in min_mooctl")
	}
	parts := strings.Split(core, ".")
	if len(parts) != 3 {
		return semver{}, errors.New("must have major.minor.patch")
	}
	var nums [3]int
	for i, p := range parts {
		n, err := parseStrictUint(p)
		if err != nil {
			return semver{}, fmt.Errorf("invalid version number %q", p)
		}
		nums[i] = n
	}
	var pre []string
	if hasPre {
		pre = strings.Split(preStr, ".")
		for _, id := range pre {
			if len(id) == 0 {
				return semver{}, errors.New("empty prerelease segment")
			}
			allDigits := true
			for i := 0; i < len(id); i++ {
				c := id[i]
				if c < '0' || c > '9' {
					allDigits = false
				}
				if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
					return semver{}, fmt.Errorf("invalid prerelease identifier %q", id)
				}
			}
			if allDigits && len(id) > 1 && id[0] == '0' {
				return semver{}, fmt.Errorf("leading zero in numeric prerelease identifier %q", id)
			}
		}
	}
	return semver{major: nums[0], minor: nums[1], patch: nums[2], pre: pre}, nil
}

func parseStrictUint(s string) (int, error) {
	if len(s) == 0 || (len(s) > 1 && s[0] == '0') {
		return 0, errors.New("invalid integer")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, errors.New("invalid integer")
		}
	}
	return strconv.Atoi(s)
}

func isAllDigits(s string) bool {
	if len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isValidBuildMetadata(meta string) bool {
	if meta == "" {
		return false
	}
	for seg := range strings.SplitSeq(meta, ".") {
		if len(seg) == 0 {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-') {
				return false
			}
		}
	}
	return true
}

func compareNumericStrings(a, b string) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	if a < b {
		return -1
	}
	if a > b {
		return 1
	}
	return 0
}

func compareSemver(a, b semver) int {
	if a.major != b.major {
		if a.major < b.major {
			return -1
		}
		return 1
	}
	if a.minor != b.minor {
		if a.minor < b.minor {
			return -1
		}
		return 1
	}
	if a.patch != b.patch {
		if a.patch < b.patch {
			return -1
		}
		return 1
	}
	if len(a.pre) == 0 && len(b.pre) == 0 {
		return 0
	}
	if len(a.pre) == 0 {
		return 1
	}
	if len(b.pre) == 0 {
		return -1
	}
	n := min(len(a.pre), len(b.pre))
	for i := 0; i < n; i++ {
		if a.pre[i] == b.pre[i] {
			continue
		}
		aNum := isAllDigits(a.pre[i])
		bNum := isAllDigits(b.pre[i])
		switch {
		case aNum && bNum:
			return compareNumericStrings(a.pre[i], b.pre[i])
		case aNum:
			return -1
		case bNum:
			return 1
		default:
			if a.pre[i] < b.pre[i] {
				return -1
			}
			return 1
		}
	}
	if len(a.pre) < len(b.pre) {
		return -1
	}
	if len(a.pre) > len(b.pre) {
		return 1
	}
	return 0
}

func IsNewerVersion(candidate, current string) bool {
	if candidate == "" || current == "" || candidate == current {
		return false
	}
	candCore, candMeta, _ := strings.Cut(candidate, "+")
	curCore, curMeta, _ := strings.Cut(current, "+")
	candSem, err1 := parseSemver("v" + strings.TrimPrefix(candCore, "v"))
	curSem, err2 := parseSemver("v" + strings.TrimPrefix(curCore, "v"))
	if err1 != nil || err2 != nil {
		return false
	}
	if cmp := compareSemver(candSem, curSem); cmp != 0 {
		return cmp > 0
	}
	return compareMetadataNatural(candMeta, curMeta) > 0
}

func trimLeadingZeros(s string) string {
	i := 0
	for i < len(s)-1 && s[i] == '0' {
		i++
	}
	return s[i:]
}

func compareMetadataNatural(a, b string) int {
	for len(a) > 0 && len(b) > 0 {
		aNum := a[0] >= '0' && a[0] <= '9'
		bNum := b[0] >= '0' && b[0] <= '9'
		if aNum && bNum {
			ai := 0
			for ai < len(a) && a[ai] >= '0' && a[ai] <= '9' {
				ai++
			}
			bi := 0
			for bi < len(b) && b[bi] >= '0' && b[bi] <= '9' {
				bi++
			}
			if cmp := compareNumericStrings(trimLeadingZeros(a[:ai]), trimLeadingZeros(b[:bi])); cmp != 0 {
				return cmp
			}
			a, b = a[ai:], b[bi:]
			continue
		}
		if a[0] != b[0] {
			if a[0] < b[0] {
				return -1
			}
			return 1
		}
		a, b = a[1:], b[1:]
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}
