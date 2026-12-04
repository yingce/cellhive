package bucket

import "strings"

// The archive uses SHA-256 of the physical scope for its directory and
// SHA-256 of each immutable object's bytes for its basename.
func pitrKeySuffix(key string) string {
	path, ok := strings.CutPrefix(key, "pitr/")
	if !ok {
		return ""
	}
	scope, suffix, ok := strings.Cut(path, "/")
	if !ok || !pitrDigest(scope) {
		return ""
	}
	return suffix
}

func pitrDigest(s string) bool {
	if len(s) != 64 {
		return false
	}
	for _, c := range s {
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func pitrImmutableKey(key string) bool {
	kind, name, ok := strings.Cut(pitrKeySuffix(key), "/")
	if !ok {
		return false
	}
	switch kind {
	case "data":
		name, ok = strings.CutSuffix(name, ".ltx")
	case "index":
		name, ok = strings.CutSuffix(name, ".json")
	default:
		return false
	}
	return ok && pitrDigest(name)
}
