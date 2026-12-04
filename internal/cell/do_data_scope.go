package cell

import (
	"encoding/base64"
	"fmt"
	"strings"
)

// NativeDOIdentity decodes the physical data scope written by the native
// supervisor. Shard owner scopes and host-level capture files have different IDs.
func NativeDOIdentity(sc Scope) (storageID, objectID string, err error) {
	if sc.IsReservedClass() {
		return "", "", fmt.Errorf("%w: expected native DO data scope", ErrInvalidScope)
	}
	if err := sc.Validate(); err != nil {
		return "", "", err
	}
	raw, err := base64.RawURLEncoding.DecodeString(sc.ID)
	if err != nil {
		return "", "", fmt.Errorf("%w: invalid native DO storage identity", ErrInvalidScope)
	}
	parts := strings.SplitN(string(raw), "/", 4)
	if len(parts) != 4 || parts[0] == "" || parts[1] != sc.Class || parts[2] != sc.Class || parts[3] == "" || base64.RawURLEncoding.EncodeToString(raw) != sc.ID {
		return "", "", fmt.Errorf("%w: invalid native DO storage identity", ErrInvalidScope)
	}
	return parts[0], parts[3], nil
}
