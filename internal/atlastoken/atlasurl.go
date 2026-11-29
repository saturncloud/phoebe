package atlastoken

import (
	"fmt"
	"net/url"
	"strings"
)

// CheckAtlasURL refuses an Atlas URL that is not https. The token (and, in the
// transition build, the legacy wake secret) goes in a header on every call, so
// phoebe calls Atlas only over https, at Atlas's external URL, on the hub and on
// every remote cluster alike (Hugo, 2026-11-29: "we should enforce https
// regardless. we don't need to use in-cluster routes right now for this"). It
// checks only the scheme and host; callers check the rest of the URL's shape.
func CheckAtlasURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("the Atlas URL %q does not parse: %w", raw, err)
	}
	if u.Hostname() == "" {
		return fmt.Errorf("the Atlas URL %q has no host", raw)
	}
	if !strings.EqualFold(u.Scheme, "https") {
		return fmt.Errorf("the Atlas URL %q has scheme %q; it must be https, because every call carries the Atlas service token", raw, u.Scheme)
	}
	return nil
}
