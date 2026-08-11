package runtime

import (
	"strings"
	"testing"

	"microflower/internal/proto"
)

func TestManagementRouteDoesNotGenerateWildcard(t *testing.T) {
	rendered := renderManagedCaddyfile("apps.example.test", "app:8080", nil, map[string]proto.RuntimeStatus{})

	if !strings.Contains(rendered, "apps.example.test {") {
		t.Fatalf("management route missing: %s", rendered)
	}
	for _, line := range strings.Split(rendered, "\n") {
		if strings.TrimSpace(line) == "*.apps.example.test {" {
			t.Fatalf("management wildcard route must not be generated: %s", rendered)
		}
	}
}
