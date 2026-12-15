package docparser

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
)

func TestResolveRemoteImages_ConfigurableLimit(t *testing.T) {
	allowLocalhost(t)
	t.Setenv("IMAGE_HOST_KEEP_URL", "")
	for _, tc := range []struct {
		name, setting string
		count, want   int
	}{
		{"default", "", 31, 30},
		{"raised", " 31 ", 31, 31},
		{"lowered", "2", 4, 2},
		{"maximum", "1000", 31, 31},
		{"zero", "0", 31, 30},
		{"negative", "-1", 31, 30},
		{"malformed", "25x", 31, 30},
		{"oversized", "1001", 31, 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("IMAGE_RESOLVER_MAX_IMAGES_PER_PASS", tc.setting)
			ts, hits := remoteImageServer(t)
			var input strings.Builder
			for i := range tc.count {
				fmt.Fprintf(&input, "![img](%s/%d.png)\n", ts.URL, i)
			}
			store := &mockFileService{}
			output, images, err := NewImageResolver().ResolveRemoteImages(
				context.Background(), input.String(), store, 42)
			downloads := atomic.LoadInt64(hits)
			if len(images) != tc.want || len(store.saved) != tc.want || downloads != int64(tc.want) {
				t.Fatalf("images=%d stored=%d downloads=%d want=%d", len(images), len(store.saved), downloads, tc.want)
			}
			remaining := tc.count - tc.want
			if strings.Count(output, ts.URL) != remaining || strings.Count(output, "local://images/") != tc.want {
				t.Fatal("partial results or original references lost")
			}
			if remaining == 0 {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			want := fmt.Sprintf("limit of %d reached for markdown images; %d reference(s) left unresolved",
				tc.want, remaining)
			if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), ts.URL) {
				t.Fatalf("unexpected limit diagnostic: %v", err)
			}
		})
	}
}

func TestResolveRemoteImages_ConfiguredPassesRemainIndependent(t *testing.T) {
	allowLocalhost(t)
	t.Setenv("IMAGE_RESOLVER_MAX_IMAGES_PER_PASS", "1")
	ts, hits := remoteImageServer(t)
	input := strings.Repeat(fmt.Sprintf("![img](%s/a.png)\n<img src=\"%s/b.png\">\n", ts.URL, ts.URL), 2)
	output, images, err := NewImageResolver().ResolveRemoteImages(context.Background(), input, &mockFileService{}, 42)
	if len(images) != 2 || atomic.LoadInt64(hits) != 2 || strings.Count(output, ts.URL) != 2 {
		t.Fatal("each pass should resolve one reference and preserve the other")
	}
	if err == nil || !strings.Contains(err.Error(), "markdown images") ||
		!strings.Contains(err.Error(), "html images") {
		t.Fatalf("missing per-syntax diagnostics: %v", err)
	}
}

func TestInlineImagePassesRespectConfiguredLimit(t *testing.T) {
	t.Setenv("IMAGE_RESOLVER_MAX_IMAGES_PER_PASS", "1")
	r := NewImageResolver()
	png := base64.StdEncoding.EncodeToString(createTestPNG(200, 200))
	uri := "data:image/png;base64," + png
	for _, tc := range []struct {
		name, reference string
	}{
		{"markdown", "![](" + uri + ")"},
		{"html", "<img src=\"" + uri + "\">"},
		{"bare", uri},
		{"prefix", "base64," + png},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			svc := &captureSaveBytes{}
			input := strings.Repeat(tc.reference+"\n", 2)
			switch tc.name {
			case "markdown":
				_, _, _ = r.ResolveDataURIImages(ctx, input, svc, 42)
			case "html":
				_, _, _ = r.ResolveHTMLDataURIImages(ctx, input, svc, 42)
			default:
				_, _, _ = r.ResolveBareBase64Content(ctx, input, svc, 42)
			}
			if len(svc.saved) != 1 {
				t.Fatalf("expected one image saved, got %d", len(svc.saved))
			}
		})
	}
}
