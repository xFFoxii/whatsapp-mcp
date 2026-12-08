package main

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestExtractDirectPathFromURL(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "preserves WhatsApp CDN query parameters required by whatsmeow",
			raw:  "https://mmg.whatsapp.net/o1/v/t24/f2/m239/example?ccb=9-4&oh=01_sig&oe=60000000&_nc_sid=e6ed6c&mms3=true",
			want: "/o1/v/t24/f2/m239/example?ccb=9-4&oh=01_sig&oe=60000000&_nc_sid=e6ed6c&mms3=true",
		},
		{
			name: "handles URL without query parameters",
			raw:  "https://mmg.whatsapp.net/v/t62.7118-24/12345.enc",
			want: "/v/t62.7118-24/12345.enc",
		},
		{
			name: "handles scheme-less WhatsApp CDN URL",
			raw:  "mmg.whatsapp.net/v/t62.7118-24/12345.enc?oh=01_sig",
			want: "/v/t62.7118-24/12345.enc?oh=01_sig",
		},
		{
			name: "returns already-relative direct path unchanged",
			raw:  "/o1/v/t24/f2/m239/example?ccb=9-4&oh=01_sig",
			want: "/o1/v/t24/f2/m239/example?ccb=9-4&oh=01_sig",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := extractDirectPathFromURL(tc.raw)
			if got != tc.want {
				t.Fatalf("got %q, want %q", got, tc.want)
			}
		})
	}
}

func TestMediaLocalPathDisambiguatesSameSecondBursts(t *testing.T) {
	dir := "store/120363000000000001@g.us"
	p1, err := mediaLocalPath(dir, "MSG_A", "image_20260101_120000.jpg")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	p2, err := mediaLocalPath(dir, "MSG_B", "image_20260101_120000.jpg")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if p1 == p2 {
		t.Fatalf("expected distinct paths for distinct message IDs, both got %q", p1)
	}
	want := filepath.Join(dir, "MSG_A_image_20260101_120000.jpg")
	if p1 != want {
		t.Fatalf("got %q, want %q", p1, want)
	}
}

func TestMediaLocalPathPreventsTraversal(t *testing.T) {
	dir := "store/120363000000000001@g.us"
	absDir, _ := filepath.Abs(dir)

	p, err := mediaLocalPath(dir, "MSG1", "x/../../../etc/passwd")
	if err != nil {
		t.Fatalf("expected sanitized basename, got error: %v", err)
	}
	absP, _ := filepath.Abs(p)
	rel, err := filepath.Rel(absDir, absP)
	if err != nil || strings.HasPrefix(rel, "..") || filepath.Base(p) != "MSG1_passwd" {
		t.Fatalf("path %q escaped or was not sanitized (rel=%q)", p, rel)
	}

	if _, err := mediaLocalPath(dir, "..", "doc.pdf"); err == nil {
		t.Fatal("expected error for traversal messageID")
	}
	if _, err := mediaLocalPath(dir, "MSG1", ".."); err == nil {
		t.Fatal("expected error for traversal filename")
	}
}
