// Package artifacts validates and stages attachments and projects artifact tickets.
package artifacts

import (
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/gfx-labs/jobshop/pkg/domain"
	"github.com/gfx-labs/jobshop/pkg/execution/sandbox"
	"github.com/gfx-labs/jobshop/pkg/transport/rpc"
)

// Label identifies artifact messages and their metadata namespace.
const Label = "artifact"

// Dir returns the published attachment directory.
func Dir(root string, id string) string { return filepath.Join(root, "artifacts", id) }

// File is one attachment to copy.
type File struct {
	path string
	name string
	size int64
}

// Validate checks all attachments before any files are copied.
func Validate(paths []string, admin bool, sessionDir string, limit int64) ([]File, error) {
	var out []File
	var total int64
	for _, p := range paths {
		if !filepath.IsAbs(p) {
			return nil, fmt.Errorf("%w: attachment %q must be an absolute path", domain.ErrInvalid, p)
		}
		resolved, err := filepath.EvalSymlinks(p)
		if err != nil {
			return nil, fmt.Errorf("%w: attachment %s: %w", domain.ErrInvalid, p, err)
		}
		if !admin && (sessionDir == "" || !sandbox.Within(resolved, sessionDir)) {
			return nil, fmt.Errorf("%w: attachment %s is outside the session dir", rpc.ErrForbidden, p)
		}
		fi, err := os.Stat(resolved)
		if err != nil {
			return nil, fmt.Errorf("%w: attachment %s: %w", domain.ErrInvalid, p, err)
		}
		if !fi.Mode().IsRegular() {
			return nil, fmt.Errorf("%w: attachment %s is not a regular file", domain.ErrInvalid, p)
		}
		name := filepath.Base(p)
		if !validArtifactName(name) {
			return nil, fmt.Errorf("%w: attachment name %q is not allowed", domain.ErrInvalid, name)
		}
		if slices.ContainsFunc(out, func(f File) bool { return f.name == name }) {
			return nil, fmt.Errorf("%w: two attachments are named %s", domain.ErrInvalid, name)
		}
		total += fi.Size()
		out = append(out, File{path: resolved, name: name, size: fi.Size()})
	}
	if total > limit {
		return nil, fmt.Errorf("%w: attachments total %d bytes, over artifacts.max_bytes %d; nothing was delivered", domain.ErrInvalid, total, limit)
	}
	return out, nil
}

// validArtifactName is a plain file name Desk can serve by name.
func validArtifactName(name string) bool {
	return name != "" && !strings.HasPrefix(name, ".") &&
		!strings.ContainsAny(name, "/\\\x00") && len(name) <= 255
}

// Copy copies into a temp dir and renames it into place, so
// a failed copy leaves nothing behind.
func Copy(root, id string, files []File) ([]rpc.ArtifactFile, error) {
	base := filepath.Join(root, "artifacts")
	if err := os.MkdirAll(base, 0o750); err != nil {
		return nil, err
	}
	tmp, err := os.MkdirTemp(base, ".tmp-"+id+"-")
	if err != nil {
		return nil, err
	}
	out := make([]rpc.ArtifactFile, 0, len(files))
	for _, f := range files {
		n, err := copyFile(f.path, filepath.Join(tmp, f.name), f.size)
		if err != nil {
			_ = os.RemoveAll(tmp)
			return nil, err
		}
		typ := mime.TypeByExtension(filepath.Ext(f.name))
		out = append(out, rpc.ArtifactFile{Name: f.name, Size: n, Type: typ})
	}
	if err := os.Rename(tmp, Dir(root, id)); err != nil {
		_ = os.RemoveAll(tmp)
		return nil, err
	}
	return out, nil
}

// copyFile copies at most limit bytes: a file that grew after the size
// check fails instead of passing the cap.
func copyFile(src, dst string, limit int64) (int64, error) {
	in, err := os.Open(src)
	if err != nil {
		return 0, err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o640)
	if err != nil {
		return 0, err
	}
	n, err := io.Copy(out, io.LimitReader(in, limit+1))
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err == nil && n > limit {
		err = fmt.Errorf("%w: attachment %s changed size while copying", domain.ErrInvalid, filepath.Base(src))
	}
	return n, err
}

// Meta parses meta.artifact; ok is false for other tickets.
func Meta(t domain.Ticket) (rpc.ArtifactMeta, bool) {
	var am rpc.ArtifactMeta
	if !slices.Contains(t.Labels, Label) || t.Kind != domain.KindMessage {
		return am, false
	}
	_ = json.Unmarshal(domain.MetaMap(t.Meta)[Label], &am)
	return am, true
}

// View projects an artifact for RPC responses.
func View(t domain.Ticket, am rpc.ArtifactMeta) rpc.Artifact {
	return rpc.Artifact{Ticket: t, Meta: am, Read: t.Status == domain.StatusClosed}
}

// List filters and orders artifact tickets, unread first.
func List(ts []domain.Ticket, p rpc.ArtifactListParams) []rpc.Artifact {
	out := []rpc.Artifact{}
	for _, t := range ts {
		am, ok := Meta(t)
		if !ok || (p.Trigger != "" && am.Trigger != p.Trigger) || (p.Pool != "" && am.Pool != p.Pool) {
			continue
		}
		out = append(out, View(t, am))
	}
	slices.SortStableFunc(out, func(a, b rpc.Artifact) int {
		if a.Read != b.Read {
			if a.Read {
				return 1
			}
			return -1
		}
		return b.Ticket.CreatedAt.Compare(a.Ticket.CreatedAt)
	})
	if p.Limit > 0 && len(out) > p.Limit {
		out = out[:p.Limit]
	}
	return out
}
