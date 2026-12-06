// Package alembic finds the head of an alembic versions directory from its
// files' text, without Python: the revision that no other revision names as
// its down_revision.
package alembic

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
)

// ErrMultipleHeads is a versions directory with more than one head, as
// after two branches each added a migration and before a merge revision
// joins them. Alembic's upgrade head refuses it too.
var ErrMultipleHeads = errors.New("more than one alembic head")

var (
	// An assignment at the start of a line, with or without a type
	// annotation: revision = "x", down_revision: Union[str, None] = "x".
	assignRE = regexp.MustCompile(`(?m)^(revision|down_revision)[ \t]*(?::[^=\n]*)?=[ \t]*`)
	quotedRE = regexp.MustCompile(`["']([^"'\s]+)["']`)
)

// Revision is one migration's revision and the revisions it follows.
type Revision struct {
	File string
	ID   string
	Down []string
}

// Parse reads a migration file's revision and down_revision. A
// down_revision is None, a string, or a tuple or list of strings for a
// merge revision, on one line or several. A file with no revision, such as
// __init__.py, returns ok false.
func Parse(file, text string) (r Revision, ok bool, err error) {
	r.File = file
	seen := map[string]bool{}
	for _, m := range assignRE.FindAllStringSubmatchIndex(text, -1) {
		name := text[m[2]:m[3]]
		if seen[name] {
			return r, false, fmt.Errorf("%s assigns %s twice", file, name)
		}
		seen[name] = true
		vals := quotedRE.FindAllStringSubmatch(value(text[m[1]:]), -1)
		switch name {
		case "revision":
			if len(vals) != 1 {
				return r, false, fmt.Errorf("%s: revision is not one string", file)
			}
			r.ID = vals[0][1]
		case "down_revision":
			for _, v := range vals {
				r.Down = append(r.Down, v[1])
			}
		}
	}
	if !seen["revision"] {
		return r, false, nil
	}
	return r, true, nil
}

// value is the text of an assignment's right-hand side: to the end of the
// line, or to the bracket that closes the one it starts with.
func value(rest string) string {
	if rest == "" {
		return ""
	}
	closer := map[byte]byte{'(': ')', '[': ']'}[rest[0]]
	if closer == 0 {
		if i := strings.IndexByte(rest, '\n'); i >= 0 {
			return rest[:i]
		}
		return rest
	}
	if i := strings.IndexByte(rest, closer); i >= 0 {
		return rest[:i+1]
	}
	return rest
}

// Head returns the one head of the migrations in files, by file name. It
// refuses a directory with no revisions, a revision defined twice, a
// down_revision that names no revision, and, with ErrMultipleHeads, more
// than one head.
func Head(files map[string]string) (string, error) {
	revs := map[string]Revision{}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		r, ok, err := Parse(name, files[name])
		if err != nil {
			return "", err
		}
		if !ok {
			continue
		}
		if prev, dup := revs[r.ID]; dup {
			return "", fmt.Errorf("revision %s is defined in both %s and %s", r.ID, prev.File, name)
		}
		revs[r.ID] = r
	}
	if len(revs) == 0 {
		return "", errors.New("no alembic revisions")
	}
	parents := map[string]bool{}
	for _, r := range revs {
		for _, d := range r.Down {
			if _, ok := revs[d]; !ok {
				return "", fmt.Errorf("%s's down_revision %s is no revision", r.File, d)
			}
			parents[d] = true
		}
	}
	var heads []string
	for id := range revs {
		if !parents[id] {
			heads = append(heads, id)
		}
	}
	slices.Sort(heads)
	switch len(heads) {
	case 1:
		return heads[0], nil
	case 0:
		return "", errors.New("no alembic head: the revisions form a cycle")
	}
	return "", fmt.Errorf("%w: %s", ErrMultipleHeads, strings.Join(heads, ", "))
}
