package alembic

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func mig(rev, down string) string {
	return `"""add a thing

Revision ID: ` + rev + `
Revises: ` + down + `
"""
from alembic import op

# revision identifiers, used by Alembic.
revision = "` + rev + `"
down_revision = ` + down + `
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("SELECT 1")
`
}

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		name, text string
		id         string
		down       []string
	}{
		{"plain", mig("6fb778103ec0", `"c7bf5721733e"`), "6fb778103ec0", []string{"c7bf5721733e"}},
		{"first", mig("aaaaaaaaaaaa", "None"), "aaaaaaaaaaaa", nil},
		{"annotated", "revision: str = 'aaaaaaaaaaaa'\ndown_revision: Union[str, None] = \"bbbbbbbbbbbb\"\n", "aaaaaaaaaaaa", []string{"bbbbbbbbbbbb"}},
		{"tuple", mig("aaaaaaaaaaaa", `("bbbbbbbbbbbb", "cccccccccccc")`), "aaaaaaaaaaaa", []string{"bbbbbbbbbbbb", "cccccccccccc"}},
		{"multiline tuple", "revision = \"aaaaaaaaaaaa\"\ndown_revision = (\n    \"bbbbbbbbbbbb\",\n    \"cccccccccccc\",\n)\nbranch_labels = \"x\"\n", "aaaaaaaaaaaa", []string{"bbbbbbbbbbbb", "cccccccccccc"}},
		{"list", "revision = \"aaaaaaaaaaaa\"\ndown_revision = ['bbbbbbbbbbbb', 'cccccccccccc']\n", "aaaaaaaaaaaa", []string{"bbbbbbbbbbbb", "cccccccccccc"}},
		{"comment", "revision = \"aaaaaaaaaaaa\"  # Generate a new unique ID\ndown_revision = \"9drpiiw74ljy\"\n", "aaaaaaaaaaaa", []string{"9drpiiw74ljy"}},
		{"docstring", "\"\"\"This\nrevision makes the rows match again.\n\"\"\"\nrevision = \"aaaaaaaaaaaa\"\ndown_revision = None\n", "aaaaaaaaaaaa", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, ok, err := Parse("f.py", tc.text)
			if err != nil || !ok {
				t.Fatalf("ok %v err %v", ok, err)
			}
			if r.ID != tc.id || !slices.Equal(r.Down, tc.down) {
				t.Fatalf("got %+v", r)
			}
		})
	}
	if _, ok, err := Parse("__init__.py", ""); ok || err != nil {
		t.Fatalf("a file with no revision: %v %v", ok, err)
	}
}

func TestHead(t *testing.T) {
	files := map[string]string{
		"__init__.py":       "",
		"a_first.py":        mig("aaaaaaaaaaaa", "None"),
		"b_second.py":       mig("bbbbbbbbbbbb", `"aaaaaaaaaaaa"`),
		"c_branch_one.py":   mig("cccccccccccc", `"bbbbbbbbbbbb"`),
		"d_branch_two.py":   mig("dddddddddddd", `"bbbbbbbbbbbb"`),
		"e_merge.py":        mig("eeeeeeeeeeee", `("cccccccccccc", "dddddddddddd")`),
		"f_after_merge.py":  mig("6fb778103ec0", `"eeeeeeeeeeee"`),
		"9drpiiw74ljy_x.py": mig("9drpiiw74ljy", `"aaaaaaaaaaaa"`),
		"g_after_odd.py":    mig("ffffffffffff", `"9drpiiw74ljy"`),
		"h_join.py":         mig("123456789abc", `("6fb778103ec0", "ffffffffffff")`),
	}
	h, err := Head(files)
	if err != nil || h != "123456789abc" {
		t.Fatalf("head %q %v", h, err)
	}

	delete(files, "h_join.py")
	_, err = Head(files)
	if !errors.Is(err, ErrMultipleHeads) || !strings.Contains(err.Error(), "6fb778103ec0, ffffffffffff") {
		t.Fatalf("two heads: %v", err)
	}
}

func TestHeadRefuses(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"empty":     {"__init__.py": ""},
		"duplicate": {"a.py": mig("aaaaaaaaaaaa", "None"), "b.py": mig("aaaaaaaaaaaa", "None")},
		"dangling":  {"a.py": mig("aaaaaaaaaaaa", `"bbbbbbbbbbbb"`)},
		"cycle":     {"a.py": mig("aaaaaaaaaaaa", `"bbbbbbbbbbbb"`), "b.py": mig("bbbbbbbbbbbb", `"aaaaaaaaaaaa"`)},
	} {
		if h, err := Head(files); err == nil || errors.Is(err, ErrMultipleHeads) {
			t.Errorf("%s: head %q err %v", name, h, err)
		}
	}
}
