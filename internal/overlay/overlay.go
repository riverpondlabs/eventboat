// Package overlay implements the v1.1 base + overlay merge for pipeline YAML.
//
// The merge is node-level and deliberately semantic, not formatting-
// preserving: YAML comments and the base's exact spacing are not promised to
// survive. Maps merge recursively, scalars replace, and lists replace
// wholesale (append is impossible to undo and hides which file owns an
// element). A map value of the literal string <<remove>> deletes the key;
// null is an ordinary value. Inputs are never mutated, and every result node
// carries its source file and line in Origins so diagnostics can point at the
// overlay that introduced the problem.
package overlay

import (
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// RemoveMarker is the sentinel that deletes a map key.
const RemoveMarker = "<<remove>>"

// Origin is where a result node came from.
type Origin struct {
	File string
	Line int
}

// Warning is a non-fatal merge finding.
type Warning struct {
	Code    string
	File    string
	Line    int
	Message string
}

// Document is a merged YAML tree plus per-node origins.
type Document struct {
	Root     *yaml.Node
	Origins  map[*yaml.Node]Origin
	Warnings []Warning
}

// Error is a merge failure with a stable code and the overlay location.
type Error struct {
	Code    string
	File    string
	Line    int
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s:%d: %s: %s", e.File, e.Line, e.Code, e.Message)
}

// Files reads a base file and an ordered overlay list and merges them. Later
// overlays see the accumulated document, so an earlier overlay's value can be
// removed or replaced again.
func Files(base string, overlayFiles []string) (*Document, error) {
	baseData, err := os.ReadFile(base)
	if err != nil {
		return nil, &Error{Code: "overlay_read", File: base, Message: err.Error()}
	}
	var baseNode yaml.Node
	if err := yaml.Unmarshal(baseData, &baseNode); err != nil {
		return nil, &Error{Code: "overlay_parse", File: base, Message: err.Error()}
	}
	var doc *Document
	for i, path := range overlayFiles {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, &Error{Code: "overlay_read", File: path, Message: err.Error()}
		}
		var node yaml.Node
		if err := yaml.Unmarshal(data, &node); err != nil {
			return nil, &Error{Code: "overlay_parse", File: path, Message: err.Error()}
		}
		if i == 0 {
			doc, err = Merge(&baseNode, &node, base, path)
		} else {
			doc, err = MergeOverlay(doc, &node, path)
		}
		if err != nil {
			return nil, err
		}
	}
	return doc, nil
}

// MergeBytes parses and merges two YAML documents.
func MergeBytes(base, over []byte, baseFile, overFile string) (*Document, error) {
	var b, o yaml.Node
	if err := yaml.Unmarshal(base, &b); err != nil {
		return nil, &Error{Code: "overlay_parse", File: baseFile, Line: 0, Message: err.Error()}
	}
	if err := yaml.Unmarshal(over, &o); err != nil {
		return nil, &Error{Code: "overlay_parse", File: overFile, Line: 0, Message: err.Error()}
	}
	return Merge(&b, &o, baseFile, overFile)
}

// Merge merges overlay into base. Both roots must be mappings.
func Merge(base, over *yaml.Node, baseFile, overFile string) (*Document, error) {
	return mergeDocument(base, over, baseFile, overFile, nil, nil)
}

// MergeOverlay applies another overlay to an already-merged document. It
// preserves the existing per-node origins, so diagnostics from a later
// overlay still point at the file that introduced the value.
func MergeOverlay(base *Document, over *yaml.Node, overFile string) (*Document, error) {
	if base == nil || base.Root == nil {
		return nil, &Error{Code: "overlay_root", File: overFile, Line: 0, Message: "base document is empty"}
	}
	return mergeDocument(base.Root, over, "", overFile, base.Origins, base.Warnings)
}

func mergeDocument(base, over *yaml.Node, baseFile, overFile string, baseOrigins map[*yaml.Node]Origin, prior []Warning) (*Document, error) {
	base = unwrap(base)
	over = unwrap(over)
	if base == nil || over == nil {
		return nil, &Error{Code: "overlay_root", File: overFile, Line: 0, Message: "base and overlay must both be YAML documents"}
	}
	if base.Kind != yaml.MappingNode || over.Kind != yaml.MappingNode {
		line := over.Line
		if line == 0 {
			line = base.Line
		}
		return nil, &Error{Code: "overlay_root", File: overFile, Line: line, Message: "base and overlay roots must be mappings"}
	}
	if err := validateRemovePositions(over, false, overFile); err != nil {
		return nil, err
	}

	origins := map[*yaml.Node]Origin{}
	warnings := append([]Warning(nil), prior...)
	if name, line, ok := metadataName(over); ok {
		if baseName, _, baseOK := metadataName(base); baseOK && baseName != name {
			warnings = append(warnings, Warning{
				Code: "cfg_overlay_name", File: overFile, Line: line,
				Message: fmt.Sprintf("overlay changes metadata.name from %q to %q", baseName, name),
			})
		}
	}
	root, err := mergeMap(base, over, baseFile, overFile, baseOrigins, origins)
	if err != nil {
		return nil, err
	}
	return &Document{Root: root, Origins: origins, Warnings: warnings}, nil
}

func mergeMap(base, over *yaml.Node, baseFile, overFile string, baseOrigins map[*yaml.Node]Origin, origins map[*yaml.Node]Origin) (*yaml.Node, error) {
	out := &yaml.Node{
		Kind: base.Kind, Style: base.Style, Tag: base.Tag,
		Line: base.Line, Column: base.Column,
	}
	origins[out] = Origin{File: baseFile, Line: base.Line}

	type baseEntry struct {
		key, val *yaml.Node
	}
	var baseOrder []string
	baseByKey := map[string]baseEntry{}
	for i := 0; i+1 < len(base.Content); i += 2 {
		k, v := base.Content[i], base.Content[i+1]
		baseOrder = append(baseOrder, k.Value)
		baseByKey[k.Value] = baseEntry{key: k, val: v}
	}

	seen := map[string]bool{}
	for i := 0; i+1 < len(over.Content); i += 2 {
		ok, ov := over.Content[i], over.Content[i+1]
		if isRemove(ov) {
			seen[ok.Value] = true // deleted: do not copy the base entry
			continue
		}
		be, inBase := baseByKey[ok.Value]
		if inBase && be.val.Kind == yaml.MappingNode && ov.Kind == yaml.MappingNode {
			merged, err := mergeMap(be.val, ov, baseFile, overFile, baseOrigins, origins)
			if err != nil {
				return nil, err
			}
			// The key came from the base (its line names the enclosing
			// block); nested keys inside merged carry their own origins.
			out.Content = append(out.Content, cloneBase(be.key, baseFile, baseOrigins, origins), merged)
			seen[ok.Value] = true
			continue
		}
		out.Content = append(out.Content, cloneNode(ok, Origin{File: overFile, Line: ok.Line}, origins), cloneNode(ov, Origin{File: overFile, Line: ov.Line}, origins))
		seen[ok.Value] = true
	}

	for _, name := range baseOrder {
		if seen[name] {
			continue
		}
		be := baseByKey[name]
		out.Content = append(out.Content, cloneBase(be.key, baseFile, baseOrigins, origins), cloneBase(be.val, baseFile, baseOrigins, origins))
	}
	return out, nil
}

func validateRemovePositions(n *yaml.Node, inList bool, file string) error {
	n = unwrap(n)
	if n == nil {
		return nil
	}
	if isRemove(n) {
		if inList {
			return &Error{Code: "overlay_remove_position", File: file, Line: n.Line, Message: "<<remove>> is only allowed as a map value"}
		}
		return nil
	}
	switch n.Kind {
	case yaml.MappingNode:
		for i := 0; i+1 < len(n.Content); i += 2 {
			if err := validateRemovePositions(n.Content[i+1], false, file); err != nil {
				return err
			}
		}
	case yaml.SequenceNode:
		for _, el := range n.Content {
			if err := validateRemovePositions(el, true, file); err != nil {
				return err
			}
		}
	}
	return nil
}

func metadataName(n *yaml.Node) (string, int, bool) {
	n = unwrap(n)
	if n == nil || n.Kind != yaml.MappingNode {
		return "", 0, false
	}
	for i := 0; i+1 < len(n.Content); i += 2 {
		if n.Content[i].Value != "metadata" {
			continue
		}
		meta := unwrap(n.Content[i+1])
		if meta == nil || meta.Kind != yaml.MappingNode {
			return "", 0, false
		}
		for j := 0; j+1 < len(meta.Content); j += 2 {
			if meta.Content[j].Value == "name" && meta.Content[j+1].Kind == yaml.ScalarNode {
				return meta.Content[j+1].Value, meta.Content[j].Line, true
			}
		}
	}
	return "", 0, false
}

func isRemove(n *yaml.Node) bool {
	return n != nil && n.Kind == yaml.ScalarNode && n.Tag == "!!str" && n.Value == RemoveMarker
}

func unwrap(n *yaml.Node) *yaml.Node {
	if n == nil {
		return nil
	}
	if n.Kind == yaml.DocumentNode {
		if len(n.Content) == 0 {
			return nil
		}
		return n.Content[0]
	}
	if n.Kind == 0 {
		return nil
	}
	return n
}

// cloneBase copies a subtree from the base document, preserving the origin
// recorded for every node when the document came from an earlier merge.
func cloneBase(n *yaml.Node, baseFile string, baseOrigins map[*yaml.Node]Origin, origins map[*yaml.Node]Origin) *yaml.Node {
	if n == nil {
		return nil
	}
	origin, ok := baseOrigins[n]
	if !ok {
		origin = Origin{File: baseFile, Line: n.Line}
	}
	out := shallowClone(n)
	origins[out] = origin
	if len(n.Content) > 0 {
		out.Content = make([]*yaml.Node, len(n.Content))
		for i, c := range n.Content {
			out.Content[i] = cloneBase(c, baseFile, baseOrigins, origins)
		}
	}
	if n.Alias != nil {
		out.Alias = cloneBase(n.Alias, baseFile, baseOrigins, origins)
	}
	return out
}

// cloneNode copies a subtree from an overlay; every node comes from overFile.
func cloneNode(n *yaml.Node, origin Origin, origins map[*yaml.Node]Origin) *yaml.Node {
	if n == nil {
		return nil
	}
	out := shallowClone(n)
	origins[out] = origin
	if len(n.Content) > 0 {
		out.Content = make([]*yaml.Node, len(n.Content))
		for i, c := range n.Content {
			out.Content[i] = cloneNode(c, Origin{File: origin.File, Line: c.Line}, origins)
		}
	}
	if n.Alias != nil {
		out.Alias = cloneNode(n.Alias, origin, origins)
	}
	return out
}

func shallowClone(n *yaml.Node) *yaml.Node {
	return &yaml.Node{
		Kind: n.Kind, Style: n.Style, Tag: n.Tag, Value: n.Value,
		Anchor: n.Anchor, HeadComment: n.HeadComment, LineComment: n.LineComment,
		FootComment: n.FootComment, Line: n.Line, Column: n.Column,
	}
}

// String is a small debugging aid for errors and tests.
func (d *Document) String() string {
	if d == nil || d.Root == nil {
		return ""
	}
	var b strings.Builder
	enc := yaml.NewEncoder(&b)
	enc.SetIndent(2)
	_ = enc.Encode(d.Root)
	_ = enc.Close()
	return b.String()
}
