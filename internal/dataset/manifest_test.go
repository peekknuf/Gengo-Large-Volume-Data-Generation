package dataset

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"
)

func TestIdentityV1Encoding(t *testing.T) {
	identity := Identity{SchemaVersion: 1, Model: "ecommerce", Counts: map[string]int64{"dim_customers": 3}}
	encoded, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	const wantJSON = `{"schema_version":1,"algorithm":"","model":"ecommerce","seed":0,"as_of":"","rows_per_file":0,"counts":{"dim_customers":3}}`
	if string(encoded) != wantJSON {
		t.Fatalf("identity JSON = %s, want %s", encoded, wantJSON)
	}
	got, err := identity.ID()
	if err != nil {
		t.Fatal(err)
	}
	if got != "8373baec3936b03ace9e61dff2a10f27d6a63df8dac906ce6607b5fc26ab3866" {
		t.Fatalf("identity ID = %s", got)
	}
}

func TestManifestV1Fixture(t *testing.T) {
	contents, err := os.ReadFile("testdata/manifest-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var manifest Manifest
	if err := json.Unmarshal(contents, &manifest); err != nil {
		t.Fatal(err)
	}
	got, err := manifest.Identity.ID()
	if err != nil {
		t.Fatal(err)
	}
	if got != manifest.DatasetID || got != "685a0131e33f6dd0190996ed7f6db0877056addd3d87a301e15c4c280ce84af6" {
		t.Fatalf("baseline identity changed: %s", got)
	}
	encoded, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, contents); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, compact.Bytes()) {
		t.Fatalf("version-1 manifest encoding changed:\ngot  %s\nwant %s", encoded, compact.Bytes())
	}
}

func TestIdentityCountEncoding(t *testing.T) {
	for _, tc := range []struct {
		name   string
		counts map[string]int64
		id     string
	}{
		{"nil", nil, "31591473890b387ba3a37c6903272316564f31cbf5df3a583e0a090818888fea"},
		{"empty", map[string]int64{}, "f56e59097c55d1a2544c0ed14dd9756f4ae270e3fef2048592bcc106324f0738"},
		{"sorted", map[string]int64{"a": 1, "z": 2}, "563fbc7c1a2dfa7f4cfdfa8751f373f852c7f4d00b1f0315c878404ab158b973"},
		{"reverse", map[string]int64{"z": 2, "a": 1}, "563fbc7c1a2dfa7f4cfdfa8751f373f852c7f4d00b1f0315c878404ab158b973"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			identity := Identity{SchemaVersion: 1, Algorithm: "gengo-v1", Model: "ecommerce", Seed: 0, AsOf: "2026-11-21", RowsPerFile: 17, Counts: tc.counts}
			got, err := identity.ID()
			if err != nil {
				t.Fatal(err)
			}
			if got != tc.id {
				t.Fatalf("identity ID = %s, want %s", got, tc.id)
			}
		})
	}
}
