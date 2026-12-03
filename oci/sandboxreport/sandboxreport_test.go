package sandboxreport_test

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/webong/ext/src/cto/sandbox"
	"github.com/webong/workload/oci"
	"github.com/webong/workload/oci/ocifake"
	"github.com/webong/workload/oci/sandboxreport"
)

type reportCase struct {
	Name             string             `json:"name"`
	Observation      oci.Observation    `json:"observation"`
	Spec             oci.ContainerSpec  `json:"spec"`
	Container        *oci.Container     `json:"container"`
	Policy           sandbox.Policy     `json:"policy"`
	Accepted         []sandbox.Boundary `json:"accepted"`
	AcceptUnenforced []string           `json:"acceptUnenforced"`
	Error            string             `json:"error"`
	Report           *sandbox.Report    `json:"report"`
	Sandboxed        bool               `json:"sandboxed"`
}

func code(err error) string {
	if errors.Is(err, sandboxreport.ErrUnavailable) {
		return "unavailable"
	}
	return sandbox.Code(err)
}

func TestReportFixtures(t *testing.T) {
	b, err := os.ReadFile("testdata/v1/reports.json")
	if err != nil {
		t.Fatal(err)
	}
	var doc struct{ Cases []reportCase }
	if err := json.Unmarshal(b, &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Cases) == 0 {
		t.Fatal("no cases")
	}
	for _, c := range doc.Cases {
		t.Run(c.Name, func(t *testing.T) {
			if err := c.Spec.Validate(); err != nil {
				t.Fatalf("fixture launch is invalid: %v", err)
			}
			got, err := sandboxreport.Report(sandboxreport.Input{Observation: c.Observation, Spec: c.Spec, Container: c.Container,
				Policy: c.Policy, Accepted: c.Accepted, AcceptUnenforced: c.AcceptUnenforced})
			if code(err) != c.Error || (err != nil && code(err) == "") {
				t.Fatalf("error %v, want %q", err, c.Error)
			}
			if c.Report != nil {
				want, _ := json.Marshal(c.Report)
				have, _ := json.Marshal(got)
				if string(want) != string(have) {
					t.Fatalf("report\n got %s\nwant %s", have, want)
				}
				if verr := got.Validate(); err == nil && verr != nil {
					t.Fatalf("report does not validate: %v", verr)
				}
			}
			if sandbox.Sandboxed(got) != c.Sandboxed {
				t.Fatalf("sandboxed %v, want %v", sandbox.Sandboxed(got), c.Sandboxed)
			}
		})
	}
}

// The fake engine's own observation goes through the same mapping.
func TestFakeEngineReport(t *testing.T) {
	obs, err := ocifake.New(ocifake.Config{}).Observe(t.Context(), oci.ObserveRequest{})
	if err != nil {
		t.Fatal(err)
	}
	spec := oci.ContainerSpec{Name: "a", Image: "app:1", Network: "none"}
	r, err := sandboxreport.Report(sandboxreport.Input{Observation: obs, Spec: spec, Policy: sandbox.Policy{Process: sandbox.ProcessPolicy{Children: true}}})
	if err != nil || r.Boundary != sandbox.Container || !sandbox.Sandboxed(r) {
		t.Fatalf("report %+v %v", r, err)
	}
}
