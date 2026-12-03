module github.com/webong/workload/oci/sandboxreport

go 1.26.0

require (
	github.com/webong/ext/src/cto v0.1.0
	github.com/webong/workload v0.0.0
)

// The oci packages are in the parent module, which has no release containing them yet.
// Before tagging this module, tag the parent and require that version instead.
replace github.com/webong/workload => ../..
