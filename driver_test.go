package workload

import (
	"os"

	"context"
	ocidocker "github.com/webong/workload/oci/docker"
	"strings"
	"testing"
	"time"
)

func TestDriverRegistryDispatchesByServerDriverAndWorkload(t *testing.T) {
	local := &recordingRuntimeDriver{}
	docker := &recordingRuntimeDriver{}
	kubernetes := &recordingRuntimeDriver{}
	workload := &fakeWorkload{workloadType: "test"}
	registry, err := NewDriverRegistry(map[string]Driver{
		DriverLocal:      local,
		DriverDocker:     docker,
		DriverKubernetes: kubernetes,
	}, []Definition{workload})
	if err != nil {
		t.Fatal(err)
	}

	for driver, expected := range map[string]*recordingRuntimeDriver{
		DriverLocal: local, DriverDocker: docker, DriverKubernetes: kubernetes,
	} {
		spec := validSpec()
		spec.Driver = driver
		if _, err := registry.Start(t.Context(), spec); err != nil {
			t.Fatal(err)
		}
		if expected.starts != 1 || expected.workload != workload {
			t.Fatalf("expected %s driver and workload to receive start", driver)
		}
		expected.starts = 0
	}

	spec := validSpec()
	spec.Driver = DriverDocker
	localOnly, err := NewDriverRegistry(map[string]Driver{DriverLocal: local}, []Definition{workload})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := localOnly.Start(t.Context(), spec); err == nil || !strings.Contains(err.Error(), "not configured") {
		t.Fatalf("expected unconfigured driver error, got %v", err)
	}
}

func TestDriverRegistryPreparesOnlyDesiredAssignmentsPerRuntime(t *testing.T) {
	docker := &recordingRuntimeDriver{}
	kubernetes := &recordingRuntimeDriver{}
	registry, err := NewDriverRegistry(map[string]Driver{
		DriverDocker: docker, DriverKubernetes: kubernetes,
	}, []Definition{&fakeWorkload{workloadType: "test"}})
	if err != nil {
		t.Fatal(err)
	}
	dockerSpec := validSpec()
	dockerSpec.Driver = DriverDocker
	kubeSpec := validSpec()
	kubeSpec.Driver = DriverKubernetes
	kubeSpec.AssignmentID = "second-instance"
	if err := registry.PrepareDesired(t.Context(), []Spec{dockerSpec, kubeSpec}); err != nil {
		t.Fatal(err)
	}
	if len(docker.prepared) != 1 || docker.prepared[dockerSpec.AssignmentID].Driver != DriverDocker ||
		len(kubernetes.prepared) != 1 || kubernetes.prepared[kubeSpec.AssignmentID].Driver != DriverKubernetes {
		t.Fatalf("desired assignments crossed drivers: docker=%v kubernetes=%v", docker.prepared, kubernetes.prepared)
	}
}

func TestDockerLaunchDescribesManagedWorkloadContainer(t *testing.T) {
	spec := validSpec()
	spec.Driver = DriverDocker
	config := DockerDriverConfig{
		TargetID: "target-a",
		NodeID:   "node-a", Network: "workload", EnvironmentFile: "", PublishHost: "127.0.0.1",
	}
	launch := LaunchSpec{
		Image: "registry.example.test/server:v1", Executable: "server",
		Arguments: []string{"serve", "--port=8080"}, Environment: []string{"SERVER_ID=server-1"}, Port: 8080,
	}
	container, err := dockerContainerSpec(config, spec, "gateway-instance-1", "fingerprint-1", launch)
	if err != nil {
		t.Fatal(err)
	}
	arguments := strings.Join(ocidocker.CreateArgs(container), " ")
	for _, expected := range []string{
		"--name gateway-instance-1",
		"--network workload",
		"--publish 127.0.0.1::8080",
		"--env SERVER_ID=server-1",
		"--label workload.provisioning.type=" + runtimeLabelValue("test"),
		"--label workload.provisioning.node=" + runtimeLabelValue("node-a"),
		"--label workload.provisioning.target=" + runtimeLabelValue("target-a"),
		"--label workload.provisioning.instance=" + spec.AssignmentID,
		"--label workload.provisioning.fingerprint=fingerprint-1",
		"--security-opt no-new-privileges",
		"--entrypoint server -- registry.example.test/server:v1 serve --port=8080",
	} {
		if !strings.Contains(arguments, expected) {
			t.Fatalf("expected Docker arguments to contain %q: %s", expected, arguments)
		}
	}
}

func TestDockerEnvironmentFileValuesTravelAsSecretReferences(t *testing.T) {
	path := t.TempDir() + "/env"
	t.Setenv("WORKLOAD_FROM_HOST", "host-value")
	if err := os.WriteFile(path, []byte("# comment\n\nTOKEN=s3cr3t\n  MODE=file\nWORKLOAD_FROM_HOST\nUNSET_IN_HOST_ENV_XYZ\nTOKEN=last\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spec := validSpec()
	spec.Driver = DriverDocker
	launch := LaunchSpec{Image: "server:v1", Executable: "server", Environment: []string{"MODE=launch"}}
	container, err := dockerContainerSpec(DockerDriverConfig{NodeID: "n", EnvironmentFile: path, PublishHost: "127.0.0.1"}, spec, "name", "fp", launch)
	if err != nil {
		t.Fatal(err)
	}
	refs := map[string]string{}
	for _, s := range container.Secrets {
		refs[s.Name] = s.Ref
	}
	if len(refs) != 2 || refs["TOKEN"] == "" || refs["WORKLOAD_FROM_HOST"] == "" {
		t.Fatalf("secret references: %+v", container.Secrets)
	}
	if strings.Contains(strings.Join(ocidocker.CreateArgs(container), " "), "s3cr3t") {
		t.Fatal("an environment file value reached the Docker arguments")
	}
	resolve := environmentFileSecrets(path)
	for name, want := range map[string]string{"TOKEN": "last", "WORKLOAD_FROM_HOST": "host-value"} {
		if got, err := resolve(t.Context(), refs[name]); err != nil || got != want {
			t.Fatalf("%s resolved to %q, %v", name, got, err)
		}
	}
	if _, err := resolve(t.Context(), "other:TOKEN"); err == nil {
		t.Fatal("a foreign reference was resolved")
	}
}

func TestKubernetesManifestDescribesManagedWorkloadPod(t *testing.T) {
	spec := validSpec()
	spec.Driver = DriverKubernetes
	config := KubernetesDriverConfig{
		TargetID: "target-a",
		NodeID:   "node-a", Namespace: "servers", ServiceAccount: "workload",
		EnvironmentSecret: "server-secrets", EnvironmentConfigMap: "server-config",
		ImagePullPolicy: "IfNotPresent", StopTimeout: 15 * time.Second,
	}
	launch := LaunchSpec{
		Image: "registry.example.test/server:v1", Executable: "server",
		Arguments: []string{"serve", "--port=8080"}, Environment: []string{"SERVER_ID=server-1"},
		Port: 8080, ContainerName: "server",
	}
	manifest, err := kubernetesPodManifest(config, spec, "instance-1", "gateway-instance-1", launch)
	if err != nil {
		t.Fatal(err)
	}
	encoded := string(manifest)
	for _, expected := range []string{
		`"kind":"Pod"`,
		`"name":"gateway-instance-1"`,
		`"image":"registry.example.test/server:v1"`,
		`"serviceAccountName":"workload"`,
		`"configMapRef":{"name":"server-config"}`,
		`"secretRef":{"name":"server-secrets"}`,
		`"name":"SERVER_ID","value":"server-1"`,
		`"workload.webong.dev/type":"` + runtimeLabelValue("test") + `"`,
		`"workload.webong.dev/node":"` + runtimeLabelValue("node-a") + `"`,
		`"workload.webong.dev/target":"` + runtimeLabelValue("target-a") + `"`,
		`"containerPort":8080`,
	} {
		if !strings.Contains(encoded, expected) {
			t.Fatalf("expected Kubernetes manifest to contain %q: %s", expected, encoded)
		}
	}
}

func TestSupportedDriverValidation(t *testing.T) {
	for _, driver := range []string{DriverLocal, DriverDocker, DriverKubernetes} {
		spec := validSpec()
		spec.Driver = driver
		if err := spec.Validate(); err != nil {
			t.Fatalf("expected %s to be supported: %v", driver, err)
		}
	}
	spec := validSpec()
	spec.Driver = ""
	if err := spec.Validate(); err == nil {
		t.Fatal("expected unsupported driver validation error")
	}
}

type recordingRuntimeDriver struct {
	starts   int
	workload Definition
	prepared map[string]Spec
}

func (d *recordingRuntimeDriver) PrepareDesired(_ context.Context, desired map[string]Spec) error {
	d.prepared = desired
	return nil
}

func (d *recordingRuntimeDriver) Start(_ context.Context, _ Spec, workload Definition) (Process, error) {
	d.starts++
	d.workload = workload
	return &fakeProcess{done: make(chan struct{})}, nil
}

type fakeWorkload struct {
	workloadType string
}

func (w *fakeWorkload) Type() string                       { return w.workloadType }
func (*fakeWorkload) Supports(string) bool                 { return true }
func (*fakeWorkload) Validate(context.Context, Spec) error { return nil }
func (*fakeWorkload) Prepare(context.Context, Spec, Placement) (LaunchSpec, error) {
	return LaunchSpec{}, nil
}

type recordingCommandRunner struct {
	outputs []string
	calls   []string
}

func (r *recordingCommandRunner) Output(_ context.Context, _ []byte, binary string, arguments ...string) (string, error) {
	r.calls = append(r.calls, strings.Join(append([]string{binary}, arguments...), " "))
	if len(r.outputs) == 0 {
		return "", nil
	}
	output := r.outputs[0]
	r.outputs = r.outputs[1:]
	return output, nil
}
