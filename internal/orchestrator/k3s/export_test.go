package k3s

import (
	"net/netip"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/moostackhq/moostack/internal/model"
)

func Objects(app model.App, nodeIPs ...netip.Addr) (*unstructured.Unstructured, []*unstructured.Unstructured, error) {
	return objectsOf(app, nodeIPs...)
}

func RollingOut(workload any) (string, error) {
	switch w := workload.(type) {
	case appsv1.Deployment:
		return deploymentRollingOut(w)
	case appsv1.StatefulSet:
		return statefulSetRollingOut(w)
	case appsv1.DaemonSet:
		return daemonSetRollingOut(w)
	}
	panic("not a workload")
}

func EventTime(e corev1.Event) time.Time { return eventTime(e) }

func RecordOf(_ string) string { return appStateName }

func ContainerSecretOf(_, container string, env map[string]model.Value) string {
	_, hash := workloadSecretData(env)
	if hash == "" {
		return ""
	}
	return containerSecretName(container, hash)
}

func CronSecretOf(_, cron string, env map[string]model.Value) string {
	_, hash := workloadSecretData(env)
	if hash == "" {
		return ""
	}
	return cronSecretName(cron, hash)
}

func TLSSecret(route, host string) string { return tlsSecret(route, host) }

func NodeFiles(n model.Node, c Cluster, controlPlane netip.Addr, token string) map[string]string {
	files := map[string]string{}
	for _, f := range nodeFiles(n, c, controlPlane, token) {
		files[f.path] = f.content
	}
	return files
}

func Scripts(c Cluster, arch string, controlPlane netip.Addr) (map[string]string, error) {
	scripts := map[string]string{
		"facts":                   factsScript,
		"downloaded":              downloadedScript,
		"start":                   startScript,
		"reach":                   reachScript(controlPlane),
		"uninstall-control-plane": uninstallScript(controlPlaneRole),
		"uninstall-node":          uninstallScript(agentRole),
	}
	for name, r := range map[string]role{"install-control-plane": controlPlaneRole, "install-node": agentRole} {
		script, err := installScript(c, arch, r)
		if err != nil {
			return nil, err
		}
		scripts[name] = script
	}
	return scripts, nil
}

func ConsoleObjects(console model.ConsoleSpec, addresses []netip.Addr) []*unstructured.Unstructured {
	return consoleObjectList(console, addresses)
}

func SystemObjects(controlPlane netip.Addr) string {
	return systemObjects(controlPlane)
}

func PermissionObjects() string {
	return permissionObjects(registeredStorageDrivers)
}

func BuildJobObject(spec model.BuildJobSpec) (*batchv1.Job, error) {
	return buildJobObject(spec)
}

func AddressObjects(c Cluster, controlPlane netip.Addr, others []netip.Addr) []*unstructured.Unstructured {
	return addressObjectList(c.acmeConfig(), controlPlane, others)
}

func ConsoleHostObjects(host string) []*unstructured.Unstructured {
	return consoleHostObjectList(host)
}

func DefaultHostIngress(app model.AppRef, route, container string, port int, host string) *unstructured.Unstructured {
	return defaultHostIngress(app, route, []routeBackend{{Path: "/", Container: container, Port: port}}, host)
}

func RequestTimeout() time.Duration { return requestTimeout }

func SetRequestTimeout(t *testing.T, d time.Duration) {
	old := requestTimeout
	requestTimeout = d
	t.Cleanup(func() { requestTimeout = old })
}
