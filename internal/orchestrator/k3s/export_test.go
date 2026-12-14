package k3s

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"

	"github.com/moostackhq/moostack/internal/model"
)

func Objects(app model.App, nodeIPs ...netip.Addr) (namespace, own string, err error) {
	o, err := objectsOf(app, nodeIPs...)
	return o.namespace, o.own, err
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

func RecordOf(app string) string { return recordOf(app) }

func ContainerSecretOf(app, container string, env map[string]model.Value) string {
	_, hash := workloadSecretData(env)
	if hash == "" {
		return ""
	}
	return workloadSecretName(app, "container", container, hash)
}

func CronSecretOf(app, cron string, env map[string]model.Value) string {
	_, hash := workloadSecretData(env)
	if hash == "" {
		return ""
	}
	return workloadSecretName(app, "cron", cron, hash)
}

func TLSSecret(route, host string) string { return tlsSecret(route, host) }

func NodeFiles(n model.Node, c Cluster, controlPlane netip.Addr, token string) map[string]string {
	files := map[string]string{}
	for _, f := range nodeFiles(n, c, controlPlane, token) {
		files[f.path] = f.content
	}
	return files
}

func Scripts(version string, controlPlane netip.Addr) (map[string]string, error) {
	scripts := map[string]string{
		"facts":                   factsScript,
		"downloaded":              downloadedScript,
		"start":                   startScript,
		"reach":                   reachScript(controlPlane),
		"uninstall-control-plane": uninstallScript(controlPlaneRole),
		"uninstall-node":          uninstallScript(agentRole),
	}
	for name, r := range map[string]role{"install-control-plane": controlPlaneRole, "install-node": agentRole} {
		script, err := installScript(version, r)
		if err != nil {
			return nil, err
		}
		scripts[name] = script
	}
	return scripts, nil
}

func ConsoleObjects(image string, addresses []netip.Addr) string {
	return consoleObjects(image, addresses)
}

func SystemObjects(controlPlane netip.Addr) string {
	return systemObjects(controlPlane)
}

func AddressObjects(c Cluster, controlPlane netip.Addr, others []netip.Addr) string {
	return addressObjects(c, controlPlane, others)
}

func ConsoleHostObjects(host string) string { return consoleHostObjects(host) }

func DefaultHostIngress(namespace, app, route, container string, port int, host string) string {
	var doc strings.Builder
	writeDoc(&doc, defaultHostIngress(namespace, app, route, []routeBackend{{Path: "/", Container: container, Port: port}}, host))
	return doc.String()
}

func RequestTimeout() time.Duration { return requestTimeout }

func SetRequestTimeout(t *testing.T, d time.Duration) {
	old := requestTimeout
	requestTimeout = d
	t.Cleanup(func() { requestTimeout = old })
}
