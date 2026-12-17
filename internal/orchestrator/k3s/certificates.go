package k3s

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/orchestrator"
)

var (
	certificates = schema.GroupVersionResource{Group: "cert-manager.io", Version: "v1", Resource: "certificates"}
	challenges   = schema.GroupVersionResource{Group: "acme.cert-manager.io", Version: "v1", Resource: "challenges"}
)

func (b *Backend) Certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return causeIfEnded(ctx, b.certificate(ctx, app, hosts, tell))
}

func (b *Backend) certificate(ctx context.Context, app model.AppRef, hosts []string, tell func(orchestrator.Progress)) error {
	a, err := b.connect(ctx)
	if err != nil {
		return err
	}
	if _, err := a.find(ctx, app); err != nil {
		return err
	}
	tell(orchestrator.Progress{Step: orchestrator.WaitingForCertificates})
	t := items{tell: tell, step: orchestrator.WaitingForCertificates}
	w := certificateWait{why: map[string]string{}, presented: map[string]bool{}}
	for _, host := range hosts {
		w.why[host] = "it isn't asked for yet"
	}
	err = poll(ctx, certificateTimeout, time.Second, func(ctx context.Context) (bool, error) {
		now, err := a.certificateItems(ctx, app, hosts, &w)
		if err != nil {
			return false, err
		}
		t.are(now...)
		return len(w.why) == 0, nil
	})
	if err == nil {
		return nil
	}
	t.fail()
	if ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return err
	}
	if len(hosts) == 0 {
		return err
	}
	if !errors.Is(err, errNotInTime) {
		for host := range w.why {
			w.why[host] = err.Error()
		}
	}
	return &orchestrator.NoCertificateError{Why: w.why}
}

type certificateWait struct {
	why       map[string]string
	presented map[string]bool
}

func (a *api) certificateItems(ctx context.Context, app model.AppRef, hosts []string, w *certificateWait) ([]item, error) {
	ns := namespaceOf(app)
	ingresses, err := a.client.NetworkingV1().Ingresses(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	secrets := map[string]string{}
	for _, i := range ingresses.Items {
		if i.Labels[solverLabel] == "true" {
			continue
		}
		for _, tls := range i.Spec.TLS {
			for _, host := range tls.Hosts {
				secrets[host] = tls.SecretName
			}
		}
	}
	list, err := a.dynamic.Resource(certificates).Namespace(ns).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	certs := map[string]*unstructured.Unstructured{}
	for i := range list.Items {
		certs[list.Items[i].GetName()] = &list.Items[i]
	}
	bounded, cancel := context.WithTimeout(ctx, time.Second)
	pending, err := a.dynamic.Resource(challenges).Namespace(ns).List(bounded, metav1.ListOptions{})
	cancel()
	if err == nil {
		for _, c := range pending.Items {
			host, _, _ := unstructured.NestedString(c.Object, "spec", "dnsName")
			if presented, _, _ := unstructured.NestedBool(c.Object, "status", "presented"); presented {
				w.presented[host] = true
			}
		}
	}
	var now []item
	for _, host := range hosts {
		if _, waiting := w.why[host]; !waiting {
			continue
		}
		cert := certs[secrets[host]]
		var names []string
		if cert != nil {
			names, _, _ = unstructured.NestedStringSlice(cert.Object, "spec", "dnsNames")
		}
		if !slices.Contains(names, host) {
			now = append(now, item{name: host, state: "not requested yet"})
			continue
		}
		issued := false
		var messages []string
		conditions, _, _ := unstructured.NestedSlice(cert.Object, "status", "conditions")
		for _, c := range conditions {
			m, ok := c.(map[string]any)
			if !ok {
				continue
			}
			seen, told := m["observedGeneration"].(int64)
			if m["type"] == "Ready" && m["status"] == "True" && (!told || seen >= cert.GetGeneration()) {
				issued = true
			}
			if m["message"] != nil {
				messages = append(messages, fmt.Sprint(m["message"]))
			}
		}
		switch {
		case issued:
			delete(w.why, host)
			now = append(now, item{name: host, state: "issued", done: true})
		case w.presented[host]:
			now = append(now, item{name: host, state: "waiting for the challenge"})
		default:
			now = append(now, item{name: host, state: "requested"})
		}
		if !issued && len(messages) > 0 {
			w.why[host] = strings.Join(messages, "; ")
		}
	}
	return now, nil
}
