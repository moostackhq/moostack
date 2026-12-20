package cluster

import (
	"cmp"
	"fmt"
	"net/netip"
	"slices"
	"strings"

	"golang.org/x/crypto/ssh"

	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/hostkeys"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/store"
)

type Node struct {
	Name           string
	Target         string
	ControlPlane   bool
	HostKey        ssh.PublicKey
	HostKeyError   error
	PrivateAddress netip.Addr
	Interface      string
	PublicAddress  netip.Addr
	Architecture   string
	MemoryMiB      int
}

type State struct {
	Engine     clusterdir.Engine
	Components clusterdir.Components
	Storage    map[string]string
	Domain     string
	FromServer bool
	Nodes      []Node
}

type HostKeyStore interface {
	Lookup(ref string) (hostkeys.ControlPlanePin, bool, error)
	Save(pin hostkeys.ControlPlanePin) error
	Remove(ref string) error
}

func SortNodes(nodes []Node) {
	slices.SortFunc(nodes, func(a, b Node) int {
		if a.ControlPlane != b.ControlPlane {
			if a.ControlPlane {
				return -1
			}
			return 1
		}
		return clusterdir.CompareNames(a.Name, b.Name)
	})
}

func NodeFromControlPlanePin(pin hostkeys.ControlPlanePin) (Node, error) {
	key, err := pin.PublicKey()
	if err != nil {
		return Node{}, err
	}
	return Node{
		Name:           pin.NodeName,
		Target:         pin.Target,
		ControlPlane:   true,
		HostKey:        key,
		PrivateAddress: pin.PrivateAddress,
		PublicAddress:  pin.PublicAddress,
		Architecture:   pin.Architecture,
		MemoryMiB:      pin.MemoryMiB,
	}, nil
}

func PinFromNode(ref string, n Node) hostkeys.ControlPlanePin {
	return hostkeys.ControlPlanePin{
		Ref:            ref,
		NodeName:       n.Name,
		Target:         n.Target,
		HostKey:        hostkeys.MarshalPublicKey(n.HostKey),
		PrivateAddress: n.PrivateAddress,
		PublicAddress:  n.PublicAddress,
		Architecture:   n.Architecture,
		MemoryMiB:      n.MemoryMiB,
	}
}

func PinFromState(ref string, cp Node, nodes []Node) hostkeys.ControlPlanePin {
	pin := PinFromNode(ref, cp)
	for _, n := range nodes {
		if n.ControlPlane || n.Name == cp.Name || n.Target == "" || n.HostKey == nil {
			continue
		}
		if pin.Nodes == nil {
			pin.Nodes = map[string]hostkeys.NodePin{}
		}
		pin.Nodes[n.Name] = hostkeys.NodePin{
			Target:         n.Target,
			HostKey:        hostkeys.MarshalPublicKey(n.HostKey),
			PrivateAddress: n.PrivateAddress,
			Architecture:   n.Architecture,
			MemoryMiB:      n.MemoryMiB,
		}
	}
	return pin
}

func NodesFromPin(pin hostkeys.ControlPlanePin, cpNode Node) []Node {
	nodes := []Node{cpNode}
	seen := map[string]bool{cpNode.Name: true}
	for name, np := range pin.Nodes {
		if seen[name] {
			continue
		}
		key, _ := np.PublicKey()
		nodes = append(nodes, Node{
			Name:           name,
			Target:         np.Target,
			HostKey:        key,
			PrivateAddress: np.PrivateAddress,
			Architecture:   np.Architecture,
			MemoryMiB:      np.MemoryMiB,
		})
		seen[name] = true
	}
	SortNodes(nodes)
	return nodes
}

func parseOptionalHostKey(raw string) (ssh.PublicKey, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.ContainsAny(raw, "\r\n") {
		return nil, fmt.Errorf("invalid SSH host key: must be a single line")
	}
	k, _, _, rest, err := ssh.ParseAuthorizedKey([]byte(raw))
	if err != nil {
		return nil, fmt.Errorf("invalid SSH host key: %w", err)
	}
	if len(strings.TrimSpace(string(rest))) > 0 {
		return nil, fmt.Errorf("invalid SSH host key: trailing data")
	}
	return k, nil
}

func StateFromServer(
	rec *store.ClusterRecord,
	nodeRecs []store.NodeRecord,
	liveNodes []model.NodeState,
	live model.ClusterState,
	cpPin *hostkeys.ControlPlanePin,
) (State, bool) {
	var st State
	hasCPPin := cpPin != nil && strings.TrimSpace(cpPin.NodeName) != ""
	hasAny := rec != nil || len(nodeRecs) > 0 || len(liveNodes) > 0 || hasCPPin
	if !hasAny {
		return State{}, false
	}

	if rec != nil {
		st.FromServer = true
		st.Domain = rec.Domain
		st.Engine = clusterdir.Engine{
			Type:    rec.Engine.Type,
			Version: rec.Engine.Version,
		}
		st.Components = clusterdir.Components{
			Server:        rec.Components["server"],
			Zot:           rec.Components["zot"],
			CertManager:   rec.Components["cert_manager"],
			MetricsServer: rec.Components["metrics_server"],
		}
		for _, p := range rec.Storage.Providers {
			if p.Name == "" || p.Name == "local" || p.Version == "" {
				continue
			}
			if st.Storage == nil {
				st.Storage = map[string]string{}
			}
			st.Storage[p.Name] = p.Version
		}
	}
	if st.Engine.Version == "" {
		for _, ln := range liveNodes {
			if ln.ControlPlane && ln.Version != "" {
				st.Engine.Version = ln.Version
				break
			}
		}
		if st.Engine.Version == "" {
			for _, ln := range liveNodes {
				if ln.Version != "" {
					st.Engine.Version = ln.Version
					break
				}
			}
		}
	}
	if st.Components.Server == "" && live.Console.Version != "" {
		st.Components.Server = live.Console.Version
	}
	if st.Components.MetricsServer == "" && live.Features.MetricsServer && live.Features.MetricsServerVersion != "" {
		st.Components.MetricsServer = live.Features.MetricsServerVersion
	}
	if rec == nil {
		for _, ls := range live.Storage {
			if ls.Name == "" || ls.Name == "local" || ls.Version == "" {
				continue
			}
			if st.Storage == nil {
				st.Storage = map[string]string{}
			}
			if st.Storage[ls.Name] == "" {
				st.Storage[ls.Name] = ls.Version
			}
		}
	}

	liveByName := make(map[string]model.NodeState, len(liveNodes))
	for _, ln := range liveNodes {
		liveByName[ln.Name] = ln
	}

	byName := make(map[string]Node, len(nodeRecs)+1)
	for _, nr := range nodeRecs {
		priv, _ := netip.ParseAddr(strings.TrimSpace(nr.PrivateAddress))
		pub, _ := netip.ParseAddr(strings.TrimSpace(nr.PublicAddress))
		hk, hkErr := parseOptionalHostKey(nr.HostKey)
		n := Node{
			Name:           nr.Name,
			Target:         nr.Target,
			ControlPlane:   nr.ControlPlane,
			HostKey:        hk,
			HostKeyError:   hkErr,
			PrivateAddress: priv,
			Interface:      nr.Interface,
			PublicAddress:  pub,
			Architecture:   nr.Architecture,
			MemoryMiB:      nr.MemoryMiB,
		}
		if ln, ok := liveByName[nr.Name]; ok {
			if !n.PrivateAddress.IsValid() {
				n.PrivateAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.Address))
			}
			if !n.PublicAddress.IsValid() {
				n.PublicAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.PublicAddress))
			}
			n.Architecture = cmp.Or(n.Architecture, ln.Architecture)
			if n.MemoryMiB == 0 {
				n.MemoryMiB = ln.MemoryMiB
			}
		}
		byName[n.Name] = n
	}

	if hasCPPin {
		pinKey, _ := cpPin.PublicKey()
		if existing, ok := byName[cpPin.NodeName]; ok {
			existing.ControlPlane = true
			if existing.Target == "" {
				existing.Target = cpPin.Target
			}
			if existing.HostKey == nil && existing.HostKeyError == nil {
				existing.HostKey = pinKey
			}
			if !existing.PrivateAddress.IsValid() {
				existing.PrivateAddress = cpPin.PrivateAddress
			}
			if !existing.PublicAddress.IsValid() {
				existing.PublicAddress = cpPin.PublicAddress
			}
			byName[cpPin.NodeName] = existing
		} else {
			n := Node{
				Name:           cpPin.NodeName,
				Target:         cpPin.Target,
				ControlPlane:   true,
				HostKey:        pinKey,
				PrivateAddress: cpPin.PrivateAddress,
				PublicAddress:  cpPin.PublicAddress,
				Architecture:   cpPin.Architecture,
				MemoryMiB:      cpPin.MemoryMiB,
			}
			if ln, ok := liveByName[cpPin.NodeName]; ok {
				if !n.PrivateAddress.IsValid() {
					n.PrivateAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.Address))
				}
				if !n.PublicAddress.IsValid() {
					n.PublicAddress, _ = netip.ParseAddr(strings.TrimSpace(ln.PublicAddress))
				}
				n.Architecture = cmp.Or(n.Architecture, ln.Architecture)
				if n.MemoryMiB == 0 {
					n.MemoryMiB = ln.MemoryMiB
				}
			}
			byName[cpPin.NodeName] = n
		}
	}

	st.Nodes = make([]Node, 0, len(byName))
	for _, n := range byName {
		st.Nodes = append(st.Nodes, n)
	}
	SortNodes(st.Nodes)
	return st, len(st.Nodes) > 0 || rec != nil
}
