package cli

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/urfave/cli/v3"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/clusterdir"
	"github.com/moostackhq/moostack/internal/model"
	"github.com/moostackhq/moostack/internal/tui"
)

func optionUsage(opt model.StorageOptionSpec) string {
	var parts []string
	if opt.Description != "" {
		parts = append(parts, opt.Description)
	}
	var meta []string
	switch opt.Kind {
	case model.StorageOptionEnum:
		if len(opt.Allowed) > 0 {
			meta = append(meta, strings.Join(opt.Allowed, "|"))
		}
	case model.StorageOptionURL:
		meta = append(meta, "https:// URL")
	case model.StorageOptionPEM:
		meta = append(meta, "PEM file path")
	}
	if opt.Required {
		meta = append(meta, "required")
	}
	if opt.Default != "" {
		meta = append(meta, "default: "+opt.Default)
	}
	if opt.RequiresOption != "" {
		meta = append(meta, "requires "+opt.RequiresOption)
	}
	if len(parts) == 0 && len(meta) == 0 {
		return opt.Name
	}
	if len(parts) == 0 {
		return strings.Join(meta, ", ")
	}
	if len(meta) == 0 {
		return parts[0]
	}
	return fmt.Sprintf("%s (%s)", parts[0], strings.Join(meta, ", "))
}

func nonBuiltInStorageProviders(specs []model.StorageProviderSpec) []model.StorageProviderSpec {
	var out []model.StorageProviderSpec
	for _, sp := range specs {
		if !sp.BuiltIn && sp.Name != "" {
			out = append(out, sp)
		}
	}
	slices.SortFunc(out, func(a, b model.StorageProviderSpec) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return out
}

func storageCommand(env Env) *cli.Command {
	return &cli.Command{
		Name:  "storage",
		Usage: "inspect cluster storage backends and supported providers",
		Action: func(ctx context.Context, cmd *cli.Command) error {
			return clusterStorageList(env, cmd)
		},
		Commands: []*cli.Command{
			{
				Name:  "list",
				Usage: "list configured cluster storage backends",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageList(env, cmd)
				},
			},
			{
				Name:  "providers",
				Usage: "list storage providers supported by the cluster engine",
				Action: func(ctx context.Context, cmd *cli.Command) error {
					return clusterStorageProviders(env, cmd)
				},
			},
		},
	}
}

func storageProviderSpecByName(specs []model.StorageProviderSpec, name string) (model.StorageProviderSpec, bool) {
	for _, sp := range specs {
		if sp.Name == name {
			return sp, true
		}
	}
	return model.StorageProviderSpec{}, false
}

func rawProviderOptions(p clusterdir.StorageProviderConfig, sp model.StorageProviderSpec) map[string]string {
	if len(sp.ProviderOptions) == 0 {
		return nil
	}
	var out map[string]string
	for _, opt := range sp.ProviderOptions {
		if v := p.Values[opt.Name]; v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[opt.Name] = v
		}
	}
	return out
}

func rawBackendOptions(p clusterdir.StorageProviderConfig, backend string, sp model.StorageProviderSpec) map[string]string {
	var src map[string]string
	if len(p.Backends) > 0 {
		src = p.Backends[backend]
	} else {
		src = p.Values
	}
	if len(src) == 0 {
		return nil
	}
	if len(sp.BackendOptions) == 0 {
		if len(p.Backends) > 0 {
			return maps.Clone(src)
		}
		return nil
	}
	var out map[string]string
	for _, opt := range sp.BackendOptions {
		if v := src[opt.Name]; v != "" {
			if out == nil {
				out = map[string]string{}
			}
			out[opt.Name] = v
		}
	}
	return out
}

func formatOptionDisplay(opt *model.StorageOptionSpec, key, val string) string {
	if cluster.IsPEMOptionValue(opt, val) {
		return tui.Clean(key) + "=configured"
	}
	return tui.Clean(key) + "=" + tui.Clean(val)
}

func clusterStorageList(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	d, err := openCluster(env, cmd)
	if err != nil {
		return err
	}
	specs := orchestratorForCheck(env).Capabilities().StorageProviders
	def := d.Cluster.Storage.EffectiveDefault()
	localLine := "local"
	if def == "local" {
		localLine += " (default)"
	}
	fmt.Fprintln(env.Stdout, localLine)

	for _, bn := range d.Cluster.Storage.EnabledBackends() {
		if bn == "local" {
			continue
		}
		provName, ok := d.Cluster.Storage.BackendProvider(bn)
		if !ok {
			continue
		}
		pCfg := d.Cluster.Storage.Providers[provName]
		sp, hasSpec := storageProviderSpecByName(specs, provName)

		name := tui.Clean(bn)
		if def == bn {
			name += " (default)"
		}
		parts := []string{name}
		if bn != provName {
			parts = append(parts, "provider="+tui.Clean(provName))
		}

		if hasSpec {
			effBack := sp.EffectiveBackendOptions(rawBackendOptions(pCfg, bn, sp))
			for _, opt := range sp.BackendOptions {
				v := effBack[opt.Name]
				if v != "" && v != opt.Default {
					o := opt
					parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
				}
			}
			for _, cred := range sp.Credentials {
				if ref := pCfg.Values[cred.Name]; ref != "" {
					parts = append(parts, tui.Clean(cred.Name)+"="+tui.Clean(ref))
				}
			}
			effProv := sp.EffectiveProviderOptions(rawProviderOptions(pCfg, sp))
			for _, opt := range sp.ProviderOptions {
				v := effProv[opt.Name]
				if v != "" && v != opt.Default {
					o := opt
					parts = append(parts, formatOptionDisplay(&o, opt.Name, v))
				}
			}
		} else {
			if len(pCfg.Backends) > 0 {
				bOpts := pCfg.Backends[bn]
				for _, k := range slices.Sorted(maps.Keys(bOpts)) {
					parts = append(parts, formatOptionDisplay(nil, k, bOpts[k]))
				}
			}
			for _, k := range slices.Sorted(maps.Keys(pCfg.Values)) {
				parts = append(parts, formatOptionDisplay(nil, k, pCfg.Values[k]))
			}
		}
		fmt.Fprintln(env.Stdout, strings.Join(parts, "  "))
	}
	return nil
}

func clusterStorageProviders(env Env, cmd *cli.Command) error {
	if err := wantArgs(cmd, 0); err != nil {
		return err
	}
	specs := nonBuiltInStorageProviders(orchestratorForCheck(env).Capabilities().StorageProviders)
	if len(specs) == 0 {
		fmt.Fprintln(env.Stdout, "No configurable storage providers supported by this cluster engine.")
		return nil
	}
	for i, sp := range specs {
		if i > 0 {
			fmt.Fprintln(env.Stdout)
		}
		fmt.Fprintln(env.Stdout, tui.Clean(sp.Name))
		if len(sp.Credentials) > 0 {
			fmt.Fprintln(env.Stdout, "  Credentials:")
			for _, cred := range sp.Credentials {
				req := "optional"
				if cred.Required {
					req = "required"
				}
				fmt.Fprintf(env.Stdout, "    %s (%s, default secret: %s)\n",
					tui.Clean(cred.Name), req, tui.Clean(cred.DefaultSecretKey))
			}
		}
		if len(sp.ProviderOptions) > 0 {
			fmt.Fprintln(env.Stdout, "  Provider options:")
			for _, opt := range sp.ProviderOptions {
				fmt.Fprintf(env.Stdout, "    %s: %s\n", tui.Clean(opt.Name), tui.Clean(optionUsage(opt)))
			}
		}
		if len(sp.BackendOptions) > 0 {
			fmt.Fprintln(env.Stdout, "  Backend options:")
			for _, opt := range sp.BackendOptions {
				fmt.Fprintf(env.Stdout, "    %s: %s\n", tui.Clean(opt.Name), tui.Clean(optionUsage(opt)))
			}
		}
	}
	return nil
}

func declaredStorageStates(s clusterdir.Storage) []model.StorageProviderState {
	out := []model.StorageProviderState{{
		Name:     "local",
		Ready:    true,
		Backends: []model.StorageBackendState{{Name: "local", Ready: true}},
	}}
	for _, prov := range slices.Sorted(maps.Keys(s.Providers)) {
		p := s.Providers[prov]
		var backends []model.StorageBackendState
		for _, bn := range p.BackendNames(prov) {
			var opts map[string]string
			if len(p.Backends) > 0 {
				opts = maps.Clone(p.Backends[bn])
			}
			backends = append(backends, model.StorageBackendState{
				Name:    bn,
				Options: opts,
				Ready:   true,
			})
		}
		out = append(out, model.StorageProviderState{
			Name:     prov,
			Version:  p.Version,
			Options:  maps.Clone(p.Values),
			Ready:    true,
			Backends: backends,
		})
	}
	return out
}
