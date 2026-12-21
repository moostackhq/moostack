package cli

import (
	"strings"
	"testing"

	"github.com/moostackhq/moostack/internal/cluster"
	"github.com/moostackhq/moostack/internal/server"
)

func TestValidateRefreshedConfigPlanRejectsUnconfirmedConcurrentChanges(t *testing.T) {
	t.Parallel()

	confirmedDomainOnly := cluster.ConfirmedConfigPlan{
		Domain: &cluster.PlannedDomainChange{
			From: "",
			To:   "apps.example.com",
		},
	}

	okPlan := server.ClusterPlanResponse{
		Changes: []server.ClusterChange{
			{Kind: "update", Section: "domain", Target: "domain", Detail: "none -> apps.example.com"},
		},
	}
	if err := validateRefreshedConfigPlan("prod", confirmedDomainOnly, okPlan); err != nil {
		t.Fatalf("validateRefreshedConfigPlan(matching domain) = %v, want nil", err)
	}

	cases := []struct {
		name      string
		confirmed cluster.ConfirmedConfigPlan
		refreshed server.ClusterPlanResponse
		wantPart  string
	}{
		{
			name:      "concurrent metrics change not confirmed",
			confirmed: confirmedDomainOnly,
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "domain", Target: "domain"},
					{Kind: "remove", Section: "features", Target: "metrics_server", Detail: "disabled"},
				},
			},
			wantPart: "feature",
		},
		{
			name:      "concurrent storage removal not confirmed",
			confirmed: confirmedDomainOnly,
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "remove", Section: "storage", Target: "block", Detail: "removed"},
				},
			},
			wantPart: "storage",
		},
		{
			name:      "concurrent ACME change not confirmed",
			confirmed: confirmedDomainOnly,
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "acme", Target: "email", Detail: "a -> b"},
				},
			},
			wantPart: "ACME",
		},
		{
			name:      "concurrent domain change when none confirmed",
			confirmed: cluster.ConfirmedConfigPlan{},
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "domain", Target: "domain", Detail: "other -> apps.example.com"},
				},
			},
			wantPart: "domain",
		},
		{
			name:      "refreshed plan requires SSH unexpectedly",
			confirmed: confirmedDomainOnly,
			refreshed: server.ClusterPlanResponse{
				RequiresSSH: true,
				SSHReasons:  []string{"node change"},
			},
			wantPart: "SSH",
		},
		{
			name:      "refreshed plan reports missing storage secrets",
			confirmed: confirmedDomainOnly,
			refreshed: server.ClusterPlanResponse{
				MissingSecrets: []string{"BLOCK_TOKEN"},
			},
			wantPart: "BLOCK_TOKEN",
		},
		{
			name: "storage provider update hides concurrent backend removal",
			confirmed: cluster.ConfirmedConfigPlan{
				Storage: &cluster.PlannedStorageChange{
					Providers: []cluster.PlannedStorageProvider{{
						Name:      "hcloud",
						Kind:      cluster.StorageChangeUpdate,
						VersionTo: "v2.11.0",
					}},
				},
			},
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "storage", Target: "hcloud", Detail: "version v2.10.0 -> v2.11.0, remove backend fast"},
				},
				Storage: &server.PlannedClusterStorage{
					Providers: []server.PlannedClusterStorageProvider{{
						Name:        "hcloud",
						Action:      "update",
						VersionFrom: "v2.10.0",
						VersionTo:   "v2.11.0",
						Backends: []server.PlannedClusterStorageBackend{{
							Name:   "fast",
							Action: "remove",
						}},
					}},
				},
			},
			wantPart: "hcloud.fast",
		},
		{
			name: "storage provider update hides concurrent version jump",
			confirmed: cluster.ConfirmedConfigPlan{
				Storage: &cluster.PlannedStorageChange{
					Providers: []cluster.PlannedStorageProvider{{
						Name:      "hcloud",
						Kind:      cluster.StorageChangeUpdate,
						VersionTo: "v2.11.0",
					}},
				},
			},
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "storage", Target: "hcloud", Detail: "version v2.10.0 -> v2.12.0"},
				},
				Storage: &server.PlannedClusterStorage{
					Providers: []server.PlannedClusterStorageProvider{{
						Name:        "hcloud",
						Action:      "update",
						VersionFrom: "v2.10.0",
						VersionTo:   "v2.12.0",
					}},
				},
			},
			wantPart: "version",
		},
		{
			name: "storage provider update hides concurrent backend option edit",
			confirmed: cluster.ConfirmedConfigPlan{
				Storage: &cluster.PlannedStorageChange{
					Providers: []cluster.PlannedStorageProvider{{
						Name: "hcloud",
						Kind: cluster.StorageChangeUpdate,
						Backends: []cluster.PlannedStorageBackend{{
							Name: "fast",
							Kind: cluster.StorageChangeUpdate,
							OptionDiffs: []cluster.StorageOptionDiff{{
								Name: "fsType", From: "ext4", To: "xfs",
							}},
						}},
					}},
				},
			},
			refreshed: server.ClusterPlanResponse{
				Changes: []server.ClusterChange{
					{Kind: "update", Section: "storage", Target: "hcloud", Detail: "fsType: ext4 -> btrfs"},
				},
				Storage: &server.PlannedClusterStorage{
					Providers: []server.PlannedClusterStorageProvider{{
						Name:   "hcloud",
						Action: "update",
						Backends: []server.PlannedClusterStorageBackend{{
							Name:    "fast",
							Action:  "update",
							Options: map[string]string{"fsType": "btrfs"},
						}},
					}},
				},
			},
			wantPart: "fsType",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := validateRefreshedConfigPlan("prod", tc.confirmed, tc.refreshed)
			if err == nil || !strings.Contains(err.Error(), tc.wantPart) {
				t.Fatalf("validateRefreshedConfigPlan = %v, want error containing %q", err, tc.wantPart)
			}
		})
	}
}
