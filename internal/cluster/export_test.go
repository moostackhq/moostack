package cluster

import (
	"context"
	"time"
)

type UpgradeLockLeaseHandle = upgradeLockLease

func StartUpgradeLockLeaseForTest(parent context.Context, client UpgradeLockClient, kind string, ttl time.Duration) (context.Context, *UpgradeLockLeaseHandle, error) {
	return startUpgradeLockLease(parent, client, kind, ttl)
}
