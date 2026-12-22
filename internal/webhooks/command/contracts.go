package command

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/nagare/internal/webhooks/domain"
)

func readContractedModules(ctx context.Context, contracts domain.Contracts) ([]string, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return nil, err
	}
	modules, ok := contracts.ListModules(tenant.ID)
	if !ok {
		return nil, domain.ErrTenantNotInRegistry
	}
	return modules, nil
}
