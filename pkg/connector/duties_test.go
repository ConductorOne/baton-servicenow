package connector

import (
	"context"
	"testing"

	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/duty"
	"github.com/conductorone/baton-sdk/pkg/duty/dutytest"
	"github.com/conductorone/baton-sdk/pkg/pagination"
	"github.com/stretchr/testify/require"
)

func roleEntitlements(t *testing.T, name string) []*v2.Entitlement {
	t.Helper()
	res := &v2.Resource{
		Id:          &v2.ResourceId{ResourceType: resourceTypeRole.Id, Resource: "sys-id-" + name},
		DisplayName: name,
	}
	o := &roleResourceType{resourceType: resourceTypeRole}
	ents, _, _, err := o.Entitlements(context.Background(), res, &pagination.Token{})
	require.NoError(t, err)
	return ents
}

func dutiesOf(t *testing.T, e *v2.Entitlement) []*v2.DutyMapping {
	t.Helper()
	var found []*v2.DutyMappingsAnnotation
	for _, a := range e.GetAnnotations() {
		if a.MessageIs(&v2.DutyMappingsAnnotation{}) {
			ann := &v2.DutyMappingsAnnotation{}
			require.NoError(t, a.UnmarshalTo(ann))
			found = append(found, ann)
		}
	}
	require.LessOrEqual(t, len(found), 1)
	if len(found) == 0 {
		return nil
	}
	return found[0].GetMappings()
}

func TestRoleDutyMappingTable(t *testing.T) {
	for name, maps := range roleDutyMappings {
		require.NotEmpty(t, maps)
		require.LessOrEqual(t, len(maps), 16)
		seen := map[string]bool{}
		for _, m := range maps {
			require.False(t, seen[m.Duty], "duplicate duty %s on %s", m.Duty, name)
			seen[m.Duty] = true
		}
		ann := &v2.DutyMappingsAnnotation{}
		ann.SetMappings(dutyMappingsForRole(name))
		require.NoError(t, duty.Validate(ann), name)
	}
}

func TestRoleEntitlements_MappedRoles(t *testing.T) {
	for name, maps := range roleDutyMappings {
		ents := roleEntitlements(t, name)
		require.Len(t, ents, 1)
		e := ents[0]
		dutytest.AssertEntitlement(t, e)
		// Entitlement identity is unchanged by the annotation.
		require.Equal(t, "role:sys-id-"+name+":member", e.GetId())
		require.Equal(t, "member", e.GetSlug())
		require.Equal(t, name+" Role member", e.GetDisplayName())
		require.Equal(t, "Access to "+name+" role in ServiceNow", e.GetDescription())

		ms := dutiesOf(t, e)
		require.Len(t, ms, len(maps))
		for i, m := range maps {
			require.Equal(t, m.Duty, ms[i].GetDutyId())
			want := v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_EXACT
			if m.Inclusive {
				want = v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_INCLUSIVE
			}
			require.Equal(t, want, ms[i].GetPrecision())
			require.Equal(t, m.Description, ms[i].GetDescription())
		}
	}
}

func TestRoleEntitlements_UnmappedRolesCarryNoDuties(t *testing.T) {
	// Not in the table, custom, and wrong-case names carry no annotation.
	for _, name := range []string{"itil_admin", "impersonator", "My Custom Role", "Admin", "ADMIN"} {
		for _, e := range roleEntitlements(t, name) {
			require.Nil(t, dutiesOf(t, e), name)
			require.Equal(t, "role:sys-id-"+name+":member", e.GetId())
		}
	}
}

func TestRoleEntitlements_SpecificMappings(t *testing.T) {
	exact := v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_EXACT
	incl := v2.DutyMappingPrecision_DUTY_MAPPING_PRECISION_INCLUSIVE

	ms := dutiesOf(t, roleEntitlements(t, "admin")[0])
	byID := map[string]*v2.DutyMapping{}
	for _, m := range ms {
		byID[m.GetDutyId()] = m
	}
	require.Equal(t, exact, byID["admin_role.assign"].GetPrecision())
	require.Equal(t, incl, byID["user_account.create"].GetPrecision())
	require.NotContains(t, byID, "security_policy.change")

	ms = dutiesOf(t, roleEntitlements(t, "security_admin")[0])
	require.Equal(t, "security_policy.change", ms[0].GetDutyId())
	require.Equal(t, exact, ms[0].GetPrecision())
	require.NotEmpty(t, ms[0].GetDescription())

	ms = dutiesOf(t, roleEntitlements(t, "approval_admin")[0])
	require.Len(t, ms, 2)
	require.Empty(t, ms[0].GetDescription(), "unconditional")
}
