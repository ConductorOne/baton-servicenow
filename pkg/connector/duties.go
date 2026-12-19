package connector

import (
	v2 "github.com/conductorone/baton-sdk/pb/c1/connector/v2"
	"github.com/conductorone/baton-sdk/pkg/duty"
)

// Separation-of-duties IDs, as spelled in the SoD launch duties list.
const (
	dutyUserAccountCreate     = "user_account.create"
	dutyGroupMembershipChange = "group_membership.change"
	dutyUserAccessAssign      = "user_access.assign"
	dutyAdminRoleAssign       = "admin_role.assign"
	dutySecurityPolicyChange  = "security_policy.change"
	dutyAccessRequestApprove  = "access_request.approve"
	dutyAuditLogConfigure     = "audit_log.configure"
	dutyApprovalWorkflowEdit  = "approval_workflow.change"
	dutySystemChangeCreate    = "system_change.create"
	dutySystemChangeApprove   = "system_change.approve"
	dutySystemChangeDeploy    = "system_change.deploy"
)

// Duties are mapped for base-system roles only, identified by the role name
// (sys_user_role.name) that the connector already syncs as the role resource
// display name. Matching is case-sensitive, as ServiceNow stores names.
//
// Not mapped: custom roles (their contained roles and ACLs are not read),
// roles whose effect depends on data the connector does not read, and
// duties outside the launch list. Approval duties are conditional because
// approvers are chosen by routing rules that are not read.
//
// admin holds every duty except security_policy.change (which needs
// security_admin); the SDK has no full-access marker, so it is given the
// duties named for it plus those mapped for the other roles.

// roleDutyMapping maps a duty onto a ServiceNow role name.
type roleDutyMapping struct {
	Duty      string
	Inclusive bool
	// Description optionally states a condition on the duty; empty for none.
	Description string
}

const (
	condRoutedApprovals = "Applies only to approvals routed to this user or their groups; approval routing is not read."
	condAssignedChanges = "Applies only to changes or tasks assigned to this user."
)

var roleDutyMappings = map[string][]roleDutyMapping{
	"admin": {
		{dutyAdminRoleAssign, false, ""},
		{dutyUserAccessAssign, true, ""},
		{dutyUserAccountCreate, true, ""},
		{dutyGroupMembershipChange, true, ""},
		{dutyAuditLogConfigure, true, ""},
		{dutyApprovalWorkflowEdit, true, ""},
		{dutySystemChangeCreate, true, ""},
		{dutySystemChangeDeploy, true, "Applies only when the instance is a production instance."},
		{dutySystemChangeApprove, true, condRoutedApprovals},
		{dutyAccessRequestApprove, true, condRoutedApprovals},
	},
	"security_admin": {
		{dutySecurityPolicyChange, false, "Applies only after the user elevates to this role for the session; elevation is not read."},
		{dutyAdminRoleAssign, true, "Applies only together with the admin role, after elevation."},
	},
	"user_admin": {
		{dutyUserAccountCreate, false, ""},
		{dutyGroupMembershipChange, false, "Applies only to groups that do not hold the admin role."},
		{dutyUserAccessAssign, true, "Applies only to roles other than admin, and roles restricted to other assigners need that role."},
	},
	"role_delegator": {
		{dutyUserAccessAssign, false, "Applies only to delegable roles in groups the user manages."},
	},
	"itil": {
		{dutySystemChangeCreate, true, ""},
		{dutySystemChangeDeploy, true, condAssignedChanges},
		{dutySystemChangeApprove, true, condRoutedApprovals},
	},
	"sn_change_write": {
		{dutySystemChangeCreate, false, ""},
		{dutySystemChangeDeploy, true, condAssignedChanges},
	},
	"sn_change_admin": {
		{dutyApprovalWorkflowEdit, true, ""},
		{dutySystemChangeCreate, true, ""},
	},
	"change_manager": {
		{dutyApprovalWorkflowEdit, false, ""},
		{dutySystemChangeApprove, true, "Applies only when change approvals are routed to this role or its groups; approval routing is not read."},
	},
	"approver_user": {
		{dutySystemChangeApprove, false, condRoutedApprovals},
		{dutyAccessRequestApprove, false, condRoutedApprovals},
	},
	"approval_admin": {
		{dutySystemChangeApprove, true, ""},
		{dutyAccessRequestApprove, true, ""},
	},
	"sn_cicd.sys_ci_automation": {
		{dutySystemChangeDeploy, false, "Applies only when the instance is a production instance."},
	},
}

// dutyMappingsForRole returns the duty mappings for a role name, in table
// order, or nil when the role carries none.
func dutyMappingsForRole(roleName string) []*v2.DutyMapping {
	var rv []*v2.DutyMapping
	for _, m := range roleDutyMappings[roleName] {
		var desc []string
		if m.Description != "" {
			desc = []string{m.Description}
		}
		if m.Inclusive {
			rv = append(rv, duty.Inclusive(m.Duty, desc...))
		} else {
			rv = append(rv, duty.Exact(m.Duty, desc...))
		}
	}
	return rv
}
