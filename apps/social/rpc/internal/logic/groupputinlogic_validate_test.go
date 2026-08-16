package logic

import (
	"testing"

	"easy-chat/ccg-chat/pkg/constants"
)

func TestDecideGroupPutinAutoPass(t *testing.T) {
	tests := []struct {
		name          string
		isVerify      bool
		joinSource    constants.GroupJoinSource
		inviterUid    string
		inviterRole   constants.GroupRoleLevel
		wantAutoPass  bool
		wantHandlerId string
	}{
		{"无需审批群直接通过", false, constants.PutInGroupJoinSource, "", 0, true, ""},
		{"无需审批群邀请同样直接通过", false, constants.InviteGroupJoinSource, "u9", 0, true, ""},
		{"需审批群主动申请进入审批", true, constants.PutInGroupJoinSource, "", 0, false, ""},
		{"需审批群申请来源忽略邀请人", true, constants.PutInGroupJoinSource, "u9", constants.CreatorGroupRoleLevel, false, ""},
		{"需审批群无邀请人进入审批", true, constants.InviteGroupJoinSource, "", 0, false, ""},
		{"群主邀请免审批", true, constants.InviteGroupJoinSource, "u9", constants.CreatorGroupRoleLevel, true, "u9"},
		{"管理员邀请免审批", true, constants.InviteGroupJoinSource, "u9", constants.ManagerGroupRoleLevel, true, "u9"},
		{"普通成员邀请需审批", true, constants.InviteGroupJoinSource, "u9", constants.AtLargeGroupRoleLevel, false, ""},
		{"邀请人不在群内需审批", true, constants.InviteGroupJoinSource, "u9", 0, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			autoPass, handleUserId := decideGroupPutinAutoPass(tt.isVerify, tt.joinSource, tt.inviterUid, tt.inviterRole)
			if autoPass != tt.wantAutoPass || handleUserId != tt.wantHandlerId {
				t.Fatalf("decideGroupPutinAutoPass(%v, %v, %q, %v) = (%v, %q), want (%v, %q)",
					tt.isVerify, tt.joinSource, tt.inviterUid, tt.inviterRole,
					autoPass, handleUserId, tt.wantAutoPass, tt.wantHandlerId)
			}
		})
	}
}
