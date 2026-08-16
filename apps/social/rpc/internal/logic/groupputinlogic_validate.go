package logic

import "easy-chat/ccg-chat/pkg/constants"

// decideGroupPutinAutoPass 判断入群申请是否免审批：无需审批的群直接通过；
// 需审批的群仅当被群主/管理员邀请时自动通过，并把处理人记为邀请人。
// inviterRole 为邀请人在群内的角色，邀请人未入群时传 0。
func decideGroupPutinAutoPass(isVerify bool, joinSource constants.GroupJoinSource,
	inviterUid string, inviterRole constants.GroupRoleLevel) (autoPass bool, handleUserId string) {
	if !isVerify {
		return true, ""
	}
	if joinSource == constants.PutInGroupJoinSource || inviterUid == "" {
		return false, ""
	}
	if inviterRole == constants.CreatorGroupRoleLevel || inviterRole == constants.ManagerGroupRoleLevel {
		return true, inviterUid
	}
	return false, ""
}
