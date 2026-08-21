package logic

import (
	"context"
	"fmt"
	"math"

	"ccg-chat/apps/social/rpc/internal/svc"
	"ccg-chat/apps/social/socialmodels"
	"ccg-chat/pkg/imcontract"
	"github.com/zeromicro/go-zero/core/logx"
)

func membershipState(group *socialmodels.Groups) (memberCount, memberVersion int64, err error) {
	if group.MemberCount > math.MaxInt64 || group.MemberVersion > math.MaxInt64 {
		return 0, 0, fmt.Errorf("group membership state exceeds int64")
	}
	return int64(group.MemberCount), int64(group.MemberVersion), nil
}

func publishMembershipEvent(ctx context.Context, svcCtx *svc.ServiceContext,
	groupID, userID, eventType string, memberVersion uint64) {
	if svcCtx == nil || svcCtx.MembershipProducer == nil {
		return
	}
	eventID := fmt.Sprintf("%s:%d:%s:%s", groupID, memberVersion, eventType, userID)
	event := &imcontract.MembershipEvent{
		EventID:       eventID,
		GroupID:       groupID,
		UserID:        userID,
		EventType:     eventType,
		MemberVersion: int64(memberVersion),
	}
	if err := svcCtx.MembershipProducer.PublishJSON(ctx, groupID, event); err != nil {
		logx.WithContext(ctx).Errorf("publish membership event failed: %v, event: %+v", err, event)
	}
}
