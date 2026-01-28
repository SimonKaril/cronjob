package userEvent

import (
	"context"
	"fmt"
	"time"

	"git.168tzi.com/cash/common/protocol/users"
	"git.168tzi.com/cash/cronjob/internal/svc"
	"git.168tzi.com/cash/cronjob/internal/workflows/temporal"
	"github.com/samber/lo"
	"github.com/zeromicro/go-zero/core/logx"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *UserEventLogic) StartBroadcastUserOnlineWorkflow(ctx *svc.ServiceContext) error {
	checkInterval := ctx.Config.CronjobInterval.BroadcastUserOnlineInterval
	id := fmt.Sprintf("%s-%s", BroadcastUserOnlineWorkflowQueue, time.Now().Format("20060102150405"))
	options := client.StartWorkflowOptions{
		ID:           id,
		TaskQueue:    BroadcastUserOnlineWorkflowQueue,
		CronSchedule: checkInterval, // cron表达式
	}
	_, err := l.svcCtx.TemporalCli.ExecuteWorkflow(l.ctx, options, l.BroadcastUserOnlineWorkflow)
	if err != nil {
		logx.WithContext(l.ctx).Errorf("Unable to start StartBroadcastUserOnlineWorkflow err(%+v)", err)
	}

	return err
}

func (l *UserEventLogic) BroadcastUserOnlineWorkflow(ctx workflow.Context) error {
	logx.WithContext(l.ctx).Infof("BroadcastUserOnline start")
	var onlineCompanyIds []int64
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
	logger := workflow.GetLogger(ctx)

	err := workflow.ExecuteActivity(ctx, l.ListCompaniesActivity).Get(ctx, &onlineCompanyIds)
	if err != nil {
		logger.Error("ExecuteActivity ListCompanyElementInfoActivity error(%+v)", err)
		return err
	}
	logger.Info("BroadcastUserOnline onlineCompanyIds", "onlineCompanyIds", onlineCompanyIds)

	// 每个公司 开启一个子任务
	var futures []workflow.ChildWorkflowFuture
	for _, companyId := range onlineCompanyIds {
		logger.Info("BroadcastUserOnline companyId", "companyId", companyId)
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID: fmt.Sprintf("%s-single-company-%d-%d", BroadcastUserOnlineWorkflowQueue, time.Now().UnixMilli(), companyId),
		})

		future := workflow.ExecuteChildWorkflow(ctx, l.BroadcastUserOnlineCountSingleCompany, companyId)
		futures = append(futures, future)
	}

	// 等待子任务执行结束
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err = f.Get(ctx, nil); err != nil {
			logger.Error("BroadcastUserOnline failed: %v", err)
			return err
		}
	}

	return nil
}

func (l *UserEventLogic) BroadcastUserOnlineCountSingleCompany(ctx workflow.Context, companyId int64) error {
	logx.WithContext(l.ctx).Infof("BroadcastUserOnlineCountSingleCompany start")
	ctx = workflow.WithActivityOptions(ctx, l.BroadcastUserOnlineActivityOptions())
	logger := workflow.GetLogger(ctx)

	// 1 获取在线用户信息列表
	var onlineUserInfoList map[int64]*users.OnlineUserInfo
	err := workflow.ExecuteActivity(ctx, l.GetUserOnlineUserActivity, companyId).Get(ctx, &onlineUserInfoList)
	if err != nil {
		logger.Error("ExecuteActivity GetUserOnlineUserActivity error(%+v)", err)
		return err
	}
	logger.Info("BroadcastUserOnlineCountSingleCompany onlineUserInfoList", "onlineUserInfoList", onlineUserInfoList)

	// 2 根据公司id或者查询下面的会员数量和代理ids列表
	var (
		companyAndAgentUserIds = []int64{companyId}
		onlineAgentUserIds     = make([]int64, 0, len(onlineUserInfoList))
	)

	for userId, onlineUserInfo := range onlineUserInfoList {
		if onlineUserInfo.MasterId > 0 {
			userId = onlineUserInfo.MasterId
		}

		switch onlineUserInfo.UserType {
		case int32(users.UserType_UserTypeAgent):
			onlineAgentUserIds = append(onlineAgentUserIds, userId)
		case int32(users.UserType_UserTypeCompany):
			companyAndAgentUserIds = append(companyAndAgentUserIds, userId)
		case int32(users.UserType_UserTypeMember):
			onlineAgentUserIds = append(onlineAgentUserIds, onlineUserInfo.AgentId)
			companyAndAgentUserIds = append(companyAndAgentUserIds, onlineUserInfo.AgentId)
		default:
			continue
		}
	}
	onlineAgentUserIds = lo.Uniq(onlineAgentUserIds)
	companyAndAgentUserIds = append(companyAndAgentUserIds, onlineAgentUserIds...)
	companyAndAgentUserIds = lo.Uniq(companyAndAgentUserIds)

	var memberCountMap map[int64]int64
	err = workflow.ExecuteActivity(ctx, l.GetMemberCountActivity, companyAndAgentUserIds).Get(ctx, &memberCountMap)
	if err != nil {
		logger.Error("ExecuteActivity GetMemberCount error(%+v)", err)
		return err
	}
	logger.Info("BroadcastUserOnlineCountSingleCompany memberCountMap", "memberCountMap", memberCountMap, "userIds", companyAndAgentUserIds)

	// 3 根据代理id查询下面代理Ids列表
	descendantIdMap := make(map[int64][]int64, 0)
	for _, agentId := range onlineAgentUserIds {
		if agentId == 0 {
			continue
		}
		var descendantIds []int64
		err = workflow.ExecuteActivity(ctx, l.GetDescendantIdsActivity, agentId).Get(ctx, &descendantIds)
		if err != nil {
			logger.Error("ExecuteActivity GetDescendantIds error(%+v)", err)
			return err
		}
		descendantIdMap[agentId] = descendantIds
		logger.Info("BroadcastUserOnlineCountSingleCompany descendantIdMap", "descendantIdMap", descendantIdMap)
	}

	// 4 计算公司和代理下面会员在线人数
	onlineCountSummary, err := l.calculateMemberOnlineCountSummary(l.ctx, companyId, onlineUserInfoList, memberCountMap, descendantIdMap)
	if err != nil {
		logger.Error("calculateMemberOnlineCount error(%+v)", err)
		return err
	}
	logger.Info("BroadcastUserOnlineCountSingleCompany onlineCountSummary", "onlineCountSummary", onlineCountSummary)

	// 5 广播在线人数
	for _, userId := range companyAndAgentUserIds {
		receiverUserIds := []int64{userId}
		var subAccountIds []int64
		err := workflow.ExecuteActivity(ctx, l.GetSubAccountIdsActivity, userId).Get(ctx, &subAccountIds)
		if err != nil {
			logger.Error("ExecuteActivity GetSubAccountIdsActivity error(%+v)", err)
			return err
		}
		receiverUserIds = append(receiverUserIds, subAccountIds...)
		if len(receiverUserIds) == 0 {
			continue
		}

		bytes := getOnlineInfoToSend(receiverUserIds, userId, onlineCountSummary)
		if bytes == nil {
			continue
		}

		err = workflow.ExecuteActivity(ctx, l.PublishDataToMqActivity, bytes).Get(ctx, nil)
		if err != nil {
			logger.Error("ExecuteActivity PublishDataToMqActivity error(%+v)", err)
			return err
		}
	}
	return nil
}

func (l *UserEventLogic) calculateMemberOnlineCountSummary(ctx context.Context, companyId int64, onlineUserInfoMap map[int64]*users.OnlineUserInfo, memberCountMap map[int64]int64, descendantIdMap map[int64][]int64) (*MemberOnlineCountSummary, error) {
	size := len(onlineUserInfoMap)
	if size == 0 {
		return nil, nil
	}

	var (
		cmpUserMemberCountMap = make(map[int64]int64, size)
		agtUserMemberCountMap = make(map[int64]int64, size)
		plfCmpUserCountMap    = make(map[int64]map[int8]int64, size)
		plfAgtUserCountMap    = make(map[int64]map[int8]int64, size)
		pageCmpMemberCountMap = make(map[int64]map[int8]int64, size)
		pageAgtMemberCountMap = make(map[int64]map[int8]int64, size)
	)
	defer func() {
		cmpUserMemberCountMap = nil
		agtUserMemberCountMap = nil
		plfCmpUserCountMap = nil
		plfAgtUserCountMap = nil
		pageCmpMemberCountMap = nil
		pageAgtMemberCountMap = nil
	}()

	for userId, onlineUserInfo := range onlineUserInfoMap {
		switch onlineUserInfo.UserType {
		case int32(users.UserType_UserTypeCompany):
			if _, ok := cmpUserMemberCountMap[userId]; !ok {
				cmpUserMemberCountMap[userId] = 0
			}
		case int32(users.UserType_UserTypeAgent):
			if _, ok := agtUserMemberCountMap[userId]; !ok {
				agtUserMemberCountMap[userId] = 0
			}
		case int32(users.UserType_UserTypeMember):
			cmpUserMemberCountMap[companyId]++
			agtUserMemberCountMap[onlineUserInfo.AgentId]++
			if _, ok := plfCmpUserCountMap[companyId]; !ok {
				plfCmpUserCountMap[companyId] = make(map[int8]int64, 0)
			}
			if _, ok := plfAgtUserCountMap[onlineUserInfo.AgentId]; !ok {
				plfAgtUserCountMap[onlineUserInfo.AgentId] = make(map[int8]int64, 0)
			}
			if _, ok := pageCmpMemberCountMap[companyId]; !ok {
				pageCmpMemberCountMap[companyId] = make(map[int8]int64, 0)
			}
			if _, ok := pageAgtMemberCountMap[onlineUserInfo.AgentId]; !ok {
				pageAgtMemberCountMap[onlineUserInfo.AgentId] = make(map[int8]int64, 0)
			}
			plfCmpUserCountMap[companyId][int8(onlineUserInfo.PlatForm)]++
			plfAgtUserCountMap[onlineUserInfo.AgentId][int8(onlineUserInfo.PlatForm)]++
			pageCmpMemberCountMap[companyId][int8(onlineUserInfo.PageCode)]++
			pageAgtMemberCountMap[onlineUserInfo.AgentId][int8(onlineUserInfo.PageCode)]++
		default:
			logx.WithContext(ctx).Errorf("BroadcastUserOnlineCountSingleCompany unknown userType(%+v)", onlineUserInfo.UserType)
		}
	}

	var (
		totalOnlineCount            = make(map[int64]string, size)
		PCOnlineCount               = make(map[int64]string, size)
		AndriodOnlineCount          = make(map[int64]string, size)
		IOSOnlineCount              = make(map[int64]string, size)
		H5OnlineCount               = make(map[int64]string, size)
		directlyMemberOnlineCount   = make(map[int64]string, size)
		descendantMemberOnlineCount = make(map[int64]string, size)
		pageUserOnlineCount         = make(map[int64]map[int8]string, size)
	)

	for agentUserId, _ := range agtUserMemberCountMap {
		agentId := agentUserId
		if _, ok := onlineUserInfoMap[agentId]; !ok {
			continue
		}
		if onlineUserInfoMap[agentId].MasterId > 0 {
			agentId = onlineUserInfoMap[agentId].MasterId
		}

		totalOnlineCount[agentUserId] = fmt.Sprintf("%d/%d", agtUserMemberCountMap[agentId], memberCountMap[agentId])
		PCOnlineCount[agentUserId] = fmt.Sprintf("%d/%d", plfAgtUserCountMap[agentId][int8(users.Platform_Web)], memberCountMap[agentId])
		AndriodOnlineCount[agentUserId] = fmt.Sprintf("%d/%d", plfAgtUserCountMap[agentId][int8(users.Platform_Android)], memberCountMap[agentId])
		IOSOnlineCount[agentUserId] = fmt.Sprintf("%d/%d", plfAgtUserCountMap[agentId][int8(users.Platform_IOS)], memberCountMap[agentId])
		H5OnlineCount[agentUserId] = fmt.Sprintf("%d/%d", plfAgtUserCountMap[agentId][int8(users.Platform_H5)], memberCountMap[agentId])
		directlyMemberOnlineCount[agentUserId] = fmt.Sprintf("%d", agtUserMemberCountMap[agentId])
		descendantMemberOnlineCount[agentUserId] = fmt.Sprintf("%d", l.calculateLowerOnlineCount(agentId, agtUserMemberCountMap, descendantIdMap[agentId]))

		if _, ok := pageUserOnlineCount[agentUserId]; !ok {
			pageUserOnlineCount[agentUserId] = make(map[int8]string, 0)
		}
		for pageCode, count := range pageAgtMemberCountMap[agentId] {
			pageUserOnlineCount[agentUserId][int8(pageCode)] = fmt.Sprintf("%d/%d", count, memberCountMap[agentId])
		}
	}

	for companyUserId, _ := range cmpUserMemberCountMap {
		totalOnlineCount[companyUserId] = fmt.Sprintf("%d/%d", cmpUserMemberCountMap[companyId], memberCountMap[companyId])
		PCOnlineCount[companyUserId] = fmt.Sprintf("%d/%d", plfCmpUserCountMap[companyId][int8(users.Platform_Web)], memberCountMap[companyId])
		AndriodOnlineCount[companyUserId] = fmt.Sprintf("%d/%d", plfCmpUserCountMap[companyId][int8(users.Platform_Android)], memberCountMap[companyId])
		IOSOnlineCount[companyUserId] = fmt.Sprintf("%d/%d", plfCmpUserCountMap[companyId][int8(users.Platform_IOS)], memberCountMap[companyId])
		H5OnlineCount[companyUserId] = fmt.Sprintf("%d/%d", plfCmpUserCountMap[companyId][int8(users.Platform_H5)], memberCountMap[companyId])
		directlyMemberOnlineCount[companyUserId] = fmt.Sprintf("%d", agtUserMemberCountMap[companyId])
		descendantMemberOnlineCount[companyUserId] = fmt.Sprintf("%d", l.calculateLowerOnlineCount(companyId, agtUserMemberCountMap, descendantIdMap[companyId]))
		if _, ok := pageUserOnlineCount[companyUserId]; !ok {
			pageUserOnlineCount[companyUserId] = make(map[int8]string, 0)
		}
		for pageCode, count := range pageCmpMemberCountMap[companyId] {
			pageUserOnlineCount[companyUserId][int8(pageCode)] = fmt.Sprintf("%d/%d", count, memberCountMap[companyId])
		}
	}

	result := &MemberOnlineCountSummary{
		TotalOnlineCount:            totalOnlineCount,
		PCOnlineCount:               PCOnlineCount,
		AndriodOnlineCount:          AndriodOnlineCount,
		IOSOnlineCount:              IOSOnlineCount,
		H5OnlineCount:               H5OnlineCount,
		DirectlyMemberOnlineCount:   directlyMemberOnlineCount,
		DescendantMemberOnlineCount: descendantMemberOnlineCount,
	}
	result.fillPageUserOnlineCount(pageUserOnlineCount, agtUserMemberCountMap)
	return result, nil
}
