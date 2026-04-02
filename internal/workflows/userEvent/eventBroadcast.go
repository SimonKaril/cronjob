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
	"go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/workflow"
)

func (l *UserEventLogic) StartBroadcastUserOnlineWorkflow(ctx *svc.ServiceContext) error {
	checkInterval := ctx.Config.CronjobInterval.BroadcastUserOnlineInterval
	id := fmt.Sprintf("%s-%s", BroadcastUserOnlineWorkflowQueue, time.Now().Format("20060102150405"))
	options := client.ScheduleOptions{
		ID: id,
		Spec: client.ScheduleSpec{
			CronExpressions: []string{checkInterval},
		},
		Action: &client.ScheduleWorkflowAction{
			TaskQueue:                BroadcastUserOnlineWorkflowQueue,
			Workflow:                 l.BroadcastUserOnlineWorkflow,
			RetryPolicy:              temporal.DefaultRetryPolicy(),
			WorkflowExecutionTimeout: time.Minute * 30,
			WorkflowRunTimeout:       time.Minute * 20,
			WorkflowTaskTimeout:      time.Minute,
		},
	}
	err := l.Upsert(options, id)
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

	onlineCompanyIds = lo.Uniq(onlineCompanyIds)
	// 每个公司 开启一个子任务
	futures := make([]workflow.ChildWorkflowFuture, len(onlineCompanyIds))
	for index, companyId := range onlineCompanyIds {
		ctx = workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{
			WorkflowID:            fmt.Sprintf("%s-%d-%d", "broadcast_user_online_count_single_company", workflow.Now(ctx).UnixMilli(), companyId),
			TaskQueue:             BroadcastUserOnlineCountSingleCompanyWorkflowQueue,
			RetryPolicy:           temporal.DefaultRetryPolicy(),
			WorkflowIDReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE_FAILED_ONLY,
		})
		logger.Info("BroadcastUserOnline companyId", "companyId", companyId)
		futures[index] = workflow.ExecuteChildWorkflow(ctx, l.BroadcastUserOnlineCountSingleCompany, companyId)
	}

	// 等待子任务执行结束
	for _, f := range futures {
		if f == nil {
			continue
		}
		if err = f.Get(ctx, nil); err != nil {
			logger.Error("BroadcastUserOnlineCountSingleCompany failed: %v", err)
			continue
		}
	}

	logger.Info("BroadcastUserOnline end")
	return nil
}

func (l *UserEventLogic) BroadcastUserOnlineCountSingleCompany(ctx workflow.Context, companyId int64) error {
	logx.WithContext(l.ctx).Infof("BroadcastUserOnlineCountSingleCompany start")
	ctx = workflow.WithActivityOptions(ctx, temporal.DefaultActivityOptions())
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
		onlineCmpAndAgtRcvUserIdsMap = make(map[int64][]int64, len(onlineUserInfoList))
		onlineAgentMasterUserIds     = make([]int64, 0, len(onlineUserInfoList))
	)

	for userId, onlineUserInfo := range onlineUserInfoList {
		if onlineUserInfo.MasterId > 0 {
			userId = onlineUserInfo.MasterId
		}
		switch onlineUserInfo.UserType {
		case int32(users.UserType_UserTypeAgent):
			onlineCmpAndAgtRcvUserIdsMap[userId] = append(onlineCmpAndAgtRcvUserIdsMap[userId], onlineUserInfo.UserId)
			onlineAgentMasterUserIds = append(onlineAgentMasterUserIds, userId)
		case int32(users.UserType_UserTypeCompany):
			onlineCmpAndAgtRcvUserIdsMap[userId] = append(onlineCmpAndAgtRcvUserIdsMap[userId], onlineUserInfo.UserId)
		case int32(users.UserType_UserTypeMember):
			onlineAgentMasterUserIds = append(onlineAgentMasterUserIds, onlineUserInfo.AgentId)

		default:
			continue
		}
	}
	onlineAgentMasterUserIds = append(onlineAgentMasterUserIds, companyId)
	onlineAgentMasterUserIds = lo.Uniq(onlineAgentMasterUserIds)

	// 3 根据代理id查询下面代理Ids列表
	descendantIdMap := make(map[int64][]int64, 0)
	for _, agentId := range onlineAgentMasterUserIds {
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
	onlineCountSummary, err := l.calculateMemberOnlineCountSummary(l.ctx, companyId, onlineUserInfoList, descendantIdMap)
	if err != nil {
		logger.Error("calculateMemberOnlineCount error(%+v)", err)
		return err
	}
	logger.Info("BroadcastUserOnlineCountSingleCompany onlineCountSummary", "onlineCountSummary", onlineCountSummary)

	// 5 广播在线人数
	for userId, rcvUserIds := range onlineCmpAndAgtRcvUserIdsMap {
		bytes := getOnlineInfoToSend(rcvUserIds, userId, onlineCountSummary)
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

func (l *UserEventLogic) calculateMemberOnlineCountSummary(ctx context.Context, companyId int64, onlineUserInfoMap map[int64]*users.OnlineUserInfo, descendantIdMap map[int64][]int64) (*MemberOnlineCountSummary, error) {
	size := len(onlineUserInfoMap)
	if size == 0 {
		return nil, nil
	}

	var (
		cmpMemberTotalCount    int64 = 0
		cmpDirectlyMemberCount int64 = 0
		agtUserMemberCountMap        = make(map[int64]int64, size)
		plfCmpUserCountMap           = make(map[int64]map[int8]int64, size)
		plfAgtUserCountMap           = make(map[int64]map[int8]int64, size)
		pageCmpMemberCountMap        = make(map[int64]map[int8]int64, size)
		pageAgtMemberCountMap        = make(map[int64]map[int8]int64, size)
	)
	defer func() {
		agtUserMemberCountMap = nil
		plfCmpUserCountMap = nil
		plfAgtUserCountMap = nil
		pageCmpMemberCountMap = nil
		pageAgtMemberCountMap = nil
	}()

	for userId, onlineUserInfo := range onlineUserInfoMap {
		switch onlineUserInfo.UserType {
		case int32(users.UserType_UserTypeAgent):
			if _, ok := agtUserMemberCountMap[userId]; !ok {
				agtUserMemberCountMap[userId] = 0
			}
		case int32(users.UserType_UserTypeMember):
			cmpMemberTotalCount++
			if onlineUserInfo.AgentId == companyId {
				cmpDirectlyMemberCount++
			}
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

		totalOnlineCount[agentId] = int64ToStr(agtUserMemberCountMap[agentId])
		PCOnlineCount[agentId] = int64ToStr(plfAgtUserCountMap[agentId][int8(users.Platform_Web)])
		AndriodOnlineCount[agentId] = int64ToStr(plfAgtUserCountMap[agentId][int8(users.Platform_Android)])
		IOSOnlineCount[agentId] = int64ToStr(plfAgtUserCountMap[agentId][int8(users.Platform_IOS)])
		H5OnlineCount[agentId] = int64ToStr(plfAgtUserCountMap[agentId][int8(users.Platform_H5)])
		directlyMemberOnlineCount[agentId] = int64ToStr(agtUserMemberCountMap[agentId])
		descendantMemberOnlineCount[agentId] = int64ToStr(l.calculateLowerOnlineCount(agentId, agtUserMemberCountMap, descendantIdMap[agentId]))

		if _, ok := pageUserOnlineCount[agentId]; !ok {
			pageUserOnlineCount[agentId] = make(map[int8]string, 0)
		}
		for pageCode, count := range pageAgtMemberCountMap[agentId] {
			pageUserOnlineCount[agentId][int8(pageCode)] = int64ToStr(count)
		}
	}

	totalOnlineCount[companyId] = int64ToStr(cmpMemberTotalCount)
	PCOnlineCount[companyId] = int64ToStr(plfCmpUserCountMap[companyId][int8(users.Platform_Web)])
	AndriodOnlineCount[companyId] = int64ToStr(plfCmpUserCountMap[companyId][int8(users.Platform_Android)])
	IOSOnlineCount[companyId] = int64ToStr(plfCmpUserCountMap[companyId][int8(users.Platform_IOS)])
	H5OnlineCount[companyId] = int64ToStr(plfCmpUserCountMap[companyId][int8(users.Platform_H5)])
	directlyMemberOnlineCount[companyId] = int64ToStr(cmpDirectlyMemberCount)
	descendantMemberOnlineCount[companyId] = int64ToStr(l.calculateLowerOnlineCount(companyId, agtUserMemberCountMap, descendantIdMap[companyId]))
	if _, ok := pageUserOnlineCount[companyId]; !ok {
		pageUserOnlineCount[companyId] = make(map[int8]string, 0)
	}
	for pageCode, count := range pageCmpMemberCountMap[companyId] {
		pageUserOnlineCount[companyId][int8(pageCode)] = int64ToStr(count)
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
