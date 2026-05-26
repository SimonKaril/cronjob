package userEvent

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"git.168tzi.com/cash/common/constant"
	"git.168tzi.com/cash/common/mq/mqMsg"
	"git.168tzi.com/cash/common/plugin/mq/broker"
	"git.168tzi.com/cash/common/protocol/app"
	"git.168tzi.com/cash/common/protocol/users"
	"github.com/google/uuid"
)

type MemberOnlineCountSummary struct {
	TotalOnlineCount               map[int64]string
	PCOnlineCount                  map[int64]string
	AndriodOnlineCount             map[int64]string
	IOSOnlineCount                 map[int64]string
	H5OnlineCount                  map[int64]string
	DirectlyMemberOnlineCount      map[int64]string
	DescendantMemberOnlineCount    map[int64]string
	GameLobbyOnlineCount           map[int64]string
	PromotionOnlineCount           map[int64]string
	AgencyCollaborationOnlineCount map[int64]string
	AppDownloadOnlineCount         map[int64]string
}

func (l *UserEventLogic) calculateLowerOnlineCount(userId int64, agtUserMemberCountMap map[int64]int64, descendantIds []int64) int64 {
	descendantCount := int64(0)
	for _, descendantId := range descendantIds {
		if descendantId == userId {
			continue
		}
		descendantCount += agtUserMemberCountMap[descendantId]
	}
	return descendantCount
}

func (m *MemberOnlineCountSummary) fillPageUserOnlineCount(pageUserOnlineCount map[int64]map[int8]string, agtUserMemberCountMap map[int64]int64) {
	if m.GameLobbyOnlineCount == nil {
		m.GameLobbyOnlineCount = make(map[int64]string, 0)
	}
	if m.PromotionOnlineCount == nil {
		m.PromotionOnlineCount = make(map[int64]string, 0)
	}
	if m.AgencyCollaborationOnlineCount == nil {
		m.AgencyCollaborationOnlineCount = make(map[int64]string, 0)
	}
	if m.AppDownloadOnlineCount == nil {
		m.AppDownloadOnlineCount = make(map[int64]string, 0)
	}

	for userId, pageUserOnlineCount := range pageUserOnlineCount {
		m.fillOnlineCount(userId, constant.PageGameLobby, pageUserOnlineCount, agtUserMemberCountMap[userId])
		m.fillOnlineCount(userId, constant.PagePromotion, pageUserOnlineCount, agtUserMemberCountMap[userId])
		m.fillOnlineCount(userId, constant.PageAgencyCollaboration, pageUserOnlineCount, agtUserMemberCountMap[userId])
		m.fillOnlineCount(userId, constant.PageDownload, pageUserOnlineCount, agtUserMemberCountMap[userId])
	}

}

func (m *MemberOnlineCountSummary) fillOnlineCount(userId int64, activePage string, pageUserOnlineCount map[int8]string, total int64) {
	defaultCount := "0"

	pageCode := constant.PageCodeMap[activePage]

	switch activePage {
	case constant.PageGameLobby:
		if _, ok := pageUserOnlineCount[pageCode]; ok {
			m.GameLobbyOnlineCount[userId] = pageUserOnlineCount[pageCode]
		} else {
			m.GameLobbyOnlineCount[userId] = defaultCount
		}
	case constant.PagePromotion:
		if _, ok := pageUserOnlineCount[pageCode]; ok {
			m.PromotionOnlineCount[userId] = pageUserOnlineCount[pageCode]
		} else {
			m.PromotionOnlineCount[userId] = defaultCount
		}
	case constant.PageAgencyCollaboration:
		if _, ok := pageUserOnlineCount[pageCode]; ok {
			m.AgencyCollaborationOnlineCount[userId] = pageUserOnlineCount[pageCode]
		} else {
			m.AgencyCollaborationOnlineCount[userId] = defaultCount
		}
	case constant.PageDownload:
		if _, ok := pageUserOnlineCount[pageCode]; ok {
			m.AppDownloadOnlineCount[userId] = pageUserOnlineCount[pageCode]
		} else {
			m.AppDownloadOnlineCount[userId] = defaultCount
		}
	default:
		m.GameLobbyOnlineCount[userId] = defaultCount
		m.PromotionOnlineCount[userId] = defaultCount
		m.AgencyCollaborationOnlineCount[userId] = defaultCount
		m.AppDownloadOnlineCount[userId] = defaultCount
	}
}

func PublishDataToMq(kafka broker.Broker, bytes []byte, userId int64) error {
	err := kafka.Publish(mqMsg.TopicWsSend, &broker.Message{
		Header: map[string]string{"header": "onlineMemberCount", "shardKey": strconv.FormatInt(userId, 10)},
		Body:   bytes,
	})
	return err
}

func getOnlineInfoToSend(receivers []int64, userId int64, memberOnlineCountSummary *MemberOnlineCountSummary) []byte {
	if memberOnlineCountSummary == nil {
		return nil
	}

	data := struct {
		TotalOnlineCount               string `json:"total"`
		PCOnlineCount                  string `json:"PC"`
		AndriodOnlineCount             string `json:"Andriod"`
		IOSOnlineCount                 string `json:"IOS"`
		H5OnlineCount                  string `json:"H5"`
		GameLobbyOnlineCount           string `json:"game_lobby"`
		PromotionOnlineCount           string `json:"promotion"`
		AgencyCollaborationOnlineCount string `json:"agency_collaboration"`
		AppDownloadOnlineCount         string `json:"app_download"`
		DirectlyMemberOnlineCount      string `json:"directly_member"`
		DescendantMemberOnlineCount    string `json:"descendant_member"`
	}{
		TotalOnlineCount:               memberOnlineCountSummary.TotalOnlineCount[userId],
		PCOnlineCount:                  memberOnlineCountSummary.PCOnlineCount[userId],
		AndriodOnlineCount:             memberOnlineCountSummary.AndriodOnlineCount[userId],
		IOSOnlineCount:                 memberOnlineCountSummary.IOSOnlineCount[userId],
		H5OnlineCount:                  memberOnlineCountSummary.H5OnlineCount[userId],
		DirectlyMemberOnlineCount:      memberOnlineCountSummary.DirectlyMemberOnlineCount[userId],
		DescendantMemberOnlineCount:    memberOnlineCountSummary.DescendantMemberOnlineCount[userId],
		GameLobbyOnlineCount:           memberOnlineCountSummary.GameLobbyOnlineCount[userId],
		PromotionOnlineCount:           memberOnlineCountSummary.PromotionOnlineCount[userId],
		AgencyCollaborationOnlineCount: memberOnlineCountSummary.AgencyCollaborationOnlineCount[userId],
		AppDownloadOnlineCount:         memberOnlineCountSummary.AppDownloadOnlineCount[userId],
	}
	bytes, _ := json.Marshal(data)
	msg := &mqMsg.WsMessage{
		To:        receivers,                 //userid 列表，为空表示所有用户
		SendTime:  time.Now().UnixMilli(),    // 发送时间
		Cmd:       app.WsMemberOnlineSummary, // 命令  kafka 发送公告消息为 "WsMemberOnlineSummary"
		Data:      string(bytes),             // offline 消息为四元组  其他 透传
		MessageId: uuid.New().String(),
		PlatForm:  int64(users.Platform_PfAdmin),
	}
	bytes, _ = json.Marshal(msg)
	return bytes
}

func int64ToStr(value int64) string {
	return fmt.Sprintf("%d", value)
}
