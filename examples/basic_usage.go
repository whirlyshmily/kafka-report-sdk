package main

import (
	"fmt"
	"time"

	"github.com/whirlyshmily/kafka-report-sdk/sdk"
	"github.com/whirlyshmily/kafka-report-sdk/sdk/models"
)

func main() {
	// 创建Kafka配置
	config := &sdk.KafkaConfig{
		Brokers:      []string{"localhost:9092"},
		Topic:        "data_report",
		ClientID:     "my-application",
		MaxRetries:   3,
		RetryBackoff: 100 * time.Millisecond,
		BatchSize:    16384,
		BatchTimeout: 500 * time.Millisecond,
	}

	// 初始化SDK
	kafkaSDK, err := sdk.New(config)
	if err != nil {
		fmt.Printf("Failed to initialize SDK: %v\n", err)
		return
	}
	defer kafkaSDK.Close()

	fmt.Println("Kafka SDK initialized successfully")

	// 示例1: 上报普通事件数据
	eventData := &models.EventData{
		Event:       "user_login",
		ProjectId:   "project-123",
		ProjectName: "My Application",
		ModulePath:  "auth/login",
		Timestamp:   time.Now().Format(time.DateTime),
		UserId:      "user-456",
		SessionId:   "session-789",
		AnonymousId: "anon-012",
		IsLogin:     true,
		Ip:          "192.168.1.100",
		Page:        "/login",
		DeviceType:  "desktop",
		OsVersion:   "Windows 10",
		AppVersion:  "v1.0.0",
		CustomData: map[string]interface{}{
			"source":   "web",
			"duration": 1234,
			"success":  true,
		},
	}

	err = kafkaSDK.ReportEvent(eventData)
	if err != nil {
		fmt.Printf("Failed to report event: %v\n", err)
	} else {
		fmt.Println("Event reported successfully")
	}

	// 示例2: 上报用户关联数据
	userRelationData := &models.UserRelationData{
		UserId:      "user-456",
		AnonymousId: "anon-012",
	}

	err = kafkaSDK.ReportUserRelation(userRelationData)
	if err != nil {
		fmt.Printf("Failed to report user relation: %v\n", err)
	} else {
		fmt.Println("User relation reported successfully")
	}

	// 示例3: 上报没有设置时间戳的事件（SDK会自动设置当前时间）
	eventData2 := &models.EventData{
		Event:       "page_view",
		ProjectId:   "project-123",
		ProjectName: "My Application",
		ModulePath:  "home/index",
		UserId:      "user-456",
		AnonymousId: "anon-012",
		IsLogin:     true,
		Ip:          "192.168.1.100",
		Page:        "/home",
		DeviceType:  "desktop",
		OsVersion:   "Windows 10",
		AppVersion:  "v1.0.0",
	}

	err = kafkaSDK.ReportEvent(eventData2)
	if err != nil {
		fmt.Printf("Failed to report event without timestamp: %v\n", err)
	} else {
		fmt.Println("Event without timestamp reported successfully")
	}

	fmt.Println("All examples completed")
}
