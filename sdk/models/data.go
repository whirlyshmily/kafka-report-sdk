package models

// EventData 定义普通数据上报的结构
type EventData struct {
	// Event 事件名称
	Event string `json:"event"`
	// ProjectId 项目ID
	ProjectId string `json:"projectId"`
	// ProjectName 项目名称
	ProjectName string `json:"projectName"`
	// ModulePath 模块路径
	ModulePath string `json:"modulePath"`
	// Timestamp 事件时间戳
	Timestamp string `json:"timestamp"`
	// UserId 用户ID
	UserId string `json:"userId"`
	// SessionId 会话ID
	SessionId string `json:"sessionId"`
	// AnonymousId 匿名ID
	AnonymousId string `json:"anonymousId"`
	// IsLogin 用户是否登录
	IsLogin bool `json:"isLogin"`
	// Ip 用户IP地址
	Ip string `json:"ip"`
	// Page 当前页面
	Page string `json:"page"`
	// DeviceType 设备类型
	DeviceType string `json:"deviceType"`
	// OsVersion 操作系统版本
	OsVersion string `json:"osVersion"`
	// AppVersion 应用版本
	AppVersion string `json:"appVersion"`
	// CustomData 自定义数据
	CustomData map[string]interface{} `json:"customData"`
}

// UserRelationData 定义用户关联上报的结构
type UserRelationData struct {
	// UserId 用户ID
	UserId string `json:"userId"`
	// AnonymousId 匿名ID
	AnonymousId string `json:"anonymousId"`
	// Timestamp 事件时间戳
	Timestamp string `json:"timestamp"`
	// SessionId 会话ID
	SessionId string `json:"sessionId"`
}
