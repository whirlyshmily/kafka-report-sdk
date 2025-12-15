package sdk

import (
	"time"
)

// KafkaConfig 定义Kafka客户端配置
type KafkaConfig struct {
	// Brokers Kafka集群地址列表
	Brokers []string
	// Topic 数据上报的Kafka主题
	Topic string
	// ClientID 客户端ID
	ClientID string
	// Username Kafka认证用户名（可选）
	Username string
	// Password Kafka认证密码（可选）
	Password string
	// MaxRetries 发送失败最大重试次数
	MaxRetries int
	// RetryBackoff 重试间隔时间
	RetryBackoff time.Duration
	// BatchSize 批量发送大小
	BatchSize int
	// BatchTimeout 批量发送超时时间
	BatchTimeout time.Duration
}

// DefaultConfig 返回默认的Kafka配置
func DefaultConfig() *KafkaConfig {
	return &KafkaConfig{
		Brokers:      []string{"localhost:9092"},
		Topic:        "data_report",
		ClientID:     "kafka-report-sdk",
		MaxRetries:   3,
		RetryBackoff: 100 * time.Millisecond,
		BatchSize:    256,
		BatchTimeout: 500 * time.Millisecond,
	}
}
