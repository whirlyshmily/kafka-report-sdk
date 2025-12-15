package sdk

import (
	"encoding/json"
	"time"

	"github.com/IBM/sarama"
	"github.com/whirlyshmily/kafka-report-sdk/sdk/errors"
	"github.com/whirlyshmily/kafka-report-sdk/sdk/models"
)

// SDK 是数据上报SDK的主结构体
type SDK struct {
	producer sarama.AsyncProducer
	config   *KafkaConfig
}

// New 创建一个新的SDK实例
func New(config *KafkaConfig) (*SDK, error) {
	if config == nil {
		config = DefaultConfig()
	}

	// 验证必要配置
	if len(config.Brokers) == 0 {
		return nil, errors.NewConfigError("brokers cannot be empty")
	}

	if config.Topic == "" {
		return nil, errors.NewConfigError("topic cannot be empty")
	}

	// 创建Sarama配置
	saramaConfig := sarama.NewConfig()
	saramaConfig.ClientID = config.ClientID
	saramaConfig.Producer.MaxMessageBytes = 1024 * 1024 // 1MB
	saramaConfig.Producer.RequiredAcks = sarama.WaitForLocal
	saramaConfig.Producer.Compression = sarama.CompressionSnappy
	saramaConfig.Producer.Flush.Frequency = config.BatchTimeout
	saramaConfig.Producer.Flush.Messages = config.BatchSize
	saramaConfig.Producer.Retry.Max = config.MaxRetries
	saramaConfig.Producer.Retry.Backoff = config.RetryBackoff
	saramaConfig.Producer.Return.Successes = true

	// 设置认证信息
	if config.Username != "" && config.Password != "" {
		saramaConfig.Net.SASL.Enable = true
		saramaConfig.Net.SASL.User = config.Username
		saramaConfig.Net.SASL.Password = config.Password
		saramaConfig.Net.SASL.Mechanism = sarama.SASLTypePlaintext
	}

	// 创建异步生产者
	producer, err := sarama.NewAsyncProducer(config.Brokers, saramaConfig)
	if err != nil {
		return nil, errors.NewKafkaError(err.Error())
	}

	// 启动错误处理goroutine
	go func() {
		for err := range producer.Errors() {
			// 这里可以添加日志记录
			_ = err // 暂时忽略，实际项目中应该记录日志
		}
	}()

	return &SDK{
		producer: producer,
		config:   config,
	}, nil
}

// ReportEvent 上报普通事件数据
func (s *SDK) ReportEvent(data *models.EventData) error {
	// 验证必要字段
	if data == nil {
		return errors.NewValidationError("event data cannot be nil")
	}

	if data.Event == "" {
		return errors.NewValidationError("event name cannot be empty")
	}

	if data.ProjectId == "" {
		return errors.NewValidationError("projectId cannot be empty")
	}

	if data.ProjectName == "" {
		return errors.NewValidationError("projectName cannot be empty")
	}

	userId := data.UserId
	if userId == "" {
		userId = data.AnonymousId
	}
	if userId == "" {
		return errors.NewValidationError("userId and anonymousId cannot both be empty")
	}

	// 如果没有设置时间戳，使用当前时间
	if data.Timestamp == "" {
		data.Timestamp = time.Now().Format(time.DateTime)
	}

	// 如果没有设置SessionId，生成一个简单的会话ID（实际项目中应该使用更可靠的生成方式）
	if data.SessionId == "" {
		data.SessionId = time.Now().Format("20060102150405") + "-" + userId
	}

	// 序列化数据为JSON
	jsonData, err := json.Marshal(data)
	if err != nil {
		return errors.NewMarshalError(err.Error())
	}

	// 创建Kafka消息
	message := &sarama.ProducerMessage{
		Topic: s.config.Topic,
		Key:   sarama.StringEncoder(userId),
		Value: sarama.ByteEncoder(jsonData),
	}

	// 发送消息到Kafka（异步）
	s.producer.Input() <- message

	return nil
}

// ReportUserRelation 上报用户关联数据
func (s *SDK) ReportUserRelation(data *models.UserRelationData) error {
	// 验证必要字段
	if data == nil {
		return errors.NewValidationError("user relation data cannot be nil")
	}

	if data.UserId == "" && data.AnonymousId == "" {
		return errors.NewValidationError("userId and anonymousId cannot both be empty")
	}

	// 序列化数据为JSON
	jsonData, err := json.Marshal(data)
	if err != nil {
		return errors.NewMarshalError(err.Error())
	}

	// 如果没有设置时间戳，使用当前时间
	if data.Timestamp == "" {
		data.Timestamp = time.Now().Format(time.DateTime)
	}
	// 如果没有设置SessionId，生成一个简单的会话ID（实际项目中应该使用更可靠的生成方式）
	if data.SessionId == "" {
		data.SessionId = time.Now().Format("20060102150405") + "-" + data.UserId
	}

	// 创建Kafka消息
	message := &sarama.ProducerMessage{
		Topic: s.config.Topic,
		Key:   sarama.StringEncoder(data.UserId),
		Value: sarama.ByteEncoder(jsonData),
	}

	// 发送消息到Kafka（异步）
	s.producer.Input() <- message

	return nil
}

// Close 关闭SDK资源
func (s *SDK) Close() error {
	if s.producer != nil {
		return s.producer.Close()
	}
	return nil
}
