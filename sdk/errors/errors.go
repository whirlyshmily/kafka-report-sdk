package errors

import "fmt"

// ErrorType 定义错误类型
type ErrorType string

const (
	// ConfigError 配置错误
	ConfigError ErrorType = "ConfigError"
	// KafkaError Kafka相关错误
	KafkaError ErrorType = "KafkaError"
	// ValidationError 数据验证错误
	ValidationError ErrorType = "ValidationError"
	// MarshalError 数据序列化错误
	MarshalError ErrorType = "MarshalError"
)

// SDKError 定义SDK自定义错误
type SDKError struct {
	Type    ErrorType
	Message string
}

// Error 实现error接口
func (e *SDKError) Error() string {
	return fmt.Sprintf("%s: %s", e.Type, e.Message)
}

// NewConfigError 创建配置错误
func NewConfigError(message string) *SDKError {
	return &SDKError{
		Type:    ConfigError,
		Message: message,
	}
}

// NewKafkaError 创建Kafka错误
func NewKafkaError(message string) *SDKError {
	return &SDKError{
		Type:    KafkaError,
		Message: message,
	}
}

// NewValidationError 创建数据验证错误
func NewValidationError(message string) *SDKError {
	return &SDKError{
		Type:    ValidationError,
		Message: message,
	}
}

// NewMarshalError 创建数据序列化错误
func NewMarshalError(message string) *SDKError {
	return &SDKError{
		Type:    MarshalError,
		Message: message,
	}
}
