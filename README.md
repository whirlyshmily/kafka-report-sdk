# Kafka 数据上报 SDK

这是一个用于将数据上报到 Kafka 的 Go 语言 SDK，提供了简单易用的 API 接口，支持普通事件数据上报和用户关联数据上报功能。

## 功能特性

- **灵活的配置**：支持自定义 Kafka 连接参数
- **普通事件上报**：支持上报包含丰富上下文信息的事件数据
- **用户关联上报**：支持上报用户 ID 和匿名 ID 的关联关系
- **错误处理**：完善的错误类型和错误处理机制
- **异步发送**：使用 Kafka 异步生产者提高性能
- **批量发送**：支持批量发送优化网络传输

## 安装

使用 `go get` 命令安装 SDK：

```bash
go get github.com/whirlyshmily/kafka-report-sdk
```

## 快速开始

### 1. 初始化 SDK

```go
import (
    "github.com/whirlyshmily/kafka-report-sdk/sdk"
    "time"
)

// 创建 Kafka 配置
config := &sdk.KafkaConfig{
    Brokers:      []string{"localhost:9092"}, // Kafka 集群地址
    Topic:        "data_report",             // 数据上报的主题
    ClientID:     "my-application",          // 客户端 ID
    MaxRetries:   3,                          // 发送失败重试次数
    RetryBackoff: 100 * time.Millisecond,     // 重试间隔
    BatchSize:    256,                        // 批量发送大小
    BatchTimeout: 500 * time.Millisecond,     // 批量发送超时
}

// 初始化 SDK
kafkaSDK, err := sdk.New(config)
if err != nil {
    // 处理错误
}
defer kafkaSDK.Close()
```

### 2. 上报普通事件数据

```go
import "github.com/whirlyshmily/kafka-report-sdk/sdk/models"

// 创建事件数据
eventData := &models.EventData{
    Event:        "user_login",         // 事件名称
    ProjectId:    "project-123",        // 项目 ID
    ProjectName:  "My Application",     // 项目名称
    ModulePath:   "auth/login",         // 模块路径
    Timestamp:    time.Now(),            // 事件时间戳
    UserId:       "user-456",           // 用户 ID
    SessionId:    "session-789",        // 会话 ID
    AnonymousId:  "anon-012",           // 匿名 ID
    IsLogin:      true,                  // 是否已登录
    Ip:           "192.168.1.100",      // 用户 IP
    Page:         "/login",             // 当前页面
    DeviceType:   "desktop",            // 设备类型
    OsVersion:    "Windows 10",         // 操作系统版本
    AppVersion:   "v1.0.0",             // 应用版本
    CustomData: map[string]interface{}{ // 自定义数据
        "source":  "web",
        "duration": 1234,
        "success": true,
    },
}

// 上报事件
err = kafkaSDK.ReportEvent(eventData)
if err != nil {
    // 处理错误
}
```

### 3. 上报用户关联数据

```go
// 创建用户关联数据
userRelationData := &models.UserRelationData{
    UserId:      "user-456",   // 用户 ID
    AnonymousId: "anon-012",   // 匿名 ID
}

// 上报用户关联
err = kafkaSDK.ReportUserRelation(userRelationData)
if err != nil {
    // 处理错误
}
```

## 配置选项

| 参数名 | 类型 | 描述 | 默认值 |
|-------|------|------|-------|
| Brokers | []string | Kafka 集群地址列表 | ["localhost:9092"] |
| Topic | string | 数据上报的 Kafka 主题 | "data_report" |
| ClientID | string | 客户端 ID | "kafka-report-sdk" |
| Username | string | Kafka 认证用户名（可选） | "" |
| Password | string | Kafka 认证密码（可选） | "" |
| MaxRetries | int | 发送失败最大重试次数 | 3 |
| RetryBackoff | time.Duration | 重试间隔时间 | 100ms |
| BatchSize | int | 批量发送大小 | 256 |
| BatchTimeout | time.Duration | 批量发送超时时间 | 500ms |

## API 参考

### sdk.New(config *KafkaConfig) (*SDK, error)

初始化 SDK 实例。

- **参数**：
  - `config`: Kafka 配置结构体

- **返回值**：
  - `*SDK`: SDK 实例
  - `error`: 初始化错误

### sdk.ReportEvent(data *models.EventData) error

上报普通事件数据。

- **参数**：
  - `data`: 事件数据结构体

- **返回值**：
  - `error`: 上报错误

### sdk.ReportUserRelation(data *models.UserRelationData) error

上报用户关联数据。

- **参数**：
  - `data`: 用户关联数据结构体

- **返回值**：
  - `error`: 上报错误

### sdk.Close() error

关闭 SDK 资源。

- **返回值**：
  - `error`: 关闭错误

## 错误类型

SDK 定义了以下错误类型：

- `ConfigError`: 配置错误，例如缺少必要的配置项
- `KafkaError`: Kafka 相关错误，例如连接失败
- `ValidationError`: 数据验证错误，例如缺少必要字段
- `MarshalError`: 数据序列化错误，例如 JSON 序列化失败

可以通过类型断言来判断错误类型：

```go
import "github.com/whirlyshmily/kafka-report-sdk/sdk/errors"

if err, ok := err.(*errors.SDKError); ok {
    switch err.Type {
    case errors.ConfigError:
        // 处理配置错误
    case errors.KafkaError:
        // 处理 Kafka 错误
    case errors.ValidationError:
        // 处理验证错误
    case errors.MarshalError:
        // 处理序列化错误
    }
}
```

## 数据结构

### EventData（普通事件数据）

| 字段名 | 类型 | 描述 |
|-------|------|------|
| Event | string | 事件名称 |
| ProjectId | string | 项目 ID |
| ProjectName | string | 项目名称 |
| ModulePath | string | 模块路径 |
| Timestamp | time.Time | 事件时间戳 |
| UserId | string | 用户 ID |
| SessionId | string | 会话 ID |
| AnonymousId | string | 匿名 ID |
| IsLogin | bool | 是否已登录 |
| Ip | string | 用户 IP 地址 |
| Page | string | 当前页面 |
| DeviceType | string | 设备类型 |
| OsVersion | string | 操作系统版本 |
| AppVersion | string | 应用版本 |
| CustomData | map[string]interface{} | 自定义数据 |

### UserRelationData（用户关联数据）

| 字段名 | 类型 | 描述 |
|-------|------|------|
| UserId | string | 用户 ID |
| AnonymousId | string | 匿名 ID |

## 示例代码

完整的示例代码请查看 `examples/basic_usage.go` 文件。

## 注意事项

1. **Kafka 版本**：SDK 使用 `github.com/IBM/sarama` 库，支持 Kafka 0.11.0 及以上版本
2. **异步发送**：SDK 使用异步发送机制，发送结果不会立即返回，错误会通过内部 goroutine 处理
3. **批量发送**：SDK 会自动进行批量发送，优化网络传输效率
4. **会话 ID**：如果未提供会话 ID，SDK 会自动生成一个基于时间戳和匿名 ID 的会话 ID
5. **时间戳**：如果未提供时间戳，SDK 会使用当前时间作为事件时间戳

## 性能优化建议

1. **合理设置批量参数**：根据实际业务场景调整 `BatchSize` 和 `BatchTimeout` 参数
2. **复用 SDK 实例**：尽量复用 SDK 实例，避免频繁创建和销毁
3. **错误处理**：虽然 SDK 内部会处理发送错误，但建议在业务层面也进行适当的错误监控
4. **资源限制**：根据服务器资源情况，合理控制并发发送的数量

## 贡献

欢迎提交 Issue 和 Pull Request！

## 许可证

MIT License
