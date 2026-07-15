package logger

// Logger 是 network/adapter 记录内部事件的接口。当前 network 包未在热路径
// 调用其方法，仅为配置注入保留；最小实现满足构建
type Logger interface {
	Printf(format string, args ...any)
}

type nullLogger struct{}

func (nullLogger) Printf(string, ...any) {}

// L 返回默认 logger（空实现，丢弃输出）
func L() Logger { return nullLogger{} }
