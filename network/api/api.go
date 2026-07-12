//go:build linux && amd64

// Package api 是 gopoll 网络库的稳定公开门面
// 它暴露了一个小而版本化的接口（NewModule、Listen、Dial、Shutdown、Wait）
// 由 NetworkModule 生命周期容器作为后端支撑，因此应用程序不直接依赖内部的 reactor/eventloop/conn 包
package api

import (
	"gopoll/network/connection"
	"net"
	"time"

	"gopoll/network/module"
	"gopoll/network/option"
)

// Module 是 NewModule 返回的句柄，它拥有 reactor 并驱动连接生命周期
type Module struct {
	m *module.NetworkModule
}

// NewModule 根据给定的 option 和 handler 构造 NetworkModule
// 在开始处理流量之前必须通过 Listen 启动模块
func NewModule(opt option.NetworkOption, h connection.Handler) (*Module, error) {
	m := module.New(opt, h)
	if err := m.Init(); err != nil {
		return nil, err
	}
	return &Module{m: m}, nil
}

// Listen 启动监听器和接收器，将模块转换为运行状态，返回绑定地址
func (m *Module) Listen() (net.Addr, error) {
	return m.m.AfterInit()
}

// Dial 发起出站连接，onConnect 从所属 loop 接收已建立的连接或错误
func (m *Module) Dial(network, address string, h connection.Handler, timeout time.Duration, onConnect func(connection.Connection, error)) error {
	return m.m.Dial(network, address, h, timeout, onConnect)
}

// GracefulShutdown 停止接受新连接并在释放前排空现有连接
// 非阻塞，调用 Wait 可阻塞等待完成
func (m *Module) GracefulShutdown() error {
	return m.m.BeforeShutdown()
}

// Shutdown 立即释放所有资源，幂等且非阻塞
func (m *Module) Shutdown() error {
	return m.m.Shutdown()
}

// Wait 阻塞直到关闭完成，返回聚合后的错误
func (m *Module) Wait() error {
	return m.m.Wait()
}
