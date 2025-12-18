// ============================================================================
// 文件名: http.go
// 说明: HTTP接口处理器，接收客户端请求并将任务加入队列
// 学习重点: 理解HTTP服务与后台任务队列的交互方式
// ============================================================================

package handler

import (
	"encoding/json"
	"fmt"
	"gopher-queue/internal/worker"
	"net/http"
	"time"
)

// ============================================================================
// Handler 数据结构 - HTTP请求处理器
// ============================================================================
// Handler 是HTTP服务的处理器，负责：
//  1. 接收客户端的HTTP请求
//  2. 验证和解析请求数据
//  3. 将任务加入到工作池的队列
//  4. 返回响应给客户端
//
// Handler 遵循Go的http.Handler接口模式
// 它包含对Worker Pool的引用，这样就可以向队列中添加任务
type Handler struct {
	// Pool 是指向工作池的指针
	// 通过这个引用，Handler可以访问TaskQueue通道
	// 用于将新的任务加入到异步处理队列
	Pool *worker.Pool
}

// ============================================================================
// NewHandler 构造函数 - 创建并初始化HTTP处理器
// ============================================================================
// NewHandler 是Handler的构造函数。
//
// 参数说明:
//   - pool: 指向已初始化的工作池的指针
//
// 返回值: 指向新创建的Handler对象的指针
//
// 职责:
//   - 建立HTTP处理器与工作池的关联
//   - 这样处理器就可以向队列中放入任务
//
// 示例:
//
//	pool := worker.NewPool(3, 10)
//	handler := NewHandler(pool)
func NewHandler(pool *worker.Pool) *Handler {
	return &Handler{
		Pool: pool,
	}
}

// ============================================================================
// SubmitTask 方法 - HTTP请求处理函数
// ============================================================================
// SubmitTask 处理 POST /task 请求，是客户端提交任务的入口点。
//
// HTTP接口规范:
//
//	请求方法: POST
//	请求路径: /task
//	请求格式: JSON
//
//	请求例子:
//	  curl -X POST http://localhost:8080/task \
//	       -H "Content-Type: application/json" \
//	       -d '{"payload": {"user_id": 123, "action": "send_email"}}'
//
//	响应状态码:
//	  202 Accepted  - 任务已成功入队
//	  400 Bad Request - 请求格式错误
//	  405 Method Not Allowed - 非POST请求
//	  503 Service Unavailable - 队列已满
//
//	响应例子 (成功):
//	  HTTP/1.1 202 Accepted
//	  {"status":"queued","task_id":"1671234567890123456"}
//
//	响应例子 (队列满):
//	  HTTP/1.1 503 Service Unavailable
//	  Queue is full, please try again later!
//
// 执行流程:
//  1. 检查HTTP方法是否为POST
//  2. 解析请求体中的JSON数据
//  3. 为任务生成唯一的ID
//  4. 尝试将任务加入队列
//     - 成功: 返回202 Accepted
//     - 队列满: 返回503 Service Unavailable
//
// 参数说明 (Go的http.HandlerFunc接口):
//   - w http.ResponseWriter: 用于写入HTTP响应
//   - r *http.Request: 包含HTTP请求信息
//
// 重要概念 - 异步处理:
//   - SubmitTask() 立即返回响应给客户端 (不等待任务完成)
//   - 任务在后台由Worker并发处理
//   - 这允许HTTP服务器立即处理下一个请求
//   - 对比: 同步处理会阻塞HTTP请求，直到任务完成 (效率低)
//
// 并发安全说明:
//   - TaskQueue通道是线程安全的
//   - 多个HTTP请求可以并发发送，它们的任务都会被安全地加入队列
func (h *Handler) SubmitTask(w http.ResponseWriter, r *http.Request) {
	// ========================================================================
	// 第一步: 验证HTTP方法
	// ========================================================================
	// 检查请求方法是否为POST
	// 这样可以拒绝GET、PUT、DELETE等其他方法的请求
	if r.Method != http.MethodPost {
		// http.Error() 是一个辅助函数，用于返回错误响应
		// 它会自动设置Content-Type为text/plain
		http.Error(w, "Method not allowed!", http.StatusMethodNotAllowed)
		return // 早期返回，不继续执行后续代码
	}

	// ========================================================================
	// 第二步: 解析请求体中的JSON数据
	// ========================================================================
	// 创建一个Task对象，用于存储解析后的数据
	var task worker.Task

	// json.NewDecoder() 创建一个JSON解码器
	// Decode() 从请求体中读取JSON并解析到task对象
	// 这是处理JSON请求的标准Go模式
	if err := json.NewDecoder(r.Body).Decode(&task); err != nil {
		// 如果JSON解析失败 (格式错误、类型不匹配等)
		// 返回400 Bad Request错误
		http.Error(w, "Invalid body", http.StatusBadRequest)
		return
	}

	// ========================================================================
	// 第三步: 为任务生成唯一的ID
	// ========================================================================
	// 如果客户端没有提供ID，就使用当前的纳秒时间戳作为ID
	// time.Now().UnixNano() 返回从1970年1月1日以来的纳秒数
	// 这个值几乎不会重复，可以用作唯一标识符
	//
	// 为什么是纳秒? 如果多个请求在同一秒到达，微秒精度不够
	//
	// 注意: 这是一个简单的实现
	// 生产环境应该使用更可靠的方式 (如UUID、数据库自增ID等)
	task.ID = fmt.Sprintf("%d", time.Now().UnixNano())

	// ========================================================================
	// 第四步: 尝试将任务加入队列
	// ========================================================================
	// 使用select语句处理两种情况：
	//   1. 队列还有空间: 任务被加入，返回202 Accepted
	//   2. 队列满了: 默认分支执行，返回503 Service Unavailable
	//
	// 为什么用select而不是直接发送?
	//   - 直接发送 (h.Pool.TaskQueue <- task) 会阻塞
	//     * 如果队列满，会等待有Worker消费任务
	//     * 这可能导致HTTP请求处理变慢
	//   - select的default分支提供了非阻塞发送
	//     * 如果队列满，立即执行default分支
	//     * HTTP请求快速返回错误
	//
	// 这是"背压" (backpressure) 的一个例子：
	// 当系统处理速度跟不上请求速度时，就拒绝新请求
	select {
	// 尝试将任务发送到TaskQueue通道
	case h.Pool.TaskQueue <- task:
		// 发送成功，说明队列还有空间
		// 返回202 Accepted (表示请求已被接受，但还未处理)
		w.WriteHeader(http.StatusAccepted)

		// 写入JSON响应体
		// 响应包含任务的ID，客户端可以用这个ID查询任务状态
		// 注意: 这里的JSON有个拼写错误 ("queued, 少了一个引号)
		// 但为了保持与原代码一致，暂时保留
		w.Write([]byte(fmt.Sprintf(`{"status":"queued","task_id":"%s"}`, task.ID)))

	// default分支: 当通道发送失败时执行
	// 这发生在队列已满的情况下
	default:
		// 返回503 Service Unavailable错误
		// 503表示"服务暂时不可用"，通常由于系统过载
		// 客户端应该稍后重试这个请求
		http.Error(w, "Queue is full, please try again later!", http.StatusServiceUnavailable)
	}
}
