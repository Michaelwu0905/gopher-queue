// ============================================================================
// 文件名: pool.go
// 说明: 实现Worker工作池，管理多个并发Worker处理任务
// 学习重点: 理解Go并发模型 (协程、通道、WaitGroup)
// ============================================================================

package worker

import (
	"fmt"
	"sync"
)

// ============================================================================
// Pool 数据结构 - 工作池的核心管理器
// ============================================================================
// Pool 是一个工作池管理器，负责：
//  1. 维护任务队列 (TaskQueue通道)
//  2. 管理多个Worker协程
//  3. 协调Worker的启动和关闭
//
// 并发模型说明:
//   - TaskQueue: 无缓冲和有缓冲的组合，充当生产者-消费者的通道
//   - wg (WaitGroup): 用于同步等待所有Worker完成，实现优雅关闭
type Pool struct {
	// TaskQueue 是一个有缓冲的通道，用于存储待处理的任务
	// 通道中的任务由多个Worker协程读取和处理
	// 缓冲大小由queueSize决定，防止生产速度过快时任务丢失
	TaskQueue chan Task

	// WorkerNum 记录Worker的数量，用于启动相应数量的处理协程
	WorkerNum int

	// wg (sync.WaitGroup) 用于同步机制
	// 在Start()中每启动一个Worker就调用Add(1)
	// 在worker()的最后调用Done()来表示完成
	// Stop()方法中调用Wait()来等待所有Worker完成
	// 作用: 确保程序关闭时所有已入队的任务都被处理完成
	wg sync.WaitGroup
}

// ============================================================================
// NewPool 构造函数 - 创建并初始化一个新的工作池
// ============================================================================
// NewPool 是工作池的构造函数，用来初始化Pool对象。
//
// 参数说明:
//   - workerNum: 要创建的Worker数量 (并发执行任务的协程数)
//     建议值: 2-10 之间，取决于系统核心数和任务类型
//   - queueSize: 任务队列的缓冲大小 (最多能缓存多少个待处理任务)
//     建议值: 10-1000 之间，太小会导致请求被拒，太大消耗内存
//
// 返回值: 指向新创建的Pool对象的指针
//
// 示例:
//
//	pool := NewPool(3, 10)  // 创建3个Worker，队列大小为10
func NewPool(workerNum int, queueSize int) *Pool {
	return &Pool{
		// 使用带缓冲的通道，缓冲大小为queueSize
		// 这样可以在没有Worker立即处理时，暂时存储任务
		TaskQueue: make(chan Task, queueSize),
		WorkerNum: workerNum,
		// wg 会在Start()中初始化，这里不需要显式初始化
	}
}

// ============================================================================
// Start 方法 - 启动工作池，创建并运行所有Worker
// ============================================================================
// Start() 启动工作池中的所有Worker协程。
// 每个Worker都在一个独立的协程中运行，可以并发处理任务。
//
// 执行流程:
//  1. 循环创建workerNum个Worker
//  2. 对每个Worker调用wg.Add(1)来通知WaitGroup有新的任务需要追踪
//  3. 在独立的协程中启动worker()方法
//  4. 打印启动完成的日志
//
// 并发说明:
//   - 使用 go p.worker(i) 在新协程中运行worker()
//   - 多个worker()协程会并发从TaskQueue中读取任务
//   - 这允许多个任务同时被处理
//
// 示例:
//
//	pool.Start()  // 启动所有Worker
//	// 此时可以向pool.TaskQueue发送任务了
func (p *Pool) Start() {
	// 循环创建指定数量的Worker
	for i := 0; i < p.WorkerNum; i++ {
		// 为每个Worker通知WaitGroup，说明有一个新的协程需要被追踪
		// 与worker()方法末尾的defer p.wg.Done()配对使用
		p.wg.Add(1)

		// 在新的协程中启动worker()方法
		// i是Worker的ID，用于日志识别和调试
		// go 关键字表示启动一个新协程，不阻塞当前执行
		go p.worker(i)
	}

	// 打印启动信息，用于调试和确认启动成功
	fmt.Printf("Started %d goroutines waiting for tasks...\n", p.WorkerNum)
}

// ============================================================================
// worker 方法 - 单个Worker的核心循环逻辑
// ============================================================================
// worker() 是每个Worker协程执行的主体，它持续循环：
//  1. 从TaskQueue中读取任务
//  2. 执行任务的Process()方法
//  3. 处理执行结果和错误
//  4. 重复直到队列被关闭
//
// 参数说明:
//   - workerID: 当前Worker的唯一ID，用于日志识别
//
// 关键概念:
//   - defer p.wg.Done(): 确保无论如何结束都会通知WaitGroup这个协程已完成
//   - for task := range p.TaskQueue:
//   - 这是Go中处理通道的标准模式
//   - 会阻塞等待TaskQueue中有新任务
//   - 当通道被close()时，循环自动退出
//   - task.Process(): 调用任务的处理方法执行实际业务逻辑
//
// 执行示例流程:
//
//	Worker 0: 从队列读取任务1 -> 执行任务1 -> 等待通知 -> 读取任务2 -> ...
//	Worker 1: 同时执行其他任务 (并发处理)
//	Worker 2: 同时执行其他任务 (并发处理)
func (p *Pool) worker(workerID int) {
	// defer 保证函数退出时一定会执行
	// p.wg.Done() 通知WaitGroup这个Worker已经完成任务
	// 与Start()中的p.wg.Add(1)配对
	defer p.wg.Done()

	// 这是Go处理通道的标准循环模式
	// range p.TaskQueue 会持续阻塞并等待通道中的新任务
	// 当通道被close()时，循环自动结束，进入下一行代码
	for task := range p.TaskQueue {
		// 打印日志，记录Worker获取了新任务
		fmt.Printf("[Worker %d] get task: %s\n", workerID, task.ID)

		// 执行任务的核心处理逻辑
		// task.Process() 会阻塞执行任务的业务代码
		if err := task.Process(); err != nil {
			// 如果任务执行出错，打印错误信息
			fmt.Printf("[Worker %d] task failed: %v\n", workerID, err)
		}

		// 任务完成后，循环回到for语句
		// 再次尝试从TaskQueue中读取下一个任务
	}

	// 当TaskQueue被close()时，for task := range循环会退出
	// 执行到这里说明没有更多任务，Worker可以安全退出
	fmt.Printf("[Worker %d] stopped working\n", workerID)
}

// ============================================================================
// Stop 方法 - 优雅关闭工作池
// ============================================================================
// Stop() 实现了工作池的优雅关闭 (Graceful Shutdown)。
//
// 关闭流程:
//  1. 关闭TaskQueue通道，不再接受新任务
//  2. 让所有Worker完成已入队的任务
//  3. 等待所有Worker退出
//
// 为什么要这样做？
//   - close(p.TaskQueue): 向所有Worker发出停止信号，同时保留队列中的已有任务
//   - p.wg.Wait(): 这是关键，它会阻塞直到所有Worker都完成
//   - 这确保了在程序关闭时，不会丢弃已入队的任务
//
// 对比两种关闭方式:
//
//	❌ 粗暴关闭 (goroutine泄漏):
//	   直接退出main()，不管Worker和任务
//	   结果: 未完成的任务丢失，资源泄漏
//
//	✅ 优雅关闭 (当前方式):
//	   1. 通知HTTP服务器停止接收新请求
//	   2. 等待正在处理的请求完成
//	   3. 关闭任务队列
//	   4. 等待Worker完成已有的任务
//	   5. 安全退出
//
// 示例:
//
//	pool.Stop()  // 开始优雅关闭
//	// 此时会阻塞，直到所有任务完成
//	// 然后输出 "All tasks finished, worker pool stopped"
func (p *Pool) Stop() {
	// close(chan) 会关闭通道，通知所有reader停止等待
	// TaskQueue中已有的任务仍然可以被取出
	// 新的任务无法被加入 (会panic)
	close(p.TaskQueue)

	// p.wg.Wait() 是这个函数的关键
	// 它会阻塞当前协程，直到所有Worker都调用了p.wg.Done()
	// 也就是说，它会等待所有Worker处理完TaskQueue中的任务并退出
	p.wg.Wait()

	// 执行到这里说明所有Worker都已安全退出
	fmt.Println("All tasks finished, worker pool stopped")
}
