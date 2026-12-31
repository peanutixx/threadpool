#ifndef THREADPOOL_H
#define THREADPOOL_H

#include <pthread.h>
#include <stdbool.h>
#include <stddef.h>

// 前向声明
typedef struct task Task;

/* ---------- 线程池结构 ---------- */
typedef struct {
    pthread_mutex_t lock;

    pthread_cond_t not_empty; /* 队列不空(有任务) */
    pthread_cond_t not_full; /* 队列不满 */
    pthread_cond_t idle; /* 所有任务已完成 */

    pthread_t* threads;
    size_t thread_count;
    size_t active_count; /* 正在执行任务的线程数 */

    Task* head;
    Task* tail;
    size_t task_count; /* 队列中待执行任务数 */
    size_t queue_size; /* 0 = 无界 */

    bool shutdown;
    bool discard;
} ThreadPool;

/* 初始化线程池
 *   thread_count: 工作线程数（必须 > 0）
 *   queue_size: 任务队列容量，0 表示无界
 * 初始化成功，返回0；失败，返回-1
 */
int threadpool_init(ThreadPool* pool, size_t thread_count, size_t queue_size);

/* 提交任务
 *   func: 要执行的任务
 *   arg: func的参数
 * 成功返回 0；失败（线程池已关闭 / 内存不足等）返回 -1
 * 若为有界队列且已满，会阻塞等待
 */
int threadpool_submit(ThreadPool* pool, void (*func)(void*), void* arg);

/* 尝试提交任务(非阻塞)
 *   func: 要执行的任务
 *   arg: func的参数
 * 成功返回 0；失败（任务队列已满 | 线程池已关闭 / 内存不足等）返回 -1
 */
int threadpool_try_submit(ThreadPool* pool, void (*func)(void*), void* arg);

/* 等待提交的任务全部完成，
 * 若线程池处于丢弃关闭状态，会立刻返回 (此时不保证提交的任务完成)
 */
void threadpool_wait(ThreadPool* pool);

/* 销毁线程池
 *   discard=true: 立即退出，丢弃未执行任务
 *   discard=false : 等待队列任务执行完毕再退出
 * 注意：调用 destroy 前必须保证线程池外没有其它线程还在访问线程池
 */
int threadpool_destroy(ThreadPool* pool, bool discard);

/* 状态查询 */
size_t threadpool_pending(ThreadPool* pool); /* 队列中待执行的任务数量 */
size_t threadpool_active(ThreadPool* pool); /* 正在执行任务的线程数量 */

#endif
