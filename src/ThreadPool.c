#include "ThreadPool.h"

#include <pthread.h>
#include <stdlib.h>

/* ---------- 任务节点 ---------- */
struct task {
    void (*func)(void*); // 函数指针：返回值为void，参数为void*
    void* arg; // func的参数
    struct task* next; // 指向下一个任务
};

/* ---------- 工作线程 ---------- */
void* worker_routine(void* arg)
{
    ThreadPool* pool = (ThreadPool*)arg;

    for (;;) {
        pthread_mutex_lock(&pool->lock);

        /* 队列为空且未关闭 → 休眠 */
        while (pool->head == NULL && !pool->shutdown) {
            pthread_cond_wait(&pool->not_empty, &pool->lock); // 等待新任务
        }
        // 重新获取了互斥锁，且 head != NULL || shutdown == true

        /* shutdown：丢弃模式或队列已空 → 线程退出 */
        if (pool->shutdown && (pool->discard || pool->head == NULL)) {
            pthread_mutex_unlock(&pool->lock);
            return NULL;
        }

        /* 取出一个任务：头删 */
        Task* task = pool->head;
        pool->head = task->next;
        if (pool->head == NULL) {
            pool->tail = NULL;
        }
        pool->task_count--;
        pool->active_count++;

        /* 通知等待队列空位的提交者 */
        pthread_cond_signal(&pool->not_full);
        pthread_mutex_unlock(&pool->lock);

        /* 执行任务（在锁外，允许并发） */
        task->func(task->arg);
        free(task);

        pthread_mutex_lock(&pool->lock);
        pool->active_count--;
        // 如果线程池处于空闲状态
        if (pool->task_count == 0 && pool->active_count == 0) {
            pthread_cond_broadcast(&pool->idle);
        }
        pthread_mutex_unlock(&pool->lock);
    }
    /* 永远执行不到 */
    return NULL;
}

/*-- -- -- -- --初始化线程池-- -- -- -- --*/
int threadpool_init(ThreadPool* pool, size_t thread_count, size_t queue_size)
{
    /* 参数校验 */
    if (!pool || thread_count == 0) {
        return -1;
    }

    if (pthread_mutex_init(&pool->lock, NULL) != 0)
        goto err_return;
    if (pthread_cond_init(&pool->not_empty, NULL) != 0)
        goto err_lock;
    if (pthread_cond_init(&pool->not_full, NULL) != 0)
        goto err_not_empty;
    if (pthread_cond_init(&pool->idle, NULL) != 0)
        goto err_not_full;

    pool->threads = calloc(thread_count, sizeof(pthread_t));
    if (!pool->threads) {
        goto err_idle;
    }
    pool->thread_count = thread_count;
    pool->active_count = 0;

    pool->head = NULL;
    pool->tail = NULL;
    pool->task_count = 0;
    pool->queue_size = queue_size;

    pool->shutdown = false;
    pool->discard = false;

    /* 创建工作线程 */
    for (size_t i = 0; i < thread_count; i++) {
        if (pthread_create(&pool->threads[i], NULL, worker_routine, pool) != 0) {
            /* 回滚：关闭已创建的线程 */
            pthread_mutex_lock(&pool->lock);
            pool->shutdown = true;
            pool->discard = true;
            // 唤醒所有等待任务的线程，让它们退出
            pthread_cond_broadcast(&pool->not_empty);
            pthread_mutex_unlock(&pool->lock);

            for (size_t j = 0; j < i; j++) {
                pthread_join(pool->threads[j], NULL);
            }

            free(pool->threads);
            pool->threads = NULL;
            goto err_idle;
        }
    }

    return 0; // 初始化成功

err_idle:
    pthread_cond_destroy(&pool->idle);
err_not_full:
    pthread_cond_destroy(&pool->not_full);
err_not_empty:
    pthread_cond_destroy(&pool->not_empty);
err_lock:
    pthread_mutex_destroy(&pool->lock);
err_return:
    return -1; // 初始化失败
}

/* ---------- 提交任务 ---------- */
int threadpool_submit(ThreadPool* pool, void (*func)(void*), void* arg)
{
    if (!pool || !func) {
        return -1;
    }

    /* 创建任务节点（锁外创建）*/
    Task* task = malloc(sizeof(*task));
    if (!task) {
        return -1;
    }
    task->func = func;
    task->arg = arg;
    task->next = NULL;

    pthread_mutex_lock(&pool->lock);

    /* 有界队列：等待空位 */
    while (!pool->shutdown && pool->queue_size > 0 && pool->task_count == pool->queue_size) {
        pthread_cond_wait(&pool->not_full, &pool->lock);
    }
    // 已拿到互斥锁，shutdown || queue_size == 0 || task_count != queue_size
    if (pool->shutdown) {
        pthread_mutex_unlock(&pool->lock);
        free(task);
        return -1;
    }

    /* 入队列：尾插 */
    if (pool->tail) {
        pool->tail->next = task;
    } else {
        pool->head = task;
    }
    pool->tail = task;
    pool->task_count++;

    pthread_cond_signal(&pool->not_empty); // 有新任务，唤醒等待的线程
    pthread_mutex_unlock(&pool->lock);
    return 0;
}

/* 尝试提交任务(非阻塞) */
int threadpool_try_submit(ThreadPool* pool, void (*func)(void*), void* arg)
{
    if (!pool || !func) {
        return -1;
    }

    /* 创建任务节点（锁外创建）*/
    Task* task = malloc(sizeof(*task));
    if (!task) {
        return -1;
    }
    task->func = func;
    task->arg = arg;
    task->next = NULL;

    pthread_mutex_lock(&pool->lock);

    if (pool->shutdown || (pool->queue_size > 0 && pool->task_count == pool->queue_size)) {
        pthread_mutex_unlock(&pool->lock);
        free(task);
        return -1;
    }

    /* 入队列：尾插 */
    if (pool->tail) {
        pool->tail->next = task;
    } else {
        pool->head = task;
    }
    pool->tail = task;
    pool->task_count++;

    pthread_cond_signal(&pool->not_empty); // 有新任务，唤醒等待的线程
    pthread_mutex_unlock(&pool->lock);
    return 0;
}

// 等待提交的任务全部完成
// 若线程池丢弃关闭，则立即返回
void threadpool_wait(ThreadPool* pool)
{
    if (!pool) {
        return;
    }

    pthread_mutex_lock(&pool->lock);
    while (pool->task_count > 0 || pool->active_count > 0) {
        // 如果线程池关闭，并且是丢弃模式，立马退出
        if (pool->shutdown && pool->discard) {
            break;
        }
        // 等待线程池空闲，既任务队列为空，也没有正在执行的任务
        // 并释放互斥锁lock
        pthread_cond_wait(&pool->idle, &pool->lock);
    }
    // 获取了互斥锁，且 task_count == 0 && active_count == 0
    pthread_mutex_unlock(&pool->lock);
}

/* ---------- 销毁线程池 ---------- */
int threadpool_destroy(ThreadPool* pool, bool discard)
{
    if (!pool) {
        return -1;
    }

    pthread_mutex_lock(&pool->lock);
    pool->shutdown = true;
    pool->discard = discard;
    pthread_cond_broadcast(&pool->not_empty); // 唤醒等待新任务的线程
    pthread_cond_broadcast(&pool->not_full); // 唤醒等待提交任务的线程

    // 如果是丢弃模式，并且任务队列中残留任务
    // 那么等待idle的线程永远不会被唤醒。
    // 因此，销毁线程池时，必须无条件广播idle条件变量
    pthread_cond_broadcast(&pool->idle);
    pthread_mutex_unlock(&pool->lock);

    /* 等待所有工作线程退出 */
    for (size_t i = 0; i < pool->thread_count; i++) {
        pthread_join(pool->threads[i], NULL);
    }

    /* 清理残留任务（wait=false 时可能有） */
    Task* t = pool->head;
    while (t) {
        Task* next = t->next;
        free(t);
        t = next;
    }

    /* 释放占用的资源：按资源申请的相反顺序释放 */
    pthread_cond_destroy(&pool->idle);
    pthread_cond_destroy(&pool->not_full);
    pthread_cond_destroy(&pool->not_empty);
    pthread_mutex_destroy(&pool->lock);
    free(pool->threads);

    return 0;
}

/* ---------- 状态查询 ---------- */
size_t threadpool_pending(ThreadPool* pool)
{
    if (!pool) {
        return 0;
    }
    pthread_mutex_lock(&pool->lock);
    size_t n = pool->task_count;
    pthread_mutex_unlock(&pool->lock);
    return n;
}

size_t threadpool_active(ThreadPool* pool)
{
    if (!pool) {
        return 0;
    }
    pthread_mutex_lock(&pool->lock);
    size_t n = pool->active_count;
    pthread_mutex_unlock(&pool->lock);
    return n;
}
