#include "ThreadPool.h"
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>

// 空任务
void noop(void* arg)
{
    (void)arg;
}

void job_fn(void* arg)
{
    ThreadPool* pool = (ThreadPool*)arg;
    sleep(3); // 确保6个任务都已提交
    pthread_t tid = pthread_self();
    if (threadpool_try_submit(pool, noop, NULL) == -1) {
        fprintf(stderr, "%lx: 提交任务失败\n", (unsigned long)tid);
        return;
    }
    /* 若打印 → 没死锁 */
    printf("%lx: 提交任务成功，未发生死锁\n", (unsigned long)tid);
}

int main(void)
{
    /* 创建并初始化线程池：2个线程，有界队列容量为4 */
    ThreadPool pool;
    if (threadpool_init(&pool, 2, 4) == -1) {
        fprintf(stderr, "threadpool_init() 失败\n");
        exit(1);
    };
    /* 提交6个任务 */
    for (int i = 0; i < 6; i++) {
        if (threadpool_submit(&pool, job_fn, &pool) == -1) {
            fprintf(stderr, "main: 提交任务%d失败\n", i);
        }
    }
    printf("main: 所有任务提交完毕，等待完成\n");
    /* 等待提交的任务完成 */
    threadpool_wait(&pool);
    printf("main: 所有任务完成，销毁线程池...\n");
    /* 销毁线程池 */
    threadpool_destroy(&pool, true);
    return 0;
}
