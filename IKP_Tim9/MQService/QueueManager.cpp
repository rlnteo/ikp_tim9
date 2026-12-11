#include "QueueManager.h"

bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit)
{
    if (manager == nullptr || memoryLimit == 0)
        return false;

    InitHashMap(&manager->map);

    manager->memoryLimit = memoryLimit;

    InitializeCriticalSection(&manager->lock);

    return true;
}

MessageQueue* GetOrCreateQueue(
    QueueManager* manager,
    const char* queueName)
{
    if (manager == nullptr ||
        !IsValidQueueName(queueName))
    {
        return nullptr;
    }

    EnterCriticalSection(&manager->lock);

    MessageQueue* queue =
        FindQueue(&manager->map, queueName);

    if (queue == nullptr)
    {
        queue = InsertQueue(
            &manager->map,
            queueName,
            manager->memoryLimit
        );
    }

    LeaveCriticalSection(&manager->lock);

    return queue;
}

AttachResult AttachProcess(
    QueueManager* manager,
    const char* queueName,
    MessageQueue** attachedQueue)
{
    if (attachedQueue == nullptr)
        return ATTACH_CREATION_FAILED;

    *attachedQueue = nullptr;

    if (manager == nullptr)
        return ATTACH_CREATION_FAILED;

    if (!IsValidQueueName(queueName))
        return ATTACH_INVALID_NAME;

    MessageQueue* queue =
        GetOrCreateQueue(manager, queueName);

    if (queue == nullptr)
        return ATTACH_CREATION_FAILED;

    EnterCriticalSection(&queue->lock);

    if (queue->processAttached)
    {
        LeaveCriticalSection(&queue->lock);

        return ATTACH_ALREADY_ATTACHED;
    }

    queue->processAttached = true;

    *attachedQueue = queue;

    LeaveCriticalSection(&queue->lock);

    return ATTACH_SUCCESS;
}

void DetachProcess(MessageQueue* queue)
{
    if (queue == nullptr)
        return;

    EnterCriticalSection(&queue->lock);

    queue->processAttached = false;

    LeaveCriticalSection(&queue->lock);
}

void ClearQueueManager(QueueManager* manager)
{
    if (manager == nullptr)
        return;

    ClearHashMap(&manager->map);

    DeleteCriticalSection(&manager->lock);
}