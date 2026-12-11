#pragma once

#include "../Common/QueueHashMap.h"

enum AttachResult
{
    ATTACH_SUCCESS,
    ATTACH_INVALID_NAME,
    ATTACH_ALREADY_ATTACHED,
    ATTACH_CREATION_FAILED
};

struct QueueManager
{
    QueueHashMap map;
    CRITICAL_SECTION lock;
    size_t memoryLimit;
};

bool InitQueueManager(
    QueueManager* manager,
    size_t memoryLimit = DEFAULT_QUEUE_MEMORY_LIMIT
);

MessageQueue* GetOrCreateQueue(
    QueueManager* manager,
    const char* queueName
);

AttachResult AttachProcess(
    QueueManager* manager,
    const char* queueName,
    MessageQueue** attachedQueue
);

void DetachProcess(MessageQueue* queue);

void ClearQueueManager(QueueManager* manager);