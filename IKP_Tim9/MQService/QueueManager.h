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
enum QueueSendResult
{
    QUEUE_SEND_SUCCESS,
    QUEUE_SEND_INVALID_MESSAGE,
    QUEUE_SEND_NOT_ATTACHED,
    QUEUE_SEND_FULL,
    QUEUE_SEND_FAILED
};

QueueSendResult EnqueueOutgoingMessage(
    MessageQueue* queue,
    const void* data,
    uint32_t size,
    uint32_t* sequenceNumber
);
enum QueueReceiveResult
{
    QUEUE_RECEIVE_SUCCESS,
    QUEUE_RECEIVE_DUPLICATE,
    QUEUE_RECEIVE_OUT_OF_ORDER,
    QUEUE_RECEIVE_INVALID,
    QUEUE_RECEIVE_FAILED
};

QueueReceiveResult StoreIncomingMessage(
    MessageQueue* queue,
    uint32_t sequenceNumber,
    const void* data,
    uint32_t size
);