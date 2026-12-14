
#include "MessageQueue.h"
#include <string.h>

bool IsValidQueueName(const char* name)
{
    if (name == nullptr)
        return false;

    size_t length = strnlen_s(
        name,
        QUEUE_NAME_SIZE
    );

    return length > 0 &&
        length < QUEUE_NAME_SIZE;
}

bool InitQueue(
    MessageQueue* queue,
    const char* name,
    size_t memoryLimit
)
{
    if (queue == nullptr ||
        !IsValidQueueName(name) ||
        memoryLimit == 0)
    {
        return false;
    }

    memset(queue->name, 0, QUEUE_NAME_SIZE);

    strcpy_s(
        queue->name,
        QUEUE_NAME_SIZE,
        name
    );

    InitList(&queue->sentMessages);
    InitList(&queue->receivedMessages);

    queue->nextSequenceNumber = 1;
    queue->nextExpectedSequence = 1;
    queue->lastAcknowledgedSequence = 0;
    queue->highestSentSequence = 0;
    queue->lastProcessAcknowledgedSequence = 0;
    queue->lastPeerAckSent = 0;

    queue->nextToSend = nullptr;

    queue->memoryLimit = memoryLimit;

    queue->processAttached = false;

    InitializeCriticalSection(&queue->lock);

    return true;
}

bool IsQueueFull(
    const MessageQueue* queue,
    uint32_t size
)
{
    if (queue == nullptr)
        return true;

    if (queue->sentMessages.totalBytes >
        queue->memoryLimit)
    {
        return true;
    }

    return size >
        queue->memoryLimit -
        queue->sentMessages.totalBytes;
}

void ClearQueue(MessageQueue* queue)
{
    if (queue == nullptr)
        return;

    ClearList(&queue->sentMessages);
    ClearList(&queue->receivedMessages);

    queue->nextToSend = nullptr;

    DeleteCriticalSection(&queue->lock);
}
